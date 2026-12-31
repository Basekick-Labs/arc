package mqtt

import (
	"context"
	"errors"
	"strings"
	"testing"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/rs/zerolog"
)

type stoppingClient struct {
	paho.Client
	token        *unsubscribeToken
	unsubscribed int
	disconnected bool
}

func (c *stoppingClient) IsConnected() bool                { return !c.disconnected }
func (c *stoppingClient) Unsubscribe(...string) paho.Token { c.unsubscribed++; return c.token }
func (c *stoppingClient) Disconnect(uint)                  { c.disconnected = true }

func TestManagerShutdownPersistsStatusOnUnsubscribeFailure(t *testing.T) {
	brokerErr := errors.New("broker rejected unsubscribe")
	for _, pause := range []bool{false, true} {
		for _, timeout := range []bool{false, true} {
			name := "stop"
			if pause {
				name = "pause"
			}
			if timeout {
				name += "/timeout"
			} else {
				name += "/broker-error"
			}
			t.Run(name, func(t *testing.T) {
				mgr := newTestManager(t)
				ctx := context.Background()
				sub := &Subscription{Name: "stop-test", Broker: "tcp://localhost:1883", ClientID: "test", Topics: []string{"sensors/#"}, Database: "iot", Status: StatusRunning}
				sub.SetDefaults()
				if err := mgr.repo.Create(ctx, sub); err != nil {
					t.Fatal(err)
				}
				client := &stoppingClient{token: &unsubscribeToken{finished: !timeout, err: brokerErr, done: make(chan struct{})}}
				_, cancel := context.WithCancel(ctx)
				defer cancel()
				mgr.subscribers[sub.ID] = &Subscriber{id: sub.ID, config: sub, running: true, client: client, cancel: cancel, logger: zerolog.Nop()}
				want := StatusStopped
				var err error
				if pause {
					want = StatusPaused
					err = mgr.PauseSubscription(ctx, sub.ID)
				} else {
					err = mgr.StopSubscription(ctx, sub.ID)
				}
				if err == nil {
					t.Fatal("expected unsubscribe failure")
				}
				if timeout && !strings.Contains(err.Error(), "timed out") {
					t.Fatalf("expected timeout: %v", err)
				}
				if !timeout && !errors.Is(err, brokerErr) {
					t.Fatalf("lost broker error: %v", err)
				}
				got, getErr := mgr.repo.Get(ctx, sub.ID)
				if getErr != nil {
					t.Fatal(getErr)
				}
				if got.Status != want {
					t.Fatalf("persisted status = %v, want %v", got.Status, want)
				}
				if !client.disconnected {
					t.Fatal("client still connected")
				}
				if _, exists := mgr.subscribers[sub.ID]; exists {
					t.Fatal("subscriber still registered")
				}
			})
		}
	}
}

// A shutdown keeps the broker's session only for a subscription that will use
// it again; every other way to stop one unsubscribes (#2149).
func TestOnlyAShutdownKeepsTheSession(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name                    string
		autoStart, cleanSession bool
		stop                    func(*SubscriptionManager, string) error
		unsubscribed            int
	}{
		{"shutdown", true, false, func(m *SubscriptionManager, _ string) error { return m.Shutdown(ctx) }, 0},
		{"shutdown, clean session", true, true, func(m *SubscriptionManager, _ string) error { return m.Shutdown(ctx) }, 2},
		{"shutdown, no auto start", false, false, func(m *SubscriptionManager, _ string) error { return m.Shutdown(ctx) }, 2},
		{"stop", true, false, func(m *SubscriptionManager, id string) error { return m.StopSubscription(ctx, id) }, 2},
		{"pause", true, false, func(m *SubscriptionManager, id string) error { return m.PauseSubscription(ctx, id) }, 2},
		{"delete", true, false, func(m *SubscriptionManager, id string) error { return m.Delete(ctx, id) }, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newTestManager(t)
			sub := &Subscription{Name: "s", Broker: "tcp://localhost:1883", ClientID: "c", Topics: []string{"a/#", "b"}, Database: "iot", AutoStart: tc.autoStart, CleanSession: tc.cleanSession}
			sub.SetDefaults()
			if err := mgr.repo.Create(ctx, sub); err != nil {
				t.Fatal(err)
			}
			client := &stoppingClient{token: &unsubscribeToken{finished: true, done: make(chan struct{})}}
			_, cancel := context.WithCancel(ctx)
			defer cancel()
			mgr.subscribers[sub.ID] = &Subscriber{id: sub.ID, config: sub, running: true, client: client, cancel: cancel, logger: zerolog.Nop()}
			if err := tc.stop(mgr, sub.ID); err != nil {
				t.Fatal(err)
			}
			if client.unsubscribed != tc.unsubscribed || !client.disconnected {
				t.Errorf("unsubscribed %d topics (want %d), disconnected %v", client.unsubscribed, tc.unsubscribed, client.disconnected)
			}
		})
	}
}
