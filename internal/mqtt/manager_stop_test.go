package mqtt

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	paho "github.com/eclipse/paho.mqtt.golang"
	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/ingest"
)

type stoppingClient struct {
	paho.Client
	token        *unsubscribeToken
	unsubscribed []string
	disconnected bool
}

func (c *stoppingClient) IsConnected() bool { return !c.disconnected }
func (c *stoppingClient) Unsubscribe(topics ...string) paho.Token {
	c.unsubscribed = append(c.unsubscribed, topics...)
	return c.token
}
func (c *stoppingClient) Disconnect(uint) { c.disconnected = true }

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
// it again, and not for shared topics; every other way to stop one unsubscribes
// (#2149).
func TestOnlyAShutdownKeepsTheSession(t *testing.T) {
	ctx := context.Background()
	shutdown := func(m *SubscriptionManager, _ string) error { return m.Shutdown(ctx) }
	all := []string{"a/#", "$share/g/b", "$queue/c"}
	for _, tc := range []struct {
		name                    string
		autoStart, cleanSession bool
		stop                    func(*SubscriptionManager, string) error
		unsubscribed            []string
	}{
		{"shutdown", true, false, shutdown, all[1:]},
		{"shutdown, clean session", true, true, shutdown, all},
		{"shutdown, no auto start", false, false, shutdown, all},
		{"stop", true, false, func(m *SubscriptionManager, id string) error { return m.StopSubscription(ctx, id) }, all},
		{"pause", true, false, func(m *SubscriptionManager, id string) error { return m.PauseSubscription(ctx, id) }, all},
		{"delete", true, false, func(m *SubscriptionManager, id string) error { return m.Delete(ctx, id) }, all},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mgr := newTestManager(t)
			sub := &Subscription{Name: "s", Broker: "tcp://localhost:1883", ClientID: "c", Topics: all, Database: "iot", AutoStart: tc.autoStart, CleanSession: tc.cleanSession}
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
			if !slices.Equal(client.unsubscribed, tc.unsubscribed) || !client.disconnected {
				t.Errorf("unsubscribed %q (want %q), disconnected %v", client.unsubscribed, tc.unsubscribed, client.disconnected)
			}
		})
	}
}

// ackedMessage counts its acknowledgements.
type ackedMessage struct {
	fakeMessage
	qos   byte
	acked *int
}

func (m ackedMessage) Qos() byte { return m.qos }
func (m ackedMessage) Ack()      { *m.acked++ }

// A message of a topic the subscription no longer has is acknowledged, so that
// it cannot block the delivery, except while stopping.
func TestUnmatchedMessagesAreAcknowledged(t *testing.T) {
	s, _ := limitedSubscriber(t, DefaultLimits())
	acked := 0
	msg := ackedMessage{fakeMessage{topic: "old/a", payload: []byte("{}")}, 1, &acked}
	s.onUnmatched(nil, msg)
	if acked != 1 || s.messagesFailed.Load() != 1 {
		t.Errorf("acknowledged %d, counted %d, want 1 and 1", acked, s.messagesFailed.Load())
	}
	s.cancel()
	s.onUnmatched(nil, msg)
	if acked != 1 {
		t.Error("acknowledged while stopping")
	}
}

// Once a shutdown leaves the messages to the broker, one that would be sent
// again is neither written nor acknowledged; one with QoS 0 still is written.
func TestShutdownLeavesMessagesToTheBroker(t *testing.T) {
	s, _ := limitedSubscriber(t, DefaultLimits())
	s.config.AutoStart = true
	acked := 0
	payload := []byte(`{"m":"cpu","v":1}`)
	s.onMessage(nil, ackedMessage{fakeMessage{topic: "t", payload: payload}, 1, &acked})
	s.leaveToBroker()
	s.onMessage(nil, ackedMessage{fakeMessage{topic: "t", payload: payload}, 1, &acked})
	if got := s.messagesReceived.Load(); acked != 1 || got != 1 {
		t.Errorf("acknowledged %d, handled %d, want only the first", acked, got)
	}
	s.onMessage(nil, ackedMessage{fakeMessage{topic: "t", payload: payload}, 0, &acked})
	if got := s.messagesReceived.Load(); got != 2 {
		t.Errorf("handled %d messages, want the QoS 0 one too", got)
	}
}

// A message whose write is refused when the shutdown begins stays with the
// broker, at once: it is not counted as failed and acknowledged.
func TestShutdownLeavesARefusedMessage(t *testing.T) {
	s, _ := limitedSubscriber(t, DefaultLimits())
	s.config.AutoStart = true
	refused := make(chan struct{}, 100)
	s.arrowBuffer.SetIngestGate(func() error { refused <- struct{}{}; return fmt.Errorf("%w: test", ingest.ErrIngestFenced) })
	acked := 0
	done := make(chan struct{})
	go func() {
		defer close(done)
		s.onMessage(nil, ackedMessage{fakeMessage{topic: "t", payload: []byte(`{"m":"cpu","v":1}`)}, 1, &acked})
	}()
	<-refused
	start := time.Now()
	s.leaveToBroker()
	<-done
	if d := time.Since(start); acked != 0 || s.messagesFailed.Load() != 0 || d > mqttFencedWait/2 {
		t.Errorf("acknowledged %d, failed %d, after %v", acked, s.messagesFailed.Load(), d)
	}
}

// A shutdown waits for the messages being written before it disconnects, for
// all subscriptions together no longer than the limit.
func TestShutdownWaitsForMessages(t *testing.T) {
	mgr := newTestManager(t)
	clients := map[string]*stoppingClient{}
	for _, id := range []string{"a", "b", "c", "d"} {
		client := &stoppingClient{token: &unsubscribeToken{finished: true, done: make(chan struct{})}}
		clients[id] = client
		_, cancel := context.WithCancel(context.Background())
		defer cancel()
		sub := &Subscription{ID: id, Name: id, Topics: []string{"t"}, AutoStart: true}
		mgr.subscribers[id] = &Subscriber{id: id, config: sub, running: true, client: client, cancel: cancel, logger: zerolog.Nop()}
		s := mgr.subscribers[id]
		s.handling.RLock() // never released: a message that does not end
	}
	start := time.Now()
	if err := mgr.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	if d := time.Since(start); d < finishMessageTimeout || d > 2*finishMessageTimeout {
		t.Errorf("took %v for four busy subscriptions, want about %v", d, finishMessageTimeout)
	}
	for id, c := range clients {
		if !c.disconnected {
			t.Errorf("%s is still connected", id)
		}
	}
}
