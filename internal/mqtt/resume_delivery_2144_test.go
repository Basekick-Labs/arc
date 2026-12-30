package mqtt

import (
	"net"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/eclipse/paho.mqtt.golang/packets"
	"github.com/rs/zerolog"
)

// TestQueuedMessagesAreIngestedBeforeResubscribe (#2144): messages a broker
// sends right after CONNACK, before their topic is subscribed, are ingested and
// acknowledged once each, for plain and shared subscriptions.
func TestQueuedMessagesAreIngestedBeforeResubscribe(t *testing.T) {
	for _, topic := range []string{"plant/#", "$share/group/plant/#", "$queue/plant/#"} {
		t.Run(topic, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			acked := make(chan uint16, 8)
			go func() {
				conn, err := ln.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				send := func(id uint16) {
					p := packets.NewControlPacket(packets.Publish).(*packets.PublishPacket)
					p.TopicName, p.Qos, p.MessageID = "plant/x", 1, id
					p.Payload = []byte(`{"m":"cpu","v":1}`)
					_ = p.Write(conn)
				}
				// The first topic's SUBACK waits for the queued message to be
				// acknowledged, so the message's own topic is not subscribed yet.
				var waiting *packets.SubackPacket
				subscribes := 0
				for {
					cp, err := packets.ReadPacket(conn)
					if err != nil {
						return
					}
					switch p := cp.(type) {
					case *packets.ConnectPacket:
						ack := packets.NewControlPacket(packets.Connack).(*packets.ConnackPacket)
						ack.SessionPresent = true
						_ = ack.Write(conn)
						send(1)
					case *packets.SubscribePacket:
						suback := packets.NewControlPacket(packets.Suback).(*packets.SubackPacket)
						suback.MessageID, suback.ReturnCodes = p.MessageID, []byte{1}
						if subscribes++; subscribes == 1 && len(acked) == 0 {
							waiting = suback
							continue
						}
						_ = suback.Write(conn)
						if subscribes == 2 {
							send(2)
						}
					case *packets.PubackPacket:
						acked <- p.MessageID
						if waiting != nil {
							_ = waiting.Write(conn)
							waiting = nil
						}
					case *packets.UnsubscribePacket:
						ack := packets.NewControlPacket(packets.Unsuback).(*packets.UnsubackPacket)
						ack.MessageID = p.MessageID
						_ = ack.Write(conn)
					}
				}
			}()

			store, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
			if err != nil {
				t.Fatal(err)
			}
			defer store.Close()
			buf := ingest.NewArrowBuffer(&config.IngestConfig{
				MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
				ShardCount: 2, FlushWorkers: 1, FlushQueueSize: 4,
			}, store, zerolog.Nop())
			defer buf.Close()
			s := NewSubscriber(&Subscription{
				ID: "s", Name: "s", Broker: "tcp://" + ln.Addr().String(), ClientID: "c", Database: "iot",
				Topics: []string{"other/#", topic, "plant/#/refused"}, QoS: 1, KeepAliveSeconds: 60, ConnectTimeoutSeconds: 5,
			}, buf, nil, nil, zerolog.Nop())
			if err := s.Start(); err != nil {
				t.Fatal(err)
			}
			for _, want := range []uint16{1, 2} {
				deadline := time.Now().Add(5 * time.Second)
				for len(acked) < int(want) && time.Now().Before(deadline) {
					time.Sleep(5 * time.Millisecond)
				}
				if len(acked) < int(want) {
					t.Fatalf("message %d was not acknowledged", want)
				}
			}
			if err := s.Stop(); err != nil {
				t.Error(err)
			}
			if got := s.messagesReceived.Load(); got != 2 {
				t.Errorf("handled %d messages, want 2: once each", got)
			}
		})
	}
}
