package mqtt

import (
	"context"
	"errors"
	"fmt"
	"strings"

	pahomqtt "github.com/eclipse/paho.mqtt.golang"
	"github.com/eclipse/paho.mqtt.golang/packets"
	"golang.org/x/sync/semaphore"

	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/pkg/models"
)

// Limits bound the memory MQTT messages take, whatever the brokers send.
// MaxQueuedBytes and MaxDecodeBytes are shared by every subscription.
type Limits struct {
	// MaxMessageBytes is the largest payload accepted. A larger message is
	// acknowledged, dropped without being held in memory, counted as failed
	// and logged.
	MaxMessageBytes int64
	// MaxQueuedBytes bounds the payloads read from brokers and not yet
	// handled. A connection waits for room before it reads the next one, so
	// the rest wait at the broker.
	MaxQueuedBytes int64
	// MaxDecodeBytes bounds the estimated memory of the messages being decoded
	// and written at once. A message waits for room; one that alone is
	// estimated over it is dropped, counted as failed and logged.
	MaxDecodeBytes int64
}

// The defaults keep a node with 1 GiB of memory running.
const (
	DefaultMaxMessageBytes int64 = 1 << 20
	DefaultMaxQueuedBytes  int64 = 16 << 20
	DefaultMaxDecodeBytes  int64 = 128 << 20
)

// DefaultLimits are the limits when none are configured.
func DefaultLimits() Limits {
	return Limits{
		MaxMessageBytes: DefaultMaxMessageBytes,
		MaxQueuedBytes:  DefaultMaxQueuedBytes,
		MaxDecodeBytes:  DefaultMaxDecodeBytes,
	}
}

// limiter holds the room left under Limits. The two are apart so that nothing
// waits for one while holding it: a connection waits for queued room, which
// handlers give back, and a handler waits for decode room, which is held only
// by handlers that no longer wait.
type limiter struct {
	Limits
	queued *semaphore.Weighted
	decode *semaphore.Weighted
}

func newLimiter(l Limits) *limiter {
	// One message of the largest size always fits.
	l.MaxQueuedBytes = max(l.MaxQueuedBytes, l.MaxMessageBytes)
	return &limiter{Limits: l, queued: semaphore.NewWeighted(l.MaxQueuedBytes), decode: semaphore.NewWeighted(l.MaxDecodeBytes)}
}

// errDecodeLimit is a message estimated to take more memory, decoded, than
// mqtt.max_decode_bytes.
var errDecodeLimit = errors.New("the message would take too much memory to decode")

// errMsgpackFraming is a payload that is not one well-formed MessagePack value.
var errMsgpackFraming = errors.New("not a complete MessagePack value, or nested too deeply")

// What decoding and writing a message allocates, per part of its payload.
// Rounded up from measurements (TestDecodeCostCoversAllocations).
const (
	costPerContainer = 900 // a map or array, and the record made from it
	costPerValue     = 240 // a key, a value or an element
	costPerByte      = 14  // strings, copied into the record and its columns
	costPerColumn    = 900 // a column of the batch
	// costPerFileColumn is a column of the Parquet file the batch goes to,
	// however few rows it has. Measurements are written one after another, so
	// only the widest counts.
	costPerFileColumn = 24 << 10
	costPerCell       = 56 // a cell of a column no value was sent for

	// costColumnsAhead is taken for the columns before they are known, so that
	// only a message with many of them, or many empty cells, is decoded twice.
	costColumnsAhead = 64 * (costPerColumn + costPerFileColumn)
)

func shapeCost(shape ingest.PayloadShape, size int) int64 {
	return shape.Containers*costPerContainer + shape.Values*costPerValue + int64(size)*costPerByte
}

// decodeCost estimates the memory decoding and writing payload takes, before
// any of it is decoded.
func decodeCost(payload []byte) int64 {
	cost := shapeCost(jsonShape(payload), len(payload))
	if shape, ok := ingest.MsgpackShape(payload); ok {
		cost = max(cost, shapeCost(shape, len(payload)))
	}
	return cost
}

// jsonShape counts the containers and values of a JSON payload without
// decoding it. On bytes that are not JSON it is a count of the same
// characters, which only makes the estimate larger.
func jsonShape(payload []byte) ingest.PayloadShape {
	var shape ingest.PayloadShape
	inString := false
	for i := 0; i < len(payload); i++ {
		c := payload[i]
		if inString {
			switch c {
			case '\\':
				i++
			case '"':
				inString = false
			}
			continue
		}
		switch c {
		case '"':
			inString = true
		case '{', '[':
			shape.Containers++
			shape.Values++
		case ',', ':':
			shape.Values++
		}
	}
	return shape
}

// columnsCost is the memory of the columns records make, and of the cells they
// leave empty: a batch holds every column for every row. It is known only once
// the records are decoded.
//
// Tags taken from the topic are in every record and in none of the payload, so
// they are added here too.
func columnsCost(records []interface{}, rule TopicMappingRule, topicLevels []string) int64 {
	rows := make([]*models.Record, 0, len(records))
	for _, r := range records {
		if row, ok := r.(*models.Record); ok {
			rows = append(rows, row)
		}
	}
	d := ingest.CountDense(rows)
	cost := d.Columns*costPerColumn + d.Widest*costPerFileColumn + max(0, d.Cells-d.Filled)*costPerCell
	for _, tag := range rule.TagsFromTopic {
		if tag.Position >= 0 && tag.Position < len(topicLevels) {
			cost += int64(len(rows)) * (costPerValue + int64(len(topicLevels[tag.Position]))*costPerByte)
		}
	}
	return cost
}

// decodeWithinLimit decodes payload once there is room for it under
// MaxDecodeBytes, and returns the release of that room, to call when the
// records are no longer used. Stopping the subscription does not end the wait:
// room always comes, as handlers holding it do not wait for more.
func (s *Subscriber) decodeWithinLimit(topic string, payload []byte, rule TopicMappingRule, topicLevels []string) ([]interface{}, func(), error) {
	l := s.limiter
	if l == nil { // a subscriber built without NewSubscriber
		records, err := s.decodePayload(topic, payload, rule, topicLevels)
		return records, func() {}, err
	}
	base := decodeCost(payload)
	for need := min(base+costColumnsAhead, max(base, l.MaxDecodeBytes)); ; {
		if need > l.MaxDecodeBytes {
			return nil, nil, fmt.Errorf("%w: an estimated %d bytes, mqtt.max_decode_bytes is %d", errDecodeLimit, need, l.MaxDecodeBytes)
		}
		if err := l.decode.Acquire(context.Background(), need); err != nil {
			return nil, nil, err
		}
		held := need
		records, err := s.decodePayload(topic, payload, rule, topicLevels)
		if err != nil {
			l.decode.Release(held)
			return nil, nil, err
		}
		// Room for the columns is taken by starting over with the whole
		// amount: waiting for more while holding some could leave two messages
		// waiting for each other.
		if need = base + columnsCost(records, rule, topicLevels); need > held {
			l.decode.Release(held)
			continue
		}
		return records, func() { l.decode.Release(held) }, nil
	}
}

// messageHandled gives back the queued bytes of msg.
func (s *Subscriber) messageHandled(msg pahomqtt.Message) {
	if c := s.conn.Load(); c != nil {
		c.handled(msg.Payload())
	}
}

// inboundlessStore is paho's in-memory store without the messages received.
// paho keeps each QoS 2 message there until the broker completes it, and only
// ever discards them: they are not read back.
type inboundlessStore struct{ pahomqtt.Store }

func newInboundlessStore() inboundlessStore { return inboundlessStore{pahomqtt.NewMemoryStore()} }

func (s inboundlessStore) Put(key string, packet packets.ControlPacket) {
	if _, ok := packet.(*packets.PublishPacket); ok && strings.HasPrefix(key, "i.") {
		return
	}
	s.Store.Put(key, packet)
}

// shortTopic is topic cut for a log line: a topic can be 64 KiB long.
func shortTopic(topic string) string {
	if len(topic) > maxWarnKeyBytes {
		return topic[:maxWarnKeyBytes] + "..."
	}
	return topic
}
