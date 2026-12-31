package mqtt

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/Basekick-Labs/msgpack/v6"
	"github.com/basekick-labs/arc/internal/metrics"
)

func msgpackArray(n int, elem []byte) []byte {
	b := binary.BigEndian.AppendUint32([]byte{0xdd}, uint32(n))
	for i := 0; i < n; i++ {
		b = append(b, elem...)
	}
	return b
}

// payloadShapes are payloads of about size bytes that decode in different
// proportions of records, values and strings.
func payloadShapes(size int) map[string][]byte {
	repeat := func(row string) []byte {
		return []byte("[" + strings.Repeat(row+",", size/(len(row)+1)) + row + "]")
	}
	wide := make([]string, 0, size/12)
	for i := 0; i < size/12; i++ {
		wide = append(wide, fmt.Sprintf(`"f%06d":1`, i))
	}
	var sparse []string
	for i := 0; i < min(size/12, 1500); i++ {
		sparse = append(sparse, fmt.Sprintf(`{"f%06d":1}`, i))
	}
	return map[string][]byte{
		"json records of one value":     repeat(`{"m":"cpu","v":1.5}`),
		"json records of ten values":    repeat(`{"m":"cpu","time":1767052800000,"tags":{"host":"a1","dc":"x"},"fields":{"a":1.5,"b":2.5,"c":3.5,"d":4.5,"e":5.5,"f":6.5,"g":7.5,"h":8.5,"i":9.5,"j":10.5}}`),
		"json records of a long string": repeat(`{"m":"cpu","v":"` + strings.Repeat("x", 900) + `"}`),
		"json empty records":            repeat(`{}`),
		"json one wide record":          []byte("{" + strings.Join(wide, ",") + "}"),
		"json records of distinct keys": []byte("[" + strings.Join(sparse, ",") + "]"),
		"msgpack empty records":         msgpackArray(size, []byte{0x80}),
		"msgpack records of one value":  msgpackArray(size/4, []byte{0x81, 0xa1, 'v', 0x01}),
		"msgpack numbers":               msgpackArray(size, []byte{0x01}),
	}
}

// TestDecodeCostCoversAllocations: the estimate a message waits for room under
// is at least what decoding and writing it allocates, for every shape.
func TestDecodeCostCoversAllocations(t *testing.T) {
	for name, payload := range payloadShapes(256 << 10) {
		t.Run(name, func(t *testing.T) {
			s, _ := limitedSubscriber(t, Limits{MaxMessageBytes: 1 << 30, MaxQueuedBytes: 1 << 30, MaxDecodeBytes: 1 << 40})
			records, release, err := s.decodeWithinLimit("t", payload, TopicMappingRule{}, nil)
			if err != nil {
				t.Fatal(err)
			}
			columns := columnsCost(records, TopicMappingRule{}, nil)
			release()
			records = nil

			var before, after runtime.MemStats
			runtime.GC()
			runtime.ReadMemStats(&before)
			if err := s.processMessage(s.ctx, "t", payload, "iot"); err != nil && !strings.Contains(err.Error(), "decode") {
				t.Fatal(err)
			}
			_ = s.arrowBuffer.FlushAll(s.ctx)
			runtime.ReadMemStats(&after)
			allocated := int64(after.TotalAlloc - before.TotalAlloc)
			estimate := decodeCost(payload) + columns
			if columns > costColumnsAhead {
				estimate += decodeCost(payload) // decoded twice, the first released
			}
			t.Logf("payload %d, estimated %d KiB, allocated %d KiB", len(payload), estimate>>10, allocated>>10)
			if estimate < allocated {
				t.Errorf("estimated %d bytes, allocated %d", estimate, allocated)
			}
		})
	}
}

// A message estimated over the decode limit by itself is dropped, counted and
// logged once per topic, and nothing of it is written.
func TestMessageOverDecodeLimitIsDropped(t *testing.T) {
	l := DefaultLimits()
	l.MaxDecodeBytes = 1 << 20
	for name, payload := range map[string][]byte{
		"json":    []byte("[" + strings.Repeat("{},", 4000) + "{}]"),
		"msgpack": msgpackArray(4000, []byte{0x80}),
	} {
		t.Run(name, func(t *testing.T) {
			s, log := limitedSubscriber(t, l)
			for i := 0; i < 3; i++ {
				s.onMessage(nil, fakeMessage{topic: "t", payload: payload})
			}
			if got := s.messagesFailed.Load(); got != 3 {
				t.Errorf("messages failed = %d, want 3", got)
			}
			if n := strings.Count(log.String(), "over mqtt.max_decode_bytes"); n != 1 {
				t.Errorf("logged %d times, want 1:\n%s", n, log)
			}
			if !s.limiter.decode.TryAcquire(l.MaxDecodeBytes) {
				t.Error("room was not given back")
			}
		})
	}
}

// A message whose columns need more room than was taken for it is decoded
// again under the whole amount, or dropped when that is over the limit.
func TestManyColumnsTakeTheirRoom(t *testing.T) {
	var rows []string
	for i := 0; i < 300; i++ {
		rows = append(rows, fmt.Sprintf(`{"f%d":1}`, i))
	}
	payload := []byte("[" + strings.Join(rows, ",") + "]")

	s, _ := limitedSubscriber(t, DefaultLimits())
	records, release, err := s.decodeWithinLimit("t", payload, TopicMappingRule{}, nil)
	if err != nil {
		t.Fatal(err)
	}
	want := decodeCost(payload) + columnsCost(records, TopicMappingRule{}, nil)
	if want <= decodeCost(payload)+costColumnsAhead {
		t.Fatal("the payload does not need more room than is taken ahead")
	}
	if s.limiter.decode.TryAcquire(DefaultMaxDecodeBytes - want + 1) {
		t.Error("less room is held than the message needs")
	}
	release()

	l := DefaultLimits()
	l.MaxDecodeBytes = want - 1
	s, _ = limitedSubscriber(t, l)
	if _, _, err := s.decodeWithinLimit("t", payload, TopicMappingRule{}, nil); !errors.Is(err, errDecodeLimit) {
		t.Errorf("err = %v, want errDecodeLimit", err)
	}
}

// The decode limit is one for all the subscriptions of a manager: a message
// waits while another holds the room, and is still written when its
// subscription is stopped meanwhile.
func TestDecodeLimitIsShared(t *testing.T) {
	a, _ := limitedSubscriber(t, DefaultLimits())
	b, _ := limitedSubscriber(t, DefaultLimits())
	b.limiter = a.limiter
	msg := fakeMessage{topic: "t", payload: []byte(`{"m":"cpu","v":1}`)}

	if !a.limiter.decode.TryAcquire(DefaultMaxDecodeBytes) {
		t.Fatal("the limit is not free")
	}
	done := make(chan struct{})
	go func() { b.onMessage(nil, msg); close(done) }()
	select {
	case <-done:
		t.Fatal("the message did not wait for room")
	case <-time.After(100 * time.Millisecond):
	}
	a.limiter.decode.Release(DefaultMaxDecodeBytes)
	waitFor(t, done)
	if got := b.messagesFailed.Load(); got != 0 {
		t.Errorf("messages failed = %d, want 0", got)
	}

	a.limiter.decode.TryAcquire(DefaultMaxDecodeBytes)
	done = make(chan struct{})
	go func() { b.onMessage(nil, msg); close(done) }()
	b.cancel()
	select {
	case <-done:
		t.Fatal("stopping dropped a message that was waiting")
	case <-time.After(100 * time.Millisecond):
	}
	a.limiter.decode.Release(DefaultMaxDecodeBytes)
	waitFor(t, done)
	if got := b.messagesFailed.Load(); got != 0 {
		t.Errorf("messages failed = %d, want 0", got)
	}
}

func waitFor(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("timed out")
	}
}

// A payload nested past the framing walker's depth is an ordinary decode
// failure.
func TestDeeplyNestedMsgpackIsADecodeError(t *testing.T) {
	s, _ := limitedSubscriber(t, DefaultLimits())
	payload := append(bytes.Repeat([]byte{0x91}, 100), 0x01)
	if _, err := s.decodePayload("t", payload, TopicMappingRule{}, nil); err == nil {
		t.Error("no error")
	}
}

// Payloads with valid framing that hold no records Arc can read are ordinary
// decode failures, and the next message is decoded.
func TestMalformedMsgpackIsADecodeError(t *testing.T) {
	s, _ := limitedSubscriber(t, DefaultLimits())
	for name, payload := range map[string][]byte{
		"scalar":           {0x01},
		"unknown ext type": {0xd4, 0x63, 0x00},
		"nil key":          {0x91, 0x81, 0xc0, 0x30},
	} {
		if _, err := s.decodePayload("t", payload, TopicMappingRule{}, nil); err == nil {
			t.Errorf("%s: no error", name)
		}
		// The message is acknowledged, and counted once.
		before := metrics.Get().Snapshot()["mqtt_decode_errors"].(int64)
		if !s.ingestMessage(fakeMessage{topic: "t", payload: payload}) {
			t.Errorf("%s: not acknowledged", name)
		}
		if n := metrics.Get().Snapshot()["mqtt_decode_errors"].(int64) - before; n != 1 {
			t.Errorf("%s: counted %d times, want once", name, n)
		}
	}
	good, err := msgpack.Marshal(map[string]any{"m": "cpu", "fields": map[string]any{"v": 1.5}})
	if err != nil {
		t.Fatal(err)
	}
	if recs, err := s.decodePayload("t", good, TopicMappingRule{}, nil); err != nil || len(recs) != 1 {
		t.Errorf("a valid payload afterwards: %d records, err %v", len(recs), err)
	}
}

// Tags taken from the topic count for every record.
func TestTopicTagsCountTowardsTheDecodeLimit(t *testing.T) {
	s, _ := limitedSubscriber(t, DefaultLimits())
	payload := []byte("[" + strings.Repeat(`{"v":1},`, 2000) + `{"v":1}]`)
	rule := TopicMappingRule{TagsFromTopic: []TopicTagExtraction{{Position: 1, TagName: "line"}}}
	for _, tc := range []struct {
		segment string
		want    error
	}{{"line7", nil}, {strings.Repeat("x", 10_000), errDecodeLimit}} {
		_, release, err := s.decodeWithinLimit("plant/"+tc.segment, payload, rule, []string{"plant", tc.segment})
		if !errors.Is(err, tc.want) {
			t.Errorf("a segment of %d bytes: err = %v, want %v", len(tc.segment), err, tc.want)
		}
		if err == nil {
			release()
		}
	}
}
