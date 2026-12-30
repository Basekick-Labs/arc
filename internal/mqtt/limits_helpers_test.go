package mqtt

import (
	"bytes"
	"context"
	"testing"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// limitedSubscriber is a subscriber with limits l, a real ingest buffer and
// its log.
func limitedSubscriber(t *testing.T, l Limits) (*Subscriber, *bytes.Buffer) {
	t.Helper()
	store, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { store.Close() })
	buf := ingest.NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 10_000_000, MaxBufferAgeMS: 600000, Compression: "snappy",
		ShardCount: 2, FlushWorkers: 1, FlushQueueSize: 4,
	}, store, zerolog.Nop())
	t.Cleanup(func() { buf.Close() })
	var log bytes.Buffer
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	return &Subscriber{id: "s", config: &Subscription{ID: "s", Name: "s", Database: "iot", ConnectTimeoutSeconds: 5, Topics: []string{"#"}, QoS: 1},
		arrowBuffer: buf, limiter: newLimiter(l), ctx: ctx, cancel: cancel, logger: zerolog.New(zerolog.SyncWriter(&log))}, &log
}
