package edgesync

import (
	"context"
	"strings"
	"sync"
	"testing"

	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// listRecorder is a local backend that records every listed prefix.
type listRecorder struct {
	*storage.LocalBackend
	mu       sync.Mutex
	prefixes []string
}

func (r *listRecorder) record(p string) {
	r.mu.Lock()
	r.prefixes = append(r.prefixes, p)
	r.mu.Unlock()
}

func (r *listRecorder) List(ctx context.Context, p string) ([]string, error) {
	r.record(p)
	return r.LocalBackend.List(ctx, p)
}

func (r *listRecorder) ListDirectories(ctx context.Context, p string) ([]string, error) {
	r.record(p)
	return r.LocalBackend.ListDirectories(ctx, p)
}

// The hub's own write check probe directory at the relay bucket root is not
// a spoke: a poll never lists under it (#2080).
func TestRelayPollSkipsWriteCheckRoot(t *testing.T) {
	hub := newImportRig(t, false)
	local, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := local.Write(ctx, storage.WriteCheckRoot+"/0123.probe", []byte("x")); err != nil {
		t.Fatal(err)
	}
	relay := &listRecorder{LocalBackend: local}
	poller, err := NewRelayPoller(RelayPollerConfig{
		Relay: relay, Importer: hub.importer, StagingDir: t.TempDir(), HubID: testHubID, Logger: zerolog.Nop(),
	})
	if err != nil {
		t.Fatal(err)
	}
	res, err := poller.Run(ctx)
	if err != nil || res.Failed != 0 {
		t.Fatalf("poll: %+v, %v", res, err)
	}
	for _, p := range relay.prefixes {
		if strings.HasPrefix(p, storage.WriteCheckRoot) {
			t.Fatalf("the poll listed %q, under the write check probe directory", p)
		}
	}
}
