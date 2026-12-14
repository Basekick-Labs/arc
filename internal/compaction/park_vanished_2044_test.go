package compaction

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// vanishOnSecondRead lets recovery's first read of a manifest through, then
// removes the manifest before the park's own read, as another node's recovery
// or job (or an operator) would between the two (#2044). With failWith set,
// the second read fails with that error instead and the manifest stays.
type vanishOnSecondRead struct {
	storage.Backend
	mu       sync.Mutex
	reads    map[string]int
	failWith error
}

func (b *vanishOnSecondRead) Read(ctx context.Context, path string) ([]byte, error) {
	if !strings.HasPrefix(path, ManifestBasePath+"/") {
		return b.Backend.Read(ctx, path)
	}
	b.mu.Lock()
	b.reads[path]++
	n := b.reads[path]
	b.mu.Unlock()
	if n == 2 {
		if b.failWith != nil {
			return nil, b.failWith
		}
		_ = b.Backend.Delete(ctx, path)
	}
	return b.Backend.Read(ctx, path)
}

func newVanishFixture(t *testing.T, failWith error) (*ManifestManager, *vanishOnSecondRead, context.Context) {
	t.Helper()
	local, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	b := &vanishOnSecondRead{Backend: local, reads: map[string]int{}, failWith: failWith}
	return NewManifestManager(b, zerolog.Nop()), b, context.Background()
}

func parkedFiles(t *testing.T, b storage.Backend, ctx context.Context) []string {
	t.Helper()
	all, err := b.List(ctx, ManifestBasePath+"/")
	if err != nil {
		t.Fatal(err)
	}
	var parked []string
	for _, p := range all {
		if !strings.HasSuffix(p, ".json") {
			parked = append(parked, p)
		}
	}
	return parked
}

// An unparseable manifest that vanishes before its park: no error (the cycle
// is not reported failed), no park counted, nothing parked.
func TestRecoveryUnparseableManifestVanishedBeforeParkIsNotAFailure(t *testing.T) {
	mm, b, ctx := newVanishFixture(t, nil)
	path := ManifestBasePath + "/hourly/testdb/torn.json"
	if err := b.Backend.Write(ctx, path, []byte("{not json")); err != nil {
		t.Fatal(err)
	}
	before := parkedCount()
	recovered, err := mm.RecoverOrphanedManifests(ctx, nil, nil)
	if err != nil {
		t.Fatalf("RecoverOrphanedManifests: %v; a manifest someone else removed is not a failure", err)
	}
	if recovered != 0 {
		t.Errorf("recovered = %d, want 0", recovered)
	}
	if got := parkedCount() - before; got != 0 {
		t.Errorf("park counter moved by %d for a manifest that was never parked", got)
	}
	if p := parkedFiles(t, b.Backend, ctx); len(p) != 0 {
		t.Errorf("parked files %v, want none", p)
	}
}

// A manifest with an unusable output key that vanishes before its park: no
// error, no quarantine counted, not counted as recovered.
func TestRecoveryUnusableOutputManifestVanishedBeforeParkIsNotAFailure(t *testing.T) {
	mm, b, ctx := newVanishFixture(t, nil)
	const input = "testdb/cpu/2026/04/11/14/in.parquet"
	seedInput(t, b.Backend, ctx, input)
	if _, err := mm.WriteManifest(ctx, &Manifest{
		OutputPath: invalidOutputKey, OutputSize: 7, InputFiles: []string{input},
		Database: "testdb", Measurement: "cpu", PartitionPath: "testdb/cpu/2026/04/11/14",
		Tier: "hourly", Status: ManifestStatusPending, CreatedAt: time.Now().UTC(), JobID: "job_vanish",
	}); err != nil {
		t.Fatalf("WriteManifest: %v", err)
	}
	before := quarantineCount()
	recovered, err := mm.RecoverOrphanedManifests(ctx, nil, nil)
	if err != nil {
		t.Fatalf("RecoverOrphanedManifests: %v; a manifest someone else removed is not a failure", err)
	}
	if recovered != 0 {
		t.Errorf("recovered = %d, want 0: nothing was recovered", recovered)
	}
	if got := quarantineCount() - before; got != 0 {
		t.Errorf("quarantine counter moved by %d for a manifest that was never parked", got)
	}
	if p := parkedFiles(t, b.Backend, ctx); len(p) != 0 {
		t.Errorf("parked files %v, want none", p)
	}
	if ok, _ := b.Backend.Exists(ctx, input); !ok {
		t.Error("the manifest's input was removed")
	}
}

// Any other failure of the park's read still fails, and keeps the manifest
// for the next cycle, as before.
func TestRecoveryParkReadFailureOtherThanNotFoundStillFails(t *testing.T) {
	mm, b, ctx := newVanishFixture(t, errors.New("connection reset by peer"))
	path := ManifestBasePath + "/hourly/testdb/torn.json"
	if err := b.Backend.Write(ctx, path, []byte("{not json")); err != nil {
		t.Fatal(err)
	}
	if _, err := mm.RecoverOrphanedManifests(ctx, nil, nil); err == nil {
		t.Fatal("a transient failure of the park's read was swallowed")
	}
	if ok, _ := b.Backend.Exists(ctx, path); !ok {
		t.Fatal("the manifest was removed although its park failed")
	}
}
