package tiering

import (
	"context"
	"errors"
	"testing"

	"github.com/basekick-labs/arc/internal/storage"
)

// #2079: a cold store that failed the startup write check turns migration to
// cold off. The metadata sync still runs; nothing moves, files stay hot.
func TestRunCycle_ColdWritesBlockedKeepsFilesHot(t *testing.T) {
	m, hot, cold, gate, cleanup := setupGatedTest(t)
	defer cleanup()
	ctx := context.Background()
	mustWrite(t, hot, gateDailyA)
	gate.primary.Store(true)
	m.BlockColdWrites("write failed (permission denied)")

	if err := m.runCycle(ctx); !errors.Is(err, ErrColdWriteBlocked) {
		t.Fatalf("runCycle with cold writes blocked = %v, want ErrColdWriteBlocked", err)
	}
	if ok, _ := cold.Exists(ctx, gateDailyA); ok {
		t.Fatal("a file was migrated to a cold store that failed the write check")
	}
	if ok, _ := hot.Exists(ctx, gateDailyA); !ok {
		t.Fatal("the source left hot")
	}
	if _, err := m.TriggerFilteredMigration(ctx, TierHot, TierCold, "", ""); !errors.Is(err, ErrColdWriteBlocked) {
		t.Fatalf("TriggerFilteredMigration to cold = %v, want ErrColdWriteBlocked", err)
	}
	if got := m.ColdWritesBlocked(); got == "" {
		t.Fatal("ColdWritesBlocked lost the reason")
	}
}

// A blocked node refuses Reconcile too: its sweep confirms a cold copy by
// metadata only, which a store that will not decrypt still answers, and would
// release the hot copy, the only readable one (#2079).
func TestReconcile_ColdWritesBlocked(t *testing.T) {
	m, _, _, gate, cleanup := setupGatedTest(t)
	defer cleanup()
	gate.primary.Store(true)
	m.BlockColdWrites("read failed (permission denied)")
	if _, err := m.Reconcile(context.Background(), 0); !errors.Is(err, ErrColdWriteBlocked) {
		t.Fatalf("Reconcile = %v, want ErrColdWriteBlocked", err)
	}
	if st := (&Scheduler{manager: m}).Status(); st.ColdWritesBlocked == "" {
		t.Fatal("the scheduler status does not report the block")
	}
}

// A cold listing that holds only the startup write check's probe is an empty
// store to the reader-retire guard: with the store identity unknown, a reader
// retires nothing (#2079 review M4).
func TestReaderRetireIgnoresReservedObjects(t *testing.T) {
	m, _, cold := missingRig(t)
	m.clusterGate = &mockGate{role: "reader"}
	probe := storage.WriteCheckRoot + "/0123.probe"
	cold.seedRaw(probe, []byte("x"))
	syncListing(t, m, cold, probe)
	for _, p := range []string{missA, missB} {
		if row := coldRow(t, m, p); row == nil {
			t.Errorf("%s: retired although the listing held only a reserved probe object", p)
		}
	}
}
