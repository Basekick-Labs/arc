package tiering

import (
	"context"
	"errors"
	"testing"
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
