package api

// #2032: the two callers of database.OpenRewriteDB close it with
// database.CloseRewriteDB, which turns DuckDB's allocator background thread
// back on for the process; a plain Close would leave it off until the
// watchdog's next check, a minute later.

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/database"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// wideRigAllocatorPurge opens newWideRigWith's main instance with
// database.allocator_background_threads on.
var wideRigAllocatorPurge bool

func purgeOn(t *testing.T) (on func() bool, ok bool) {
	t.Helper()
	if _, _, ok := database.JemallocInfo(); !ok {
		if runtime.GOOS == "linux" {
			t.Fatal("DuckDB's jemalloc cannot be asked on Linux")
		}
		return nil, false
	}
	return func() bool { bg, _, _ := database.JemallocInfo(); return bg }, true
}

func TestWideDeleteRewriteKeepsAllocatorPurge2032(t *testing.T) {
	on, ok := purgeOn(t)
	if !ok {
		t.Skip("DuckDB does not use jemalloc on this platform")
	}
	wideRigAllocatorPurge = true
	t.Cleanup(func() { wideRigAllocatorPurge = false })
	single := true
	r := newWideRig(t, &single)
	const rows = 2000
	out, err := r.rewrite(r.file(rows, 40), rows)
	require.NoError(t, err)
	require.Equal(t, 1, r.opened)
	assertRewritten(t, r, out, rows)
	require.Eventually(t, on, 5*time.Second, 10*time.Millisecond, "the wide-file DELETE's private instance left the allocator purge off")
}

func TestRehomeCloseKeepsAllocatorPurge2032(t *testing.T) {
	on, ok := purgeOn(t)
	if !ok {
		t.Skip("DuckDB does not use jemalloc on this platform")
	}
	d, err := database.New(&database.Config{MemoryLimit: "256MB", ThreadCount: 1, MaxConnections: 2, LocalStorageRoot: t.TempDir(), AllocatorBackgroundThreads: true}, zerolog.Nop())
	require.NoError(t, err)
	t.Cleanup(func() { d.Close() })
	spill := t.TempDir()
	rdb, err := database.OpenRewriteDB(context.Background(), database.RewriteDBOptions{MemoryLimitBytes: 64 << 20, SpillDir: spill, AllowedDirs: []string{spill}}, zerolog.Nop())
	require.NoError(t, err)
	p := &rehomePrep{db: rdb}
	p.close()
	require.Eventually(t, on, 5*time.Second, 10*time.Millisecond, "a re-home job's private instance left the allocator purge off")
}
