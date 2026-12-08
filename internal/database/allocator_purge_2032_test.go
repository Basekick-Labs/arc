package database

// #2032: database.allocator_background_threads opens every in-process DuckDB
// instance with jemalloc's background purge thread on, and re-asserts it when
// a private instance closes.

import (
	"context"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

func TestAllocatorPurgeMainInstance2032(t *testing.T) {
	for _, on := range []bool{true, false} {
		d, err := New(&Config{MaxConnections: 2, MemoryLimit: "256MB", ThreadCount: 1, LocalStorageRoot: t.TempDir(), AllocatorBackgroundThreads: on}, zerolog.Nop())
		require.NoError(t, err)
		var v bool
		require.NoError(t, d.db.QueryRow("SELECT current_setting('allocator_background_threads')").Scan(&v))
		require.Equal(t, on, v)
		require.Equal(t, on, AllocatorPurgeOn())
		require.NoError(t, d.Close())
		require.False(t, AllocatorPurgeOn(), "closing the main instance unregisters it")
	}
}

// A private rewrite instance is opened with the thread on while the main one
// runs it, and closing it re-asserts it on the main one. On Linux the
// process-wide jemalloc state itself is checked: current_setting only shows
// an instance's config, which the traps do not change.
func TestAllocatorPurgeRewriteInstance2032(t *testing.T) {
	d, err := New(&Config{MaxConnections: 2, MemoryLimit: "256MB", ThreadCount: 1, LocalStorageRoot: t.TempDir(), AllocatorBackgroundThreads: true}, zerolog.Nop())
	require.NoError(t, err)
	t.Cleanup(func() { d.Close() })

	if on, ok := jemallocBackgroundThread(); ok {
		require.True(t, on, "the main instance did not start the background thread")
	}
	spill := t.TempDir()
	rdb, err := OpenRewriteDB(context.Background(), RewriteDBOptions{MemoryLimitBytes: 64 << 20, SpillDir: spill, AllowedDirs: []string{spill}}, zerolog.Nop())
	require.NoError(t, err)
	var v bool
	require.NoError(t, rdb.QueryRow("SELECT current_setting('allocator_background_threads')").Scan(&v))
	require.True(t, v, "the rewrite instance opened with DuckDB's default")
	if on, ok := jemallocBackgroundThread(); ok {
		require.True(t, on, "opening the rewrite instance turned the background thread off")
	}
	require.NoError(t, CloseRewriteDB(rdb))
	if on, ok := jemallocBackgroundThread(); ok {
		require.True(t, on, "closing the rewrite instance left the background thread off")
	}
}

// The watchdog turns the thread back on when something else turned it off
// (Linux only: elsewhere there is nothing to watch).
func TestAllocatorPurgeWatchdog2032(t *testing.T) {
	if _, ok := jemallocBackgroundThread(); !ok {
		t.Skip("DuckDB does not use jemalloc on this platform")
	}
	prev := allocatorWatchdogEvery
	allocatorWatchdogEvery = 50 * time.Millisecond
	t.Cleanup(func() { allocatorWatchdogEvery = prev })
	d, err := New(&Config{MaxConnections: 2, MemoryLimit: "256MB", ThreadCount: 1, LocalStorageRoot: t.TempDir(), AllocatorBackgroundThreads: true}, zerolog.Nop())
	require.NoError(t, err)
	t.Cleanup(func() { d.Close() })
	// A plain close of another instance, as a caller that forgot
	// CloseRewriteDB would do.
	spill := t.TempDir()
	rdb, err := OpenRewriteDB(context.Background(), RewriteDBOptions{MemoryLimitBytes: 64 << 20, SpillDir: spill, AllowedDirs: []string{spill}}, zerolog.Nop())
	require.NoError(t, err)
	require.NoError(t, rdb.Close())
	require.Eventually(t, func() bool { on, _ := jemallocBackgroundThread(); return on }, 5*time.Second, 20*time.Millisecond)
}

func TestJemallocInfoOffLinux2032(t *testing.T) {
	_, _, ok := JemallocInfo()
	if !ok {
		return // not Linux: nothing to report, nothing to fail
	}
	_, stats, _ := JemallocInfo()
	require.NotZero(t, stats.MappedBytes)
}
