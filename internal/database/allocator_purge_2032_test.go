package database

// #2032: database.allocator_background_threads opens every in-process DuckDB
// instance with jemalloc's background purge thread on, and re-asserts it when
// a private instance closes.

import (
	"context"
	"runtime"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// requireJemalloc reports whether this platform has DuckDB's jemalloc to ask,
// failing on Linux amd64/arm64, where DuckDB ships it: a DuckDB upgrade that
// renamed the duckdb_je_ prefix would otherwise pass every test here while
// the watchdog and the memstats section went quiet.
func requireJemalloc(t *testing.T) bool {
	t.Helper()
	_, ok := jemallocBackgroundThread()
	if !ok && runtime.GOOS == "linux" && (runtime.GOARCH == "amd64" || runtime.GOARCH == "arm64") {
		t.Fatal("duckdb_je_mallctl did not resolve on Linux: DuckDB's jemalloc cannot be asked")
	}
	return ok
}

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

	hasJE := requireJemalloc(t)
	if hasJE {
		on, _ := jemallocBackgroundThread()
		require.True(t, on, "the main instance did not start the background thread")
	}
	spill := t.TempDir()
	rdb, err := OpenRewriteDB(context.Background(), RewriteDBOptions{MemoryLimitBytes: 64 << 20, SpillDir: spill, AllowedDirs: []string{spill}}, zerolog.Nop())
	require.NoError(t, err)
	var v bool
	require.NoError(t, rdb.QueryRow("SELECT current_setting('allocator_background_threads')").Scan(&v))
	require.True(t, v, "the rewrite instance opened with DuckDB's default")
	if hasJE {
		on, _ := jemallocBackgroundThread()
		require.True(t, on, "opening the rewrite instance turned the background thread off")
	}
	require.NoError(t, CloseRewriteDB(rdb))
	if hasJE {
		// The re-assert runs on its own goroutine; the watchdog (60 s) is far
		// outside this wait.
		require.Eventually(t, func() bool { on, _ := jemallocBackgroundThread(); return on }, 5*time.Second, 10*time.Millisecond,
			"closing the rewrite instance left the background thread off")
	}
}

// The watchdog turns the thread back on when something else turned it off
// (Linux only: elsewhere there is nothing to watch).
func TestAllocatorPurgeWatchdog2032(t *testing.T) {
	if !requireJemalloc(t) {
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

func TestJemallocInfo2032(t *testing.T) {
	if !requireJemalloc(t) {
		t.Skip("DuckDB does not use jemalloc on this platform")
	}
	_, stats, ok := JemallocInfo()
	require.True(t, ok)
	require.NotZero(t, stats.MappedBytes)
}
