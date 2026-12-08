package database

import (
	"context"
	"database/sql"
	"sync"
	"sync/atomic"
	"time"

	"github.com/rs/zerolog"
)

// Allocator purge (#2032). On Linux DuckDB allocates query-execution memory
// (its buffer manager and operators) from a bundled jemalloc, not glibc. With
// its background thread off, DuckDB's default, jemalloc keeps the pages a
// query freed as dirty pages and returns them to the OS only on later
// allocator activity. Arc on Linux in a 1 GiB container, memory_limit 204 MB,
// six rounds of a spilling aggregate: 240 MiB then 407 MiB resident after the
// queries ended (jemalloc holding up to 169 MB of it, duckdb_memory() at 0);
// with allocator_background_threads on, 107 to 127 MiB (jemalloc 5-11 MB),
// purged within seconds of each query. glibc's settings (MALLOC_ARENA_MAX,
// malloc_trim, see internal/memtrim) do not reach this memory; they still
// cover what DuckDB allocates outside its Allocator (extensions, C++
// containers).
//
// The setting is process-wide in jemalloc, but DuckDB applies it per
// instance: opening another instance with the default turns the thread off
// for the whole process, and so does closing any instance. Every in-process
// instance is therefore opened with it on (allocatorDSN), a closed private
// instance re-asserts it on the main one (CloseRewriteDB), and a watchdog
// re-asserts it if anything else turns it off.

// allocatorPurgeOption is the DSN option that opens an instance with the
// background thread on.
const allocatorPurgeOption = "allocator_background_threads=true"

// allocatorWatchdogEvery is how often the watchdog checks the thread. A var
// for tests.
var allocatorWatchdogEvery = 60 * time.Second

// allocatorPurgeMain is the main instance while database.allocator_background_threads
// is on, nil otherwise: the instance the setting is re-asserted on.
var allocatorPurgeMain atomic.Pointer[allocatorPurge]

type allocatorPurge struct {
	db     *sql.DB
	logger zerolog.Logger
	stop   chan struct{}
	once   sync.Once
	// wg counts the watchdog and in-flight re-asserts: close waits for them,
	// so none runs on the pool the main instance's Close then closes.
	wg sync.WaitGroup
	mu sync.Mutex // guards stopped against wg.Add racing close's Wait
	// stopped is set by close; no re-assert starts after it.
	stopped bool
}

// JemallocStats are DuckDB's jemalloc totals (Linux only).
type JemallocStats struct {
	ResidentBytes uint64 `json:"resident_bytes"`
	ActiveBytes   uint64 `json:"active_bytes"`
	MappedBytes   uint64 `json:"mapped_bytes"`
}

// JemallocInfo reports DuckDB's jemalloc state for diagnostics: whether its
// background purge thread runs, and its totals. ok is false where DuckDB does
// not use jemalloc (not Linux) or it cannot be asked.
func JemallocInfo() (backgroundThread bool, stats JemallocStats, ok bool) {
	on, ok := jemallocBackgroundThread()
	if !ok {
		return false, stats, false
	}
	stats, _ = jemallocStats()
	return on, stats, true
}

// AllocatorPurgeOn reports whether database.allocator_background_threads is on
// for this process's main instance.
func AllocatorPurgeOn() bool { return allocatorPurgeMain.Load() != nil }

// allocatorDSN is the DSN for another in-process instance: the purge option
// while it is on, nothing otherwise.
func allocatorDSN() string {
	if AllocatorPurgeOn() {
		return "?" + allocatorPurgeOption
	}
	return ""
}

// startAllocatorPurge registers db as the main instance and starts the
// watchdog. Called by New when the setting is on.
func startAllocatorPurge(db *sql.DB, logger zerolog.Logger) *allocatorPurge {
	p := &allocatorPurge{db: db, logger: logger, stop: make(chan struct{})}
	allocatorPurgeMain.Store(p)
	if _, ok := jemallocBackgroundThread(); ok {
		p.wg.Add(1)
		go p.watch(allocatorWatchdogEvery)
	}
	return p
}

// close stops the watchdog and unregisters p. The main instance's own close
// then turns the thread off, as it does at shutdown.
func (p *allocatorPurge) close() {
	if p == nil {
		return
	}
	allocatorPurgeMain.CompareAndSwap(p, nil)
	p.mu.Lock()
	p.stopped = true
	p.mu.Unlock()
	p.once.Do(func() { close(p.stop) })
	p.wg.Wait()
}

func (p *allocatorPurge) watch(every time.Duration) {
	defer p.wg.Done()
	t := time.NewTicker(every)
	defer t.Stop()
	for {
		select {
		case <-p.stop:
			return
		case <-t.C:
			if on, ok := jemallocBackgroundThread(); ok && !on {
				p.logger.Warn().Msg("DuckDB's allocator background thread was off (another DuckDB instance opened or closed in this process); turning it back on (database.allocator_background_threads)")
				p.reassertNow("watchdog")
			}
		}
	}
}

// reassert turns the thread back on through the main instance, on its own
// goroutine: under query load the main pool can be busy for seconds, and the
// DELETE or re-home that closed a private instance must not wait for it. A
// failure is logged, never returned: it is maintenance, and the operation that
// called it has already succeeded.
func (p *allocatorPurge) reassert(reason string) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopped {
		return
	}
	p.wg.Add(1)
	go func() {
		defer p.wg.Done()
		p.reassertNow(reason)
	}()
}

func (p *allocatorPurge) reassertNow(reason string) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := p.db.ExecContext(ctx, "SET GLOBAL "+allocatorPurgeOption); err != nil {
		p.logger.Warn().Err(err).Str("reason", reason).Msg("Could not turn DuckDB's allocator background thread back on; freed query memory stays resident until it is (database.allocator_background_threads)")
	}
}

// reassertAllocatorPurge re-asserts the setting on the main instance, if it
// is on.
func reassertAllocatorPurge(reason string) {
	if p := allocatorPurgeMain.Load(); p != nil {
		p.reassert(reason)
	}
}

// CloseRewriteDB closes a private instance from OpenRewriteDB and turns the
// allocator background thread back on, which closing it turned off for the
// whole process (#2032). Use it instead of db.Close. The instance is torn
// down when its last connection is released: one still held (rows left
// open) tears it down after the re-assert, and the thread then stays off
// until the watchdog's next check, at most a minute later.
func CloseRewriteDB(db *sql.DB) error {
	if db == nil {
		return nil
	}
	err := db.Close()
	reassertAllocatorPurge("rewrite database closed")
	return err
}
