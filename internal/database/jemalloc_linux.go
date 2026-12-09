//go:build linux && cgo

package database

/*
#include <stddef.h>
#include <stdbool.h>
#include <stdint.h>

// DuckDB's bundled jemalloc, linked statically into the Linux builds under a
// duckdb_je_ prefix. Weak: a build without it (a dynamic libduckdb, a future
// DuckDB without jemalloc) links with this NULL instead of failing, and the
// reads below report it unavailable. DuckDB itself calls it, so in the static
// builds the archive member that defines it is always linked.
extern int duckdb_je_mallctl(const char *name, void *oldp, size_t *oldlenp, void *newp, size_t newlen) __attribute__((weak));

static int arc_je_available(void) { return duckdb_je_mallctl != NULL; }

static int arc_je_background_thread(int *out) {
	if (duckdb_je_mallctl == NULL) return -1;
	bool v = false;
	size_t sz = sizeof(v);
	int rc = duckdb_je_mallctl("background_thread", &v, &sz, NULL, 0);
	if (rc == 0) *out = v ? 1 : 0;
	return rc;
}

static int arc_je_stats(size_t *resident, size_t *active, size_t *mapped) {
	if (duckdb_je_mallctl == NULL) return -1;
	uint64_t epoch = 1;
	size_t esz = sizeof(epoch);
	if (duckdb_je_mallctl("epoch", &epoch, &esz, &epoch, esz)) return -2;
	size_t sz = sizeof(size_t);
	if (duckdb_je_mallctl("stats.resident", resident, &sz, NULL, 0)) return -3;
	sz = sizeof(size_t);
	if (duckdb_je_mallctl("stats.active", active, &sz, NULL, 0)) return -4;
	sz = sizeof(size_t);
	if (duckdb_je_mallctl("stats.mapped", mapped, &sz, NULL, 0)) return -5;
	return 0;
}
*/
import "C"

// jemallocBackgroundThread reports whether DuckDB's jemalloc runs its
// background purge thread (#2032); ok is false when the allocator is not
// there to ask.
func jemallocBackgroundThread() (on, ok bool) {
	var v C.int
	if C.arc_je_background_thread(&v) != 0 {
		return false, false
	}
	return v == 1, true
}

// jemallocStats reads DuckDB's jemalloc totals: resident (physical pages it
// holds, dirty ones included), active (in use by DuckDB) and mapped. ok is
// false when the allocator is not there to ask.
func jemallocStats() (s JemallocStats, ok bool) {
	var resident, active, mapped C.size_t
	if C.arc_je_stats(&resident, &active, &mapped) != 0 {
		return s, false
	}
	return JemallocStats{ResidentBytes: uint64(resident), ActiveBytes: uint64(active), MappedBytes: uint64(mapped)}, true
}
