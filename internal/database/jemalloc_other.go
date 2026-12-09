//go:build !(linux && cgo)

package database

// DuckDB uses its bundled jemalloc on Linux only (#2032).
func jemallocBackgroundThread() (on, ok bool) { return false, false }

func jemallocStats() (s JemallocStats, ok bool) { return s, false }
