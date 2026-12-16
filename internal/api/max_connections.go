package api

// FasthttpDefaultConcurrency is fasthttp's own connection limit, what Fiber
// uses for a Concurrency of 0 (256 * 1024).
const FasthttpDefaultConcurrency = 256 * 1024

// MaxConnections sources, for the startup log.
const (
	MaxConnectionsSourceConfig  = "server.max_connections"
	MaxConnectionsSourceDerived = "derived from the open-file limit"
	MaxConnectionsSourceDefault = "fasthttp default (no open-file limit on this platform)"
)

// MaxConnectionsDecision is the effective server.max_connections (#2093).
type MaxConnectionsDecision struct {
	Cap     int    // the HTTP API's connection cap (Fiber Concurrency)
	Source  string // one of the MaxConnectionsSource constants
	Limit   uint64 // the open-file limit read, 0 when unavailable
	Reserve uint64 // descriptors kept for Arc's own files, when derived
}

// DeriveMaxConnections decides the HTTP API's connection cap (#2093).
//
// An explicit server.max_connections (configured > 0) is used as is. With 0,
// the cap leaves a reserve of the open-file limit for Arc's own descriptors:
// Parquet and WAL files, SQLite, DuckDB (whose open files grow with
// concurrent queries, about 4 per query at 64 at once), and outbound
// connections. The reserve is a quarter of the limit, and at least
// 256 + 8 per database.max_connections, the DuckDB pool. The cap is at least
// a quarter of the limit (and 1), so a tiny limit still serves, and at most
// fasthttp's default, so deriving never raises the cap the default had.
// Without an open-file limit (ok false) the cap is fasthttp's default.
//
// Flight SQL connections are not counted by this cap; they come out of the
// reserve.
func DeriveMaxConnections(configured int, limit uint64, ok bool, dbConnections int) MaxConnectionsDecision {
	if configured > 0 {
		return MaxConnectionsDecision{Cap: configured, Source: MaxConnectionsSourceConfig, Limit: limit}
	}
	if !ok || limit == 0 {
		return MaxConnectionsDecision{Cap: FasthttpDefaultConcurrency, Source: MaxConnectionsSourceDefault}
	}
	if dbConnections < 0 {
		dbConnections = 0
	}
	reserve := max(limit/4, 256+8*uint64(dbConnections))
	var derived uint64
	if limit > reserve {
		derived = limit - reserve
	}
	derived = max(derived, limit/4, 1)
	derived = min(derived, FasthttpDefaultConcurrency)
	return MaxConnectionsDecision{Cap: int(derived), Source: MaxConnectionsSourceDerived, Limit: limit, Reserve: reserve}
}
