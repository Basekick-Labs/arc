package api

import (
	"math"
	"testing"
)

// #2093: with server.max_connections 0 the cap is derived from the open-file
// limit, leaving a reserve; an explicit value wins; no limit keeps fasthttp's.
func TestDeriveMaxConnections(t *testing.T) {
	for _, c := range []struct {
		configured int
		limit      uint64
		ok         bool
		db         int
		want       int
		source     string
	}{
		{500, 1024, true, 28, 500, MaxConnectionsSourceConfig},
		{500, 0, false, 28, 500, MaxConnectionsSourceConfig},
		{0, 0, false, 28, FasthttpDefaultConcurrency, MaxConnectionsSourceDefault},
		{0, 0, true, 28, FasthttpDefaultConcurrency, MaxConnectionsSourceDefault},
		// A pool of 1 (floor 264); never below limit/4 or 1.
		{0, 1, true, 1, 1, MaxConnectionsSourceDerived},
		{0, 64, true, 1, 16, MaxConnectionsSourceDerived},
		{0, 255, true, 1, 63, MaxConnectionsSourceDerived},
		{0, 256, true, 1, 64, MaxConnectionsSourceDerived},
		{0, 341, true, 1, 85, MaxConnectionsSourceDerived},
		{0, 1023, true, 1, 759, MaxConnectionsSourceDerived},
		{0, 1024, true, 1, 760, MaxConnectionsSourceDerived},
		{0, 4095, true, 1, 3072, MaxConnectionsSourceDerived},
		{0, 65535, true, 1, 49152, MaxConnectionsSourceDerived}, // deploy/systemd LimitNOFILE
		{0, 349524, true, 1, 262143, MaxConnectionsSourceDerived},
		{0, 349525, true, 1, FasthttpDefaultConcurrency, MaxConnectionsSourceDerived},
		{0, 524287, true, 1, FasthttpDefaultConcurrency, MaxConnectionsSourceDerived},
		{0, 1048575, true, 1, FasthttpDefaultConcurrency, MaxConnectionsSourceDerived},
		{0, math.MaxInt64, true, 1, FasthttpDefaultConcurrency, MaxConnectionsSourceDerived},
		{0, math.MaxUint64, true, 1, FasthttpDefaultConcurrency, MaxConnectionsSourceDerived},
		// A large DuckDB pool raises the floor of the reserve: 256 + 8 per connection.
		{0, 1024, true, 64, 256, MaxConnectionsSourceDerived},
		{0, 2048, true, 64, 1280, MaxConnectionsSourceDerived},
		{0, 4096, true, 64, 3072, MaxConnectionsSourceDerived},
		{0, 1024, true, -1, 256, MaxConnectionsSourceDerived}, // unlimited pool counts as 64
		{0, 1024, true, 0, 256, MaxConnectionsSourceDerived},
		{0, 1024, true, 4, 736, MaxConnectionsSourceDerived},  // the smallest default pool
		{0, 1024, true, 12, 672, MaxConnectionsSourceDerived}, // 6 cores (the Docker run)
	} {
		d := DeriveMaxConnections(c.configured, c.limit, c.ok, c.db)
		if d.Cap != c.want || d.Source != c.source {
			t.Errorf("configured %d limit %d ok %v db %d: cap %d (%s), want %d (%s)",
				c.configured, c.limit, c.ok, c.db, d.Cap, d.Source, c.want, c.source)
		}
		if d.Cap < 1 {
			t.Errorf("limit %d: cap %d below 1 (Fiber would read it as its default)", c.limit, d.Cap)
		}
	}
}
