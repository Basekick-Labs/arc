package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/rs/zerolog"
)

// #2093: the startup log names the cap, its source and the descriptors left,
// and warns when the open-file limit is low or an explicit cap leaves less
// than the reserve floor (256 + 8 per database.max_connections).
func TestResolveMaxConnectionsLogs(t *testing.T) {
	for _, c := range []struct {
		name       string
		configured int
		pool       int
		limit      uint64
		flight     bool
		want       int
		has, lacks []string
	}{
		{"derived", 0, 12, 65535, false, 49152, []string{`"source":"derived from the open-file limit"`, `"reserve":16383`, `"descriptors_left":16383`, `"rule":"cap = min(262144`}, []string{`"level":"warn"`, "flight_sql"}},
		// The DuckDB pool reaches the derivation: 6 cores (pool 12) at 1024 is 672.
		{"derived, low limit", 0, 12, 1024, false, 672, []string{`"max_connections":672`, `"reserve":352`, "open-file limit is low"}, nil},
		// Go reads a hard limit of 4096 as 4095: no warning there.
		{"hard limit 4096", 0, 12, 4095, false, 3072, nil, []string{"open-file limit is low"}},
		{"hard limit 4095", 0, 12, 4094, false, 3071, []string{"open-file limit is low"}, nil},
		{"explicit with headroom", 10000, 12, 65535, false, 10000, []string{`"source":"server.max_connections"`}, []string{`"level":"warn"`}},
		{"explicit at the floor", 65535 - 352, 12, 65535, false, 65535 - 352, nil, []string{"leaves fewer than"}},
		{"explicit past the floor", 65535 - 351, 12, 65535, false, 65535 - 351, []string{"leaves fewer than 352 descriptors"}, nil},
		{"flight sql", 0, 12, 65535, true, 49152, []string{`"flight_sql":"not counted`}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			var buf bytes.Buffer
			cfg := &config.Config{}
			cfg.Server.MaxConnections = c.configured
			cfg.Database.MaxConnections = c.pool
			cfg.FlightSQL.Enabled = c.flight
			got := resolveMaxConnectionsWith(cfg, zerolog.New(&buf), c.limit, true)
			if got != c.want {
				t.Errorf("cap %d, want %d", got, c.want)
			}
			out := buf.String()
			for _, s := range c.has {
				if !strings.Contains(out, s) {
					t.Errorf("log lacks %s:\n%s", s, out)
				}
			}
			for _, s := range c.lacks {
				if strings.Contains(out, s) {
					t.Errorf("log has %s:\n%s", s, out)
				}
			}
		})
	}
}
