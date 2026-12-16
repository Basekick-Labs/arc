package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/rs/zerolog"
)

// #2093: the startup log names the cap and its source, and warns when the
// open-file limit is low or an explicit cap leaves no room for Arc's files.
func TestResolveMaxConnectionsLogs(t *testing.T) {
	for _, c := range []struct {
		name       string
		configured int
		limit      uint64
		flight     bool
		want       int
		has, lacks []string
	}{
		{"derived", 0, 65535, false, 49152, []string{`"source":"derived from the open-file limit"`, `"reserve":16383`, `"rule":"cap = min(262144`, `"max_connections":49152`}, []string{`"level":"warn"`, "flight_sql"}},
		{"derived, low limit", 0, 1024, false, 768, []string{`"max_connections":768`, "open-file limit is low"}, nil},
		{"explicit with headroom", 10000, 65535, false, 10000, []string{`"source":"server.max_connections"`}, []string{`"level":"warn"`}},
		{"explicit near the limit", 65400, 65535, false, 65400, []string{"leaves fewer than 256 descriptors"}, nil},
		{"flight sql", 0, 65535, true, 49152, []string{`"flight_sql":"not counted`}, nil},
	} {
		t.Run(c.name, func(t *testing.T) {
			var buf bytes.Buffer
			cfg := &config.Config{}
			cfg.Server.MaxConnections = c.configured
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
