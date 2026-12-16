package config

import (
	"os"
	"testing"
)

// server.max_connections (#2089): 0 by default (fasthttp's limit), read from
// the environment or arc.toml; anything but a whole number >= 0 is refused,
// never read as 0 (no cap).
func TestLoad_ServerMaxConnections2089(t *testing.T) {
	for _, tc := range []struct {
		name, env, toml string
		want            int
		err             bool
	}{
		{name: "default"},
		{name: "env", env: "1000", want: 1000},
		{name: "arc.toml", toml: "[server]\nmax_connections = 64000\n", want: 64000},
		{name: "negative", env: "-1", err: true},
		{name: "suffix", env: "10k", err: true},
		{name: "exponent", env: "1e3", err: true},
		{name: "garbage", env: "abc", err: true},
		{name: "overflow", env: "99999999999999999999", err: true},
		{name: "garbage in arc.toml", toml: "[server]\nmax_connections = \"lots\"\n", err: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			if tc.env != "" {
				t.Setenv("ARC_SERVER_MAX_CONNECTIONS", tc.env)
			}
			if tc.toml != "" {
				if err := os.WriteFile("arc.toml", []byte(tc.toml), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cfg, err := Load()
			if tc.err {
				if err == nil {
					t.Fatalf("Load accepted server.max_connections=%q%q", tc.env, tc.toml)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Server.MaxConnections != tc.want {
				t.Fatalf("MaxConnections = %d, want %d", cfg.Server.MaxConnections, tc.want)
			}
		})
	}
}
