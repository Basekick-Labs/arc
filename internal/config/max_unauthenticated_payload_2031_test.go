package config

import (
	"os"
	"testing"
)

// server.max_unauthenticated_payload_size (#2031) is off unless set to a size
// below server.max_payload_size.
func TestLoad_MaxUnauthenticatedPayloadSize2031(t *testing.T) {
	const key = "server.max_unauthenticated_payload_size"
	for _, tc := range []struct {
		name, env, toml string
		want            int64
		wantWarn, err   bool
	}{
		{name: "default"},
		{name: "zero", env: "0"},
		{name: "zero with unit", env: "0KB"},
		{name: "64KB", env: "64KB", want: 64 << 10},
		{name: "bytes", env: "1", want: 1},
		{name: "empty in arc.toml", toml: "[server]\nmax_unauthenticated_payload_size = \"\"\n"},
		{name: "set in arc.toml", toml: "[server]\nmax_unauthenticated_payload_size = \"1MB\"\n", want: 1 << 20},
		{name: "fraction parses to 0", env: "0.5B", wantWarn: true},
		{name: "at max_payload_size", env: "1GB", wantWarn: true},
		{name: "above max_payload_size", env: "2GB", wantWarn: true},
		{name: "negative", env: "-1", err: true},
		{name: "garbage", env: "abc", err: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			if tc.env != "" {
				t.Setenv("ARC_SERVER_MAX_UNAUTHENTICATED_PAYLOAD_SIZE", tc.env)
			}
			if tc.toml != "" {
				if err := os.WriteFile("arc.toml", []byte(tc.toml), 0o600); err != nil {
					t.Fatal(err)
				}
			}
			cfg, err := Load()
			if tc.err {
				if err == nil {
					t.Fatal("Load() accepted it")
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() = %v", err)
			}
			if cfg.Server.MaxUnauthenticatedPayloadSize != tc.want {
				t.Fatalf("MaxUnauthenticatedPayloadSize = %d, want %d", cfg.Server.MaxUnauthenticatedPayloadSize, tc.want)
			}
			warned := false
			for _, w := range cfg.Warnings {
				if w.Key == key {
					warned = true
				}
			}
			if warned != tc.wantWarn {
				t.Fatalf("warned = %v, want %v (%+v)", warned, tc.wantWarn, cfg.Warnings)
			}
		})
	}
}
