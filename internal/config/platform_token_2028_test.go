package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

// #2028: auth.platform_token is trimmed, must be at least 32 bytes, is
// standalone only, and must differ from auth.bootstrap_token. No error or
// warning carries the value.
func TestLoad_PlatformToken2028(t *testing.T) {
	long := strings.Repeat("p", MinBootstrapTokenLength)
	other := strings.Repeat("b", MinBootstrapTokenLength)
	for _, tc := range []struct {
		name      string
		value     string
		bootstrap string
		auth      string
		cluster   string
		wantErr   string
		want      string
		wantWarn  bool
	}{
		{name: "32 bytes accepted", value: long, auth: "true", want: long},
		{name: "31 bytes refused", value: long[:31], auth: "true", wantErr: "31 bytes after surrounding whitespace is removed"},
		{name: "only whitespace refused", value: " \n", auth: "true", wantErr: "contains only whitespace"},
		{name: "newline trimmed, warned", value: long + "\n", auth: "true", want: long, wantWarn: true},
		{name: "with cluster.enabled refused", value: long, auth: "true", cluster: "true", wantErr: "cannot be used with cluster.enabled=true"},
		{name: "equal to bootstrap_token refused", value: long, bootstrap: long, auth: "true", wantErr: "have the same value"},
		{name: "equal to bootstrap_token once both are trimmed", value: long + "\n", bootstrap: " " + long, auth: "true", wantErr: "have the same value"},
		{name: "different from bootstrap_token accepted", value: long, bootstrap: other, auth: "true", want: long},
		{name: "auth disabled: not read, not refused", value: "short", auth: "false", cluster: "true", want: "short"},
		{name: "unset", value: "", auth: "true", cluster: "true", want: ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			t.Setenv("ARC_AUTH_ENABLED", tc.auth)
			t.Setenv("ARC_AUTH_PLATFORM_TOKEN", tc.value)
			t.Setenv("ARC_AUTH_BOOTSTRAP_TOKEN", tc.bootstrap)
			if tc.cluster != "" {
				t.Setenv("ARC_CLUSTER_ENABLED", tc.cluster)
			}
			cfg, err := Load()
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("Load() error = %v, want it to contain %q", err, tc.wantErr)
				}
				if v := strings.TrimSpace(tc.value); v != "" && strings.Contains(err.Error(), v) {
					t.Fatal("Load() error carries the configured value")
				}
				return
			}
			if err != nil {
				t.Fatalf("Load() error = %v", err)
			}
			if cfg.Auth.PlatformToken != tc.want {
				t.Fatalf("PlatformToken = %q, want %q", cfg.Auth.PlatformToken, tc.want)
			}
			var warned bool
			for _, w := range cfg.Warnings {
				if strings.Contains(w.Value, long) || strings.Contains(w.Message, long) {
					t.Fatalf("warning carries the value: %+v", w)
				}
				if w.Key == "auth.platform_token" {
					warned = true
					if w.Value != "(not shown)" {
						t.Fatalf("warning value = %q", w.Value)
					}
				}
			}
			if warned != tc.wantWarn {
				t.Fatalf("platform_token warning = %v, want %v", warned, tc.wantWarn)
			}
		})
	}
}

// auth.force_bootstrap without a bootstrap token, next to a platform token:
// the warning does not promise a generated first-run token.
func TestLoad_ForceBootstrapWithPlatformToken2028(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("ARC_AUTH_ENABLED", "true")
	t.Setenv("ARC_AUTH_BOOTSTRAP_TOKEN", "")
	t.Setenv("ARC_AUTH_FORCE_BOOTSTRAP", "true")
	t.Setenv("ARC_AUTH_PLATFORM_TOKEN", strings.Repeat("p", MinBootstrapTokenLength))
	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load() error = %v", err)
	}
	for _, w := range cfg.Warnings {
		if w.Key == "auth.force_bootstrap" {
			if !strings.Contains(w.Message, "with auth.platform_token set, Arc does not generate") {
				t.Fatalf("warning message = %q", w.Message)
			}
			return
		}
	}
	t.Fatal("no auth.force_bootstrap warning")
}

// auth.platform_token in arc.toml is refused, as edge_sync's credentials are:
// the file is copied into backups and committed. The environment variable is
// the only way to set it.
func TestLoad_PlatformTokenRefusedInFile2028(t *testing.T) {
	dir := t.TempDir()
	t.Chdir(dir)
	value := strings.Repeat("p", MinBootstrapTokenLength)
	if err := os.WriteFile(filepath.Join(dir, "arc.toml"), []byte("[auth]\nplatform_token = \""+value+"\"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("ARC_AUTH_PLATFORM_TOKEN", "")
	_, err := Load()
	if err == nil || !strings.Contains(err.Error(), "must not be set in the configuration file") {
		t.Fatalf("Load() error = %v, want the file refusal", err)
	}
	if strings.Contains(err.Error(), value) {
		t.Fatal("the error carries the value")
	}
}
