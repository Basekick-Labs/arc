package config

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// caPEM is a self-signed CA certificate in PEM.
func caPEM(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test CA"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		BasicConstraintsValid: true,
		KeyUsage:              x509.KeyUsageCertSign,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
}

// caDir is a working directory holding ca.pem and ca.pem.bak (two valid,
// distinct bundles whose names share a prefix) and not-pem.txt. Load runs in
// it, so relative paths resolve against it.
func caDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	for name, body := range map[string][]byte{
		"ca.pem":      caPEM(t),
		"ca.pem.bak":  caPEM(t),
		"not-pem.txt": []byte("hello\n"),
	} {
		if err := os.WriteFile(filepath.Join(dir, name), body, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Symlink("ca.pem", filepath.Join(dir, "link.pem")); err != nil {
		t.Fatal(err)
	}
	ca, err := os.ReadFile(filepath.Join(dir, "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "copy.pem"), ca, 0o600); err != nil {
		t.Fatal(err)
	}
	// Resolve symlinks (macOS /var -> /private/var) so expected absolute
	// paths match filepath.Abs run from inside the directory.
	real, err := filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	return real
}

func loadIn(t *testing.T, dir, body string) (*Config, error) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, "arc.toml"), []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(dir)
	return Load()
}

const (
	s3Primary = `
[storage]
backend = "s3"
s3_bucket = "hot"
`
	localPrimary = `
[storage]
backend = "local"
local_path = "./data/storage"
`
	gcsPrimary = `
[storage]
backend = "gcs"
gcs_bucket = "hot"
`
	s3Cold = `
[tiered_storage]
enabled = true
[tiered_storage.cold]
enabled = true
backend = "s3"
s3_bucket = "cold"
`
)

// withKey appends key = "value" to a TOML section that ends the snippet.
func withKey(section, key, value string) string {
	return section + key + ` = "` + value + "\"\n"
}

func hasWarning(cfg *Config, key, substr string) bool {
	for _, w := range cfg.Warnings {
		if w.Key == key && strings.Contains(w.Message, substr) {
			return true
		}
	}
	return false
}

func TestS3CACertFile_PrimaryResolvesToAbsolute(t *testing.T) {
	dir := caDir(t)
	for _, v := range []string{"ca.pem", "./ca.pem", filepath.Join(dir, "ca.pem"), "  ca.pem  "} {
		cfg, err := loadIn(t, dir, withKey(s3Primary, "s3_ca_cert_file", v))
		if err != nil {
			t.Fatalf("%q: %v", v, err)
		}
		want := filepath.Join(dir, "ca.pem")
		if cfg.Storage.S3CACertFile != want || cfg.EffectiveS3CACertFile() != want {
			t.Errorf("%q: S3CACertFile=%q effective=%q, want %q", v, cfg.Storage.S3CACertFile, cfg.EffectiveS3CACertFile(), want)
		}
	}
}

func TestS3CACertFile_UnusableFileRefused(t *testing.T) {
	dir := caDir(t)
	for _, v := range []string{"missing.pem", ".", "not-pem.txt"} {
		_, err := loadIn(t, dir, withKey(s3Primary, "s3_ca_cert_file", v))
		if err == nil || !strings.Contains(err.Error(), "storage.s3_ca_cert_file") {
			t.Errorf("%q: err = %v, want a storage.s3_ca_cert_file refusal", v, err)
		}
	}
	_, err := loadIn(t, dir, s3Primary+withKey(s3Cold, "s3_ca_cert_file", "missing.pem"))
	if err == nil || !strings.Contains(err.Error(), "tiered_storage.cold.s3_ca_cert_file") {
		t.Errorf("cold missing file: err = %v, want a tiered_storage.cold.s3_ca_cert_file refusal", err)
	}
}

func TestS3CACertFile_EnvironmentForm(t *testing.T) {
	dir := caDir(t)
	t.Setenv("ARC_STORAGE_S3_CA_CERT_FILE", "ca.pem")
	cfg, err := loadIn(t, dir, s3Primary)
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(dir, "ca.pem"); cfg.Storage.S3CACertFile != want {
		t.Fatalf("S3CACertFile = %q, want %q", cfg.Storage.S3CACertFile, want)
	}
}

// A key on a tier that is not S3 is ignored with a warning, and blanked so
// no consumer hands it to a client (a missing file is not even read).
func TestS3CACertFile_KeyOnNonS3TierIgnored(t *testing.T) {
	dir := caDir(t)
	cfg, err := loadIn(t, dir, withKey(localPrimary, "s3_ca_cert_file", "missing.pem"))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Storage.S3CACertFile != "" || cfg.EffectiveS3CACertFile() != "" {
		t.Fatalf("not blanked: %q", cfg.Storage.S3CACertFile)
	}
	if !hasWarning(cfg, "storage.s3_ca_cert_file", "no effect") {
		t.Fatalf("no warning: %+v", cfg.Warnings)
	}

	// Cold key with tiering disabled: the cold tier never runs.
	disabled := strings.Replace(withKey(s3Cold, "s3_ca_cert_file", "missing.pem"), "[tiered_storage]\nenabled = true", "[tiered_storage]\nenabled = false", 1)
	cfg, err = loadIn(t, dir, s3Primary+disabled)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.TieredStorage.Cold.S3CACertFile != "" || !hasWarning(cfg, "tiered_storage.cold.s3_ca_cert_file", "no effect") {
		t.Fatalf("cold key on a disabled tier: value %q, warnings %+v", cfg.TieredStorage.Cold.S3CACertFile, cfg.Warnings)
	}
}

func TestS3CACertFile_ColdOnly(t *testing.T) {
	dir := caDir(t)
	cfg, err := loadIn(t, dir, localPrimary+withKey(s3Cold, "s3_ca_cert_file", "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	if want := filepath.Join(dir, "ca.pem"); cfg.EffectiveS3CACertFile() != want {
		t.Fatalf("effective = %q, want the cold key %q", cfg.EffectiveS3CACertFile(), want)
	}
}

// DuckDB has one ca_cert_file: two active S3 tiers name the same file or
// neither does.
func TestS3CACertFile_TwoS3TiersMustAgree(t *testing.T) {
	dir := caDir(t)
	abs := filepath.Join(dir, "ca.pem")
	cases := []struct {
		name, primary, cold string
		refuse              bool
	}{
		{"same file, two spellings", "./ca.pem", abs, false},
		{"same file through a symlink", "ca.pem", "link.pem", false},
		{"identical contents, different files", "ca.pem", "copy.pem", true},
		{"both empty", "", "", false},
		{"different files", "ca.pem", "ca.pem.bak", true},
		{"sibling name", "ca.pem.bak", "ca.pem", true},
		{"cold only, primary on default trust", "", "ca.pem", true},
		{"primary only, cold on default trust", "ca.pem", "", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			p, c := s3Primary, s3Cold
			if tc.primary != "" {
				p = withKey(p, "s3_ca_cert_file", tc.primary)
			}
			if tc.cold != "" {
				c = withKey(c, "s3_ca_cert_file", tc.cold)
			}
			cfg, err := loadIn(t, dir, p+c)
			if tc.refuse {
				if err == nil || !strings.Contains(err.Error(), "must name the same file") {
					t.Fatalf("err = %v, want the same-file refusal", err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if tc.primary != "" && cfg.EffectiveS3CACertFile() != abs {
				t.Fatalf("effective = %q, want %q", cfg.EffectiveS3CACertFile(), abs)
			}
		})
	}
}

// gs:// shares httpfs and so the bundle: warned, not refused.
func TestS3CACertFile_GCSTierWarns(t *testing.T) {
	skipGCSInFIPSBuild(t)
	dir := caDir(t)
	cfg, err := loadIn(t, dir, gcsPrimary+withKey(s3Cold, "s3_ca_cert_file", "ca.pem"))
	if err != nil {
		t.Fatal(err)
	}
	if !hasWarning(cfg, "tiered_storage.cold.s3_ca_cert_file", "gs://") {
		t.Fatalf("no gs:// warning: %+v", cfg.Warnings)
	}
	// Without a key there is nothing to warn about.
	cfg, err = loadIn(t, dir, gcsPrimary+s3Cold)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range cfg.Warnings {
		if strings.Contains(w.Message, "gs://") {
			t.Fatalf("unexpected warning: %+v", w)
		}
	}
}
