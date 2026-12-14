package database

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/rs/zerolog"
)

// secretString is duckdb_secrets()'s secret_string for name.
func secretString(t *testing.T, d *DuckDB, name string) string {
	t.Helper()
	var s string
	if err := d.DB().QueryRow("SELECT secret_string FROM duckdb_secrets() WHERE name = ?", name).Scan(&s); err != nil {
		t.Fatalf("read secret %s: %v", name, err)
	}
	return s
}

func s3PrimaryConfig(t *testing.T) *Config {
	return &Config{
		MaxConnections: 2, MemoryLimit: "256MB", TempDirectory: t.TempDir(),
		S3IsPrimaryBackend: true, S3Bucket: "hotb", S3Region: "us-east-1",
		S3AccessKey: "k", S3SecretKey: "s", S3PathStyle: true,
	}
}

// With storage.s3_endpoint empty and AWS_ENDPOINT_URL set, the primary
// secret carries the endpoint the AWS SDK uses for writes, with its scheme
// (#2046). The caller's Config keeps the value as written.
func TestPrimarySecretFollowsTheSDKEndpoint(t *testing.T) {
	hermeticAWSEnv(t)
	useRealSDKEndpoint(t)
	for _, c := range []struct {
		env, value, wantEndpoint, wantSSL string
	}{
		{"AWS_ENDPOINT_URL", "http://127.0.0.1:9000", "endpoint=127.0.0.1:9000", "use_ssl=false"},
		{"AWS_ENDPOINT_URL_S3", "https://s3.example.com:9443", "endpoint=s3.example.com:9443", "use_ssl=true"},
	} {
		t.Run(c.env, func(t *testing.T) {
			t.Setenv(c.env, c.value)
			cfg := s3PrimaryConfig(t)
			var buf bytes.Buffer
			d, err := New(cfg, zerolog.New(&buf))
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer d.Close()
			s := secretString(t, d, arcS3PrimarySecretName)
			if !strings.Contains(s, c.wantEndpoint) || !strings.Contains(s, c.wantSSL) {
				t.Errorf("secret %s: want %s and %s", s, c.wantEndpoint, c.wantSSL)
			}
			if cfg.S3Endpoint != "" {
				t.Errorf("caller's Config.S3Endpoint = %q, want it left as written", cfg.S3Endpoint)
			}
			if !strings.Contains(buf.String(), c.env) {
				t.Errorf("startup log does not name %s:\n%s", c.env, buf.String())
			}
		})
	}
}

// A configured endpoint wins over the environment, as it does for writes.
func TestConfiguredEndpointWinsOverTheEnvironment(t *testing.T) {
	hermeticAWSEnv(t)
	useRealSDKEndpoint(t)
	t.Setenv("AWS_ENDPOINT_URL", "http://env-host:9000")
	cfg := s3PrimaryConfig(t)
	cfg.S3Endpoint = "https://configured.example.com"
	d, err := New(cfg, zerolog.Nop())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer d.Close()
	if s := secretString(t, d, arcS3PrimarySecretName); !strings.Contains(s, "endpoint=configured.example.com") {
		t.Errorf("secret %s: want the configured endpoint", s)
	}
}

// The legacy local backend with S3 keys has no S3 writes to agree with: its
// secret is not given an endpoint from the environment.
func TestLocalBackendWithS3KeysIsNotResolved(t *testing.T) {
	hermeticAWSEnv(t)
	useRealSDKEndpoint(t)
	t.Setenv("AWS_ENDPOINT_URL", "http://env-host:9000")
	cfg := s3PrimaryConfig(t)
	cfg.S3IsPrimaryBackend = false
	d, err := New(cfg, zerolog.Nop())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer d.Close()
	if s := secretString(t, d, arcS3PrimarySecretName); strings.Contains(s, "env-host") {
		t.Errorf("secret %s: a non-S3 primary must not take the environment's endpoint", s)
	}
}

// No static keys: the refresher builds the secret from New's template, which
// must carry the resolved endpoint too.
func TestSDKManagedPrimarySecretFollowsTheSDKEndpoint(t *testing.T) {
	hermeticAWSEnv(t)
	useRealSDKEndpoint(t)
	t.Setenv("AWS_ENDPOINT_URL", "http://127.0.0.1:9000")
	orig := newAWSCredProvider
	newAWSCredProvider = func(ctx context.Context, region string) (awsCredentialsProvider, error) {
		return &fakeCredProvider{creds: aws.Credentials{
			AccessKeyID: "K", SecretAccessKey: "S", SessionToken: "T", Source: "test",
			CanExpire: true, Expires: time.Now().Add(time.Hour),
		}}, nil
	}
	t.Cleanup(func() { newAWSCredProvider = orig })
	cfg := s3PrimaryConfig(t)
	cfg.S3AccessKey, cfg.S3SecretKey = "", ""
	d, err := New(cfg, zerolog.Nop())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer d.Close()
	if s := secretString(t, d, arcS3PrimarySecretName); !strings.Contains(s, "endpoint=127.0.0.1:9000") || !strings.Contains(s, "use_ssl=false") {
		t.Errorf("refresher secret %s: want the SDK endpoint over HTTP", s)
	}
}

// The cold tier's secret (ConfigureS3) follows the SDK endpoint the same way.
func TestColdSecretFollowsTheSDKEndpoint(t *testing.T) {
	hermeticAWSEnv(t)
	useRealSDKEndpoint(t)
	t.Setenv("AWS_ENDPOINT_URL", "http://127.0.0.1:9000")
	d, err := New(&Config{MaxConnections: 2, MemoryLimit: "256MB", TempDirectory: t.TempDir(), ColdS3Bucket: "coldb"}, zerolog.Nop())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer d.Close()
	if err := d.ConfigureS3(&S3Config{Region: "us-east-1", AccessKey: "k", SecretKey: "s", PathStyle: true, Bucket: "coldb"}); err != nil {
		t.Fatalf("ConfigureS3: %v", err)
	}
	if s := secretString(t, d, arcS3ColdSecretName); !strings.Contains(s, "endpoint=127.0.0.1:9000") || !strings.Contains(s, "use_ssl=false") {
		t.Errorf("cold secret %s: want the SDK endpoint over HTTP", s)
	}
}

// Parity with the SDK for environment endpoints: for every source, the host
// and scheme the AWS SDK's S3 client would request match the secret's
// ENDPOINT and USE_SSL, for both values of s3_use_ssl.
func TestEnvEndpointQueryMatchesTheAWSClient(t *testing.T) {
	useRealSDKEndpoint(t)
	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config")
	if err := os.WriteFile(cfgFile, []byte("[profile p]\nendpoint_url = https://profile-host:9443\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	resolver := s3.NewDefaultEndpointResolverV2()
	for _, c := range []struct {
		name string
		env  map[string]string
	}{
		{"none", nil},
		{"AWS_ENDPOINT_URL http", map[string]string{"AWS_ENDPOINT_URL": "http://127.0.0.1:9000"}},
		{"AWS_ENDPOINT_URL_S3 https", map[string]string{"AWS_ENDPOINT_URL_S3": "https://s3.example.com"}},
		{"profile", map[string]string{"AWS_PROFILE": "p"}},
		{"ignored", map[string]string{"AWS_ENDPOINT_URL": "http://127.0.0.1:9000", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true"}},
	} {
		t.Run(c.name, func(t *testing.T) {
			hermeticAWSEnv(t)
			clearS3EndpointEnv(t)
			t.Setenv("AWS_CONFIG_FILE", cfgFile)
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			// The oracle: the S3 client as the backend builds it, and the
			// request URL its endpoint rules give.
			awsCfg, err := config.LoadDefaultConfig(context.Background(), config.WithRegion("us-east-1"))
			if err != nil {
				t.Fatal(err)
			}
			params := s3.EndpointParameters{Bucket: aws.String("arc"), Region: aws.String("us-east-1"), ForcePathStyle: aws.Bool(true),
				Endpoint: s3.NewFromConfig(awsCfg).Options().BaseEndpoint}
			want, err := resolver.ResolveEndpoint(context.Background(), params)
			if err != nil {
				t.Fatal(err)
			}
			endpoint, _ := resolveQueryS3Endpoint(zerolog.Nop(), "s", "storage.", "")
			for _, useSSL := range []bool{false, true} {
				gotTLS := s3QueryUsesTLS(endpoint, useSSL)
				if gotTLS != (want.URI.Scheme == "https") {
					t.Errorf("use_ssl=%v: secret USE_SSL=%v, the S3 client uses %s", useSSL, gotTLS, want.URI.Scheme)
				}
			}
			wantHost := want.URI.Host
			if endpoint == "" {
				if !strings.HasSuffix(wantHost, "amazonaws.com") {
					t.Errorf("no endpoint for the secret, but the S3 client goes to %s", wantHost)
				}
				return
			}
			if got := stripURLScheme(endpoint); got != wantHost {
				t.Errorf("secret ENDPOINT %s, the S3 client goes to %s", got, wantHost)
			}
		})
	}
}

// The secret's ENDPOINT wins over DUCKDB_S3_ENDPOINT: with the old
// workaround still set (here to a dead port), queries read the store the AWS
// SDK names. Measured, because the release notes tell operators the variable
// is no longer used.
func TestSecretEndpointWinsOverDuckDBEnv(t *testing.T) {
	hermeticAWSEnv(t)
	useRealSDKEndpoint(t)
	dir := t.TempDir()
	fixture := filepath.Join(dir, "t.parquet")
	w, err := New(&Config{MaxConnections: 1, MemoryLimit: "256MB", TempDirectory: dir}, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := w.DB().Exec("COPY (SELECT range AS i FROM range(10)) TO '" + escapeSQLString(fixture) + "' (FORMAT parquet)"); err != nil {
		t.Fatal(err)
	}
	w.Close()
	data, err := os.ReadFile(fixture)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/hotb/t.parquet" {
			http.NotFound(rw, r)
			return
		}
		http.ServeContent(rw, r, "t.parquet", time.Unix(0, 0), bytes.NewReader(data))
	}))
	defer srv.Close()

	t.Setenv("AWS_ENDPOINT_URL", srv.URL)
	t.Setenv(duckdbS3EndpointEnv, "127.0.0.1:1")
	d, err := New(s3PrimaryConfig(t), zerolog.Nop())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer d.Close()
	var n int
	if err := d.DB().QueryRow("SELECT count(*) FROM read_parquet('s3://hotb/t.parquet')").Scan(&n); err != nil || n != 10 {
		t.Fatalf("read: n=%d err=%v; want 10 rows from the AWS_ENDPOINT_URL store", n, err)
	}
}
