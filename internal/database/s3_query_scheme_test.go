package database

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// s3EndpointEnv is every environment variable that can point an S3 client
// at an endpoint: the AWS SDK's two and DuckDB's own.
var s3EndpointEnv = []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL", duckdbS3EndpointEnv}

// clearS3EndpointEnv removes every environment variable that can point an S3
// client at an endpoint, so "no endpoint" means AWS in the test.
func clearS3EndpointEnv(t *testing.T) {
	t.Helper()
	for _, k := range s3EndpointEnv {
		t.Setenv(k, "")
	}
	t.Setenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "")
}

type schemeCase struct {
	endpoint string
	useSSL   bool
	wantTLS  bool
}

// schemeCases is every spelling of an endpoint against both values of
// s3_use_ssl, with the scheme the S3 backend's client uses for it (#2039).
var schemeCases = []schemeCase{
	{"", true, true}, // AWS: the SDK's own endpoint is HTTPS
	{"", false, true},
	{"   ", false, true},      // whitespace is no endpoint
	{"http://", false, true},  // a bare scheme is no endpoint
	{"https://", false, true}, // likewise
	{"https://r2.example.com", false, true},
	{"https://r2.example.com", true, true},
	{"http://minio:9000", true, false},
	{"http://minio:9000", false, false},
	{"HTTPS://r2.example.com", false, true}, // schemes are case-insensitive
	{"Http://minio:9000", true, false},
	{" https://r2.example.com/ ", false, true},
	{"https://gw.example.com/s3", false, true}, // a path component
	{"minio:9000", true, true},                 // bare host: s3_use_ssl decides
	{"minio:9000", false, false},
	{"[::1]:9000", false, false},
	{"[::1]:9000", true, true},
}

func TestS3QueryUsesTLSFollowsTheClientScheme(t *testing.T) {
	clearS3EndpointEnv(t)
	for _, c := range schemeCases {
		if got := s3QueryUsesTLS(c.endpoint, c.useSSL); got != c.wantTLS {
			t.Errorf("s3QueryUsesTLS(%q, %v) = %v, want %v", c.endpoint, c.useSSL, got, c.wantTLS)
		}
	}
}

// TestBuildS3SecretSQLUseSSLFollowsTheEndpointScheme is #2039 at the SQL the
// secret is created from: an https:// endpoint with s3_use_ssl=false (the
// shipped arc.toml and the Helm default) emitted USE_SSL false, and R2
// answered every query with 400.
func TestBuildS3SecretSQLUseSSLFollowsTheEndpointScheme(t *testing.T) {
	clearS3EndpointEnv(t)
	for _, c := range schemeCases {
		got, err := buildS3SecretSQL(s3SecretParams{name: "x", accessKey: "k", secretKey: "s", endpoint: c.endpoint, useSSL: c.useSSL})
		if err != nil {
			t.Fatalf("buildS3SecretSQL(%q): %v", c.endpoint, err)
		}
		want := "USE_SSL false"
		if c.wantTLS {
			want = "USE_SSL true"
		}
		if !strings.Contains(got, want) {
			t.Errorf("endpoint %q, use_ssl=%v: want %s in\n%s", c.endpoint, c.useSSL, want, got)
		}
	}
}

// TestS3QuerySchemeMatchesTheAWSClient checks the rule against the AWS SDK
// itself rather than against the helper both sides share: for each case, the
// SDK's own endpoint resolver, given the endpoint the S3 backend hands it,
// must pick the scheme the DuckDB secret uses. It runs offline (no client is
// built, so nothing dials), and it is what proves "no endpoint is HTTPS".
func TestS3QuerySchemeMatchesTheAWSClient(t *testing.T) {
	clearS3EndpointEnv(t)
	resolver := s3.NewDefaultEndpointResolverV2()
	for _, c := range schemeCases {
		params := s3.EndpointParameters{
			Bucket:         aws.String("arc"),
			Region:         aws.String("us-east-1"),
			ForcePathStyle: aws.Bool(true),
		}
		if ep := storage.S3ClientEndpoint(c.endpoint, c.useSSL); ep != "" {
			params.Endpoint = aws.String(ep)
		}
		resolved, err := resolver.ResolveEndpoint(context.Background(), params)
		if err != nil {
			t.Errorf("endpoint %q: the SDK refuses the endpoint the backend gives it (%v)", c.endpoint, err)
			continue
		}
		clientTLS := resolved.URI.Scheme == "https"
		if queryTLS := s3QueryUsesTLS(c.endpoint, c.useSSL); queryTLS != clientTLS {
			t.Errorf("endpoint %q, use_ssl=%v: the S3 client uses %s, the query secret USE_SSL=%v",
				c.endpoint, c.useSSL, resolved.URI.Scheme, queryTLS)
		}
	}
}

// TestS3QueryUsesTLSKeepsUseSSLWithDuckDBEndpointInTheEnvironment: with no
// endpoint, DUCKDB_S3_ENDPOINT points DuckDB (not the AWS SDK) somewhere, so
// "no endpoint" is not AWS for queries and s3_use_ssl keeps deciding, as it
// did before #2039. AWS_ENDPOINT_URL[_S3] used to be on this list; since
// #2046 the endpoint they name is resolved into the secret before this runs
// (resolveQueryS3Endpoint), so an empty endpoint here with only those set
// means the AWS SDK ignored them (AWS_IGNORE_CONFIGURED_ENDPOINT_URLS) and
// writes go to AWS over HTTPS.
func TestS3QueryUsesTLSKeepsUseSSLWithDuckDBEndpointInTheEnvironment(t *testing.T) {
	clearS3EndpointEnv(t)
	t.Setenv(duckdbS3EndpointEnv, "http://127.0.0.1:9000")
	for _, useSSL := range []bool{false, true} {
		if got := s3QueryUsesTLS("", useSSL); got != useSSL {
			t.Errorf("no endpoint, DUCKDB_S3_ENDPOINT set, use_ssl=%v: USE_SSL %v, want %v", useSSL, got, useSSL)
		}
	}
	// A configured endpoint still decides; the environment does not.
	if !s3QueryUsesTLS("https://r2.example.com", false) {
		t.Error("an https:// endpoint must use TLS whatever the environment holds")
	}
	for _, k := range []string{"AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3"} {
		clearS3EndpointEnv(t)
		t.Setenv(k, "http://127.0.0.1:9000")
		if !s3QueryUsesTLS("", false) {
			t.Errorf("no endpoint, only %s set (so the SDK ignored it): want HTTPS to AWS", k)
		}
	}
}

type logLine struct {
	Level   string `json:"level"`
	Message string `json:"message"`
}

func captureSchemeLog(t *testing.T, endpoint string, useSSL bool) []logLine {
	t.Helper()
	var buf bytes.Buffer
	logS3QueryScheme(zerolog.New(&buf), "arc_s3_primary", "storage.", endpoint, false, useSSL)
	return parseLogLines(t, &buf)
}

func parseLogLines(t *testing.T, buf *bytes.Buffer) []logLine {
	t.Helper()
	var lines []logLine
	for _, raw := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		if raw == "" {
			continue
		}
		var l logLine
		if err := json.Unmarshal([]byte(raw), &l); err != nil {
			t.Fatalf("log line %q: %v", raw, err)
		}
		lines = append(lines, l)
	}
	return lines
}

func TestLogS3QuerySchemeLevels(t *testing.T) {
	clearS3EndpointEnv(t)
	for _, c := range []struct {
		endpoint  string
		useSSL    bool
		wantLevel string // "" = no line
		wantIn    string
	}{
		{"http://minio:9000", true, "warn", "plain HTTP"}, // the downgrade
		{"https://r2.example.com", false, "info", "use HTTPS"},
		{"", false, "info", "use HTTPS"},
		{"", true, "", ""},
		{"https://r2.example.com", true, "", ""},
		{"http://minio:9000", false, "", ""},
		{"minio:9000", false, "", ""},
		{"minio:9000", true, "", ""},
	} {
		lines := captureSchemeLog(t, c.endpoint, c.useSSL)
		if c.wantLevel == "" {
			if len(lines) != 0 {
				t.Errorf("endpoint %q, use_ssl=%v: want no line, got %+v", c.endpoint, c.useSSL, lines)
			}
			continue
		}
		if len(lines) != 1 || lines[0].Level != c.wantLevel || !strings.Contains(lines[0].Message, c.wantIn) ||
			!strings.Contains(lines[0].Message, "storage.s3_use_ssl") {
			t.Errorf("endpoint %q, use_ssl=%v: want one %s line naming storage.s3_use_ssl and containing %q, got %+v",
				c.endpoint, c.useSSL, c.wantLevel, c.wantIn, lines)
		}
	}

	t.Run("DUCKDB_S3_ENDPOINT only: the split", func(t *testing.T) {
		clearS3EndpointEnv(t)
		t.Setenv(duckdbS3EndpointEnv, "http://127.0.0.1:9000")
		lines := captureSchemeLog(t, "", false)
		if len(lines) != 1 || lines[0].Level != "warn" || !strings.Contains(lines[0].Message, duckdbS3EndpointEnv) {
			t.Errorf("want one warn naming DUCKDB_S3_ENDPOINT, got %+v", lines)
		}
	})

	// An endpoint the AWS SDK resolved (#2046): one line naming its source
	// and the scheme in effect, Info, or Warn when it has no scheme (the SDK
	// cannot use it, so writes fail).
	for _, c := range []struct {
		env, endpoint, wantLevel, wantIn string
	}{
		{"AWS_ENDPOINT_URL", "http://127.0.0.1:9000", "info", "AWS_ENDPOINT_URL, the endpoint S3 writes use, over HTTP"},
		{"AWS_ENDPOINT_URL_S3", "https://s3.example.com", "info", "AWS_ENDPOINT_URL_S3, the endpoint S3 writes use, over HTTPS"},
		{"", "http://profile-host:9000", "info", "the shared AWS config"},
		{"AWS_ENDPOINT_URL", "minio:9000", "warn", "writes fail"},
	} {
		t.Run("resolved from "+c.env, func(t *testing.T) {
			clearS3EndpointEnv(t)
			if c.env != "" {
				t.Setenv(c.env, c.endpoint)
			}
			var buf bytes.Buffer
			logS3QueryScheme(zerolog.New(&buf), "arc_s3_primary", "storage.", c.endpoint, true, false)
			lines := parseLogLines(t, &buf)
			if len(lines) != 1 || lines[0].Level != c.wantLevel || !strings.Contains(lines[0].Message, c.wantIn) {
				t.Errorf("want one %s line containing %q, got %+v", c.wantLevel, c.wantIn, lines)
			}
		})
	}
}

// TestPrimaryS3SchemeLineInSDKManagedMode: without static keys the credential
// refresher creates the primary secret, not configureS3Access. The scheme line
// must still reach the operator in that mode (IRSA, Helm), and the secret the
// refresher creates must carry the effective USE_SSL.
func TestPrimaryS3SchemeLineInSDKManagedMode(t *testing.T) {
	hermeticAWSEnv(t)
	clearS3EndpointEnv(t)
	orig := newAWSCredProvider
	newAWSCredProvider = func(ctx context.Context, region string) (awsCredentialsProvider, error) {
		return &fakeCredProvider{creds: aws.Credentials{
			AccessKeyID: "K", SecretAccessKey: "S", SessionToken: "T", Source: "CredentialsEndpointProvider",
			CanExpire: true, Expires: time.Now().Add(time.Hour),
		}}, nil
	}
	t.Cleanup(func() { newAWSCredProvider = orig })

	var buf bytes.Buffer
	db, err := New(&Config{
		MaxConnections: 2, MemoryLimit: "256MB", TempDirectory: t.TempDir(),
		S3IsPrimaryBackend: true, S3Bucket: "hotb", S3Region: "us-east-1",
		S3Endpoint: "http://127.0.0.1:1", S3PathStyle: true, S3UseSSL: true,
	}, zerolog.New(&buf))
	if err != nil {
		t.Skipf("New: %v", err)
	}
	defer db.Close()

	var warned bool
	for _, l := range parseLogLines(t, &buf) {
		if l.Level == "warn" && strings.Contains(l.Message, "plain HTTP") {
			warned = true
		}
	}
	if !warned {
		t.Errorf("no downgrade warning in sdk_managed mode; log:\n%s", buf.String())
	}

	var useSSL string
	if err := db.DB().QueryRow("SELECT secret_string FROM duckdb_secrets() WHERE name = ?", arcS3PrimarySecretName).Scan(&useSSL); err != nil {
		t.Fatalf("read primary secret: %v", err)
	}
	if !strings.Contains(useSSL, "use_ssl=false") {
		t.Errorf("primary secret for http:// endpoint with s3_use_ssl=true: want use_ssl=false, got %s", useSSL)
	}
}
