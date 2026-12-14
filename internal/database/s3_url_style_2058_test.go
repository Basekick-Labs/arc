package database

import (
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

// #2058: the query secret's URL_STYLE follows the S3 client's addressing.
// With s3_path_style = false and an IP endpoint the client writes to
// http://10.0.0.5:9000/arc/..., and a 'vhost' secret sent every query to
// http://arc.10.0.0.5:9000/..., which does not resolve.
func TestBuildS3SecretSQLURLStyleFollowsTheClient(t *testing.T) {
	for _, c := range []struct {
		name, bucket, endpoint string
		pathStyle              bool
		want                   string
	}{
		{"IP endpoint", "arc", "http://10.0.0.5:9000", false, "URL_STYLE 'path'"},
		{"dotted bucket", "my.bucket", "https://acct.r2.cloudflarestorage.com", false, "URL_STYLE 'path'"},
		{"dotted bucket on AWS", "my.bucket", "", false, "URL_STYLE 'path'"},
		{"hostname, plain bucket", "arc", "http://minio:9000", false, "URL_STYLE 'vhost'"},
		{"AWS, plain bucket", "arc", "", false, "URL_STYLE 'vhost'"},
		{"s3_path_style = true", "arc", "http://minio:9000", true, "URL_STYLE 'path'"},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, err := buildS3SecretSQL(s3SecretParams{
				name: "x", accessKey: "k", secretKey: "s", region: "us-east-1",
				bucket: c.bucket, scope: s3SecretScope(c.bucket, ""), endpoint: c.endpoint, pathStyle: c.pathStyle,
			})
			if err != nil {
				t.Fatal(err)
			}
			if !strings.Contains(got, c.want) {
				t.Errorf("want %s in\n%s", c.want, got)
			}
		})
	}
}

// Both tiers carry their bucket into the secret, so the decision is made per
// tier: a primary on an IP endpoint and a cold tier on AWS get different styles.
func TestS3SecretParamsCarryTheTiersBucket(t *testing.T) {
	p := primaryS3SecretParams(&Config{S3Bucket: "hot", S3Endpoint: "http://10.0.0.5:9000"})
	if p.bucket != "hot" {
		t.Fatalf("primary secret params bucket = %q, want hot", p.bucket)
	}
}

// The cold tier's secret carries the cold bucket too.
func TestColdS3SecretURLStyleFollowsTheClient(t *testing.T) {
	hermeticAWSEnv(t)
	tmp := t.TempDir()
	db, err := New(&Config{MaxConnections: 2, MemoryLimit: "256MB", TempDirectory: tmp,
		LocalStorageRoot: tmp + "/d", ColdS3Bucket: "cold.b"}, zerolog.Nop())
	if err != nil {
		t.Skipf("New: %v", err)
	}
	defer db.Close()
	// A dotted bucket on a hostname endpoint: only the bucket makes the
	// client fall back to path-style, so this fails if the bucket is lost.
	if err := db.ConfigureS3(&S3Config{Region: "us-east-1", Bucket: "cold.b", Endpoint: "https://h.example.com",
		AccessKey: "AKIA", SecretKey: "sk"}); err != nil {
		t.Fatalf("ConfigureS3: %v", err)
	}
	var secret string
	if err := db.DB().QueryRow("SELECT secret_string FROM duckdb_secrets() WHERE name = ?", arcS3ColdSecretName).Scan(&secret); err != nil {
		t.Fatalf("read cold secret: %v", err)
	}
	if !strings.Contains(secret, "url_style=path") {
		t.Errorf("cold secret for a dotted bucket: want url_style=path, got %s", secret)
	}
}
