package database

import (
	"encoding/pem"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// tlsParquetS3 is an HTTPS path-style "S3" serving one parquet file of ten
// rows at /<bucket>/t.parquet (HEAD and ranged GET; the signature is not
// checked), and the path of a PEM file holding its certificate.
func tlsParquetS3(t *testing.T, bucket string) (*httptest.Server, string) {
	t.Helper()
	dir := t.TempDir()
	file := filepath.Join(dir, "t.parquet")
	// The sandbox allows TempDirectory: the fixture is written there.
	db, err := New(&Config{MaxConnections: 1, MemoryLimit: "256MB", TempDirectory: dir}, zerolog.Nop())
	if err != nil {
		t.Skipf("New: %v", err)
	}
	if _, err := db.DB().Exec("COPY (SELECT range AS i FROM range(10)) TO '" + escapeSQLString(file) + "' (FORMAT parquet)"); err != nil {
		db.Close()
		t.Fatalf("write fixture: %v", err)
	}
	db.Close()
	data, err := os.ReadFile(file)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/"+bucket+"/t.parquet" {
			http.NotFound(w, r)
			return
		}
		http.ServeContent(w, r, "t.parquet", time.Unix(0, 0), strings.NewReader(string(data)))
	}))
	t.Cleanup(srv.Close)
	ca := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(ca, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srv.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	return srv, ca
}

// storage.s3_ca_cert_file reaches DuckDB's queries (#2045): a primary S3 store
// behind a private CA is read with the key and refused without it, with the
// sandbox on.
func TestS3CACertFile_PrimaryQueries(t *testing.T) {
	hermeticAWSEnv(t)
	clearS3EndpointEnv(t)
	for _, tc := range []struct {
		name   string
		withCA bool
	}{{"no key: untrusted", false}, {"key: trusted", true}} {
		t.Run(tc.name, func(t *testing.T) {
			srv, ca := tlsParquetS3(t, "hotb")
			cfg := &Config{
				MaxConnections: 2, MemoryLimit: "256MB", TempDirectory: t.TempDir(),
				S3IsPrimaryBackend: true, S3Bucket: "hotb", S3Region: "us-east-1",
				S3AccessKey: "k", S3SecretKey: "s",
				S3Endpoint: srv.URL, S3PathStyle: true,
			}
			if tc.withCA {
				cfg.S3CACertFile = ca
			}
			db, err := New(cfg, zerolog.Nop())
			if err != nil {
				t.Fatalf("New: %v", err)
			}
			defer db.Close()
			var n int
			err = db.DB().QueryRow("SELECT count(*) FROM read_parquet('s3://hotb/t.parquet')").Scan(&n)
			if !tc.withCA {
				if err == nil || !strings.Contains(err.Error(), "SSL") {
					t.Fatalf("read without the key: n=%d err=%v, want a certificate error", n, err)
				}
				return
			}
			if err != nil || n != 10 {
				t.Fatalf("read with the key: n=%d err=%v, want 10 rows", n, err)
			}
			var got string
			want, _ := filepath.EvalSymlinks(ca) // DuckDB stores it resolved
			if err := db.DB().QueryRow("SELECT current_setting('ca_cert_file')::VARCHAR").Scan(&got); err != nil || got != filepath.ToSlash(want) {
				t.Fatalf("ca_cert_file = %q (%v), want %q", got, err, ca)
			}
		})
	}
}

// A bundle that vanished between config.Load and the DuckDB setup fails
// startup here, not every query later (DuckDB accepts a missing path).
func TestS3CACertFile_MissingAtConfigureFails(t *testing.T) {
	hermeticAWSEnv(t)
	clearS3EndpointEnv(t)
	_, err := New(&Config{
		MaxConnections: 1, MemoryLimit: "256MB", TempDirectory: t.TempDir(),
		ColdS3Bucket: "coldb", S3CACertFile: filepath.Join(t.TempDir(), "gone.pem"),
	}, zerolog.Nop())
	if err == nil || !strings.Contains(err.Error(), "s3_ca_cert_file") {
		t.Fatalf("New err = %v, want an s3_ca_cert_file error", err)
	}
}

// The cold tier's secret is created after the lockdown (ConfigureS3), on a
// node whose primary is not S3: the setting made at startup covers it.
func TestS3CACertFile_ColdQueriesAfterLockdown(t *testing.T) {
	hermeticAWSEnv(t)
	clearS3EndpointEnv(t)
	srv, ca := tlsParquetS3(t, "coldb")
	db, err := New(&Config{
		MaxConnections: 2, MemoryLimit: "256MB", TempDirectory: t.TempDir(),
		ColdS3Bucket: "coldb", S3CACertFile: ca,
	}, zerolog.Nop())
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	defer db.Close()
	if err := db.ConfigureS3(&S3Config{
		Region: "us-east-1", Endpoint: srv.URL, AccessKey: "k", SecretKey: "s",
		PathStyle: true, Bucket: "coldb",
	}); err != nil {
		t.Fatalf("ConfigureS3: %v", err)
	}
	var n int
	if err := db.DB().QueryRow("SELECT count(*) FROM read_parquet('s3://coldb/t.parquet')").Scan(&n); err != nil || n != 10 {
		t.Fatalf("cold read: n=%d err=%v, want 10 rows", n, err)
	}
}
