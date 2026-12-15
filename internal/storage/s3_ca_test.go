package storage

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// writePEM writes the given certificates as one PEM bundle and returns its path.
func writePEM(t *testing.T, dir, name string, certs ...[]byte) string {
	t.Helper()
	var b strings.Builder
	for _, c := range certs {
		_ = pem.Encode(&b, &pem.Block{Type: "CERTIFICATE", Bytes: c})
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(b.String()), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// otherCA is a self-signed CA certificate unrelated to httptest's. Every
// httptest TLS server serves the same built-in certificate, so a second
// server is not a second CA.
func otherCA(t *testing.T) []byte {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(2045),
		Subject:               pkix.Name{CommonName: "unrelated test CA"},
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
	return der
}

// tlsS3 is an HTTPS "S3" holding bucket b and no object: once the TLS
// handshake is trusted, Exists answers false with no error.
func tlsS3(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/b" || r.URL.Path == "/b/" {
			return // HeadBucket: the bucket exists
		}
		w.WriteHeader(http.StatusNotFound)
	}))
	t.Cleanup(srv.Close)
	return srv
}

func TestLoadCACertPool(t *testing.T) {
	dir := t.TempDir()
	a := tlsS3(t)
	good := writePEM(t, dir, "two.pem", a.Certificate().Raw, otherCA(t))
	if _, err := LoadCACertPool(good); err != nil {
		t.Fatalf("two-certificate bundle: %v", err)
	}

	// A Kubernetes secret mount is a symlink to ..data/<key>.
	link := filepath.Join(dir, "link.pem")
	if err := os.Symlink(good, link); err != nil {
		t.Fatal(err)
	}
	if _, err := LoadCACertPool(link); err != nil {
		t.Fatalf("symlinked bundle: %v", err)
	}

	write := func(name, body string) string {
		p := filepath.Join(dir, name)
		if err := os.WriteFile(p, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		return p
	}
	var keyOnly, trusted, corrupt strings.Builder
	_ = pem.Encode(&keyOnly, &pem.Block{Type: "PRIVATE KEY", Bytes: []byte("k")})
	_ = pem.Encode(&trusted, &pem.Block{Type: "TRUSTED CERTIFICATE", Bytes: a.Certificate().Raw})
	_ = pem.Encode(&corrupt, &pem.Block{Type: "CERTIFICATE", Bytes: a.Certificate().Raw})
	_ = pem.Encode(&corrupt, &pem.Block{Type: "CERTIFICATE", Bytes: []byte("not der")})
	// Broken base64 inside BEGIN/END: pem.Decode skips the block silently.
	badBase64 := "-----BEGIN CERTIFICATE-----\n!!!not base64!!!\n-----END CERTIFICATE-----\n" + string(pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: a.Certificate().Raw}))

	for name, path := range map[string]string{
		"missing":             filepath.Join(dir, "nope.pem"),
		"directory":           dir,
		"empty":               write("empty.pem", ""),
		"not PEM":             write("text.pem", "hello\n"),
		"key only":            write("key.pem", keyOnly.String()),
		"TRUSTED CERTIFICATE": write("trusted.pem", trusted.String()),
		"one corrupt block":   write("corrupt.pem", corrupt.String()),
		"undecodable block":   write("badb64.pem", badBase64),
	} {
		if _, err := LoadCACertPool(path); err == nil {
			t.Errorf("%s: accepted, want an error", name)
		}
	}
}

func newTestS3(t *testing.T, endpoint, caFile string) *S3Backend {
	t.Helper()
	b, err := NewS3Backend(&S3Config{
		Bucket:     "b",
		Region:     "us-east-1",
		Endpoint:   endpoint,
		AccessKey:  "k",
		SecretKey:  "s",
		PathStyle:  true,
		CACertFile: caFile,
	}, zerolog.Nop())
	if err != nil {
		t.Fatalf("NewS3Backend: %v", err)
	}
	return b
}

func isCertErr(err error) bool {
	var ce *tls.CertificateVerificationError
	return errors.As(err, &ce)
}

// The store's client trusts exactly s3_ca_cert_file (#2045): the endpoint's
// own CA is trusted with the key and not without, and a key naming another
// CA is not widened by AWS_CA_BUNDLE naming the right one, which is what
// DuckDB's ca_cert_file does for queries.
func TestS3BackendTrustsExactlyCACertFile(t *testing.T) {
	dir := t.TempDir()
	srv := tlsS3(t)
	right := writePEM(t, dir, "right.pem", srv.Certificate().Raw)
	wrong := writePEM(t, dir, "wrong.pem", otherCA(t))
	ctx := context.Background()

	t.Run("no key, no AWS_CA_BUNDLE: untrusted", func(t *testing.T) {
		t.Setenv("AWS_CA_BUNDLE", "")
		b := newTestS3(t, srv.URL, "")
		// The startup probe names the setting, not "create the bucket" (#2051).
		var buf strings.Builder
		if _, err := NewS3Backend(&S3Config{Bucket: "b", Region: "us-east-1", Endpoint: srv.URL, AccessKey: "k", SecretKey: "s", PathStyle: true},
			zerolog.New(&buf)); err != nil {
			t.Fatal(err)
		}
		if !strings.Contains(buf.String(), "s3_ca_cert_file") || strings.Contains(buf.String(), "may need to create it") {
			t.Errorf("startup log for an untrusted CA: %s", buf.String())
		}
		if _, err := b.Exists(ctx, "x"); !isCertErr(err) {
			t.Fatalf("Exists err = %v, want a certificate verification error", err)
		}
		if b.ClientSettings().StoreHTTPClient != nil {
			t.Fatal("StoreHTTPClient set without the key")
		}
	})
	t.Run("key: trusted", func(t *testing.T) {
		t.Setenv("AWS_CA_BUNDLE", "")
		b := newTestS3(t, srv.URL, right)
		if ok, err := b.Exists(ctx, "x"); err != nil || ok {
			t.Fatalf("Exists = %v, %v; want false, nil", ok, err)
		}
		if b.ClientSettings().StoreHTTPClient == nil {
			t.Fatal("StoreHTTPClient nil with the key: the Iceberg FileIO would not trust the bundle")
		}
		if !strings.Contains(b.ConfigJSON(), `"ca_cert_file":"`+right+`"`) {
			t.Fatalf("ConfigJSON %s does not carry ca_cert_file", b.ConfigJSON())
		}
	})
	t.Run("AWS_CA_BUNDLE alone still trusted", func(t *testing.T) {
		t.Setenv("AWS_CA_BUNDLE", right)
		b := newTestS3(t, srv.URL, "")
		if _, err := b.Exists(ctx, "x"); err != nil {
			t.Fatalf("Exists err = %v, want the env bundle honoured as before", err)
		}
	})
	t.Run("key naming another CA is not widened by AWS_CA_BUNDLE", func(t *testing.T) {
		t.Setenv("AWS_CA_BUNDLE", right)
		b := newTestS3(t, srv.URL, wrong)
		if _, err := b.Exists(ctx, "x"); !isCertErr(err) {
			t.Fatalf("Exists err = %v, want a certificate verification error", err)
		}
	})
	t.Run("unusable key fails construction", func(t *testing.T) {
		_, err := NewS3Backend(&S3Config{Bucket: "b", Endpoint: srv.URL, AccessKey: "k", SecretKey: "s", PathStyle: true,
			CACertFile: filepath.Join(dir, "missing.pem")}, zerolog.Nop())
		if err == nil || !strings.Contains(err.Error(), "s3_ca_cert_file") {
			t.Fatalf("err = %v, want an s3_ca_cert_file error", err)
		}
	})
}
