package storage

import (
	"bytes"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"net/http"
	"os"

	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
)

// LoadCACertPool reads a PEM CA bundle for an S3 store (storage.s3_ca_cert_file,
// tiered_storage.cold.s3_ca_cert_file, #2045; a backup or edge-sync relay
// target's s3_ca_cert_file, #2051) into a fresh pool.
//
// The file is the complete set of roots the store's clients trust: the pool
// does not start from the system roots, as neither AWS_CA_BUNDLE nor DuckDB's
// ca_cert_file does. For the storage tiers DuckDB reads the same file, so the
// check is strict where Go would be lenient: every block must be a
// CERTIFICATE that parses. Go's AppendCertsFromPEM skips a block it cannot
// parse and other block types (TRUSTED CERTIFICATE) while OpenSSL may load
// them, and the two clients would then trust different roots. Backup and
// relay targets (SDK only) take the same rule, so one bundle works for both.
//
// os.Stat, not Lstat: a Kubernetes secret mount is a symlink.
func LoadCACertPool(path string) (*x509.CertPool, error) {
	info, err := os.Stat(path)
	if err != nil {
		return nil, fmt.Errorf("CA bundle %s: %w", path, err)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("CA bundle %s is not a regular file", path)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("CA bundle %s: %w", path, err)
	}
	pool := x509.NewCertPool()
	n := 0
	for rest := data; ; {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			return nil, fmt.Errorf("CA bundle %s holds a %s PEM block; only CERTIFICATE blocks are accepted", path, block.Type)
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("CA bundle %s: certificate %d does not parse: %w", path, n+1, err)
		}
		pool.AddCert(cert)
		n++
	}
	if n == 0 {
		return nil, fmt.Errorf("CA bundle %s holds no PEM certificate", path)
	}
	// pem.Decode skips a block it cannot decode (broken base64) without an
	// error; a block Go skipped is one OpenSSL may read differently.
	if markers := bytes.Count(data, []byte("-----BEGIN ")); markers != n {
		return nil, fmt.Errorf("CA bundle %s holds %d PEM blocks but only %d decode", path, markers, n)
	}
	return pool, nil
}

// newS3HTTPClient is the S3 backend's bounded HTTP transport: it caps the
// idle-connection pool so per-connection HTTP/2 frame buffers and keep-alive
// metadata don't accumulate across long retention/delete sweeps. Proxy env
// vars apply (awshttp's default transport); so does AWS_CA_BUNDLE, which the
// SDK adds to the client it is given in LoadDefaultConfig.
//
// With a pool (s3_ca_cert_file, #2045) the transport trusts only it. The TLS
// config the SDK set up (FIPS-aware curve preferences included) is cloned and
// only RootCAs replaced. It is a client of its own, never the one given to
// LoadDefaultConfig, which the SDK extends with AWS_CA_BUNDLE: the store's
// client trusts exactly the file DuckDB's queries trust.
func newS3HTTPClient(pool *x509.CertPool) *awshttp.BuildableClient {
	return awshttp.NewBuildableClient().WithTransportOptions(func(t *http.Transport) {
		t.MaxIdleConns = s3MaxIdleConns
		t.MaxIdleConnsPerHost = s3MaxIdleConnsPerHost
		t.IdleConnTimeout = s3IdleConnTimeout
		if pool == nil {
			return
		}
		var tc *tls.Config
		if t.TLSClientConfig != nil {
			tc = t.TLSClientConfig.Clone()
		} else {
			tc = &tls.Config{MinVersion: tls.VersionTLS12}
		}
		tc.RootCAs = pool
		t.TLSClientConfig = tc
	})
}
