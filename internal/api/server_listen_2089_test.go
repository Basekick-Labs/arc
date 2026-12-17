package api

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"io"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// server.max_connections reaches fasthttp as Concurrency; 0 keeps Fiber's
// default (#2089).
func TestAppConfigMaxConnections(t *testing.T) {
	cfg := DefaultServerConfig()
	if got := appConfig(cfg, zerolog.Nop()).Concurrency; got != 0 {
		t.Fatalf("default Concurrency = %d, want 0 (Fiber's default)", got)
	}
	if got := fiber.New(appConfig(cfg, zerolog.Nop())).Config().Concurrency; got != fiber.DefaultConcurrency {
		t.Fatalf("effective default Concurrency = %d, want %d", got, fiber.DefaultConcurrency)
	}
	cfg.MaxConnections = 100
	if got := fiber.New(appConfig(cfg, zerolog.Nop())).Config().Concurrency; got != 100 {
		t.Fatalf("Concurrency = %d, want 100", got)
	}
}

func writeSelfSignedCert(t *testing.T) (certFile, keyFile string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "127.0.0.1"},
		IPAddresses:  []net.IP{net.ParseIP("127.0.0.1")},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	kb, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	certFile, keyFile = filepath.Join(dir, "cert.pem"), filepath.Join(dir, "key.pem")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: kb}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

// The standard TLS listener Arc now builds in place of Fiber's ListenTLS
// serves HTTPS with Fiber's settings (TLS 1.2 minimum), over a retryListener.
func TestStandardTLSListenerServesHTTPS(t *testing.T) {
	certFile, keyFile := writeSelfSignedCert(t)
	cfg := DefaultServerConfig()
	cfg.TLSEnabled, cfg.TLSCertFile, cfg.TLSKeyFile = true, certFile, keyFile
	s := NewServer(cfg, zerolog.Nop())
	s.app.Get("/probe-2089", func(c *fiber.Ctx) error { return c.SendString(c.Protocol()) })

	ln, err := s.standardTLSListener("127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = s.app.Listener(ln) }()
	t.Cleanup(func() { _ = s.app.Shutdown() })

	client := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true, MaxVersion: tls.VersionTLS12}, //nolint:gosec // test cert
	}}
	resp, err := client.Get("https://" + ln.Addr().String() + "/probe-2089")
	if err != nil {
		t.Fatalf("HTTPS request: %v", err)
	}
	defer resp.Body.Close()
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != 200 || string(body) != "https" {
		t.Fatalf("got %d %q, want 200 \"https\"", resp.StatusCode, body)
	}

	old := &tls.Config{InsecureSkipVerify: true, MaxVersion: tls.VersionTLS11} //nolint:gosec // test
	if c, err := tls.Dial("tcp", ln.Addr().String(), old); err == nil {
		c.Close()
		t.Fatal("a TLS 1.1 handshake succeeded; Fiber's minimum is TLS 1.2")
	}

	if _, err := (&Server{tlsCert: "", tlsKey: keyFile}).standardTLSListener("127.0.0.1:0"); err == nil {
		t.Fatal("no error without a cert path")
	}
}

// Over server.max_connections, plain HTTP is answered 503 and the refusal is
// logged; under it, requests are served.
func TestMaxConnectionsRefusesOverTheCapAndWarns(t *testing.T) {
	cfg := DefaultServerConfig()
	cfg.MaxConnections = 2
	var buf logSink2089
	s := NewServer(cfg, zerolog.New(&buf))
	s.app.Get("/probe-2089", func(c *fiber.Ctx) error { return c.SendString("ok") })
	ln, err := s.listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	go func() { _ = s.app.Listener(ln) }()
	t.Cleanup(func() { _ = s.app.Shutdown() })

	request := func() (string, error) {
		c, err := net.DialTimeout("tcp4", addr, 2*time.Second)
		if err != nil {
			return "", err
		}
		defer c.Close()
		_ = c.SetDeadline(time.Now().Add(5 * time.Second))
		if _, err := c.Write([]byte("GET /probe-2089 HTTP/1.1\r\nHost: x\r\nConnection: close\r\n\r\n")); err != nil {
			return "", err
		}
		b, _ := io.ReadAll(c)
		return string(b), nil
	}
	if got, err := request(); err != nil || !strings.Contains(got, "200 OK") {
		t.Fatalf("under the cap: %q, %v", got, err)
	}

	// Idle connections take the slots. Add them until a request is refused:
	// fasthttp returns a worker to its pool only after the connection it
	// served is closed, so the first idle dial may not reuse that worker.
	var got string
	for i := 0; i < 10 && !strings.Contains(got, "503"); i++ {
		c, err := net.DialTimeout("tcp4", addr, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { c.Close() })
		time.Sleep(50 * time.Millisecond)
		if got, err = request(); err != nil {
			t.Fatal(err)
		}
	}
	if !strings.Contains(got, "503") || !strings.Contains(got, "Concurrency limit exceeded") {
		t.Fatalf("over the cap: %q, want 503 Concurrency limit exceeded", got)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	go s.warnRejectedConnections(ctx, 10*time.Millisecond)
	for !strings.Contains(buf.String(), "Refused HTTP connections over server.max_connections") {
		if ctx.Err() != nil {
			t.Fatalf("no refusal warning; log:\n%s", buf.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !strings.Contains(buf.String(), `"max_connections":2`) {
		t.Errorf("warning lacks the limit: %s", buf.String())
	}
}

// Shutdown while the listener waits out exhaustion ends Serve promptly and
// cleanly: Close wakes the backoff, and net.ErrClosed is fasthttp's clean
// stop.
func TestShutdownDuringAcceptBackoff(t *testing.T) {
	inner := newScripted(t)
	l := newRetryListener(inner, zerolog.Nop())
	errs := make([]error, 100)
	for i := range errs {
		errs[i] = acceptErr(syscall.EMFILE)
	}
	inner.push(errs...)
	app := fiber.New(fiber.Config{DisableStartupMessage: true})
	served := make(chan error, 1)
	go func() { served <- app.Listener(l) }()
	time.Sleep(1500 * time.Millisecond) // into the 1 s-capped backoff
	start := time.Now()
	if err := app.ShutdownWithTimeout(5 * time.Second); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	select {
	case err := <-served:
		if err != nil {
			t.Fatalf("Listener returned %v, want nil (a clean stop)", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Listener still running 5 s after Shutdown")
	}
	if d := time.Since(start); d > 500*time.Millisecond {
		t.Errorf("Shutdown took %v during the backoff; Close should wake it", d)
	}
}

type logSink2089 struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (b *logSink2089) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.Write(p)
}

func (b *logSink2089) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.b.String()
}
