package api

import (
	"context"
	"crypto/tls"
	"net"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"github.com/valyala/fasthttp"
)

// idleServer starts a NewServer on ln (TLS when tlsCfg is set) with a short
// read timeout, logging to a buffer.
func idleServer(t *testing.T, tlsCfg *tls.Config) (*Server, string, *syncBuf) {
	t.Helper()
	buf := &syncBuf{}
	cfg := DefaultServerConfig()
	cfg.ReadTimeout = 300 * time.Millisecond
	s := NewServer(cfg, zerolog.New(buf).Level(zerolog.DebugLevel))
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var serveLn net.Listener = ln
	if tlsCfg != nil {
		serveLn = tls.NewListener(ln, tlsCfg)
	}
	go func() { _ = s.app.Listener(serveLn) }()
	t.Cleanup(func() { _ = s.app.Shutdown() })
	return s, ln.Addr().String(), buf
}

func errorLines(log string) int {
	n := 0
	for _, l := range strings.Split(log, "\n") {
		if strings.Contains(l, `"level":"error"`) && strings.Contains(l, "Request error") {
			n++
		}
	}
	return n
}

// waitIdle waits until the server counted want idle connections in total.
func waitIdle(t *testing.T, s *Server, wantTimeouts, wantResets uint64) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for s.idleTimeouts.Load() < wantTimeouts || s.idleResets.Load() < wantResets {
		if time.Now().After(deadline) {
			t.Fatalf("idle counts: timed_out=%d reset=%d, want %d, %d", s.idleTimeouts.Load(), s.idleResets.Load(), wantTimeouts, wantResets)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// A connection that sends nothing and times out, or resets, is counted and
// logged at Debug, not as an error-level 408/502 (#2094). A request that was
// under way (partial headers, a stalled body) keeps its Error line.
func TestIdleConnectionIsNotAnError(t *testing.T) {
	s, addr, buf := idleServer(t, nil)

	idle, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer idle.Close()
	reset, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	time.Sleep(50 * time.Millisecond)
	_ = reset.(*net.TCPConn).SetLinger(0) // close with RST, nothing sent
	_ = reset.Close()
	waitIdle(t, s, 1, 1)
	if n := errorLines(buf.String()); n != 0 {
		t.Fatalf("idle and reset connections logged %d Error lines:\n%s", n, buf.String())
	}
	if !strings.Contains(buf.String(), "Connection closed without sending a request") {
		t.Fatalf("no Debug line for the idle connection:\n%s", buf.String())
	}

	// Under way: the Error line stays.
	for _, send := range []string{
		"POST /api/v1/write HTTP/1.1\r\nHost: x\r\n",                                  // partial headers
		"POST /api/v1/write HTTP/1.1\r\nHost: x\r\nContent-Length: 100\r\n\r\nabcdef", // stalled body
	} {
		c, err := net.Dial("tcp", addr)
		if err != nil {
			t.Fatal(err)
		}
		_, _ = c.Write([]byte(send))
		defer c.Close()
	}
	deadline := time.Now().Add(5 * time.Second)
	for errorLines(buf.String()) < 2 {
		if time.Now().After(deadline) {
			t.Fatalf("partial headers and a stalled body logged %d Error lines, want 2:\n%s", errorLines(buf.String()), buf.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if s.idleTimeouts.Load() != 1 {
		t.Fatalf("a request under way was counted as idle: timed_out=%d", s.idleTimeouts.Load())
	}
}

// Over TLS: a client that completes the handshake and sends nothing, and one
// that never handshakes, are idle too.
func TestIdleTLSConnectionIsNotAnError(t *testing.T) {
	ts := httptest.NewTLSServer(nil) // only for its certificate
	cert := ts.TLS.Certificates
	ts.Close()
	s, addr, buf := idleServer(t, &tls.Config{Certificates: cert})

	hs, err := tls.Dial("tcp", addr, &tls.Config{InsecureSkipVerify: true})
	if err != nil {
		t.Fatal(err)
	}
	defer hs.Close()
	raw, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	waitIdle(t, s, 2, 0)
	if n := errorLines(buf.String()); n != 0 {
		t.Fatalf("idle TLS connections logged %d Error lines:\n%s", n, buf.String())
	}
	// A client that refuses the certificate is a configuration problem: it
	// keeps its Error line and is not counted (the alert it sends is a
	// net.Error too).
	if _, err := tls.Dial("tcp", addr, &tls.Config{ServerName: "arc.invalid"}); err == nil {
		t.Fatal("a verifying client accepted the test certificate")
	}
	deadline := time.Now().Add(5 * time.Second)
	for errorLines(buf.String()) < 1 {
		if time.Now().After(deadline) {
			t.Fatalf("a refused certificate logged no Error line:\n%s", buf.String())
		}
		time.Sleep(20 * time.Millisecond)
	}
	if got := s.idleResets.Load() + s.idleTimeouts.Load(); got != 2 {
		t.Fatalf("a refused certificate was counted as idle: %d counted, want 2", got)
	}
}

// The warner reports the delta once per interval, nothing when it is zero.
func TestWarnIdleConnections(t *testing.T) {
	buf := &syncBuf{}
	s := &Server{logger: zerolog.New(buf)}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go s.warnIdleConnections(ctx, 30*time.Millisecond)
	time.Sleep(80 * time.Millisecond)
	if strings.Contains(buf.String(), "without sending a request") {
		t.Fatalf("warned with nothing to report: %s", buf.String())
	}
	s.idleTimeouts.Add(300)
	s.idleResets.Add(2)
	deadline := time.Now().Add(2 * time.Second)
	for !strings.Contains(buf.String(), `"timed_out":300`) {
		if time.Now().After(deadline) {
			t.Fatalf("no warning with the delta: %s", buf.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !strings.Contains(buf.String(), `"reset":2`) {
		t.Fatalf("warning lacks the reset count: %s", buf.String())
	}
	// No second warning while nothing new happens.
	time.Sleep(150 * time.Millisecond)
	if n := strings.Count(buf.String(), "without sending a request"); n != 1 {
		t.Fatalf("warned %d times for one burst", n)
	}
	// A second burst reports only its own delta.
	s.idleTimeouts.Add(7)
	deadline = time.Now().Add(2 * time.Second)
	for !strings.Contains(buf.String(), `"timed_out":7`) {
		if time.Now().After(deadline) {
			t.Fatalf("second burst not reported as its own delta: %s", buf.String())
		}
		time.Sleep(10 * time.Millisecond)
	}
	if !strings.Contains(buf.String(), `"reset":0`) {
		t.Fatalf("second warning carried the first burst's resets: %s", buf.String())
	}
}

// neverUsed: an untracked connection or no tracker counts as used.
func TestConnTrackerNeverUsed(t *testing.T) {
	var nilT *connTracker
	if nilT.neverUsed(nil) {
		t.Fatal("nil tracker reported never used")
	}
	tr := newConnTracker()
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	if tr.neverUsed(a) {
		t.Fatal("untracked connection reported never used")
	}
	tr.connState(a, fasthttp.StateNew)
	if !tr.neverUsed(a) {
		t.Fatal("new connection not reported never used")
	}
}
