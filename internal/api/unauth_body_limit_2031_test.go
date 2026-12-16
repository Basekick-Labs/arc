package api

import (
	"bufio"
	"context"
	"fmt"
	"net"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/cluster/security"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
	"github.com/valyala/fasthttp"
	"github.com/valyala/fasthttp/fasthttputil"
)

const (
	gateLimit      = 64 << 10
	gateMaxPayload = 8 << 20
	gateWritePath  = "/api/v1/write/line-protocol"
)

// gateRig is a server built as NewServer builds it, with the auth middleware
// and a write route, on an in-memory listener.
type gateRig struct {
	srv     *Server
	ln      *fasthttputil.InmemoryListener
	token   string
	handled atomic.Int32
	lastLen atomic.Int64
}

func newGateRig(t *testing.T, limit int64, tlsEnabled bool) *gateRig {
	t.Helper()
	cfg := DefaultServerConfig()
	cfg.MaxPayloadSize = gateMaxPayload
	cfg.TLSEnabled = tlsEnabled // headers only: the listener stays plain
	srv := NewServer(cfg, zerolog.Nop())
	am, err := auth.NewAuthManager(filepath.Join(t.TempDir(), "auth.db"), time.Minute, 100, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = am.Close() })
	tok, err := am.CreateToken(context.Background(), "w", "", "write", nil)
	if err != nil {
		t.Fatal(err)
	}
	r := &gateRig{srv: srv, ln: fasthttputil.NewInmemoryListener(), token: tok}
	srv.app.Use(auth.NewMiddleware(auth.MiddlewareConfig{AuthManager: am}))
	srv.app.Post(gateWritePath, func(c *fiber.Ctx) error {
		r.handled.Add(1)
		r.lastLen.Store(int64(len(c.Body())))
		return c.SendStatus(fiber.StatusNoContent)
	})
	if limit > 0 && !srv.EnableUnauthenticatedBodyLimit(limit, am, nil) {
		t.Fatal("not installed")
	}
	go func() { _ = srv.app.Listener(r.ln) }()
	t.Cleanup(func() { _ = srv.app.Shutdown(); _ = r.ln.Close() })
	return r
}

// send writes raw (a request, or several pipelined) and reads up to n
// responses; a read error ends the list.
func (r *gateRig) send(t *testing.T, raw string, n int) []*fasthttp.Response {
	t.Helper()
	c, err := r.ln.Dial()
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	go func() { _, _ = c.Write([]byte(raw)) }()
	br := bufio.NewReader(c)
	var out []*fasthttp.Response
	for i := 0; i < n; i++ {
		resp := &fasthttp.Response{}
		if err := resp.Read(br); err != nil {
			break
		}
		out = append(out, resp)
	}
	return out
}

func post(headers string, contentLength int, body string) string {
	return fmt.Sprintf("POST %s HTTP/1.1\r\nHost: a\r\n%sContent-Length: %d\r\n\r\n%s", gateWritePath, headers, contentLength, body)
}

func chunked(headers string, size int) string {
	return fmt.Sprintf("POST %s HTTP/1.1\r\nHost: a\r\n%sTransfer-Encoding: chunked\r\n\r\n%x\r\n%s\r\n0\r\n\r\n", gateWritePath, headers, size, strings.Repeat("x", size))
}

func one(t *testing.T, rs []*fasthttp.Response) *fasthttp.Response {
	t.Helper()
	if len(rs) == 0 {
		t.Fatal("no response")
	}
	return rs[0]
}

// With the key off nothing is installed: fasthttp's hook is nil and the
// server's ErrorHandler is still Fiber's, the same function as on main.
func TestUnauthBodyLimitOffInstallsNothing(t *testing.T) {
	srv := NewServer(&ServerConfig{MaxPayloadSize: gateMaxPayload}, zerolog.Nop())
	before := reflect.ValueOf(srv.app.Server().ErrorHandler).Pointer()
	am := &fakeGateAuth{}
	for name, limit := range map[string]int64{"zero": 0, "negative": -1, "at max": gateMaxPayload, "above max": gateMaxPayload + 1} {
		if srv.EnableUnauthenticatedBodyLimit(limit, am, nil) {
			t.Fatalf("%s: installed", name)
		}
	}
	if srv.EnableUnauthenticatedBodyLimit(gateLimit, nil, nil) {
		t.Fatal("installed without an auth manager")
	}
	if srv.app.Server().HeaderReceived != nil {
		t.Fatal("HeaderReceived set with the key off")
	}
	if after := reflect.ValueOf(srv.app.Server().ErrorHandler).Pointer(); after != before {
		t.Fatal("ErrorHandler replaced with the key off")
	}
	// The unchanged handler is not the gate's: a body over the gate's limit
	// with a Content-Length within max_payload_size, which the gate would
	// answer 401, gets Fiber's 413. (NewServer wraps Fiber's handler for
	// idle connections since #2094, so a pointer comparison with a fresh
	// Fiber app no longer applies.)
	ctx := &fasthttp.RequestCtx{}
	ctx.Request.Header.SetContentLength(gateLimit * 4)
	srv.app.Server().ErrorHandler(ctx, fasthttp.ErrBodyTooLarge)
	if got := ctx.Response.StatusCode(); got != fiber.StatusRequestEntityTooLarge {
		t.Fatalf("key off: an over-limit body answered %d, want 413", got)
	}
}

func TestUnauthBodyLimitRefusesBeforeReading(t *testing.T) {
	r := newGateRig(t, gateLimit, false)
	big := gateLimit * 4

	t.Run("no token, headers only", func(t *testing.T) {
		// Only the header is sent: an answer proves no body was waited for.
		resp := one(t, r.send(t, post("", gateMaxPayload, ""), 1))
		if resp.StatusCode() != 401 || !strings.Contains(string(resp.Body()), "Authentication required") || !resp.ConnectionClose() {
			t.Fatalf("got %d %q close=%v", resp.StatusCode(), resp.Body(), resp.ConnectionClose())
		}
	})
	t.Run("invalid token", func(t *testing.T) {
		resp := one(t, r.send(t, post("Authorization: Bearer nope\r\n", big, ""), 1))
		if resp.StatusCode() != 401 || !strings.Contains(string(resp.Body()), "Invalid or expired token") {
			t.Fatalf("got %d %q", resp.StatusCode(), resp.Body())
		}
	})
	t.Run("expect 100-continue", func(t *testing.T) {
		resp := one(t, r.send(t, fmt.Sprintf("POST %s HTTP/1.1\r\nHost: a\r\nExpect: 100-continue\r\nContent-Length: %d\r\n\r\n", gateWritePath, big), 1))
		if resp.StatusCode() != 401 {
			t.Fatalf("got %d %q", resp.StatusCode(), resp.Body())
		}
	})
	t.Run("chunked without a token is today's 413", func(t *testing.T) {
		resp := one(t, r.send(t, chunked("", big), 1))
		if resp.StatusCode() != 413 {
			t.Fatalf("got %d %q", resp.StatusCode(), resp.Body())
		}
	})
	if n := r.handled.Load(); n != 0 {
		t.Fatalf("handler reached %d times by refused requests", n)
	}

	t.Run("small body without a token meets the middleware", func(t *testing.T) {
		resp := one(t, r.send(t, post("", 4, "abcd"), 1))
		if resp.StatusCode() != 401 || !strings.Contains(string(resp.Body()), "Authentication required") || resp.ConnectionClose() {
			t.Fatalf("got %d %q close=%v", resp.StatusCode(), resp.Body(), resp.ConnectionClose())
		}
	})

	body := strings.Repeat("y", big)
	for name, raw := range map[string]string{
		"bearer":    post("Authorization: Bearer "+r.token+"\r\n", big, body),
		"token":     post("Authorization: Token "+r.token+"\r\n", big, body),
		"x-api-key": post("X-Api-Key: "+r.token+"\r\n", big, body),
		"p":         strings.Replace(post("", big, body), gateWritePath, gateWritePath+"?u=x&p="+r.token, 1),
		"chunked":   chunked("Authorization: Bearer "+r.token+"\r\n", big),
	} {
		t.Run("valid "+name, func(t *testing.T) {
			before := r.handled.Load()
			resp := one(t, r.send(t, raw, 1))
			if resp.StatusCode() != 204 || r.handled.Load() != before+1 || r.lastLen.Load() != int64(big) {
				t.Fatalf("got %d, handled %d, body %d", resp.StatusCode(), r.handled.Load()-before, r.lastLen.Load())
			}
		})
	}

	t.Run("authenticated over max_payload_size is today's 413", func(t *testing.T) {
		resp := one(t, r.send(t, post("Authorization: Bearer "+r.token+"\r\n", gateMaxPayload+1, ""), 1))
		if resp.StatusCode() != 413 {
			t.Fatalf("got %d %q", resp.StatusCode(), resp.Body())
		}
	})
	t.Run("keep-alive: authenticated then not", func(t *testing.T) {
		rs := r.send(t, post("Authorization: Bearer "+r.token+"\r\n", big, body)+post("", big, body), 2)
		if len(rs) != 2 || rs[0].StatusCode() != 204 || rs[1].StatusCode() != 401 {
			t.Fatalf("got %d responses", len(rs))
		}
	})
	t.Run("keep-alive: not, then authenticated", func(t *testing.T) {
		rs := r.send(t, post("", 4, "abcd")+post("Authorization: Bearer "+r.token+"\r\n", big, body), 2)
		if len(rs) != 2 || rs[0].StatusCode() != 401 || rs[1].StatusCode() != 204 {
			t.Fatalf("got %d responses", len(rs))
		}
	})
}

// The diverted 401 carries what the middleware stack's own 401 carries: the
// status, body, content type, CORS and security headers.
func TestUnauthRefusalHeadersMatchMiddleware(t *testing.T) {
	for _, tlsOn := range []bool{false, true} {
		for _, origin := range []string{"", "Origin: https://app.example\r\n"} {
			r := newGateRig(t, gateLimit, tlsOn)
			for _, auth := range []string{"", "Authorization: Bearer nope\r\n"} {
				mw := one(t, r.send(t, post(origin+auth, 4, "abcd"), 1))         // answered by the auth middleware
				gate := one(t, r.send(t, post(origin+auth, gateLimit+1, ""), 1)) // refused at header time
				if mw.StatusCode() != gate.StatusCode() || string(mw.Body()) != string(gate.Body()) {
					t.Fatalf("tls %v origin %q auth %q: middleware %d %q, gate %d %q", tlsOn, origin, auth, mw.StatusCode(), mw.Body(), gate.StatusCode(), gate.Body())
				}
				headers := func(resp *fasthttp.Response) map[string]string {
					m := map[string]string{}
					resp.Header.VisitAll(func(k, v []byte) {
						switch string(k) {
						case "Date", "Content-Length", "Connection":
						default:
							m[string(k)] = string(v)
						}
					})
					return m
				}
				if a, b := headers(mw), headers(gate); !reflect.DeepEqual(a, b) {
					t.Fatalf("tls %v origin %q auth %q:\nmiddleware %v\ngate       %v", tlsOn, origin, auth, a, b)
				}
			}
		}
	}
}

// fakeGateAuth accepts the token "good" and the forwarded token ID 7.
type fakeGateAuth struct{ panics bool }

func (f *fakeGateAuth) VerifyToken(token string) *auth.TokenInfo {
	if f.panics {
		panic("boom")
	}
	if token == "good" {
		return &auth.TokenInfo{ID: 1}
	}
	return nil
}

func (f *fakeGateAuth) TokenForForward(id int64, fp string) *auth.TokenInfo {
	if id == 7 && fp == "fp" {
		return &auth.TokenInfo{ID: 7}
	}
	return nil
}

// fakePeeker treats any X-Arc-Forward-Node header as a forwarded identity,
// valid when it says "ok", and counts its calls.
type fakePeeker struct {
	tok   cluster.ForwardToken
	calls int
}

func (p *fakePeeker) PeekForwardIdentity(values cluster.ForwardIdentityHeaderValues, method, requestURI string) (bool, cluster.ForwardToken, error) {
	p.calls++
	v := values(security.HeaderForwardNode)
	if len(v) == 0 {
		return false, cluster.ForwardToken{}, nil
	}
	if v[0] != "ok" {
		return true, cluster.ForwardToken{}, security.ErrForwardIdentity
	}
	return true, p.tok, nil
}

func gateHeader(t *testing.T, raw string) *fasthttp.RequestHeader {
	t.Helper()
	h := &fasthttp.RequestHeader{}
	if err := h.Read(bufio.NewReader(strings.NewReader(raw))); err != nil {
		t.Fatal(err)
	}
	return h
}

// The header-time check decides as the auth middleware decides: in a
// cluster a forwarded identity alone, on a forwardable route, for a token
// this node knows; otherwise the token.
func TestUnauthBodyGateCredential(t *testing.T) {
	fwdHdr := security.HeaderForwardNode
	cases := []struct {
		name  string
		fwd   bool
		tok   cluster.ForwardToken
		raw   string
		valid bool
	}{
		{"token", false, cluster.ForwardToken{}, "POST /write HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer good\r\n\r\n", true},
		{"bad token", false, cluster.ForwardToken{}, "POST /write HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer bad\r\n\r\n", false},
		{"no token", false, cluster.ForwardToken{}, "POST /write HTTP/1.1\r\nHost: a\r\n\r\n", false},
		{"forward headers outside a cluster: token decides", false, cluster.ForwardToken{}, "POST /write HTTP/1.1\r\nHost: a\r\n" + fwdHdr + ": ok\r\nAuthorization: Bearer good\r\n\r\n", true},
		{"forwarded", true, cluster.ForwardToken{ID: 7, Fingerprint: "fp"}, "POST /write HTTP/1.1\r\nHost: a\r\n" + fwdHdr + ": ok\r\n\r\n", true},
		{"forwarded, mac bad, token good", true, cluster.ForwardToken{ID: 7, Fingerprint: "fp"}, "POST /write HTTP/1.1\r\nHost: a\r\n" + fwdHdr + ": bad\r\nAuthorization: Bearer good\r\n\r\n", false},
		{"forwarded without a caller", true, cluster.ForwardToken{}, "POST /write HTTP/1.1\r\nHost: a\r\n" + fwdHdr + ": ok\r\n\r\n", false},
		{"forwarded, unknown token", true, cluster.ForwardToken{ID: 7, Fingerprint: "other"}, "POST /write HTTP/1.1\r\nHost: a\r\n" + fwdHdr + ": ok\r\n\r\n", false},
		{"forwarded, route not forwardable", true, cluster.ForwardToken{ID: 7, Fingerprint: "fp"}, "POST /api/v1/auth/tokens HTTP/1.1\r\nHost: a\r\n" + fwdHdr + ": ok\r\n\r\n", false},
		{"forwarded, dot segments cleaned", true, cluster.ForwardToken{ID: 7, Fingerprint: "fp"}, "POST /x/../write HTTP/1.1\r\nHost: a\r\n" + fwdHdr + ": ok\r\n\r\n", true},
		{"cluster, no forward headers: token", true, cluster.ForwardToken{}, "POST /write HTTP/1.1\r\nHost: a\r\nX-Api-Key: good\r\n\r\n", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			g := &unauthBodyGate{limit: gateLimit, maxPayloadSize: gateMaxPayload, am: &fakeGateAuth{}}
			if tc.fwd {
				g.fwd = &fakePeeker{tok: tc.tok}
			}
			if got := g.validCredential(gateHeader(t, tc.raw)); got != tc.valid {
				t.Fatalf("valid = %v, want %v", got, tc.valid)
			}
		})
	}
}

// Requests whose body is within the limit, or that have none, are not
// checked at all; a panicking check fails closed.
func TestUnauthBodyGateHeaderReceived(t *testing.T) {
	peeker := &fakePeeker{}
	l := zerolog.Nop()
	g := &unauthBodyGate{limit: 16, maxPayloadSize: gateMaxPayload, am: &fakeGateAuth{panics: true}, fwd: peeker, panicLog: &l}
	for _, raw := range []string{
		"GET /q HTTP/1.1\r\nHost: a\r\n\r\n",
		"POST /write HTTP/1.1\r\nHost: a\r\nContent-Length: 16\r\n\r\n",
	} {
		if rc := g.headerReceived(gateHeader(t, raw)); rc != (fasthttp.RequestConfig{}) {
			t.Fatalf("%q: %+v, want the default", raw, rc)
		}
	}
	if peeker.calls != 0 {
		t.Fatal("a request within the limit was checked")
	}
	for _, raw := range []string{
		"POST /write HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer good\r\nContent-Length: 17\r\n\r\n",
		"POST /write HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer good\r\nTransfer-Encoding: chunked\r\n\r\n",
	} {
		if rc := g.headerReceived(gateHeader(t, raw)); rc.MaxRequestBodySize != 16 {
			t.Fatalf("%q: a panicking check gave %+v, want the limit", raw, rc)
		}
	}
	g.am = &fakeGateAuth{}
	if rc := g.headerReceived(gateHeader(t, "POST /write HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer good\r\nContent-Length: 17\r\n\r\n")); rc != (fasthttp.RequestConfig{}) {
		t.Fatalf("valid token: %+v", rc)
	}
	if rc := g.headerReceived(gateHeader(t, "POST /write HTTP/1.1\r\nHost: a\r\nContent-Length: 17\r\n\r\n")); rc.MaxRequestBodySize != 16 {
		t.Fatalf("no token: %+v", rc)
	}
}

var _ net.Listener = (*fasthttputil.InmemoryListener)(nil)

// What the hook costs a request with the key on: nothing past a Content-Length
// read for a small body; one VerifyToken (a cache hit) for a large one.
func BenchmarkUnauthBodyLimitHook(b *testing.B) {
	am, err := auth.NewAuthManager(filepath.Join(b.TempDir(), "auth.db"), time.Minute, 100, zerolog.Nop())
	if err != nil {
		b.Fatal(err)
	}
	defer am.Close()
	tok, err := am.CreateToken(context.Background(), "w", "", "write", nil)
	if err != nil {
		b.Fatal(err)
	}
	l := zerolog.Nop()
	g := &unauthBodyGate{limit: gateLimit, maxPayloadSize: gateMaxPayload, am: am, panicLog: &l}
	read := func(raw string) *fasthttp.RequestHeader {
		h := &fasthttp.RequestHeader{}
		if err := h.Read(bufio.NewReader(strings.NewReader(raw))); err != nil {
			b.Fatal(err)
		}
		return h
	}
	for name, h := range map[string]*fasthttp.RequestHeader{
		"small body":            read("POST /write HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer " + tok + "\r\nContent-Length: 100\r\n\r\n"),
		"large body, valid":     read("POST /write HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer " + tok + "\r\nContent-Length: 15000000\r\n\r\n"),
		"large body, p= token":  read("POST /write?db=a&p=" + tok + " HTTP/1.1\r\nHost: a\r\nContent-Length: 15000000\r\n\r\n"),
		"large body, no token":  read("POST /write HTTP/1.1\r\nHost: a\r\nContent-Length: 15000000\r\n\r\n"),
		"large body, bad token": read("POST /write HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer nope\r\nContent-Length: 15000000\r\n\r\n"),
	} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				_ = g.headerReceived(h)
			}
		})
	}
}

// The refusal's log line never carries the query string: ?p= is a token, and
// a refused one may still be real (not replicated here yet, or disabled).
func TestUnauthRefusalLogOmitsQuery(t *testing.T) {
	var buf strings.Builder
	l := zerolog.New(&buf)
	g := &unauthBodyGate{limit: 16, maxPayloadSize: gateMaxPayload, am: &fakeGateAuth{}, refusedLog: &l, panicLog: &l}
	ctx := &fasthttp.RequestCtx{}
	if err := ctx.Request.Header.Read(bufio.NewReader(strings.NewReader("POST /write?db=a&p=s3cr3tvalue HTTP/1.1\r\nHost: a\r\nContent-Length: 100\r\n\r\n"))); err != nil {
		t.Fatal(err)
	}
	g.errorHandler(func(*fasthttp.RequestCtx, error) { t.Fatal("not diverted") })(ctx, fasthttp.ErrBodyTooLarge)
	if ctx.Response.StatusCode() != 401 {
		t.Fatalf("status %d", ctx.Response.StatusCode())
	}
	if out := buf.String(); strings.Contains(out, "s3cr3tvalue") || !strings.Contains(out, `"path":"/write"`) {
		t.Fatalf("log line: %s", out)
	}
}

// A panic while refusing falls back to the wrapped handler.
func TestUnauthRefusalPanicFallsBack(t *testing.T) {
	l := zerolog.Nop()
	g := &unauthBodyGate{limit: 16, maxPayloadSize: gateMaxPayload, am: &fakeGateAuth{}, panicLog: &l} // nil refusedLog: refuse panics
	ctx := &fasthttp.RequestCtx{}
	if err := ctx.Request.Header.Read(bufio.NewReader(strings.NewReader("POST /write HTTP/1.1\r\nHost: a\r\nContent-Length: 100\r\n\r\n"))); err != nil {
		t.Fatal(err)
	}
	called := false
	g.errorHandler(func(c *fasthttp.RequestCtx, err error) { called = true; c.SetStatusCode(413) })(ctx, fasthttp.ErrBodyTooLarge)
	if !called || ctx.Response.StatusCode() != 413 {
		t.Fatalf("called %v status %d", called, ctx.Response.StatusCode())
	}
}
