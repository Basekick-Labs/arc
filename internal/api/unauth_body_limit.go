package api

import (
	"encoding/json"
	"errors"
	"path"
	"strings"
	"time"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/cluster/security"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/rs/zerolog"
	"github.com/valyala/fasthttp"
)

// server.max_unauthenticated_payload_size (#2031). The HTTP server reads a
// request's whole body, up to server.max_payload_size, before any middleware
// runs, the auth middleware included (appConfig: StreamRequestBody is false).
// So a caller with no credential at all can make a node hold up to
// max_payload_size per connection. With the key set, a hook fasthttp calls
// once a request's header is read (Server.HeaderReceived) looks at the
// credential the header carries and, when there is no valid one, lowers that
// request's body limit to the key's value: fasthttp then refuses the request
// before reading more than that (a Content-Length above it before reading any
// of the body, a chunked body at the first chunk past it).
//
// The hook only ever narrows how much is read. It grants nothing: a request
// it lets through still meets the unchanged auth middleware, and its checks
// are the middleware's own (AuthManager.VerifyToken, the cluster's forwarded
// identity read without recording its nonce). A wrong "valid" costs what
// every request cost before the key; a wrong "not valid" would refuse a good
// write, which is why it calls VerifyToken itself and its two copies
// (TokenFromHeader, PeekForwardIdentity) are pinned to the originals by tests.
//
// No route that runs without a token takes a body
// (TestUnauthenticatedRoutesTakeNoBody), so the hook applies to every path
// and does not try to match public ones.
//
// With the key at 0 nothing here is installed: HeaderReceived and the
// server's ErrorHandler stay as NewServer set them (Fiber's, wrapped for idle
// connections, idle_conn.go).

// ForwardIdentityPeeker checks a forwarded request's signed identity without
// recording its nonce (*cluster.Coordinator.PeekForwardIdentity).
type ForwardIdentityPeeker interface {
	PeekForwardIdentity(values cluster.ForwardIdentityHeaderValues, method, requestURI string) (bool, cluster.ForwardToken, error)
}

// unauthBodyAuth is the subset of *auth.AuthManager the hook calls.
type unauthBodyAuth interface {
	VerifyToken(token string) *auth.TokenInfo
	TokenForForward(id int64, fingerprint string) *auth.TokenInfo
}

// unauthBodyGate is the hook's state, fixed at startup.
type unauthBodyGate struct {
	limit          int // server.max_unauthenticated_payload_size
	maxPayloadSize int // server.max_payload_size
	am             unauthBodyAuth
	fwd            ForwardIdentityPeeker // nil outside a cluster: the middleware then ignores forward headers too
	tlsEnabled     bool
	logger         zerolog.Logger
	refusedLog     *zerolog.Logger // rate-limited
	panicLog       *zerolog.Logger // rate-limited
}

// EnableUnauthenticatedBodyLimit installs the header-time body limit. It
// returns false, installing nothing, when limit is not between 0 and
// max_payload_size or am is a nil interface (auth disabled: every request
// would be refused; a typed-nil *AuthManager is not detected, so pass nil). fwd may be nil. Call before Start.
func (s *Server) EnableUnauthenticatedBodyLimit(limit int64, am unauthBodyAuth, fwd ForwardIdentityPeeker) bool {
	if limit <= 0 || limit >= s.maxPayloadSize || am == nil {
		return false
	}
	refused := s.logger.Sample(&zerolog.BurstSampler{Burst: 1, Period: time.Minute})
	panicked := s.logger.Sample(&zerolog.BurstSampler{Burst: 1, Period: time.Minute})
	g := &unauthBodyGate{
		limit:          int(limit),
		maxPayloadSize: int(s.maxPayloadSize),
		am:             am,
		fwd:            fwd,
		tlsEnabled:     s.tlsEnabled,
		logger:         s.logger,
		refusedLog:     &refused,
		panicLog:       &panicked,
	}
	srv := s.app.Server()
	srv.HeaderReceived = g.headerReceived
	srv.ErrorHandler = g.errorHandler(srv.ErrorHandler)
	return true
}

// headerReceived is fasthttp's Server.HeaderReceived.
func (g *unauthBodyGate) headerReceived(h *fasthttp.RequestHeader) (rc fasthttp.RequestConfig) {
	// A body no larger than the limit is read whatever the credential, so
	// there is nothing to check; nor is there with no body at all (-2: no
	// Content-Length and not chunked, which fasthttp reads as empty).
	if cl := h.ContentLength(); cl == -2 || (cl >= 0 && cl <= g.limit) {
		return fasthttp.RequestConfig{}
	}
	// fasthttp does not recover here, and Fiber's recover middleware wraps
	// handlers only: fail closed rather than take the process down.
	defer func() {
		if r := recover(); r != nil {
			g.panicLog.Error().Interface("panic", r).Msg("Header-time credential check panicked: the request's body limit is server.max_unauthenticated_payload_size")
			rc = fasthttp.RequestConfig{MaxRequestBodySize: g.limit}
		}
	}()
	if g.validCredential(h) {
		return fasthttp.RequestConfig{}
	}
	return fasthttp.RequestConfig{MaxRequestBodySize: g.limit}
}

// validCredential reports whether h carries what the auth middleware would
// accept, checked as the middleware checks it (auth.NewMiddleware): in a
// cluster, a request with any forwarded-identity header is decided by that
// identity alone; otherwise by the token.
func (g *unauthBodyGate) validCredential(h *fasthttp.RequestHeader) bool {
	if g.fwd != nil {
		values := func(name string) []string {
			raw := h.PeekAll(name)
			out := make([]string, len(raw))
			for i, v := range raw {
				out[i] = string(v)
			}
			return out
		}
		// The raw request URI, which is what the peer signed
		// (ForwardIdentityVerifier).
		present, tok, err := g.fwd.PeekForwardIdentity(values, string(h.Method()), string(h.RequestURI()))
		if present {
			if err != nil || tok.ID == 0 || !forwardableRoute(string(h.Method()), requestPath(h)) {
				return false
			}
			return g.am.TokenForForward(tok.ID, tok.Fingerprint) != nil
		}
	}
	token := auth.TokenFromHeader(h)
	if token == "" {
		return false
	}
	return g.am.VerifyToken(token) != nil
}

// requestPath is the cleaned path of h's request URI, parsed with fasthttp's
// own parser; "" when it does not parse.
func requestPath(h *fasthttp.RequestHeader) string {
	uri := fasthttp.AcquireURI()
	defer fasthttp.ReleaseURI(uri)
	if err := uri.Parse(nil, h.RequestURI()); err != nil {
		return ""
	}
	return path.Clean(string(uri.PathOriginal()))
}

// errorHandler wraps the server's ErrorHandler (Fiber's): a request the hook
// limited answers the auth middleware's 401 instead of a 413. It makes no
// auth call. A body over the limit with a Content-Length at or below
// max_payload_size can only have been refused at the hook's limit: a request
// with a valid credential keeps max_payload_size. A chunked body cannot be
// told apart (fasthttp resets the request header when a chunked read fails),
// so it, and everything else, goes to the wrapped handler: the 413 and log
// it gave before.
func (g *unauthBodyGate) errorHandler(next func(*fasthttp.RequestCtx, error)) func(*fasthttp.RequestCtx, error) {
	return func(ctx *fasthttp.RequestCtx, err error) {
		// Outside Fiber's recover middleware, as the hook is: on a panic,
		// answer as the wrapped handler would.
		defer func() {
			if r := recover(); r != nil {
				g.panicLog.Error().Interface("panic", r).Msg("Unauthenticated body refusal panicked: answered by the default error handler")
				ctx.Response.Reset()
				next(ctx, err)
			}
		}()
		if !errors.Is(err, fasthttp.ErrBodyTooLarge) {
			next(ctx, err)
			return
		}
		cl := ctx.Request.Header.ContentLength()
		if cl <= g.limit || cl > g.maxPayloadSize {
			next(ctx, err)
			return
		}
		g.refuse(ctx, cl)
	}
}

// refuse answers a request the hook limited as the auth middleware answers a
// missing or invalid credential, with the headers the CORS and security
// middleware would have set (they do not run on this path).
func (g *unauthBodyGate) refuse(ctx *fasthttp.RequestCtx, contentLength int) {
	h := &ctx.Request.Header
	msg := "Invalid or expired token"
	switch {
	case g.fwd != nil && hasForwardIdentityHeader(h):
		msg = "Invalid forwarded request identity"
	case auth.TokenFromHeader(h) == "":
		msg = "Authentication required"
	}
	m := metrics.Get()
	m.IncAuthRequests()
	m.IncAuthFailures()

	body, _ := json.Marshal(map[string]any{"success": false, "error": msg})
	ctx.Response.Reset()
	ctx.SetStatusCode(fasthttp.StatusUnauthorized)
	ctx.SetContentType("application/json")
	ctx.SetBody(body)
	setUnauthRefusalHeaders(&ctx.Response.Header, h, g.tlsEnabled)

	g.refusedLog.Warn().
		Str("ip", ctx.RemoteIP().String()).
		Str("method", string(h.Method())).
		Str("path", uriPath(h.RequestURI())). // never the query: ?p= carries a token
		Int("content_length", contentLength).
		Int("limit", g.limit).
		Msg("Request without a valid credential refused before its body was read (server.max_unauthenticated_payload_size)")
}

// uriPath is a request URI without its query string.
func uriPath(uri []byte) string {
	if i := strings.IndexByte(string(uri), '?'); i >= 0 {
		return string(uri[:i])
	}
	return string(uri)
}

// hasForwardIdentityHeader reports whether h carries any forwarded-identity
// header (the test VerifyForwardIdentity applies for "present").
func hasForwardIdentityHeader(h *fasthttp.RequestHeader) bool {
	for _, name := range security.ForwardIdentityHeaders {
		if len(h.PeekAll(name)) > 0 {
			return true
		}
	}
	return false
}

// unauthCORSExposeHeaders is the ExposeHeaders of the CORS middleware
// (NewServer).
var unauthCORSExposeHeaders = VisibleHeader + "," + VisibleReasonHeader + "," + FreshnessAnswerHeader + "," + FreshnessReasonHeader + "," + FreshnessWaitHeader

// setUnauthRefusalHeaders sets what the CORS middleware (AllowOrigins "*", on
// a request with an Origin that is not a preflight) and securityHeaders set
// on every response the middleware stack answers.
// TestUnauthRefusalHeadersMatchMiddleware compares the two.
func setUnauthRefusalHeaders(rh *fasthttp.ResponseHeader, req *fasthttp.RequestHeader, tlsEnabled bool) {
	if len(req.Peek("Origin")) > 0 && !strings.EqualFold(string(req.Method()), fasthttp.MethodOptions) {
		rh.Set("Access-Control-Allow-Origin", "*")
		rh.Set("Access-Control-Expose-Headers", unauthCORSExposeHeaders)
	}
	rh.Set("X-Frame-Options", "DENY")
	rh.Set("X-Content-Type-Options", "nosniff")
	rh.Set("X-XSS-Protection", "1; mode=block")
	rh.Set("Referrer-Policy", "strict-origin-when-cross-origin")
	rh.Set("Permissions-Policy", "geolocation=(), microphone=(), camera=()")
	rh.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")
	if tlsEnabled {
		rh.Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
	}
}
