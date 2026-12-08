package api

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"path"
	"strings"
	"sync"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/cluster/security"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/gofiber/fiber/v2"
)

// ForwardedByHeader is the header used to detect forwarded requests and prevent routing loops.
const ForwardedByHeader = "X-Arc-Forwarded-By"

// hopByHopHeaders are headers that should not be copied when forwarding responses.
// These are connection-specific and shouldn't be passed through proxies.
var hopByHopHeaders = map[string]bool{
	"Connection":          true,
	"Keep-Alive":          true,
	"Proxy-Authenticate":  true,
	"Proxy-Authorization": true,
	"Te":                  true,
	"Trailer":             true,
	"Trailers":            true,
	"Transfer-Encoding":   true,
	"Upgrade":             true,
}

// isHopByHop returns true if the header is a hop-by-hop header that shouldn't be forwarded.
func isHopByHop(header string) bool {
	return hopByHopHeaders[header]
}

// clientForwardingHeaders are client-controlled forwarding / identity
// headers that MUST NOT be propagated verbatim from an inbound client
// request onto an inter-node forward. The forwarding node re-establishes
// the trustworthy values itself (internal/cluster/router.go Sets
// X-Forwarded-For, X-Arc-Forwarded-By, X-Arc-Original-Host from the socket
// peer and local node identity), so passing the client's copies through
// would let a caller inject spoofed values a peer might log or, in future
// code, trust — the same failure class as CVE-2026-45045 (X-Real-IP
// spoofing). Arc trusts none of these on the receive side today (identity
// is derived only from the socket via fiber c.IP()); stripping them here
// is defense-in-depth that keeps that property true regardless of what a
// downstream node later chooses to read.
//
// Keys are in http.CanonicalHeaderKey form (the VisitAll callback
// canonicalises before lookup).
// If future receive-side code ever derives client identity from a header
// (a custom Fiber ProxyHeader, or a CDN client-IP header), that header MUST
// be added here so a client cannot pre-seed it across a forward hop.
var clientForwardingHeaders = map[string]bool{
	"X-Real-Ip":           true, // canonical form of X-Real-IP
	"X-Forwarded-For":     true,
	"X-Forwarded-Host":    true,
	"X-Forwarded-Proto":   true,
	"X-Forwarded-Port":    true,
	"Forwarded":           true, // RFC 7239
	"X-Arc-Forwarded-By":  true, // internal loop marker; only the peer may set it
	"X-Arc-Original-Host": true,
	// The Flight SQL bridge's client-address ProxyHeader and its internal
	// key (flight_sql.go): the bridge already deletes the key, and a peer
	// learns the client address from RemoteAddr like any forward.
	"X-Arc-Flight-Peer":         true,
	"X-Arc-Flight-Internal-Key": true,
	// Client installation ids (arcli's legacy header and the generic one
	// the SDKs send) are recorded by the node that received the request
	// (telemetry, client_identity.go); stripped here so a forwarded
	// request is not counted a second time on the peer.
	"Arcli-Installation-Id":      true,
	"Arc-Client-Installation-Id": true,
	// CDN / proxy client-IP headers. Not read by Arc today (identity is
	// socket-only), stripped defensively so they cannot be trusted later.
	"True-Client-Ip":   true, // canonical form of True-Client-IP (Akamai/Cloudflare)
	"Cf-Connecting-Ip": true, // canonical form of CF-Connecting-IP (Cloudflare)
	"X-Client-Ip":      true, // canonical form of X-Client-IP
}

// isClientForwardingHeader reports whether a canonicalised header key is a
// client-controlled forwarding/identity header stripped at the forward
// boundary. See clientForwardingHeaders.
func isClientForwardingHeader(canonicalKey string) bool {
	// The forwarded-request identity (#1305) is set by the router for each
	// attempt; a client-sent copy never travels.
	return clientForwardingHeaders[canonicalKey] || strings.HasPrefix(canonicalKey, security.ForwardIdentityHeaderPfx)
}

// forwardSetupHook, when set by a test, is called each time a forward's
// context or request is built (forwardContext, BuildHTTPRequest): the forward
// setup runs only behind a forward decision, never on a request served here.
// Nil in production.
var forwardSetupHook func()

// forwardContext is the context a query forward runs on (#1629): a child of
// the router's lifetime, which ends when the server starts shutting down
// (Router.StopForwards), as the request context of a forward used to. It
// holds no reference to the pooled *fasthttp.RequestCtx: net/http dials,
// and writes a request body, in goroutines that can outlive the handler,
// and RequestCtx.Value reads the request's user values (fiber Locals) after
// fasthttp has reset and reused it. Not cancelled when the client leaves
// (neither was the request context); the query forwards watch for that
// themselves, and cancel it on every exit, or it would stay registered on
// the router's lifetime until shutdown. Call it only once the request is
// being forwarded.
//
// The write-class forwards (writes, imports, database creation, the
// standby forward) need no cancel of their own and run on
// router.Lifetime() itself: nothing but shutdown and the client's timeout
// ends them, and the child would cost allocations per forward.
func forwardContext(router *cluster.Router) (context.Context, context.CancelFunc) {
	if forwardSetupHook != nil {
		forwardSetupHook()
	}
	return context.WithCancel(router.Lifetime())
}

// forwardBodyCopyMax is the largest body a forward copies instead of reading
// it through a forwardBody. net/http writes the headers of a body that is not
// one of its in-memory readers in a TCP write of their own (FlushHeaders), so
// a small forward would take an extra write; a copy this small costs less
// than that (#1629 benchmarks). Above it the separate header write is at most
// one extra small syscall per forward, against a body of at least 4KB.
const forwardBodyCopyMax = 4 << 10

// forwardBody is the request body of a forward larger than
// forwardBodyCopyMax: fasthttp's body slice, not a copy (a write or import
// can be up to 1GB), readable only until the forward is released. net/http
// may go on reading a request body after RoundTrip has returned (the
// transport writes it from its own goroutine: an early answer such as a 413,
// a cancel, a timeout), and once the handler returns fasthttp reuses that
// slice for a later request. After release a read fails and the
// peer gets a truncated body for a request whose forward already ended.
type forwardBody struct {
	mu       sync.Mutex
	buf      []byte // nil once released
	released bool
}

func (b *forwardBody) release() {
	b.mu.Lock()
	b.buf, b.released = nil, true
	b.mu.Unlock()
}

// reader is one pass over the body (the request's Body, or GetBody's).
func (b *forwardBody) reader() io.ReadCloser { return &forwardBodyReader{b: b} }

type forwardBodyReader struct {
	b   *forwardBody
	off int
}

func (r *forwardBodyReader) Read(p []byte) (int, error) {
	r.b.mu.Lock()
	defer r.b.mu.Unlock()
	if r.b.released {
		return 0, io.ErrClosedPipe
	}
	if r.off >= len(r.b.buf) {
		return 0, io.EOF
	}
	n := copy(p, r.b.buf[r.off:])
	r.off += n
	return n, nil
}

// Close is a no-op on purpose: Read never blocks, so there is nothing to
// unblock, and cutting the body off is release's job (after the forward
// returned), not the transport's.
func (r *forwardBodyReader) Close() error { return nil }

// BuildHTTPRequest converts a Fiber context to a net/http Request for
// forwarding via the router, on ctx (forwardContext, or router.Lifetime()
// for a write-class forward). release ends the
// request's access to c's body; the caller defers it right after a
// successful call, in the forward branch.
//
// Lifecycle (#1629): the request holds two things fasthttp recycles once the
// handler returns, and net/http may use both from its own goroutines after
// the router call returned (a dial outliving a cancel; the body written
// after an early answer, a cancel or a timeout):
//   - the context: ctx is rooted on the router's lifetime, never on
//     c.Context(), so no value lookup reaches the pooled RequestCtx;
//   - the body: c's raw body slice, not copied (up to 1GB), read through a
//     forwardBody that release cuts off; a body of at most
//     forwardBodyCopyMax is copied instead.
//
// Queries are buffered for retries by the router (io.ReadAll in doForward)
// before it sends anything; writes, imports, database creation and the
// standby forward stream the body once (doForwardOnce). The Arrow forward
// (#1567) streams the RESPONSE from a stream writer after the handler
// returns: its request body is already copied by then, and its context is
// cancelled by the stream writer, not by the handler.
func BuildHTTPRequest(c *fiber.Ctx, ctx context.Context) (req *http.Request, release func(), err error) {
	if forwardSetupHook != nil {
		forwardSetupHook()
	}
	// Build full URL from Fiber context
	// c.BaseURL() returns scheme://host, c.OriginalURL() returns path + query
	url := c.BaseURL() + c.OriginalURL()

	// The token this node verified for the caller: the router asserts it to
	// a peer instead of forwarding the caller's credential (#1305).
	var tok cluster.ForwardToken
	if info := auth.GetTokenInfo(c); info != nil {
		tok = cluster.ForwardToken{ID: info.ID, Fingerprint: info.Fingerprint}
	}
	ctx = cluster.WithForwardToken(ctx, tok)

	// The RAW body, as received: c.Body() would decompress a gzip/deflate/
	// brotli body without the size cap the write handlers apply, then
	// forward it under its original Content-Encoding (#1270). The peer
	// decodes it with its own caps. A small body is copied; a larger one is
	// read through a forwardBody, for which ContentLength and GetBody are set
	// here: net/http derives them only for its own reader types, and without
	// a length the body would go out chunked.
	raw := c.Request().Body()
	var fb *forwardBody
	var body io.Reader = http.NoBody
	switch {
	case len(raw) > forwardBodyCopyMax:
		fb = &forwardBody{buf: raw}
		body = fb.reader()
	case len(raw) > 0:
		body = bytes.NewReader(bytes.Clone(raw))
	}
	req, err = http.NewRequestWithContext(ctx, c.Method(), url, body)
	if err != nil {
		return nil, nil, err
	}
	release = func() {}
	if fb != nil {
		req.ContentLength = int64(len(raw))
		req.GetBody = func() (io.ReadCloser, error) { return fb.reader(), nil }
		release = fb.release
	}

	// Copy headers from Fiber request, filtering connection-specific
	// (hop-by-hop) headers + Content-Length per RFC 7230 §6.1.
	//
	// Filtered headers:
	//   - hop-by-hop set (Connection, Keep-Alive, Proxy-Authenticate,
	//     Proxy-Authorization, Te, Trailers, Transfer-Encoding,
	//     Upgrade): these are connection-specific and MUST NOT be
	//     forwarded by intermediaries. CopyResponse already filters
	//     them on the response path via the same isHopByHop helper;
	//     the request path was missing this filter.
	//   - Content-Length: req.ContentLength is set above from the
	//     body's length, and net/http writes Content-Length on the
	//     wire from it. Forwarding a Content-Length from the
	//     upstream header would duplicate the header or send a stale
	//     value mismatched with the actual body size.
	//
	// Add (not Set) preserves multi-value headers: fasthttp emits a
	// separate VisitAll callback per value, so Set would overwrite
	// earlier values and only the last would forward. Affects Via,
	// Accept (multiple content types), and similar. (Client forwarding
	// headers like X-Forwarded-For are stripped below, so they are not
	// among the multi-value headers preserved here.)
	//
	// http.CanonicalHeaderKey before isHopByHop lookup: fasthttp
	// normalises header keys to canonical form by default, but a
	// future config change or fasthttp behavior shift could leave
	// non-canonical keys leaking through. Canonicalising defensively
	// also matches CopyResponse's behavior (Go's http.Header map keys
	// are always canonical-cased).
	// Direct map-write (rather than req.Header.Add) bypasses Add's
	// internal CanonicalHeaderKey re-canonicalisation — k is already
	// canonical from the line above, so re-canonicalising would be a
	// wasted string scan + allocation per header.
	//
	// Host filter: net/http's Request.Write skips the Host header in the
	// header map and writes Host from req.Host instead (req.go's
	// reqWriteExcludeHeader), so leaving it in req.Header doesn't leak
	// it onto the wire — but other code (middleware, logging, custom
	// transports) that reads req.Header.Get("Host") would see the
	// upstream client's Host instead of the target peer's. Filtering
	// keeps the request struct's two notions of "host" consistent.
	c.Request().Header.VisitAll(func(key, value []byte) {
		k := http.CanonicalHeaderKey(string(key))
		if isHopByHop(k) || k == "Content-Length" || k == "Host" {
			return
		}
		// Strip client-controlled forwarding/identity headers. The
		// forwarding node re-establishes the trustworthy values itself
		// (router.go), so a client cannot inject spoofed X-Real-IP /
		// X-Forwarded-* / X-Arc-* onto the inter-node hop. Same class as
		// CVE-2026-45045. See clientForwardingHeaders.
		if isClientForwardingHeader(k) {
			return
		}
		req.Header[k] = append(req.Header[k], string(value))
	})

	// Set remote address for X-Forwarded-For handling in router
	req.RemoteAddr = c.IP()

	return req, release, nil
}

// forwardedRoutes are the requests a peer forwards (writes, imports, queries,
// and database creation and deletion; see the RouteWrite/RouteImport/
// RouteQuery/RouteReadQuery/RouteDatabaseCreate/RouteDatabaseDelete
// callers). A forwarded identity is accepted only on these, so it cannot
// stand in for a token anywhere else; the route's own permission check still
// applies to the forwarded token.
var forwardedRoutes = map[string]bool{
	"POST /write":                      true,
	"POST /api/v2/write":               true,
	"POST /api/v1/write/line-protocol": true,
	"POST /api/v1/write/prometheus":    true,
	"POST /api/v1/write/msgpack":       true,
	"POST /api/v1/write/tle":           true,
	"POST /api/v1/import/csv":          true,
	"POST /api/v1/import/parquet":      true,
	"POST /api/v1/import/lp":           true,
	"POST /api/v1/import/tle":          true,
	"POST /api/v1/query":               true,
	"POST /api/v1/query/msgpack":       true,
	// The rest are forwarded only to peers advertising
	// CapabilityForwardReadQueries (#1567 and its follow-up), so no older
	// peer is sent them.
	"POST /api/v1/query/arrow":    true,
	"POST /api/v1/query/estimate": true,
	"GET /api/v1/measurements":    true,
	"GET /api/v1/databases":       true,
	// Forwarded only to a writer advertising CapabilityForwardDatabaseCreate,
	// from a reader or compactor or a standby writer (#1985). Its delete is a
	// pattern below.
	"POST /api/v1/databases": true,
}

// forwardedRoutePatterns are the forwardable routes with path parameters: a
// method and the exact segments, "*" standing for one non-empty segment.
var forwardedRoutePatterns = []struct {
	method   string
	segments []string
}{
	{"GET", []string{"api", "v1", "query", "*"}},
	{"GET", []string{"api", "v1", "databases", "*"}},
	{"GET", []string{"api", "v1", "databases", "*", "measurements"}},
	{"GET", []string{"api", "v1", "databases", "*", "measurements", "*", "schema"}},
	// A database delete, forwarded only to the primary writer and only when it
	// advertises CapabilityForwardDatabaseDelete (#1986). The receiver checks
	// admin on the forwarded token, as on the caller's own.
	{"DELETE", []string{"api", "v1", "databases", "*"}},
}

// forwardableRoute reports whether a forwarded identity may stand in for a
// token on method + rawPath. It matches the path Fiber routes on, not a
// cleaned form of it: a path that cleaning would change (".", "..", "//") is
// refused outright, because Fiber and a cleaned match can disagree about the
// handler it reaches (/api/v1/databases/../measurements cleans to an allowed
// route but reaches the databases handler).
func forwardableRoute(method, rawPath string) bool {
	p := strings.TrimRight(rawPath, "/")
	if p == "" || path.Clean(p) != p {
		return false
	}
	// Fiber routes case-insensitively and answers HEAD with the GET handler,
	// so the match does the same.
	p = strings.ToLower(p)
	if method == fiber.MethodHead {
		method = fiber.MethodGet
	}
	if forwardedRoutes[method+" "+p] {
		return true
	}
	segs := strings.Split(strings.TrimPrefix(p, "/"), "/")
	for _, pat := range forwardedRoutePatterns {
		if pat.method != method || len(pat.segments) != len(segs) {
			continue
		}
		ok := true
		for i, want := range pat.segments {
			if want == "*" {
				if segs[i] == "" {
					ok = false
					break
				}
			} else if segs[i] != want {
				ok = false
				break
			}
		}
		if ok {
			return true
		}
	}
	return false
}

// ForwardIdentityChecker verifies a forwarded request's signed identity
// (*cluster.Coordinator).
type ForwardIdentityChecker interface {
	VerifyForwardIdentity(values cluster.ForwardIdentityHeaderValues, method, requestURI string) (bool, cluster.ForwardToken, error)
}

// ForwardIdentityVerifier is the auth middleware's check of a forwarded
// request's signed identity (auth.MiddlewareConfig.ForwardIdentity). The
// request URI is the raw one received, which is what the peer signed.
func ForwardIdentityVerifier(coord ForwardIdentityChecker) func(c *fiber.Ctx) (bool, int64, string, error) {
	return func(c *fiber.Ctx) (bool, int64, string, error) {
		values := func(name string) []string {
			raw := c.Request().Header.PeekAll(name)
			out := make([]string, len(raw))
			for i, v := range raw {
				out[i] = string(v)
			}
			return out
		}
		// The request URI exactly as received (Header.RequestURI): the
		// parsed form fasthttp rebuilds can differ from the bytes the peer
		// signed.
		present, tok, err := coord.VerifyForwardIdentity(values, c.Method(), string(c.Request().Header.RequestURI()))
		if !present {
			return false, 0, "", nil
		}
		if err == nil && !forwardableRoute(c.Method(), c.Path()) {
			err = security.ErrForwardIdentity
		}
		return true, tok.ID, tok.Fingerprint, err
	}
}

// CopyResponse writes an HTTP response from the router to a Fiber context.
// It copies the status code, headers (excluding hop-by-hop), and body.
func CopyResponse(c *fiber.Ctx, resp *http.Response) error {
	defer resp.Body.Close()

	// Set status code
	c.Status(resp.StatusCode)
	copyForwardedHeaders(c, resp)

	// Copy body
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}

	// A fence refusal from the node the write was forwarded to is the expected
	// answer during a failover: logged here by reason, not per request (#1268).
	// Only once the body arrived: a failed copy is a real proxy error.
	if resp.StatusCode == http.StatusServiceUnavailable && resp.Header.Get(IngestFencedHeader) != "" {
		c.Locals(ingestFencedLocal, true)
		ingest.LogRefusal("forwarded "+c.Path(), &ingest.RefusalError{Reason: "forwarded", Text: "the node this write was forwarded to refused it (503)"})
	} else if resp.StatusCode == http.StatusServiceUnavailable && resp.Header.Get(IngestRefusedHeader) != "" {
		// Likewise a node-local refusal there, such as WAL disk pressure
		// (#676), logged by the reason it sent.
		c.Locals(ingestRefusedLocal, true)
		reason := forwardedRefusalReason(resp.Header.Get(IngestRefusedHeader))
		ingest.LogRefusal("forwarded "+c.Path(), &ingest.WriteRefusal{Reason: reason, Text: "the node this write was forwarded to refused it (503, " + reason + ")"})
	}

	return c.Send(body)
}

// copyForwardedHeaders copies a forwarded response's end-to-end headers onto
// c's response.
func copyForwardedHeaders(c *fiber.Ctx, resp *http.Response) {
	// Hop-by-hop headers are skipped. The upstream's values
	// replace any this node already set, as c.Set did: the forwarding node's
	// own middleware (CORS, security headers) runs before this, and the
	// upstream node ran the same middleware, so appending would send
	// Access-Control-Allow-Origin twice and browsers reject that. Every
	// upstream value of a repeated header is kept, in order (#1556): c.Set
	// kept only the last.
	//
	// Two passes: fasthttp deletes a header by moving the last one into its
	// slot, so a Del between Adds could reorder values already added.
	h := &c.Context().Response.Header
	for key := range resp.Header {
		if !isHopByHop(key) {
			h.Del(key)
		}
	}
	for key, values := range resp.Header {
		if isHopByHop(key) {
			continue
		}
		for _, v := range values {
			h.Add(key, v)
		}
	}
}

// ForwardDecision is the outcome of the pre-handler routing check. It
// separates the two reasons a request is not forwarded — "handle it here"
// versus "it was already forwarded and this node still cannot serve it" —
// so the second case produces a deterministic error instead of silently
// falling through to a local path that is structurally guaranteed to fail.
//
// Splitting these two cases is also what makes the X-Arc-Forwarded-By loop
// guard non-abusable. The header is client-settable (it survives at the
// HTTP boundary and is only overwritten on the *outbound* forward in
// internal/cluster/router.go), so an authenticated caller can set it on a
// direct request. Previously that collapsed into "do not forward" and the
// node then attempted local processing it could not complete — a
// client-triggered routing bypass / self-inflicted failure. Now a present
// header on a node that cannot route locally yields ForwardAlreadyForwarded,
// which the handler answers with a clear 508-style error. A genuine
// peer->peer loop terminates the same way. On a node that *can* serve
// locally the header is irrelevant and ignored entirely (the common case).
type ForwardDecision int

const (
	// ForwardLocal: handle the request on this node.
	ForwardLocal ForwardDecision = iota
	// ForwardToPeer: forward the request to another node.
	ForwardToPeer
	// ForwardAlreadyForwarded: the request carries the forwarded-by marker
	// but this node cannot serve it locally — a loop or a spoofed header.
	// The handler must return an error, never fall through to local.
	ForwardAlreadyForwarded
)

// decideForward centralizes the routing decision for both writes and
// queries. isWrite selects the capability checked on the local node.
func decideForward(router *cluster.Router, c *fiber.Ctx, isWrite bool) ForwardDecision {
	// No router means no clustering - process locally.
	if router == nil {
		return ForwardLocal
	}

	// A node that can serve this request type locally always does so.
	// The X-Arc-Forwarded-By header is irrelevant here and is NOT
	// consulted — this keeps a client-supplied value from having any
	// effect on the common (capable-node) path.
	if router.CanRouteLocally(isWrite) {
		return ForwardLocal
	}

	// This node cannot serve locally. If the request is already marked as
	// forwarded, forwarding it again would loop; and because the marker is
	// client-settable, honoring it as "handle locally" would let a caller
	// force a doomed local path. Surface a deterministic error instead.
	if c.Get(ForwardedByHeader) != "" {
		return ForwardAlreadyForwarded
	}

	return ForwardToPeer
}

// ShouldForwardWrite reports whether a write request should be forwarded to
// another node. It returns true only for ForwardToPeer; ForwardLocal and
// ForwardAlreadyForwarded both return false. Callers that need to
// distinguish the already-forwarded case (to emit an error rather than fall
// through to local processing) should use WriteForwardDecision instead.
func ShouldForwardWrite(router *cluster.Router, c *fiber.Ctx) bool {
	return decideForward(router, c, true) == ForwardToPeer
}

// ShouldForwardQuery reports whether a query request should be forwarded to
// another node. See ShouldForwardWrite for the return-value semantics.
func ShouldForwardQuery(router *cluster.Router, c *fiber.Ctx) bool {
	return decideForward(router, c, false) == ForwardToPeer
}

// WriteForwardDecision returns the full routing decision for a write.
func WriteForwardDecision(router *cluster.Router, c *fiber.Ctx) ForwardDecision {
	return decideForward(router, c, true)
}

// QueryForwardDecision returns the full routing decision for a query.
func QueryForwardDecision(router *cluster.Router, c *fiber.Ctx) ForwardDecision {
	return decideForward(router, c, false)
}

// RespondAlreadyForwarded writes the error returned when a node receives a
// request marked as already-forwarded that it cannot serve locally (a
// routing loop or a spoofed X-Arc-Forwarded-By header). Uses 508 Loop
// Detected so the condition is distinguishable from a transient 503.
func RespondAlreadyForwarded(c *fiber.Ctx) error {
	return c.Status(fiber.StatusLoopDetected).JSON(fiber.Map{
		"error": "request already forwarded and cannot be served by this node",
	})
}

// IngestFencedHeader marks a 503 that refused a write because the node may not
// accept ingest (#1268): a node that forwarded the write recognises the
// expected refusal in the copied response and does not log it per request.
const IngestFencedHeader = "X-Arc-Ingest-Fenced"

// IngestRefusedHeader marks a 503 that refused a write for a node-local,
// transient condition (ingest.WriteRefusal, #676); its value is the reason,
// e.g. "wal_disk". For every reason but one, nothing was written and a retry,
// to this node too, is safe. The exception is "wal_not_durable": the WAL entry
// that could not be made durable is refused after it was appended, so its rows
// may still come back at the next start (ingest.ErrWALNotDurable says so). A
// refusal never follows part of a request already buffered: that is answered
// as a write stopped part-way, without this header (#1437). A forwarding node
// and the request logger recognise it like IngestFencedHeader.
const IngestRefusedHeader = "X-Arc-Ingest-Refused"

// ingestRefusedLocal is the request flag the request logger reads to skip its
// per-request line for a WriteRefusal (#676), and for a read refused while the
// node holds no read lease (refuseRead), which logs its own sampled line.
const ingestRefusedLocal = "arc.ingest_refused"

// forwardedRefusalReason is the log reason for a refusal a peer sent in
// IngestRefusedHeader: the header comes from another node, so only a short
// lower-case token is taken as a reason key.
func forwardedRefusalReason(v string) string {
	if v == "" || len(v) > 32 {
		return "forwarded"
	}
	for _, r := range v {
		if (r < 'a' || r > 'z') && r != '_' {
			return "forwarded"
		}
	}
	return "forwarded_" + v
}

// ingestFencedLocal is the request flag the request logger reads to skip its
// per-request line for an expected fence refusal (#1268).
const ingestFencedLocal = "arc.ingest_fenced"

// forwardStandbyWrite forwards a write that reached a standby writer to the
// primary writer instead of refusing it (#1270), when the cluster can name
// one this node trusts (Coordinator.WriteForwardTarget). It must run before
// the handler reads or writes anything. handled=false: process locally (the
// local path refuses with 503 if this node may not take writes).
func forwardStandbyWrite(router *cluster.Router, c *fiber.Ctx) (handled bool, err error) {
	return forwardStandby(router, c, router.ForwardWriteTo)
}

// forwardStandbyImport is forwardStandbyWrite for an import: same target and
// rules, the import timeout (Router.ForwardImportTo, #1070).
func forwardStandbyImport(router *cluster.Router, c *fiber.Ctx) (handled bool, err error) {
	return forwardStandby(router, c, router.ForwardImportTo)
}

func forwardStandby(router *cluster.Router, c *fiber.Ctx, forward func(context.Context, *cluster.Node, *http.Request) (*http.Response, error)) (handled bool, err error) {
	if c.Get(ForwardedByHeader) != "" {
		return false, nil // one hop at most
	}
	node, ok := router.StandbyWriteTarget()
	if !ok {
		return false, nil
	}
	// The router's lifetime, not a per-forward child (forwardContext).
	ctx := router.Lifetime()
	req, release, err := BuildHTTPRequest(c, ctx)
	if err != nil {
		return false, nil
	}
	defer release()
	resp, err := forward(ctx, node, req)
	if err != nil {
		return true, respondWriteForwardError(c, err)
	}
	c.Locals(forwardedResponseLocal, true)
	return true, CopyResponse(c, resp)
}

// forwardedResponseLocal marks a request whose answer is a peer's, copied
// through: the node that wrote it counts it (arc_prometheus_remote_write_*).
const forwardedResponseLocal = "arc_forwarded_response"

// respondWriteForwardError answers a forwarded write that failed. Not
// reached: 503 like a fence refusal (nothing was written, retry). Sent but no
// answer: 504, because the writer may have written it and a retry may
// duplicate rows. Never 502 (#1270).
func respondWriteForwardError(c *fiber.Ctx, err error) error {
	switch {
	case errors.Is(err, cluster.ErrWriteForwardUnavailable):
		// The cause (with peer addresses) is logged; clients get the class.
		ingest.LogRefusal(c.Path(), err)
		c.Locals(ingestFencedLocal, true)
		c.Set(IngestFencedHeader, "1")
		c.Set(fiber.HeaderRetryAfter, "5")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "Write rejected (the primary writer could not be reached; nothing was written, retry)",
		})
	case errors.Is(err, cluster.ErrWriteForwardAmbiguous):
		return c.Status(fiber.StatusGatewayTimeout).JSON(fiber.Map{
			"error": "Write forwarded to the primary writer got no answer; it may have been written",
		})
	}
	return HandleRoutingError(c, err)
}

// respondIngestFenced answers a write refused because this node may no longer
// be the primary writer (#1207). 503 with Retry-After so clients retry, by
// then against the primary; nothing was written on this node (nor, for a
// forward that could not connect, on the primary), so the retry is safe.
//
// The refusal is logged per reason, at most every ingest.RefusalLogEvery
// (#1268): during a failover every client write is refused, and one line per
// request rotated away the logs that explain the failover.
func respondIngestFenced(c *fiber.Ctx, err error) error {
	ingest.LogRefusal(c.Path(), err)
	c.Locals(ingestFencedLocal, true)
	c.Set(IngestFencedHeader, "1")
	c.Set(fiber.HeaderRetryAfter, "5")
	return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
		"error": "Write rejected (not the available primary writer, retry): " + err.Error(),
	})
}

// respondIngestRefused answers a write refused for a node-local, transient
// condition (ingest.WriteRefusal), such as WAL volume disk pressure (#676):
// 503, Retry-After, and the reason in IngestRefusedHeader. Logged per reason
// at most every ingest.RefusalLogEvery, not per request.
func respondIngestRefused(c *fiber.Ctx, err error) error {
	reason := ingest.RefusalReason(err)
	ingest.LogRefusal(c.Path(), err)
	c.Locals(ingestRefusedLocal, true)
	c.Set(IngestRefusedHeader, reason)
	if reason == ingest.RefusalLicenseGrace {
		// Not a moment's condition: it lasts until the license is renewed or
		// its grace period ends. A long Retry-After keeps clients from
		// hammering, and 503 keeps them retrying rather than dropping data.
		c.Set(fiber.HeaderRetryAfter, "300")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": "Write rejected: " + err.Error()})
	}
	retryAfter := "5"
	if reason == ingest.RefusalWriteBytesInFlight {
		// Clears as the writes being parsed finish, well within a second
		// (#2031).
		retryAfter = "1"
	}
	c.Set(fiber.HeaderRetryAfter, retryAfter)
	return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
		"error": "Write rejected (retry): " + err.Error(),
	})
}

// respondWriteRefused answers any refused live write (ingest.IsWriteRefusal):
// a fence with respondIngestFenced, anything else with respondIngestRefused.
func respondWriteRefused(c *fiber.Ctx, err error) error {
	if errors.Is(err, ingest.ErrIngestFenced) {
		return respondIngestFenced(c, err)
	}
	return respondIngestRefused(c, err)
}

// HandleRoutingError returns an appropriate error response for routing failures.
func HandleRoutingError(c *fiber.Ctx, err error) error {
	// errors.Is, not ==: forwardRequest wraps ErrRoutingFailed with the last
	// attempt's error, which names the peer's internal URL. Compared with ==
	// it fell to the default branch, which sent that text to the client.
	switch {
	case errors.Is(err, cluster.ErrNoWriterAvailable):
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "No writer node available in the cluster",
		})
	case errors.Is(err, cluster.ErrNoReaderAvailable):
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "No reader node available in the cluster",
		})
	default:
		return c.Status(fiber.StatusBadGateway).JSON(fiber.Map{
			"error": "Failed to route request to cluster node",
		})
	}
}
