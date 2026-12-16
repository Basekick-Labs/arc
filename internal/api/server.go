package api

import (
	"context"
	"crypto/tls"
	"database/sql"
	"errors"
	"fmt"
	"net"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/database"
	"github.com/basekick-labs/arc/internal/fips"
	"github.com/basekick-labs/arc/internal/license"
	"github.com/basekick-labs/arc/internal/logger"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/tiering"
	"github.com/gofiber/fiber/v2"
	"github.com/gofiber/fiber/v2/middleware/cors"
	"github.com/gofiber/fiber/v2/middleware/recover"
	"github.com/rs/zerolog"
)

// Server represents the HTTP API server
type Server struct {
	// Connections closed without sending a request (#2094, idle_conn.go).
	idleCounters
	app            *fiber.App
	logger         zerolog.Logger
	host           string
	port           int
	maxPayloadSize int64
	tlsEnabled     bool
	tlsCert        string
	tlsKey         string

	// ready is the readiness flag surfaced by /ready (Kubernetes
	// readiness probe; load-balancer health check). Zero = not ready
	// (returns 503); non-zero = ready (returns 200). Starts at zero so
	// startup work — most importantly WAL recovery in Pattern 2
	// shared-storage multi-writer mode (cmd/arc/main.go:701-724) — can
	// complete before the load balancer routes traffic to this writer.
	// MarkReady() is called by main.go once all blocking startup work
	// is done; MarkNotReady() is called by the graceful-shutdown hook
	// so the LB drains this node before Stop() actually closes the
	// listener. See docs/progress/2026-05-26-multi-writer-pattern2.md.
	ready atomic.Bool

	// storageStatus supplies the /health "storage" payload (#603): per-tier
	// backend + credential state from the DuckDB credential refresher
	// machinery. Wired by main.go after database.New; nil until then (the
	// listener only opens after wiring, but the guard keeps tests and future
	// reorderings safe). In-memory reads only — /health never probes S3.
	storageStatus func() map[string]database.StorageTierStatus

	// storageWriteHealth supplies, per tier ("hot", "cold"), what the
	// tier's store answered this node's writes (#2055). Merged into the
	// /health "storage" entries and sampled into
	// arc_storage_write_consecutive_failures. Written by main.go before
	// Start, like the other sources here, and only read after.
	storageWriteHealth map[string]func() storage.WriteHealth

	// mayAcceptIngest backs /ready/write. Nil means "this node takes writes
	// whenever it is ready", which is right for a single-node deployment.
	mayAcceptIngest func() bool
	// mayServeReads is the predicate behind /ready/read (SetReadReadiness).
	mayServeReads func() (bool, string)

	// dbStats supplies the DuckDB connection-pool snapshot for the metrics
	// endpoints (#809). Nil when no database is wired, e.g. a test server or
	// an OSS standalone that never calls SetDBStats — sampleDBStats guards it.
	dbStats func() sql.DBStats

	// storageCredsFailReady: when true (server.storage_credentials_fail_ready,
	// default false), /ready returns 503 while any tier's credential state is
	// "expired" or "unavailable" (#1105). Applied AND-ed after the ready flag — it can only remove
	// readiness, never grant it, so WAL-recovery gating and shutdown drain are
	// untouched. Only those two fail ready: "fallback"/"unknown"/"degraded"
	// deployments may be healthy or permanently credential-less by design and
	// must not flap the LB.
	storageCredsFailReady bool

	// licenseStatus supplies the /health "license" field: tier/status/source/
	// expiry only — no key material, no customer identity, no feature list
	// (unauthenticated endpoint, same posture as the "storage" field). Wired
	// by main.go whenever a license is CONFIGURED — including the
	// configured-but-failed case, which reports tier "oss"/status
	// "unlicensed" so monitoring catches a pod that silently fell back
	// (the invisible state behind the 27-restart field incident). Absent for
	// deployments with no license configured at all.
	licenseStatus func() license.LicenseHealth
	// coldMissingObjects supplies the /health "tiering" field (#1551).
	coldMissingObjects func() *tiering.ColdMissingObjectsStatus

	// onShutdownStart runs first in Shutdown (OnShutdownStart).
	onShutdownStartMu sync.Mutex
	onShutdownStart   []func()

	// queryLifetime ends the queries still running once the shutdown grace
	// is over (QueryLifetime, ShutdownContext); conns tracks the open
	// connections that shutdown closes after that (#1644).
	queryLifetime context.Context
	cancelQueries context.CancelFunc
	conns         *connTracker
}

// ServerConfig holds server configuration
type ServerConfig struct {
	// Host is the bind address. Empty (or "::") is the dual-stack
	// wildcard: IPv4 and IPv6 where the host has IPv6, IPv4 alone where
	// it has none (#2091). Set a specific address (e.g. "127.0.0.1",
	// "::1", "192.0.2.10") to restrict the bind. An explicit IPv4
	// wildcard ("0.0.0.0") is IPv4-only. See ListenNetwork.
	Host           string
	Port           int
	ReadTimeout    time.Duration
	WriteTimeout   time.Duration
	IdleTimeout    time.Duration
	MaxPayloadSize int64 // Maximum request payload size in bytes
	// MaxConnections caps the connections served at once (fasthttp's
	// Concurrency); over it a plain-HTTP connection is answered 503 and
	// closed, a TLS one closed (#2089). 0 is fasthttp's default, 262144;
	// cmd/arc passes server.max_connections or, when that is 0, a cap
	// derived from the open-file limit (DeriveMaxConnections, #2093).
	MaxConnections int
	// NOTE: there is deliberately no ShutdownTimeout here. Shutdown takes its
	// budget as a parameter (see Server.Shutdown); a struct field was set by
	// callers and never read, which made server.shutdown_timeout look wired
	// when it was not (#805).
	// TLS Configuration
	TLSEnabled  bool
	TLSCertFile string
	TLSKeyFile  string

	// ClientRecorder, when set, receives the installation id + version
	// of arcli and SDK clients (Arc-Client-Installation-Id, or arcli's
	// legacy Arcli-Installation-Id header) for telemetry.
	// nil (telemetry disabled) installs no middleware.
	ClientRecorder ClientRecorder
	// AuthRequired tells the client-identity middleware that the auth
	// middleware runs on this server, so only requests it validated are
	// recorded. False (auth disabled) trusts every served request.
	AuthRequired bool
}

// DefaultServerConfig returns default server configuration
func DefaultServerConfig() *ServerConfig {
	return &ServerConfig{
		Port:           8000,
		ReadTimeout:    30 * time.Second,
		WriteTimeout:   30 * time.Second,
		IdleTimeout:    120 * time.Second,
		MaxPayloadSize: 1024 * 1024 * 1024, // 1GB default
	}
}

// ListenAddr canonicalizes (host, port) into the host:port string
// callers hand to a listener — Fiber on the HTTP path, the cluster
// coordinator's advertise/peer logic on the cluster path.
//
// Behavior:
//
//   - host="" is the wildcard (":<port>"), dual-stack when bound on
//     ListenNetwork's "tcp" (#2091).
//   - net.JoinHostPort adds IPv6 brackets when needed; surrounding
//     brackets in user input are stripped first so we never produce
//     an invalid double-bracketed address like "[[::1]]:8000".
//
// The canonicalized host is returned alongside the address so callers
// can use it for logging without re-parsing. Exported so non-api
// callers (cmd/arc) format the same address shape this server does
// — historically this was duplicated with fmt.Sprintf("%s:%d", …)
// which mis-formatted IPv6 literals.
func ListenAddr(host string, port int) (string, string) {
	if len(host) >= 2 && host[0] == '[' && host[len(host)-1] == ']' {
		host = host[1 : len(host)-1]
	}
	return host, net.JoinHostPort(host, strconv.Itoa(port))
}

// ListenNetwork is the network a listener on host binds (#2091): "tcp4" for
// an IPv4 unspecified address ("0.0.0.0", "::ffff:0.0.0.0"), which is the
// explicit IPv4-only wildcard, and "tcp" for everything else. On "tcp" the
// empty host and "::" bind both families where the host has IPv6 (Go sets
// IPV6_V6ONLY=0), and IPv4 alone where it has none; an IPv6 literal binds,
// which "tcp4" refuses; an IPv4 literal binds as on "tcp4"; a hostname binds
// its IPv4 address as on "tcp4", or its IPv6 one when it has no IPv4 (which
// "tcp4" refused). A hostname that resolves to 0.0.0.0 is not recognised and
// binds both families. host is as ListenAddr returns it, without brackets.
func ListenNetwork(host string) string {
	if ip := net.ParseIP(host); ip != nil && ip.IsUnspecified() && ip.To4() != nil {
		return "tcp4"
	}
	return "tcp"
}

// NewServer creates a new HTTP server with Fiber
func NewServer(config *ServerConfig, logger zerolog.Logger) *Server {
	if config == nil {
		config = DefaultServerConfig()
	}

	// Create Fiber app with config
	app := fiber.New(appConfig(config, logger))

	// Middleware
	app.Use(recover.New(recover.Config{
		EnableStackTrace: true,
	}))

	app.Use(cors.New(cors.Config{
		AllowOrigins: "*",
		AllowMethods: "GET,POST,PUT,DELETE,OPTIONS",
		// The request headers a browser may send: x-arc-decimals (#1784) and
		// the Arrow route's encoding options among them.
		AllowHeaders: "Origin,Content-Type,Accept,Authorization,x-api-key,x-arc-database,Content-Encoding,Arcli-Installation-Id,Arc-Client-Installation-Id," + WaitVisibleHeader + "," + FreshnessHeader +
			"," + decimalsHeader + ",x-arc-arrow-dictionary,x-arc-arrow-compression",
		// A browser reads a visible write's answer (#1759) and a fresh
		// query's (#1760).
		ExposeHeaders: VisibleHeader + "," + VisibleReasonHeader + "," + FreshnessAnswerHeader + "," + FreshnessReasonHeader + "," + FreshnessWaitHeader,
	}))

	// Security headers middleware (pass TLS flag for HSTS)
	app.Use(securityHeaders(config.TLSEnabled))

	// Compressed request bodies only where a handler decodes them bounded
	// (request_encoding.go).
	app.Use(rejectEncodedBodies)

	// Client (arcli, SDK) installation ids for telemetry (see client_identity.go).
	if config.ClientRecorder != nil {
		app.Use(clientIdentity(config.ClientRecorder, config.AuthRequired))
	}

	// NOTE: Compression middleware is disabled to allow manual decompression in handlers
	// This prevents double-decompression issues with gzip-compressed MessagePack payloads
	// Response compression is still available via Accept-Encoding handling

	// pprof is NOT registered on the public Fiber app. It used to be —
	// `app.Use(pprof.New())` — but that exposed `/debug/pprof/*` to any
	// network-reachable caller (auth middleware short-circuited it via
	// PublicPrefixes). See cmd/arc/main.go for the opt-in localhost-bound
	// pprof listener started only when ARC_DEBUG_PPROF=1.
	// Closes audit finding #2 from 2026-05-19 (GHSA-j93g-rp6m-j32m).

	// Request logging middleware
	app.Use(requestLogger(logger))

	queryLifetime, cancelQueries := context.WithCancel(context.Background())
	conns := newConnTracker()
	// Fiber never sets ConnState, and app.Server() is the server Listen,
	// ListenTLS and Listener all serve on.
	app.Server().ConnState = conns.connState

	s := &Server{
		queryLifetime:  queryLifetime,
		cancelQueries:  cancelQueries,
		conns:          conns,
		app:            app,
		logger:         logger.With().Str("component", "api-server").Logger(),
		host:           config.Host,
		port:           config.Port,
		maxPayloadSize: config.MaxPayloadSize,
		tlsEnabled:     config.TLSEnabled,
		tlsCert:        config.TLSCertFile,
		tlsKey:         config.TLSKeyFile,
	}
	// Before any other wrapper (unauth_body_limit.go wraps outside it):
	// every network error reaches it.
	app.Server().ErrorHandler = s.idleConnErrorHandler(app.Server().ErrorHandler)
	return s
}

// RegisterRoutes registers all API routes
func (s *Server) RegisterRoutes() {
	// Health check
	s.app.Get("/health", s.healthHandler)

	// Readiness check (for Kubernetes)
	s.app.Get("/ready", s.readyHandler)
	s.app.Get("/ready/write", s.readyWriteHandler)
	s.app.Get("/ready/read", s.readyReadHandler)

	// NOTE: the metrics endpoints are not registered here either; see
	// RegisterMetricsRoutes.

	// NOTE: /api/v1/logs is intentionally NOT registered here. It exposes
	// buffered application logs and must be admin-authenticated. Registering
	// it among these public base routes (before the global auth middleware is
	// installed) left it reachable unauthenticated, because Fiber matches
	// routes in registration order and returns before reaching a later
	// app.Use middleware (GHSA-m3qr-fvp4-78xj). It is now registered via
	// RegisterLogsRoute() AFTER the auth middleware, from cmd/arc/main.go.

	// API v1 routes will be added here
	// MessagePack endpoint will be registered separately
}

// RegisterLogsRoute registers the admin-authenticated application logs
// endpoint. It must be called AFTER the global auth middleware is installed so
// the route sits later in the Fiber stack than the middleware. withAdminAuth
// returns the admin guard when authManager is non-nil, or a passthrough when it
// is nil (authentication disabled), preserving no-auth deployment behaviour.
func (s *Server) RegisterLogsRoute(authManager *auth.AuthManager) {
	s.app.Get("/api/v1/logs", withAdminAuth(authManager), s.logsHandler)
}

// RegisterMetricsRoutes registers /metrics (Prometheus text) and the JSON
// /api/v1/metrics family. main calls it right after the auth and audit
// middleware, like RegisterLogsRoute: whether they are public is the auth
// middleware's public-path list alone (auth.metrics_public). authManager,
// when non-nil, also guards each route itself, so a registration moved ahead
// of the auth middleware refuses every request instead of serving metrics
// without a token (GHSA-m3qr-fvp4-78xj). nil: public (auth off, or
// auth.metrics_public).
func (s *Server) RegisterMetricsRoutes(authManager *auth.AuthManager) {
	h := []fiber.Handler{}
	if authManager != nil {
		h = append(h, requireToken)
	}
	reg := func(path string, handler fiber.Handler) {
		s.app.Get(path, append(append([]fiber.Handler{}, h...), handler)...)
	}
	reg("/metrics", s.metricsHandler)
	reg("/api/v1/metrics", s.apiMetricsHandler)
	reg("/api/v1/metrics/memory", s.memoryMetricsHandler)
	reg("/api/v1/metrics/query-pool", s.queryPoolMetricsHandler)
	reg("/api/v1/metrics/endpoints", s.endpointMetricsHandler)
	reg("/api/v1/metrics/timeseries/:type", s.timeseriesMetricsHandler)
}

// requireToken refuses a request the auth middleware did not authenticate:
// any valid token passes, read-only included, but a route reached without
// one (registered too early, or listed public by mistake) is a 401.
func requireToken(c *fiber.Ctx) error {
	if auth.GetTokenInfo(c) == nil {
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"error": "authentication required"})
	}
	return c.Next()
}

// SetColdMissingObjects wires the /health "tiering" field source: the last
// check of cold tier rows whose object is gone (#1551). fn returns nil while
// there is nothing to report, and the field is then absent.
func (s *Server) SetColdMissingObjects(fn func() *tiering.ColdMissingObjectsStatus) {
	s.coldMissingObjects = fn
}

// SetLicenseStatus wires the /health "license" field source.
func (s *Server) SetLicenseStatus(fn func() license.LicenseHealth) {
	s.licenseStatus = fn
}

// readyWriteHandler answers whether a load balancer should route WRITES to
// this node, which is not the same question as /ready. A reader is ready and
// must not be in a write pool; in local-storage mode only the elected primary
// writer should be; in shared-storage mode every healthy writer should be.
//
// It is strictly narrower than /ready: anything that makes this node unready
// makes it unready for writes too, so the readiness checks run first and this
// endpoint can only subtract. A node draining on expired storage credentials,
// or still replaying its write-ahead log, is not a write target.
func (s *Server) readyWriteHandler(c *fiber.Ctx) error {
	if problem := s.readinessProblem(); problem != nil {
		body := fiber.Map{
			"status": "not_ready",
			"time":   time.Now().UTC().Format(time.RFC3339),
			"reason": problem.reason,
		}
		if problem.tier != "" {
			body["tier"] = problem.tier
		}
		return c.Status(fiber.StatusServiceUnavailable).JSON(body)
	}
	if s.mayAcceptIngest != nil && !s.mayAcceptIngest() {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"status": "not_write_target",
			"time":   time.Now().UTC().Format(time.RFC3339),
			"reason": "this node does not accept writes in its current cluster role; route writes to a writer",
		})
	}
	return c.JSON(fiber.Map{
		"status": "ready",
		"time":   time.Now().UTC().Format(time.RFC3339),
	})
}

// readyReadHandler answers whether a load balancer should route READS to this
// node. Like /ready/write it is strictly narrower than /ready. On a cluster
// whose nodes share one object store, a node that holds no read lease refuses
// every read (cluster/read_lease.go): it is ready, and not a read target.
//
// Unauthenticated, like the other probes, so the reason is a fixed sentence:
// the lease's own reason can carry addresses from a failed sync.
func (s *Server) readyReadHandler(c *fiber.Ctx) error {
	if problem := s.readinessProblem(); problem != nil {
		body := fiber.Map{
			"status": "not_ready",
			"time":   time.Now().UTC().Format(time.RFC3339),
			"reason": problem.reason,
		}
		if problem.tier != "" {
			body["tier"] = problem.tier
		}
		return c.Status(fiber.StatusServiceUnavailable).JSON(body)
	}
	if s.mayServeReads != nil {
		if ok, _ := s.mayServeReads(); !ok {
			// An expected state, logged when the lease is lost: a load
			// balancer polling this would otherwise add an Error line per
			// poll.
			c.Locals(ingestRefusedLocal, true)
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"status": "not_read_target",
				"time":   time.Now().UTC().Format(time.RFC3339),
				"reason": "this node's cluster state is not synced with the leader; route reads to another node",
			})
		}
	}
	return c.JSON(fiber.Map{
		"status": "ready",
		"time":   time.Now().UTC().Format(time.RFC3339),
	})
}

// SetReadReadiness wires the predicate behind /ready/read: whether reads
// should be routed to this node. Left unset (OSS, a node outside a cluster)
// the node serves reads whenever it is ready at all.
func (s *Server) SetReadReadiness(fn func() (bool, string)) {
	s.mayServeReads = fn
}

// SetWriteReadiness wires the predicate behind /ready/write: whether writes
// should be routed to this node. Left unset — OSS, or any non-clustered
// deployment — the node accepts writes whenever it is ready at all.
func (s *Server) SetWriteReadiness(fn func() bool) {
	s.mayAcceptIngest = fn
}

// SetStorageStatus wires the per-tier storage credential status source
// (database.DuckDB.StorageCredentialStatus) into /health and, when
// server.storage_credentials_fail_ready is set, /ready. failReady gates the
// readiness behavior.
func (s *Server) SetStorageStatus(fn func() map[string]database.StorageTierStatus, failReady bool) {
	s.storageStatus = fn
	s.storageCredsFailReady = failReady
}

// SetStorageWriteHealth wires tier's write-outcome source (#2055): the
// tier's storage backend, which records what its store answered this node's
// writes. Report only: neither /health's status nor any /ready endpoint
// reads it. Call before Start.
func (s *Server) SetStorageWriteHealth(tier string, fn func() storage.WriteHealth) {
	if fn == nil {
		return
	}
	if s.storageWriteHealth == nil {
		s.storageWriteHealth = make(map[string]func() storage.WriteHealth, 2)
	}
	s.storageWriteHealth[tier] = fn
}

// sampleStorageWriteHealth refreshes arc_storage_write_consecutive_failures
// from the wired sources. A tier with no source reports 0.
func (s *Server) sampleStorageWriteHealth() {
	m := metrics.Get()
	for _, tier := range metrics.StorageWriteTiers {
		var n int64
		if fn := s.storageWriteHealth[tier]; fn != nil {
			n = fn().ConsecutiveFailures
		}
		m.SetStorageWriteConsecutiveFailures(tier, n)
	}
}

// SetDBStats wires the DuckDB connection-pool stats source
// (database.DuckDB.Stats) into the metrics endpoints.
//
// Sampled when metrics are read rather than pushed on change: sql.DBStats is a
// point-in-time snapshot that is only meaningful at the instant it is
// observed, and a background ticker would either sample too coarsely to catch
// a saturation spike or burn CPU sampling a mutex-guarded struct nobody reads.
//
// The server does not otherwise hold the *database.DuckDB handle, which is why
// this is a setter rather than a constructor field — same shape as
// SetStorageStatus above (#809).
func (s *Server) SetDBStats(fn func() sql.DBStats) {
	s.dbStats = fn
}

// sampleDBStats refreshes the pool gauges if a source is wired. Safe to call
// when it is not: an OSS standalone that never calls SetDBStats leaves the
// gauges at zero rather than panicking.
func (s *Server) sampleDBStats() {
	if s.dbStats == nil {
		return
	}
	metrics.Get().SetDBPoolStats(s.dbStats())
}

// healthHandler returns server health status.
//
// The "storage" field is served UNAUTHENTICATED by design, like the rest of
// /health (a public route: probes and load balancers do not authenticate): it
// contains no bucket/container names, endpoints, prefixes, paths, or key
// material — only tier names, backend types, credential modes, sanitized
// provider labels, expiry timestamps and error counts. That is what probes
// need, and they do not authenticate. Field-incident context:
// a reader served green /health for ~21h while every S3 query failed on
// expired credentials (#603).
//
// A tier's "state" is its CREDENTIAL state. How this node's writes to the
// tier's store went is in last_write ("ok"/"failed": the most recent
// recorded outcome), consecutive_write_failures, last_write_ok_at and
// last_write_failed_at (#2055): absent until a write outcome has been
// recorded. No error text: store errors carry bucket and host names. Not
// covered: writes made by the compaction subprocess (its own backend
// instance), server-side copies, moves and adoptions of existing files, and
// failures of the caller's own body or spent deadline.
//
// "status" stays "ok" regardless of credential state or write outcomes:
// /health is LIVENESS, and both Helm charts point liveness and startup probes
// here. Killing a pod over expired credentials or a refusing store would loop
// it through restarts that mask the problem; traffic routing on credential
// state is /ready's job (opt-in knob), and write outcomes route nothing.
func (s *Server) healthHandler(c *fiber.Ctx) error {
	uptime := time.Since(startTime)
	payload := fiber.Map{
		"status":     "ok",
		"time":       time.Now().UTC().Format(time.RFC3339),
		"uptime":     uptime.String(),
		"uptime_sec": uptime.Seconds(),
	}
	if s.storageStatus != nil {
		if st := s.storageStatus(); len(st) > 0 {
			// Only tiers the credential status reports get write outcomes:
			// a tier entry needs its backend and credentials to make sense.
			// The gauge reports every wired tier.
			for tier, fn := range s.storageWriteHealth {
				ts, ok := st[tier]
				if !ok {
					continue
				}
				wh := fn()
				if wh.LastWrite == "" {
					continue // nothing recorded yet
				}
				n := wh.ConsecutiveFailures
				ts.LastWrite = wh.LastWrite
				ts.ConsecutiveWriteFailures = &n
				ts.LastWriteOKAt = wh.LastOK
				ts.LastWriteFailedAt = wh.LastFailed
				st[tier] = ts
			}
			payload["storage"] = st
		}
	}
	if s.licenseStatus != nil {
		payload["license"] = s.licenseStatus()
	}
	if s.coldMissingObjects != nil {
		// Counts only: /health is unauthenticated, so no paths (#1551).
		if st := s.coldMissingObjects(); st != nil {
			payload["tiering"] = fiber.Map{
				"cold_rows_missing_objects":          st.Lost,
				"cold_rows_missing_objects_hot_copy": st.HotCopy,
				"cold_missing_checked_at":            st.CheckedAt,
			}
		}
	}
	return c.JSON(payload)
}

// readyHandler returns server readiness status for load-balancer health
// checks and Kubernetes readiness probes.
//
// Returns 200 only when the server has finished startup work that must
// complete before accepting traffic — most importantly WAL recovery in
// Pattern 2 shared-storage multi-writer mode, where a writer that just
// restarted must replay un-flushed WAL entries into its Arrow buffer
// before re-opening the ingest gate (otherwise the LB would route
// writes to it and risk duplicate/out-of-order entries on the
// in-flight recovery boundary).
//
// Returns 503 in two cases:
//
//  1. Startup not complete: ready flag not yet flipped via MarkReady().
//     main.go flips it after WAL recovery returns (cmd/arc/main.go:701).
//  2. Graceful shutdown in progress: shutdown hook flips the flag back
//     via MarkNotReady() so the LB drains this node before the listener
//     closes. The /health endpoint stays 200 throughout — operators
//     check /health for liveness ("is the process alive") and /ready
//     for traffic-routing decisions ("should requests go here right
//     now").
//
// notReady describes why this node is not ready, for both readiness endpoints.
type notReady struct {
	reason string
	tier   string
}

// readinessProblem returns the reason this node is not ready, or nil. Shared
// by /ready and /ready/write so the two cannot drift: everything that makes a
// node unready makes it unready for writes too.
func (s *Server) readinessProblem() *notReady {
	if !s.ready.Load() {
		return &notReady{reason: "server is starting up or shutting down; load balancer should not route traffic here"}
	}
	// Opt-in (#603): drain this node while storage credentials are expired.
	// Checked after the ready flag — this can only remove readiness. Only
	// "expired" and "unavailable" qualify: in both no query can read the tier.
	// "unavailable" is a tier with no fallback secret whose credentials were
	// never resolved (GCS, #1105); "fallback" still has DuckDB's own chain.
	if s.storageCredsFailReady && s.storageStatus != nil {
		st := s.storageStatus()
		// Deterministic order so incident logs are stable when both tiers are
		// expired.
		for _, tier := range []string{"hot", "cold"} {
			ts, ok := st[tier]
			switch {
			case !ok:
			case ts.State == database.CredStateExpired:
				return &notReady{reason: "storage_credentials_expired", tier: tier}
			case ts.State == database.CredStateUnavailable:
				return &notReady{reason: "storage_credentials_unavailable", tier: tier}
			}
		}
	}
	return nil
}

func (s *Server) readyHandler(c *fiber.Ctx) error {
	if problem := s.readinessProblem(); problem != nil {
		body := fiber.Map{
			"status": "not_ready",
			"time":   time.Now().UTC().Format(time.RFC3339),
			"reason": problem.reason,
		}
		if problem.tier != "" {
			body["tier"] = problem.tier
		}
		return c.Status(fiber.StatusServiceUnavailable).JSON(body)
	}

	uptime := time.Since(startTime).Seconds()
	return c.JSON(fiber.Map{
		"status":     "ready",
		"time":       time.Now().UTC().Format(time.RFC3339),
		"uptime_sec": uptime,
	})
}

// MarkReady flips the readiness flag to true. Called by main.go once
// all blocking startup work (notably WAL recovery in Pattern 2
// shared-storage multi-writer mode) has completed and the server is
// safe for the load balancer to route traffic to.
func (s *Server) MarkReady() {
	s.ready.Store(true)
}

// MarkNotReady flips the readiness flag to false. Called by the
// graceful-shutdown hook so the load balancer stops routing new
// traffic to this node before the HTTP listener closes. In-flight
// requests still drain via Fiber's normal shutdown handling.
func (s *Server) MarkNotReady() {
	s.ready.Store(false)
}

// metricsHandler returns metrics in Prometheus format or JSON
func (s *Server) metricsHandler(c *fiber.Ctx) error {
	// Refresh the pool gauges before reading; they are sampled on demand
	// rather than pushed, so an unsampled read would serve a stale snapshot
	// (#809).
	s.sampleDBStats()
	s.sampleStorageWriteHealth()
	m := metrics.Get()

	// Check Accept header for format preference
	accept := c.Get("Accept")
	if accept == "application/json" {
		return c.JSON(m.Snapshot())
	}

	// Default to Prometheus text format
	c.Set("Content-Type", "text/plain; version=0.0.4; charset=utf-8")
	return c.SendString(m.PrometheusFormat())
}

// apiMetricsHandler returns all metrics in JSON format (API v1)
func (s *Server) apiMetricsHandler(c *fiber.Ctx) error {
	// Refresh the pool gauges before reading; they are sampled on demand
	// rather than pushed, so an unsampled read would serve a stale snapshot
	// (#809).
	s.sampleDBStats()
	s.sampleStorageWriteHealth()
	m := metrics.Get()
	snapshot := m.Snapshot()
	snapshot["timestamp"] = time.Now().UTC().Format(time.RFC3339)
	return c.JSON(snapshot)
}

// memoryMetricsHandler returns detailed memory metrics
func (s *Server) memoryMetricsHandler(c *fiber.Ctx) error {
	var memStats runtime.MemStats
	runtime.ReadMemStats(&memStats)

	return c.JSON(fiber.Map{
		"timestamp": time.Now().UTC().Format(time.RFC3339),
		"memory": fiber.Map{
			// General
			"alloc_bytes":       memStats.Alloc,
			"total_alloc_bytes": memStats.TotalAlloc,
			"sys_bytes":         memStats.Sys,
			"lookups":           memStats.Lookups,
			"mallocs":           memStats.Mallocs,
			"frees":             memStats.Frees,

			// Heap
			"heap_alloc_bytes":    memStats.HeapAlloc,
			"heap_sys_bytes":      memStats.HeapSys,
			"heap_idle_bytes":     memStats.HeapIdle,
			"heap_inuse_bytes":    memStats.HeapInuse,
			"heap_released_bytes": memStats.HeapReleased,
			"heap_objects":        memStats.HeapObjects,

			// Stack
			"stack_inuse_bytes": memStats.StackInuse,
			"stack_sys_bytes":   memStats.StackSys,

			// Off-heap
			"mspan_inuse_bytes":   memStats.MSpanInuse,
			"mspan_sys_bytes":     memStats.MSpanSys,
			"mcache_inuse_bytes":  memStats.MCacheInuse,
			"mcache_sys_bytes":    memStats.MCacheSys,
			"buck_hash_sys_bytes": memStats.BuckHashSys,
			"gc_sys_bytes":        memStats.GCSys,
			"other_sys_bytes":     memStats.OtherSys,

			// GC
			"gc_cycles":         memStats.NumGC,
			"gc_pause_total_ns": memStats.PauseTotalNs,
			"gc_pause_ns":       memStats.PauseNs[(memStats.NumGC+255)%256], // Last GC pause
			"gc_cpu_fraction":   memStats.GCCPUFraction,
			"next_gc_bytes":     memStats.NextGC,
			"last_gc_time":      time.Unix(0, int64(memStats.LastGC)).UTC().Format(time.RFC3339),
		},
		"runtime": fiber.Map{
			"goroutines":  runtime.NumGoroutine(),
			"num_cpu":     runtime.NumCPU(),
			"gomaxprocs":  runtime.GOMAXPROCS(0),
			"go_version":  runtime.Version(),
			"go_os":       runtime.GOOS,
			"go_arch":     runtime.GOARCH,
			"cgo_calls":   runtime.NumCgoCall(),
			"uptime_secs": time.Since(startTime).Seconds(),
		},
	})
}

// queryPoolMetricsHandler returns DuckDB connection pool metrics
func (s *Server) queryPoolMetricsHandler(c *fiber.Ctx) error {
	// Refresh the pool gauges before reading; they are sampled on demand
	// rather than pushed, so an unsampled read would serve a stale snapshot
	// (#809).
	s.sampleDBStats()
	s.sampleStorageWriteHealth()
	m := metrics.Get()
	snapshot := m.Snapshot()

	return c.JSON(fiber.Map{
		"timestamp": time.Now().UTC().Format(time.RFC3339),
		"pool": fiber.Map{
			"connections_open":     snapshot["db_connections_open"],
			"connections_in_use":   snapshot["db_connections_in_use"],
			"connections_idle":     snapshot["db_connections_idle"],
			"query_requests":       snapshot["query_requests_total"],
			"query_success":        snapshot["query_success_total"],
			"query_errors":         snapshot["query_errors_total"],
			"query_rows_returned":  snapshot["query_rows_total"],
			"query_latency_sum_us": snapshot["query_latency_sum_us"],
			"query_latency_count":  snapshot["query_latency_count"],
		},
	})
}

// endpointMetricsHandler returns per-endpoint statistics
func (s *Server) endpointMetricsHandler(c *fiber.Ctx) error {
	m := metrics.Get()
	snapshot := m.Snapshot()

	httpLatencyAvgMs := float64(0)
	if count, ok := snapshot["http_latency_count"].(int64); ok && count > 0 {
		if sum, ok := snapshot["http_latency_sum_us"].(int64); ok {
			httpLatencyAvgMs = float64(sum) / float64(count) / 1000.0
		}
	}

	queryLatencyAvgMs := float64(0)
	if count, ok := snapshot["query_latency_count"].(int64); ok && count > 0 {
		if sum, ok := snapshot["query_latency_sum_us"].(int64); ok {
			queryLatencyAvgMs = float64(sum) / float64(count) / 1000.0
		}
	}

	return c.JSON(fiber.Map{
		"timestamp": time.Now().UTC().Format(time.RFC3339),
		"http": fiber.Map{
			"requests_total":   snapshot["http_requests_total"],
			"requests_success": snapshot["http_requests_success"],
			"requests_error":   snapshot["http_requests_error"],
			"latency_avg_ms":   httpLatencyAvgMs,
			"latency_sum_us":   snapshot["http_latency_sum_us"],
			"latency_count":    snapshot["http_latency_count"],
		},
		"ingestion": fiber.Map{
			"records_total": snapshot["ingest_records_total"],
			"bytes_total":   snapshot["ingest_bytes_total"],
			"batches_total": snapshot["ingest_batches_total"],
			"errors_total":  snapshot["ingest_errors_total"],
		},
		"msgpack": fiber.Map{
			"requests_total": snapshot["msgpack_requests_total"],
			"records_total":  snapshot["msgpack_records_total"],
			"bytes_total":    snapshot["msgpack_bytes_total"],
		},
		"lineprotocol": fiber.Map{
			"requests_total": snapshot["lineprotocol_requests_total"],
			"records_total":  snapshot["lineprotocol_records_total"],
			"bytes_total":    snapshot["lineprotocol_bytes_total"],
		},
		"prometheus_remote_write": fiber.Map{
			"requests_total": snapshot["prometheus_remote_write_requests_total"],
			"records_total":  snapshot["prometheus_remote_write_records_total"],
			"bytes_total":    snapshot["prometheus_remote_write_bytes_total"],
			"errors_total":   snapshot["prometheus_remote_write_errors_total"],
		},
		"query": fiber.Map{
			"requests_total": snapshot["query_requests_total"],
			"success_total":  snapshot["query_success_total"],
			"errors_total":   snapshot["query_errors_total"],
			"rows_total":     snapshot["query_rows_total"],
			"latency_avg_ms": queryLatencyAvgMs,
		},
		"buffer": fiber.Map{
			"records_buffered":      snapshot["buffer_records_buffered"],
			"records_queued":        snapshot["buffer_records_queued"],
			"records_inflight":      snapshot["buffer_records_inflight"],
			"records_written":       snapshot["buffer_records_written"],
			"records_dropped_total": snapshot["buffer_records_dropped_total"],
			"flushes_total":         snapshot["buffer_flushes_total"],
			"errors_total":          snapshot["buffer_errors_total"],
			"flush_failures_total":  snapshot["buffer_flush_failures_total"],
			"queue_depth":           snapshot["buffer_queue_depth"],
		},
		"storage": fiber.Map{
			"writes_total":      snapshot["storage_writes_total"],
			"write_bytes_total": snapshot["storage_write_bytes_total"],
			"reads_total":       snapshot["storage_reads_total"],
			"read_bytes_total":  snapshot["storage_read_bytes_total"],
			"errors_total":      snapshot["storage_errors_total"],
		},
		"compaction": fiber.Map{
			"jobs_total":       snapshot["compaction_jobs_total"],
			"jobs_success":     snapshot["compaction_jobs_success"],
			"jobs_failed":      snapshot["compaction_jobs_failed"],
			"jobs_interrupted": snapshot["compaction_jobs_interrupted"],
			"files_compacted":  snapshot["compaction_files_compacted"],
			"bytes_read":       snapshot["compaction_bytes_read"],
			"bytes_written":    snapshot["compaction_bytes_written"],
		},
		"auth": fiber.Map{
			"requests_total": snapshot["auth_requests_total"],
			"cache_hits":     snapshot["auth_cache_hits"],
			"cache_misses":   snapshot["auth_cache_misses"],
			"failures_total": snapshot["auth_failures_total"],
		},
	})
}

var startTime = time.Now()

// Start starts the HTTP server
func (s *Server) Start() error {
	protocol := "HTTP"
	if s.tlsEnabled {
		protocol = "HTTPS"
	}

	host, addr := ListenAddr(s.host, s.port)

	// Wildcard variants read differently in logs so an operator
	// debugging "why can't IPv6 clients connect" can see at a
	// glance which wildcard is in effect (ListenNetwork). The address
	// actually bound is logged too, once the listener exists (logBound).
	// Other values are logged verbatim.
	var loggedHost string
	ip := net.ParseIP(host)
	switch {
	case host == "":
		loggedHost = "* (wildcard, dual-stack where IPv6 is available)"
	case ListenNetwork(host) == "tcp4":
		loggedHost = host + " (wildcard, IPv4-only)"
	case ip != nil && ip.IsUnspecified():
		loggedHost = host + " (wildcard, dual-stack where IPv6 is available)"
	default:
		loggedHost = host
	}
	s.logger.Info().
		Str("host", loggedHost).
		Int("port", s.port).
		Bool("tls_enabled", s.tlsEnabled).
		Str("protocol", protocol).
		Msg("Starting Arc server")

	go s.warnRejectedConnections(s.QueryLifetime(), time.Minute)
	go s.warnIdleConnections(s.QueryLifetime(), time.Minute)

	// Start server in goroutine
	go func() {
		var err error
		if s.tlsEnabled {
			s.logger.Info().
				Str("cert_file", s.tlsCert).
				Str("key_file", s.tlsKey).
				Msg("TLS enabled - starting HTTPS server")
			if fips.BuildTagged {
				// FIPS build only: build our own TLS listener instead of
				// Fiber's app.ListenTLS (which constructs an opaque tls.Config
				// we cannot influence). fips.HardenTLSConfig pins FIPS-approved
				// versions/cipher-suites/curves — the only way to control the
				// public API's negotiated suites for an auditor-defensible FIPS
				// posture. The default build keeps Fiber's ListenTLS
				// configuration (standardTLSListener) so standard-build TLS
				// behavior is untouched.
				var ln net.Listener
				ln, err = s.hardenedTLSListener(addr)
				if err == nil {
					s.logBound(ln)
					err = s.app.Listener(ln)
				}
			} else {
				var ln net.Listener
				ln, err = s.standardTLSListener(addr)
				if err == nil {
					s.logBound(ln)
					err = s.app.Listener(ln)
				}
			}
		} else {
			var ln net.Listener
			ln, err = s.listen(s.app.Config().Network, addr)
			if err == nil {
				s.logBound(ln)
				err = s.app.Listener(ln)
			}
		}

		if err != nil {
			s.logger.Fatal().Err(err).Msg("Failed to start server")
		}
	}()

	return nil
}

// logBound logs the address the API listener actually bound (#2091):
// "[::]:8000" is the dual-stack wildcard, which serves IPv4 alone on a host
// whose IPv6 is disabled; "0.0.0.0:8000" is IPv4 only (an IPv4 wildcard host,
// or a kernel with no IPv6 at all).
func (s *Server) logBound(ln net.Listener) {
	s.logger.Info().Str("address", ln.Addr().String()).Str("network", s.app.Config().Network).Msg("Arc API listening")
}

// hardenedTLSListener loads the server keypair and returns a TLS net.Listener
// whose tls.Config is restricted to FIPS-approved versions, cipher suites, and
// curves (see fips.HardenTLSConfig). Used instead of Fiber's app.ListenTLS so
// Arc — not Fiber — owns the public API's TLS policy.
//
// NextProtos advertises ONLY "http/1.1" over ALPN. Fiber's engine (fasthttp)
// is HTTP/1.1-only — it does not implement HTTP/2 server-side, and Fiber's own
// ListenTLS sets no h2 ALPN either — so advertising "h2" here would let a
// client negotiate a protocol the server cannot speak. Setting "http/1.1"
// explicitly matches what a default TLS server negotiates and avoids that
// mismatch. (The h2 references elsewhere in Arc are the outbound net/http
// clients for S3/cluster, not this server.)
func (s *Server) hardenedTLSListener(addr string) (net.Listener, error) {
	cert, err := tls.LoadX509KeyPair(s.tlsCert, s.tlsKey)
	if err != nil {
		return nil, fmt.Errorf("load API TLS keypair: %w", err)
	}
	tlsCfg := fips.HardenTLSConfig(&tls.Config{
		Certificates: []tls.Certificate{cert},
		NextProtos:   []string{"http/1.1"},
	})
	ln, err := net.Listen(s.app.Config().Network, addr)
	if err != nil {
		return nil, fmt.Errorf("listen on %s: %w", addr, err)
	}
	return tls.NewListener(newRetryListener(ln, s.logger), tlsCfg), nil
}

// Arc builds the API listener itself, instead of calling Fiber's Listen or
// ListenTLS, so that it can sit behind a retryListener: out of file
// descriptors, fasthttp would otherwise stop accepting for good and Arc exit
// (#2089). Fiber's Listener serves it as Listen and ListenTLS would: the same
// hooks, and a TLS listener is recognised as TLS.

// listen binds addr on network, Fiber's configured network
// (ListenNetwork of server.host, #2091), behind a retryListener. The error
// wording is Fiber's.
func (s *Server) listen(network, addr string) (net.Listener, error) {
	ln, err := net.Listen(network, addr)
	if err != nil {
		return nil, fmt.Errorf("failed to listen: %w", err)
	}
	return newRetryListener(ln, s.logger), nil
}

// standardTLSListener is the listener Fiber's ListenTLS builds (Fiber
// v2.52 ListenTLSWithCertificate: TLS 1.2 minimum, its TLSHandler for
// ClientHelloInfo), over a retryListener. The TLS listener stays outermost
// so Fiber still sees a TLS listener. It is a copy: when Fiber is upgraded,
// compare it with ListenTLSWithCertificate, or the standard build's TLS
// drifts from Fiber's.
func (s *Server) standardTLSListener(addr string) (net.Listener, error) {
	if s.tlsCert == "" || s.tlsKey == "" {
		return nil, errors.New("tls: provide a valid cert or key path")
	}
	cert, err := tls.LoadX509KeyPair(s.tlsCert, s.tlsKey)
	if err != nil {
		return nil, fmt.Errorf("tls: cannot load TLS key pair from certFile=%q and keyFile=%q: %w", s.tlsCert, s.tlsKey, err)
	}
	tlsHandler := &fiber.TLSHandler{}
	tlsCfg := &tls.Config{
		MinVersion:     tls.VersionTLS12,
		Certificates:   []tls.Certificate{cert},
		GetCertificate: tlsHandler.GetClientInfo,
	}
	ln, err := s.listen(s.app.Config().Network, addr)
	if err != nil {
		return nil, err
	}
	s.app.SetTLSHandler(tlsHandler)
	return tls.NewListener(ln, tlsCfg), nil
}

// OnShutdownStart registers fn to run when Shutdown starts, before the HTTP
// server drains: the point at which fasthttp ends its requests' contexts. The
// cluster router's StopForwards is registered here, so a forward, which does
// not run on its request's context (#1629), ends when it used to.
func (s *Server) OnShutdownStart(fn func()) {
	s.onShutdownStartMu.Lock()
	s.onShutdownStart = append(s.onShutdownStart, fn)
	s.onShutdownStartMu.Unlock()
}

// Shutdown drains the server within timeout: ShutdownContext with that
// budget.
func (s *Server) Shutdown(timeout time.Duration) error {
	return s.ShutdownContext(context.Background(), timeout)
}

// WaitForShutdown blocks until shutdown signal is received
func (s *Server) WaitForShutdown(shutdownTimeout time.Duration) {
	quit := make(chan os.Signal, 1)
	signal.Notify(quit, syscall.SIGINT, syscall.SIGTERM)

	sig := <-quit
	s.logger.Info().Str("signal", sig.String()).Msg("Received shutdown signal")

	if err := s.Shutdown(shutdownTimeout); err != nil {
		s.logger.Error().Err(err).Msg("Shutdown error")
	}
}

// GetApp returns the underlying Fiber app (for registering custom routes)
func (s *Server) GetApp() *fiber.App {
	return s.app
}

// GetMaxPayloadSize returns the configured maximum payload size in bytes
func (s *Server) GetMaxPayloadSize() int64 {
	return s.maxPayloadSize
}

// logsHandler returns recent application logs
func (s *Server) logsHandler(c *fiber.Ctx) error {
	// Parse query parameters
	limit := 100
	if l := c.Query("limit"); l != "" {
		if parsed, err := strconv.Atoi(l); err == nil && parsed > 0 && parsed <= 1000 {
			limit = parsed
		}
	}

	level := c.Query("level") // e.g., "error", "warn", "info", "debug"

	sinceMinutes := 60
	if sm := c.Query("since_minutes"); sm != "" {
		if parsed, err := strconv.Atoi(sm); err == nil && parsed > 0 && parsed <= 1440 {
			sinceMinutes = parsed
		}
	}

	// Get logs from buffer
	buffer := logger.GetBuffer()
	entries := buffer.GetRecent(limit, level, sinceMinutes)

	return c.JSON(fiber.Map{
		"timestamp":     time.Now().UTC().Format(time.RFC3339),
		"count":         len(entries),
		"limit":         limit,
		"level_filter":  level,
		"since_minutes": sinceMinutes,
		"logs":          entries,
	})
}

// timeseriesMetricsHandler returns time-series metrics data
func (s *Server) timeseriesMetricsHandler(c *fiber.Ctx) error {
	metricType := c.Params("type") // system, application, api

	durationMinutes := 30
	if dm := c.Query("duration_minutes"); dm != "" {
		if parsed, err := strconv.Atoi(dm); err == nil && parsed > 0 && parsed <= 1440 {
			durationMinutes = parsed
		}
	}

	collector := metrics.GetTimeSeriesCollector()
	var points []metrics.TimeSeriesPoint

	switch metricType {
	case "system":
		points = collector.GetSystem(durationMinutes)
	case "application":
		points = collector.GetApplication(durationMinutes)
	case "api":
		points = collector.GetAPI(durationMinutes)
	default:
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error":       "Invalid metric type",
			"valid_types": []string{"system", "application", "api"},
		})
	}

	return c.JSON(fiber.Map{
		"timestamp":        time.Now().UTC().Format(time.RFC3339),
		"type":             metricType,
		"duration_minutes": durationMinutes,
		"points_count":     len(points),
		"data":             points,
	})
}

// customErrorHandler handles Fiber errors
func customErrorHandler(logger zerolog.Logger) fiber.ErrorHandler {
	return func(c *fiber.Ctx, err error) error {
		code := fiber.StatusInternalServerError

		if e, ok := err.(*fiber.Error); ok {
			code = e.Code
		}

		// A connection that closed without sending a request (#2094):
		// counted, and reported once a minute by warnIdleConnections.
		if isIdleConnError(c) {
			logger.Debug().Err(err).Int("status", code).Str("remote", c.IP()).
				Msg("Connection closed without sending a request")
		} else {
			logger.Error().
				Err(err).
				Int("status", code).
				Str("method", c.Method()).
				Str("path", c.Path()).
				Msg("Request error")
		}

		return c.Status(code).JSON(fiber.Map{
			"error": err.Error(),
		})
	}
}

// securityHeaders adds security headers to all responses
func securityHeaders(tlsEnabled bool) fiber.Handler {
	return func(c *fiber.Ctx) error {
		// Prevent clickjacking - deny framing from any origin
		c.Set("X-Frame-Options", "DENY")

		// Prevent MIME type sniffing - browsers should trust Content-Type
		c.Set("X-Content-Type-Options", "nosniff")

		// XSS protection (legacy, but still useful for older browsers)
		c.Set("X-XSS-Protection", "1; mode=block")

		// Referrer policy - don't leak referrer to other origins
		c.Set("Referrer-Policy", "strict-origin-when-cross-origin")

		// Permissions policy - disable unnecessary browser features
		c.Set("Permissions-Policy", "geolocation=(), microphone=(), camera=()")

		// Content Security Policy - restrict resource loading
		// Note: API-only service, so restrictive CSP is appropriate
		c.Set("Content-Security-Policy", "default-src 'none'; frame-ancestors 'none'")

		// HSTS - Only set when TLS is enabled (native TLS termination)
		// max-age=31536000 = 1 year, includeSubDomains for comprehensive protection
		// Note: When TLS is terminated by a reverse proxy, HSTS should be set there instead
		if tlsEnabled {
			c.Set("Strict-Transport-Security", "max-age=31536000; includeSubDomains")
		}

		return c.Next()
	}
}

// requestLogger logs errors only and collects metrics
func requestLogger(logger zerolog.Logger) fiber.Handler {
	return func(c *fiber.Ctx) error {
		start := time.Now()

		// Process request
		err := c.Next()

		// Collect metrics (always)
		duration := time.Since(start)
		status := c.Response().StatusCode()
		m := metrics.Get()

		m.IncHTTPRequests()
		// A write that waited until its rows were visible (#1759) is
		// recorded in arc_ingest_wait_visible_seconds instead: its seconds
		// would swamp the HTTP latency of every other request.
		// So is a fresh query that waited for its flushes (#1760), in
		// arc_query_fresh_flush_seconds.
		waited, _ := c.Locals(waitVisibleLocal).(bool)
		freshWaited, _ := c.Locals(freshWaitedLocal).(bool)
		if !waited && !freshWaited {
			m.RecordHTTPLatency(duration.Microseconds())
		}

		if status >= 400 {
			m.IncHTTPError()
		} else {
			m.IncHTTPSuccess()
		}

		// OPTIMIZATION: Only log errors (status >= 400) to save 20% CPU
		// Profiling showed request logging consuming 19.62% of CPU time.
		// A fence refusal, or another refused write (#676), is expected and
		// logged by reason elsewhere (#1268).
		fenced, _ := c.Locals(ingestFencedLocal).(bool)
		refused, _ := c.Locals(ingestRefusedLocal).(bool)
		if status >= 400 && !fenced && !refused {
			logEvent := logger.Warn()
			if status >= 500 {
				logEvent = logger.Error()
			}

			logEvent.
				Str("method", c.Method()).
				Str("path", c.Path()).
				Int("status", status).
				Dur("duration_ms", duration).
				Int("size", len(c.Response().Body())).
				Str("ip", c.IP()).
				Msg("HTTP request error")
		}

		return err
	}
}

// appConfig is the Fiber configuration of the HTTP server. Tests that need a
// request to reach a handler as it does in production build their app from it
// (#1070: with multipart pre-parsing off, an upload stays in the request body
// as received and is forwarded as is).
func appConfig(config *ServerConfig, logger zerolog.Logger) fiber.Config {
	host, _ := ListenAddr(config.Host, config.Port)
	return fiber.Config{
		AppName:      "Arc Time-Series Database",
		ReadTimeout:  config.ReadTimeout,
		WriteTimeout: config.WriteTimeout,
		IdleTimeout:  config.IdleTimeout,
		// The network every API listener binds (#2091): Fiber's default
		// is "tcp4", IPv4 only.
		Network: ListenNetwork(host),
		// server.max_connections (#2089), or derived from the open-file
		// limit by cmd/arc (#2093). Fiber maps 0 to fasthttp's default of
		// 256*1024.
		Concurrency:           config.MaxConnections,
		BodyLimit:             int(config.MaxPayloadSize),
		DisableStartupMessage: true,
		ErrorHandler:          customErrorHandler(logger),
		// CRITICAL: Disable automatic request body parsing to preserve gzip-compressed payloads
		DisablePreParseMultipartForm: true,
		// StreamRequestBody allows us to handle compressed bodies manually
		// (the whole body is read before any middleware, auth included;
		// server.max_unauthenticated_payload_size bounds it for a request
		// without a valid credential, unauth_body_limit.go)
		StreamRequestBody: false, // Keep false to get full body at once
	}
}
