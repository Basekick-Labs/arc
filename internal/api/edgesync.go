package api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"github.com/basekick-labs/arc/internal/ingest"
	"strconv"
	"time"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster/security"
	"github.com/basekick-labs/arc/internal/edgesync"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// Sync request headers. The spoke sends its native path; the hub namespaces it.
const (
	headerSpokeID = "X-Arc-Spoke-ID"
	headerHubID   = "X-Arc-Sync-HubID"
	headerPath    = "X-Arc-Sync-Path"
	headerSHA256  = "X-Arc-Sync-SHA256"
	headerSize    = "X-Arc-Sync-Size"
	headerOffset  = "X-Arc-Sync-Offset"
	headerNonce   = "X-Arc-Sync-Nonce"
	headerTS      = "X-Arc-Sync-Timestamp"
	headerMAC     = "X-Arc-Sync-MAC"
)

// receiveTimeout bounds a single file transfer. Generous because a large
// Parquet file over a constrained link is the expected case, not an anomaly.
const receiveTimeout = 30 * time.Minute

// reconcileTimeout bounds a discovery request. Much shorter than a transfer:
// reconcile is a bounded SQLite lookup, so anything slow is a symptom rather
// than a large file.
const reconcileTimeout = 2 * time.Minute

// SpokeSecretLookup returns the shared secret registered for a spoke.
//
// Per-spoke secrets are the point: revoking one edge must not re-key the
// fleet. Returning ok=false rejects the request without disclosing whether the
// spoke is unknown or merely disabled.
type SpokeSecretLookup func(ctx context.Context, spokeID string) (secret string, ok bool)

// EdgeSyncHandler serves the hub side of edge-to-cloud sync.
type EdgeSyncHandler struct {
	receiver    *edgesync.Receiver
	reconciler  *edgesync.Reconciler
	lookup      SpokeSecretLookup
	replay      security.ReplayGuard
	authManager *auth.AuthManager
	// rbac decides a team-member token's write on the spoke's namespace
	// (#1561). nil when no RBAC checker is wired (auth disabled).
	rbac         RBACChecker
	hubID        string
	maxFileBytes int64
	logger       zerolog.Logger
	// writesStopped: see EdgeSyncHandlerConfig.WritesStopped.
	writesStopped func() bool
}

// EdgeSyncHandlerConfig configures the handler.
type EdgeSyncHandlerConfig struct {
	Receiver *edgesync.Receiver

	// Reconciler answers batch discovery. Required — without it a spoke
	// returning from a long outage would have to probe file by file.
	Reconciler *edgesync.Reconciler

	// SpokeSecrets resolves a spoke's shared secret. Required — without it
	// every request would be unauthenticated.
	SpokeSecrets SpokeSecretLookup

	// Replay consumes nonces so a captured request cannot be replayed inside
	// the freshness window. Required.
	Replay security.ReplayGuard

	// HubID identifies this hub. It is bound into the request MAC, so a
	// request minted for another hub sharing the spoke's secret is rejected.
	HubID string

	// MaxFileBytes caps a single upload. Required and must be > 0.
	MaxFileBytes int64

	AuthManager *auth.AuthManager
	// RBAC checks a token's write grant on the database and measurement a
	// pushed file is served under ({spoke_id}, the spoke's database). Set
	// with AuthManager; nil (no RBAC wired) leaves the coarse permissions to
	// decide. Never assign a nil *auth.RBACManager here: the typed nil would
	// pass the nil checks and then be called.
	RBAC   RBACChecker
	Logger zerolog.Logger

	// WritesStopped, when set, reports whether the expired license's grace
	// period stops ingestion (days 7-14); a pushed file is then refused like
	// any live write. nil never refuses.
	WritesStopped func() bool
}

// NewEdgeSyncHandler validates configuration and returns a ready handler.
//
// Every dependency that carries a security property is required rather than
// optional: a nil secret lookup or replay guard would silently downgrade
// authentication, and a handler that half-works is worse than one that refuses
// to start.
func NewEdgeSyncHandler(cfg EdgeSyncHandlerConfig) (*EdgeSyncHandler, error) {
	if cfg.Receiver == nil {
		return nil, errors.New("edgesync handler: receiver is required")
	}
	if cfg.Reconciler == nil {
		return nil, errors.New("edgesync handler: reconciler is required")
	}
	if cfg.SpokeSecrets == nil {
		return nil, errors.New("edgesync handler: spoke secret lookup is required")
	}
	if cfg.Replay == nil {
		return nil, errors.New("edgesync handler: replay guard is required")
	}
	if cfg.HubID == "" {
		return nil, errors.New("edgesync handler: hub ID is required")
	}
	if cfg.MaxFileBytes <= 0 {
		return nil, errors.New("edgesync handler: max file bytes must be > 0")
	}
	return &EdgeSyncHandler{
		receiver:     cfg.Receiver,
		reconciler:   cfg.Reconciler,
		lookup:       cfg.SpokeSecrets,
		replay:       cfg.Replay,
		authManager:  cfg.AuthManager,
		rbac:         cfg.RBAC,
		hubID:        cfg.HubID,
		maxFileBytes: cfg.MaxFileBytes,
		// logger.Get already sets component; adding it again duplicates the key.
		logger:        cfg.Logger,
		writesStopped: cfg.WritesStopped,
	}, nil
}

// RegisterRoutes mounts the hub receive endpoints.
//
// Two independent authentication layers, both mandatory:
//
//   - Arc's API token auth, so the endpoint is not reachable by an anonymous
//     caller even before sync-specific checks run.
//   - Per-spoke HMAC inside the handler, which is what actually binds the
//     request to a spoke identity and its content.
//
// The token layer alone is insufficient (it proves a caller has *an* Arc
// token, not that it is a given spoke), and the HMAC alone would leave the
// endpoint reachable by anyone who can guess a spoke ID. Both, always.
func (h *EdgeSyncHandler) RegisterRoutes(app fiber.Router) {
	group := app.Group("/api/v1/sync")

	// A route-level body limit, ahead of everything else. The Content-Length
	// pre-checks below cannot bound a chunked request (there is no declared
	// length to check), and the body is buffered before routing — so without
	// this an unauthenticated caller could stream past both caps. Sized to the
	// larger of the two per-route limits, since one group serves both.
	// (With server.max_unauthenticated_payload_size set, a request without a
	// valid credential is refused at that size before routing, #2031.)
	bodyLimit := h.maxFileBytes
	if rb := h.maxReconcileBytes(); rb > bodyLimit {
		bodyLimit = rb
	}
	group.Use(func(c *fiber.Ctx) error {
		if int64(len(c.Body())) > bodyLimit {
			return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{
				"error": "request body exceeds the edge sync limit",
			})
		}
		return c.Next()
	})

	// Write-level, not admin: these endpoints are ingest-shaped (a spoke
	// pushes data files). Requiring admin here would force every spoke to
	// hold a credential that can also rotate tokens and delete data on the
	// hub. The spoke presents the token from ARC_EDGE_SYNC_HUB_TOKEN.
	//
	// The door admits a token holding write on anything, RBAC included, as
	// the ingest routes do (#1559); each handler then checks the token's
	// write grant on the namespace the files land in, {spoke_id} / the
	// spoke's database (#1561), after the request MAC. nil authManager (auth
	// disabled) is a passthrough.
	group.Use(withAnyResourceWriteAuth(h.authManager, h.rbac))

	group.Post("/file", h.receiveFile)
	group.Post("/reconcile", h.reconcile)

	h.logger.Info().
		Str("hub_id", h.hubID).
		Bool("resume_supported", h.receiver.SupportsResume()).
		Msg("Edge sync receive routes registered")
}

// receiveFile handles POST /api/v1/sync/file.
func (h *EdgeSyncHandler) receiveFile(c *fiber.Ctx) error {
	// A pushed file is ingestion: refused on grace days 7-14 of an expired
	// license, as every live write is, before anything is read or stored.
	if h.writesStopped != nil && h.writesStopped() {
		return respondIngestRefused(c, ingest.ErrLicenseWritesStopped)
	}
	// Size check FIRST, before anything else touches the request.
	//
	// The Fiber app runs with StreamRequestBody=false, so fasthttp has already
	// buffered the body by the time this handler is entered — but rejecting
	// here still bounds what an attacker can make the hub hold, because the
	// route-level limit is what an operator can tune down from the global
	// server.max_payload_size (1GB by default). Without it, any party who can
	// reach the port could pin up to 1GB per connection with no token and no
	// spoke secret, unless server.max_unauthenticated_payload_size is set
	// (#2031: then a request without a valid token is refused at that size
	// before its body is read).
	if cl := c.Request().Header.ContentLength(); cl > 0 && int64(cl) > h.maxFileBytes {
		h.logger.Warn().
			Int("content_length", cl).
			Int64("limit", h.maxFileBytes).
			Msg("Sync upload rejected: exceeds edge_sync.max_file_bytes")
		return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{
			"error": "upload exceeds edge_sync.max_file_bytes",
			"limit": h.maxFileBytes,
		})
	}

	// Fiber's header values alias a reusable buffer, so anything retained past
	// this handler must be copied. These are all consumed synchronously, but
	// copying keeps that from becoming a latent bug if the receive path ever
	// goes async.
	spokeID := string(append([]byte(nil), c.Request().Header.Peek(headerSpokeID)...))
	hubID := string(append([]byte(nil), c.Request().Header.Peek(headerHubID)...))
	filePath := string(append([]byte(nil), c.Request().Header.Peek(headerPath)...))
	sha := string(append([]byte(nil), c.Request().Header.Peek(headerSHA256)...))
	nonce := string(append([]byte(nil), c.Request().Header.Peek(headerNonce)...))
	mac := string(append([]byte(nil), c.Request().Header.Peek(headerMAC)...))

	if spokeID == "" || filePath == "" || sha == "" || nonce == "" || mac == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "missing required sync headers",
		})
	}

	size, err := strconv.ParseInt(c.Get(headerSize), 10, 64)
	if err != nil || size < 0 {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid or missing " + headerSize,
		})
	}
	// A declared size above the cap is refused even when Content-Length is
	// absent or understated — the declared size is what the receiver uses to
	// bound its reads and to size the staging write.
	if size > h.maxFileBytes {
		return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{
			"error": "declared size exceeds edge_sync.max_file_bytes",
			"limit": h.maxFileBytes,
		})
	}

	var offset int64
	if raw := c.Get(headerOffset); raw != "" {
		offset, err = strconv.ParseInt(raw, 10, 64)
		if err != nil || offset < 0 {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": "invalid " + headerOffset,
			})
		}
	}

	ts, err := strconv.ParseInt(c.Get(headerTS), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid or missing " + headerTS,
		})
	}

	ctx, cancel := context.WithTimeout(c.Context(), receiveTimeout)
	defer cancel()

	secret, ok := h.lookup(ctx, spokeID)
	if !ok {
		// Deliberately identical to a MAC failure: distinguishing "unknown
		// spoke" from "bad signature" would let an attacker enumerate
		// registered spoke IDs.
		h.logger.Warn().Str("spoke_id", spokeID).Msg("Sync rejected: unknown or disabled spoke")
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"error": "authentication failed"})
	}

	// Validates the MAC and consumes the nonce, in that order — a forged
	// request must not burn a nonce slot and lock out the legitimate one.
	if err := security.ValidateSyncFileHMACWithReplay(
		h.replay, secret, nonce, spokeID, hubID, filePath, sha, ts, mac,
		security.HMACTimestampTolerance,
	); err != nil {
		return h.authFailure(c, spokeID, err)
	}

	// The hub ID must match this hub — a MAC minted for a different hub that
	// shares the spoke's secret is not valid here. Checked AFTER the MAC:
	// answered early it let an unauthenticated caller confirm this hub's ID
	// by iterating candidates (400 mismatch vs 401 anything-else). Now the
	// difference is visible only to a caller holding a valid spoke secret
	// (the misconfigured spoke this 400 exists to help) or replaying a
	// captured in-window request signed for another hub — which reveals
	// secret reuse across hubs, never this hub's ID (the ID is MAC-bound).
	if hubID != h.hubID {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "hub ID mismatch",
		})
	}

	// RBAC on the namespace the file lands in (#1561). After the MAC, so
	// only a caller holding this spoke's secret learns anything from the
	// answer; before Receive, so a refused file is neither stored nor
	// reported already present.
	measurement, err := spokeMeasurement(spokeID, filePath)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}
	if allowed, unavailable := h.pushAllowed(c, spokeID, measurement); !allowed {
		return h.pushRefused(c, spokeID, measurement, unavailable)
	}

	// The body is fully buffered, not streamed: the Fiber app is constructed
	// with StreamRequestBody=false (api/server.go) so the gzip-compressed
	// ingest path can handle bodies itself, and RequestBodyStream() returns
	// nothing usable under that setting. A sync upload is therefore bounded by
	// the server's BodyLimit (server.max_payload_size), which an operator
	// running a hub must size above their largest compacted Parquet file.
	//
	// This is a real deviation from §5.2's "stream the body". Flipping
	// StreamRequestBody globally would change behavior for every existing
	// endpoint, so it is deliberately out of scope here; the receiver itself
	// takes an io.Reader and streams to storage, so only this seam buffers.
	res, err := h.receiver.Receive(ctx, spokeID, filePath, sha, size, offset, bytes.NewReader(c.Body()))
	if err != nil {
		if errors.Is(err, storage.ErrResumeNotSupported) {
			// Not a failure the spoke can fix by retrying the same request:
			// it must restart from zero. 409 with an explicit reason so the
			// agent branches without parsing prose.
			return c.Status(fiber.StatusConflict).JSON(fiber.Map{
				"error":  "resume not supported by this hub's storage backend",
				"reason": "resume_unsupported",
				"resume": false,
			})
		}
		// A hub-side failure — storage I/O, or a manifest write during a Raft
		// election — is transient and the spoke SHOULD retry. Telling it 400
		// would say its request was malformed, so it would either give up or
		// retry a request it believes is broken. 503 is the honest answer, and
		// the error text is withheld because it describes hub internals.
		if errors.Is(err, edgesync.ErrReceiveInternal) {
			h.logger.Error().Err(err).
				Str("spoke_id", spokeID).
				Str("path", filePath).
				Msg("Sync receive failed for a hub-side reason")
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"error":  "hub temporarily unable to accept this file",
				"reason": "hub_unavailable",
			})
		}

		// Everything else is the spoke's fault — a bad path, a malformed
		// digest, an out-of-range offset — and the message tells it what to fix.
		h.logger.Warn().Err(err).
			Str("spoke_id", spokeID).
			Str("path", filePath).
			Msg("Sync receive rejected an invalid request")
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}

	return h.writeOutcome(c, res)
}

// reconcile handles POST /api/v1/sync/reconcile.
//
// One round-trip tells a spoke which of its pending files the hub already
// holds, which is what makes a long disconnection survivable: 5,000 pending
// files cost one request rather than 5,000.
func (h *EdgeSyncHandler) reconcile(c *fiber.Ctx) error {
	// Size check first, before anything reads the body. The body is buffered
	// before routing (StreamRequestBody=false), so this is the only bound on
	// what an unauthenticated caller can make the hub hold.
	if cl := c.Request().Header.ContentLength(); cl > 0 && int64(cl) > h.maxReconcileBytes() {
		return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{
			"error":       "reconcile batch too large",
			"max_entries": h.reconciler.MaxEntries(),
		})
	}

	spokeID := string(append([]byte(nil), c.Request().Header.Peek(headerSpokeID)...))
	hubID := string(append([]byte(nil), c.Request().Header.Peek(headerHubID)...))
	nonce := string(append([]byte(nil), c.Request().Header.Peek(headerNonce)...))
	mac := string(append([]byte(nil), c.Request().Header.Peek(headerMAC)...))

	if spokeID == "" || nonce == "" || mac == "" {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "missing required sync headers",
		})
	}
	ts, err := strconv.ParseInt(c.Get(headerTS), 10, 64)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid or missing " + headerTS,
		})
	}

	ctx, cancel := context.WithTimeout(c.Context(), reconcileTimeout)
	defer cancel()

	secret, ok := h.lookup(ctx, spokeID)
	if !ok {
		h.logger.Warn().Str("spoke_id", spokeID).Msg("Reconcile rejected: unknown or disabled spoke")
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"error": "authentication failed"})
	}

	// The MAC binds a digest of the body, so a replayed request cannot
	// substitute a different path list and use the hub as an oracle for what
	// data exists. Validated against the RAW bytes, before parsing — hashing a
	// re-serialized form would compare a different byte sequence.
	body := c.Body()
	if err := security.ValidateSyncReconcileHMACWithReplay(
		h.replay, secret, nonce, spokeID, hubID, body, ts, mac,
		security.HMACTimestampTolerance,
	); err != nil {
		return h.authFailure(c, spokeID, err)
	}

	// Post-MAC for the same reason as receiveFile: the early 400 disclosed
	// the hub ID to unauthenticated callers.
	if hubID != h.hubID {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "hub ID mismatch"})
	}

	var req reconcileRequest
	if err := json.Unmarshal(body, &req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "malformed reconcile body",
		})
	}

	// Entries the token may not write are answered as missing without being
	// looked up (#1561); the spoke then pushes them and /file refuses each
	// one. Filtering rather than refusing the batch keeps one ungranted
	// measurement from stalling the spoke's whole queue.
	var allow edgesync.ReconcileAllow
	if h.rbac != nil && auth.GetTokenInfo(c) != nil {
		allow = func(p string) (bool, error) {
			measurement, err := spokeMeasurement(spokeID, p)
			if err != nil {
				// Validation already ran, so this cannot happen; refuse
				// rather than disclose if it ever does.
				return false, nil
			}
			allowed, unavailable := h.pushAllowed(c, spokeID, measurement)
			if unavailable {
				return false, errPermissionStoreUnavailable
			}
			return allowed, nil
		}
	}
	if req.Verify {
		// Phase 3a (delete_after_sync): which of these SYNCED files the hub
		// provably holds. Changes nothing on the hub. An older hub ignores
		// the field and answers an ordinary reconcile without "held", which
		// a spoke reads as "cannot verify" and deletes nothing.
		vres, err := h.reconciler.Verify(ctx, spokeID, req.Entries, allow)
		if err != nil {
			return h.reconcileError(c, spokeID, err)
		}
		return c.Status(fiber.StatusOK).JSON(verifyResponse{
			Missing:       orEmpty(vres.Missing),
			Present:       []string{},
			Conflicts:     []edgesync.Conflict{},
			Held:          orEmpty(vres.Held),
			HeldCompacted: orEmpty(vres.HeldCompacted),
		})
	}
	res, err := h.reconciler.ReconcileAllowed(ctx, spokeID, req.Entries, allow)
	if err != nil {
		return h.reconcileError(c, spokeID, err)
	}

	// Empty slices rather than null: a spoke iterating the response should not
	// have to special-case a missing field.
	return c.Status(fiber.StatusOK).JSON(reconcileResponse{
		Missing:   orEmpty(res.Missing),
		Present:   orEmpty(res.Present),
		Conflicts: orEmptyConflicts(res.Conflicts),
	})
}

// reconcileError answers a failed reconcile or verify.
func (h *EdgeSyncHandler) reconcileError(c *fiber.Ctx, spokeID string, err error) error {
	if errors.Is(err, errPermissionStoreUnavailable) {
		return h.pushRefused(c, spokeID, "", true)
	}
	if errors.Is(err, edgesync.ErrReconcileTooLarge) {
		return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{
			"error":       err.Error(),
			"max_entries": h.reconciler.MaxEntries(),
		})
	}
	if errors.Is(err, edgesync.ErrReceiveInternal) {
		h.logger.Error().Err(err).Str("spoke_id", spokeID).Msg("Reconcile failed for a hub-side reason")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error":  "hub temporarily unable to reconcile",
			"reason": "hub_unavailable",
		})
	}
	h.logger.Warn().Err(err).Str("spoke_id", spokeID).Msg("Reconcile rejected an invalid request")
	return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
}

// maxReconcileBytes bounds the request body from the entry cap.
//
// Derived rather than configured separately so the two cannot drift. The
// figure is measured, not guessed: a minimal legal entry JSON-encodes to 96
// bytes (a one-character path plus a 64-character digest) and a realistic Arc
// entry — a full compacted path with a size — to 189. An earlier version used
// 512, which sounded "generous" but let the byte check admit roughly five
// times the entry cap, so the only bound applied BEFORE authentication was
// five times looser than intended.
//
// 256 covers a realistic entry with room to spare while keeping the pre-auth
// bound close to the entry cap. A batch of legitimately long paths that
// overshoots is still answered correctly — it is refused with a 413 naming the
// entry limit, which is what a spoke needs to page under.
func (h *EdgeSyncHandler) maxReconcileBytes() int64 {
	const bytesPerEntry = 256
	return int64(h.reconciler.MaxEntries()) * bytesPerEntry
}

type reconcileRequest struct {
	Entries []edgesync.ReconcileEntry `json:"entries"`
	// Verify asks which entries the hub provably holds (phase 3a); see
	// edgesync.Reconciler.Verify.
	Verify bool `json:"verify,omitempty"`
}

// verifyResponse carries "held" always, even empty: its presence is how a
// spoke knows this hub can verify. present and conflicts stay, empty, so a
// decoder written for reconcileResponse still reads it.
type verifyResponse struct {
	Missing   []string            `json:"missing"`
	Present   []string            `json:"present"`
	Conflicts []edgesync.Conflict `json:"conflicts"`
	Held      []string            `json:"held"`
	// HeldCompacted: compacted receipts whose recorded holder exists (#1683),
	// apart from held because hub compaction transforms rows.
	HeldCompacted []string `json:"held_compacted"`
}

type reconcileResponse struct {
	Missing   []string            `json:"missing"`
	Present   []string            `json:"present"`
	Conflicts []edgesync.Conflict `json:"conflicts"`
}

// spokeMeasurement is the measurement RBAC checks a spoke path against:
// the spoke's database segment (edgesync.SpokeNamespace). A root-level file
// ({spoke_id}/x.parquet) sits in no measurement, so it needs write on the
// whole spoke database, "*". Spoke discovery offers such files, so they are
// checked, not refused.
func spokeMeasurement(spokeID, sourcePath string) (string, error) {
	_, measurement, err := edgesync.SpokeNamespace(spokeID, sourcePath)
	if errors.Is(err, edgesync.ErrSpokePathNoMeasurement) {
		return "*", nil
	}
	return measurement, err
}

// errPermissionStoreUnavailable: a reconcile could not read the token's
// grants. Answered 503 so the spoke retries rather than reading a denial.
var errPermissionStoreUnavailable = errors.New("permission store unavailable")

// pushAllowed reports whether the request's token may write the spoke's
// namespace: database {spoke_id}, measurement the spoke's database (see
// edgesync.SpokeNamespace). unavailable is set when the grants could not be
// read. With no RBAC wired or no token (auth disabled) the push is allowed:
// the route door has already decided.
func (h *EdgeSyncHandler) pushAllowed(c *fiber.Ctx, spokeID, measurement string) (allowed, unavailable bool) {
	tokenInfo := auth.GetTokenInfo(c)
	if h.rbac == nil || tokenInfo == nil {
		return true, false
	}
	result := h.rbac.CheckPermission(&auth.PermissionCheckRequest{
		TokenInfo:   tokenInfo,
		Database:    spokeID,
		Measurement: measurement,
		Permission:  "write",
	})
	if result.Allowed {
		return true, false
	}
	return false, result.Source == auth.SourceUnavailable
}

// pushRefused answers a push or reconcile the token may not make. An
// unreadable permission store is 503 hub_unavailable, the hub's answer for
// any hub-side failure; a denial is 403. On /file either one spends one of
// the file's attempts on the spoke, as every non-success outcome does.
func (h *EdgeSyncHandler) pushRefused(c *fiber.Ctx, spokeID, measurement string, unavailable bool) error {
	if unavailable {
		h.logger.Error().Str("spoke_id", spokeID).
			Msg("Sync refused: the token's RBAC grants could not be read (fail closed)")
		c.Set(fiber.HeaderRetryAfter, "30")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error":  "hub temporarily unable to check permissions",
			"reason": "hub_unavailable",
		})
	}
	h.logger.Warn().Str("spoke_id", spokeID).Str("measurement", measurement).
		Msg("Sync refused: the token has no write grant on this spoke's namespace")
	return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
		"error":  "no write permission for " + spokeID + "." + measurement,
		"reason": "permission_denied",
	})
}

func orEmpty(s []string) []string {
	if s == nil {
		return []string{}
	}
	return s
}

func orEmptyConflicts(c []edgesync.Conflict) []edgesync.Conflict {
	if c == nil {
		return []edgesync.Conflict{}
	}
	return c
}

// authFailure reports an authentication problem without leaking which check
// failed, beyond the skew/forgery distinction an operator genuinely needs.
func (h *EdgeSyncHandler) authFailure(c *fiber.Ctx, spokeID string, err error) error {
	log := h.logger.Warn().Str("spoke_id", spokeID)

	switch {
	case errors.Is(err, security.ErrSyncAuthExpired):
		// Worth distinguishing: an operator seeing this fixes NTP on the edge
		// box, whereas a MAC failure means investigating a forgery.
		log.Msg("Sync rejected: timestamp outside the freshness window")
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{
			"error":  "authentication failed",
			"reason": "timestamp_expired",
		})
	case errors.Is(err, security.ErrSyncAuthReplay):
		log.Msg("Sync rejected: nonce already used")
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{
			"error":  "authentication failed",
			"reason": "replay",
		})
	default:
		log.Msg("Sync rejected: HMAC validation failed")
		return c.Status(fiber.StatusUnauthorized).JSON(fiber.Map{"error": "authentication failed"})
	}
}

// writeOutcome maps a receive outcome to the status codes §5.2 defines.
func (h *EdgeSyncHandler) writeOutcome(c *fiber.Ctx, res *edgesync.PutResult) error {
	switch res.Outcome {
	case edgesync.OutcomeCommitted, edgesync.OutcomeAlreadyPresent:
		return c.Status(fiber.StatusOK).JSON(fiber.Map{
			"outcome":        string(res.Outcome),
			"bytes_accepted": res.BytesAccepted,
		})

	case edgesync.OutcomePartial:
		// 206 carries the hub's true offset, which may differ from what the
		// spoke sent — that is how a diverged checkpoint gets corrected.
		return c.Status(fiber.StatusPartialContent).JSON(fiber.Map{
			"outcome":        string(res.Outcome),
			"bytes_accepted": res.BytesAccepted,
		})

	case edgesync.OutcomeConflict:
		// The hub's digest is the evidence an operator needs to tell a
		// spoke-ID collision from corruption.
		return c.Status(fiber.StatusConflict).JSON(fiber.Map{
			"outcome":      string(res.Outcome),
			"their_sha256": res.TheirSHA256,
		})

	case edgesync.OutcomeChecksumMismatch:
		return c.Status(fiber.StatusUnprocessableEntity).JSON(fiber.Map{
			"outcome": string(res.Outcome),
			"error":   "checksum mismatch; the upload was discarded",
		})

	case edgesync.OutcomeBackpressure:
		c.Set("Retry-After", strconv.Itoa(int(res.RetryAfter.Seconds())))
		return c.Status(fiber.StatusTooManyRequests).JSON(fiber.Map{
			"outcome": string(res.Outcome),
		})

	default:
		h.logger.Error().Str("outcome", string(res.Outcome)).Msg("Unhandled sync outcome")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "unhandled sync outcome",
		})
	}
}

// RegistrySpokeSecrets adapts a spoke registry to the lookup the handler needs.
//
// Every failure — unregistered, disabled, colliding, or an undecryptable
// secret — is collapsed into a single `false`. The handler turns that into the
// same 401 a bad MAC produces, so an attacker cannot use the response to learn
// which spoke IDs exist. The reason is logged hub-side for the operator.
func RegistrySpokeSecrets(reg *edgesync.Registry, logger zerolog.Logger) SpokeSecretLookup {
	return func(ctx context.Context, spokeID string) (string, bool) {
		secret, err := reg.Secret(ctx, spokeID)
		if err != nil {
			// An unknown or disabled spoke is the expected shape of a scan, so
			// it logs at Debug — logging every probe at Warn hands an attacker
			// a way to fill an operator's log.
			//
			// A decrypt failure is categorically different: it means the hub
			// itself is misconfigured (almost always a changed
			// ARC_ENCRYPTION_KEY) and EVERY spoke is failing, while the admin
			// endpoints keep returning 200 with a full spoke list because
			// metadata is not encrypted. Without this branch the hub looks
			// healthy while nothing can authenticate.
			if errors.Is(err, edgesync.ErrRegisteredSpokeCollides) {
				// A registered spoke refused because another enabled ID shares
				// its directory on this storage (#740): the operator has to act,
				// and only a registered ID gets here, so it is not attacker-driven.
				logger.Warn().Err(err).Str("spoke_id", spokeID).
					Msg("Sync refused: this spoke ID shares a directory with another registered ID on this storage; delete or disable one of them")
			} else if errors.Is(err, edgesync.ErrSpokeNotFound) || errors.Is(err, edgesync.ErrSpokeDisabled) || errors.Is(err, edgesync.ErrSpokeIDCollision) {
				logger.Debug().Err(err).Str("spoke_id", spokeID).Msg("Spoke secret lookup failed")
			} else {
				logger.Warn().Err(err).Str("spoke_id", spokeID).
					Msg("Spoke secret could not be decrypted; the hub cannot authenticate any spoke")
			}
			return "", false
		}
		return secret, true
	}
}

// StaticSpokeSecrets builds a lookup over an in-memory map.
//
// Retained for tests and for a hub exercised without a registry. Production
// wiring uses RegistrySpokeSecrets.
func StaticSpokeSecrets(secrets map[string]string) SpokeSecretLookup {
	// Copy so a later mutation of the caller's map cannot silently change
	// which spokes authenticate.
	own := make(map[string]string, len(secrets))
	for k, v := range secrets {
		own[k] = v
	}
	return func(_ context.Context, spokeID string) (string, bool) {
		s, ok := own[spokeID]
		if !ok || s == "" {
			return "", false
		}
		return s, true
	}
}
