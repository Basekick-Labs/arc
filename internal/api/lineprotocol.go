package api

import (
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// Pool for gzip readers - avoids allocating ~32KB internal decompression state per request
// This significantly reduces GC pressure under high load with compressed payloads
var lpGzipReaderPool = sync.Pool{}

// LineProtocolHandler handles Line Protocol write requests
type LineProtocolHandler struct {
	buffer *ingest.ArrowBuffer
	parser *ingest.LineProtocolParser
	logger zerolog.Logger

	// authManager holds the concrete *auth.AuthManager so the route-level
	// write and admin middleware can be wired without the
	// silent-miss type-assert pattern. See MsgPackHandler.authManager
	// for full rationale. nil = OSS no-auth.
	authManager *auth.AuthManager
	rbacManager RBACChecker

	// Cluster routing support
	router *cluster.Router

	// waitVisible serves x-arc-wait: visible on WriteSimple (#1759); nil: off.
	waitVisible *WaitVisible

	// maxPayloadSize is server.max_payload_size; 0 when not set (tests).
	// Prometheus Remote Write bounds its body, its decoded size and the
	// label bytes its samples repeat by it, at most
	// maxRemoteWritePayloadBytes (remoteWritePayloadLimit).
	maxPayloadSize int64

	// Stats
	totalRequests     atomic.Int64
	totalRecords      atomic.Int64
	totalBytes        atomic.Int64
	totalBytesGzipped atomic.Int64
	totalErrors       atomic.Int64
}

// Measurement name validation - must start with letter, contain only alphanumeric, underscore, or hyphen
// This prevents XML-illegal control characters from corrupting S3 ListObjectsV2 responses
var validMeasurementName = regexp.MustCompile(`^[a-zA-Z][a-zA-Z0-9_-]*$`)

// isValidMeasurementName validates a measurement name
func isValidMeasurementName(name string) bool {
	if len(name) == 0 || len(name) > 128 {
		return false
	}
	return validMeasurementName.MatchString(name)
}

// NewLineProtocolHandler creates a new Line Protocol handler
func NewLineProtocolHandler(buffer *ingest.ArrowBuffer, logger zerolog.Logger) *LineProtocolHandler {
	return &LineProtocolHandler{
		buffer: buffer,
		parser: ingest.NewLineProtocolParser(),
		logger: logger.With().Str("component", "lineprotocol-handler").Logger(),
	}
}

// SetAuthAndRBAC sets the auth and RBAC managers. See
// MsgPackHandler.SetAuthAndRBAC for the full rationale.
func (h *LineProtocolHandler) SetAuthAndRBAC(authManager *auth.AuthManager, rbacManager RBACChecker) {
	h.authManager = authManager
	h.rbacManager = rbacManager
}

// SetMaxPayloadSize sets server.max_payload_size, which bounds a Prometheus
// Remote Write request (see remoteWritePayloadLimit).
func (h *LineProtocolHandler) SetMaxPayloadSize(n int64) {
	h.maxPayloadSize = n
}

// SetWaitVisible sets the node's x-arc-wait: visible support (#1759).
func (h *LineProtocolHandler) SetWaitVisible(wv *WaitVisible) {
	h.waitVisible = wv
}

// SetRouter sets the cluster router for request forwarding.
// When set, write requests from reader nodes will be forwarded to writer nodes.
func (h *LineProtocolHandler) SetRouter(router *cluster.Router) {
	h.router = router
}

// checkWritePermissions checks if the token has write permission for the database and measurements
func (h *LineProtocolHandler) checkWritePermissions(c *fiber.Ctx, database string, measurements []string) error {
	return CheckWritePermissions(c, h.rbacManager, h.logger, database, measurements)
}

// RegisterRoutes registers Line Protocol routes. All write endpoints
// are gated by withAnyResourceWriteAuth when auth is enabled: a token
// holding write on anything, RBAC included (#1559), with every
// measurement in the payload then checked by checkWritePermissions. The
// /flush endpoint is admin-gated because it forces a global flush across
// all shards (operationally heavy + spammable). Per CLAUDE.md, mutating
// endpoints MUST have an explicit auth middleware.
func (h *LineProtocolHandler) RegisterRoutes(app *fiber.App) {
	writeAuth := withAnyResourceWriteAuth(h.authManager, h.rbacManager)
	adminAuth := withAdminAuth(h.authManager)

	// InfluxDB 1.x compatible endpoint
	app.Post("/write", writeAuth, h.WriteV1)
	// InfluxDB 2.x compatible endpoint
	app.Post("/api/v2/write", writeAuth, h.WriteInfluxDB)
	// Arc native endpoint (uses x-arc-database header)
	app.Post("/api/v1/write/line-protocol", writeAuth, h.WriteSimple)
	// Prometheus Remote Write 1.0 endpoint.
	app.Post(prometheusRemoteWritePath, writeAuth, h.WritePrometheusRemoteWrite)
	// Flush endpoint — admin-gated.
	app.Post("/api/v1/write/line-protocol/flush", adminAuth, h.Flush)

	// Stats and health remain at any-authenticated-token level.
	app.Get("/api/v1/write/line-protocol/stats", h.Stats)
	app.Get("/api/v1/write/line-protocol/health", h.Health)

	h.logger.Info().Msg("Line Protocol routes registered")
}

// WriteV1 handles InfluxDB 1.x compatible write requests
// POST /write?db=telegraf&rp=default&precision=ns
func (h *LineProtocolHandler) WriteV1(c *fiber.Ctx) error {
	h.totalRequests.Add(1)
	if handled, err := refuseWaitVisible(c); handled {
		h.totalErrors.Add(1)
		return err
	}

	db := c.Query("db", "default")
	precision := c.Query("precision", "ns")
	// rp (retention policy) is ignored for compatibility

	// Get database from header if specified
	if headerDB := c.Get("x-arc-database"); headerDB != "" {
		db = headerDB
	}

	return h.handleWrite(c, db, precision, nil)
}

// WriteInfluxDB handles InfluxDB 2.x compatible write requests
// POST /api/v2/write?org=myorg&bucket=mybucket&precision=ns
func (h *LineProtocolHandler) WriteInfluxDB(c *fiber.Ctx) error {
	h.totalRequests.Add(1)
	if handled, err := refuseWaitVisible(c); handled {
		h.totalErrors.Add(1)
		return err
	}

	bucket := c.Query("bucket", "default")
	precision := c.Query("precision", "ns")
	// org is ignored for now

	// Get database from header if specified (takes precedence)
	db := bucket
	if headerDB := c.Get("x-arc-database"); headerDB != "" {
		db = headerDB
	}

	return h.handleWrite(c, db, precision, nil)
}

// WriteSimple handles simple write requests without query parameters
// POST /api/v1/write/line-protocol
func (h *LineProtocolHandler) WriteSimple(c *fiber.Ctx) error {
	h.totalRequests.Add(1)
	// x-arc-wait (#1759): refused here, before anything is forwarded or read.
	vw, handled, err := h.waitVisible.begin(c)
	if handled {
		h.totalErrors.Add(1)
		return err
	}

	db := c.Get("x-arc-database", "default")
	precision := c.Query("precision", "ns")

	return h.handleWrite(c, db, precision, vw)
}

// handleWrite processes Line Protocol data and writes to the Arrow buffer.
// precision controls timestamp interpretation: "ns" (default), "us", "ms", "s".
// vw is the request's x-arc-wait: visible (#1759), nil when it does not wait.
func (h *LineProtocolHandler) handleWrite(c *fiber.Ctx, database string, precision string, vw *visibleWrite) error {
	// Copy the database name before it can escape the handler. Every caller
	// sources `database` from Fiber's zero-copy c.Get / c.Query (aliases into the
	// fasthttp request buffer, valid only for this handler). The Arrow-buffer
	// flush retains it on a background goroutine as the storage-path DB
	// directory, so without a copy a concurrent request reusing the buffer can
	// redirect this write to a different database. See the matching fix and
	// full explanation in msgpack.go.
	database = strings.Clone(database)

	// Validate database name to prevent path traversal
	if !isValidDatabaseName(database) {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "invalid database name: must start with a letter and contain only alphanumeric characters, underscores, or hyphens (max 64 characters)",
		})
	}
	if storage.IsWarehouseRootName(database) {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": warehouseDatabaseError(database)})
	}

	// Validate precision parameter
	switch precision {
	case "ns", "us", "ms", "s":
		// valid
	default:
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": fmt.Sprintf("invalid precision %q: must be ns, us, ms, or s", precision),
		})
	}

	// Check if this request should be forwarded to a writer node
	// Reader nodes cannot process writes locally, so they forward to writers
	switch WriteForwardDecision(h.router, c) {
	case ForwardAlreadyForwarded:
		// Already-forwarded marker on a node that cannot ingest locally:
		// a routing loop or a spoofed X-Arc-Forwarded-By header. Return a
		// deterministic error instead of a doomed local write attempt.
		h.totalErrors.Add(1)
		return RespondAlreadyForwarded(c)
	case ForwardToPeer:
		h.logger.Debug().Msg("Forwarding Line Protocol write request to writer node")

		// Built only here, once the write is forwarded (#1629), on the
		// router's lifetime: a write-class forward needs no cancel of its own.
		fctx := h.router.Lifetime()
		httpReq, release, err := BuildHTTPRequest(c, fctx)
		if err != nil {
			h.logger.Error().Err(err).Msg("Failed to build HTTP request for forwarding")
			h.totalErrors.Add(1)
			return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": "Failed to prepare request for forwarding",
			})
		}

		defer release()

		resp, err := h.router.RouteWrite(fctx, httpReq)
		if err == cluster.ErrLocalNodeCanHandle {
			// Fall through to local processing
			goto localProcessing
		}
		if err != nil {
			if !errors.Is(err, cluster.ErrWriteForwardUnavailable) && !errors.Is(err, cluster.ErrWriteForwardAmbiguous) {
				h.logger.Error().Err(err).Msg("Failed to route write request")
			}
			h.totalErrors.Add(1)
			return respondWriteForwardError(c, err)
		}

		return CopyResponse(c, resp)
	}

localProcessing:
	// A standby writer forwards the write to the primary instead of refusing
	// it, when the cluster names one it can trust (#1270). Before anything is
	// read or written here.
	if handled, err := forwardStandbyWrite(h.router, c); handled {
		return err
	}
	// Shared decompressRequest (in tle.go) handles gzip/zstd/uncompressed
	// dispatch with a hard 100MB output cap. CRITICAL invariants kept by
	// that helper:
	//   1. fasthttp's transparent gunzip is bypassed — using rawBody
	//      avoids the uncapped BodyGunzip path that would OOM on a
	//      bomb (1MB compressed → 50GB decompressed).
	//   2. zstd path uses streaming Reset+LimitReader, not DecodeAll —
	//      WithDecoderMaxMemory only bounds decoder window state, not
	//      output buffer growth.
	//   3. Uncompressed branch defensively copies out of the fasthttp-
	//      owned buffer so retained sub-slices stay valid post-handler.
	rawBody := c.Request().Body()
	originalSize := len(rawBody)
	h.totalBytes.Add(int64(originalSize))

	// Room under ingest.max_write_bytes_in_flight (#2031), before the body is
	// decoded; settled to what it decodes to before the parse. Held until the handler returns
	// (or a visible write's wait starts, answerVisible).
	ticket, err := admitWrite(c, h.buffer, rawBody, decodeDefaultMaxSize, false)
	if err != nil {
		h.totalErrors.Add(1)
		return respondWriteRefused(c, err)
	}
	defer ticket.release()

	body, codec, err := decompressRequest(rawBody, 0)
	if err != nil {
		h.totalErrors.Add(1)
		h.logger.Error().Err(err).Str("codec", codec).Msg("Failed to accept request body")
		// codec=="" when the uncompressed branch rejected an over-cap
		// body; codec="gzip"/"zstd" when a decoder errored. Use the
		// codec label only when present so the client message stays
		// readable in both cases.
		errMsg := "Failed to read request body: " + err.Error()
		if codec != "" {
			errMsg = "Failed to decompress " + codec + " data: " + err.Error()
		}
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": errMsg,
		})
	}
	if codec != "" {
		h.totalBytesGzipped.Add(int64(originalSize))
	}
	if err := ticket.settle(c.Context(), int64(len(body))); err != nil {
		h.totalErrors.Add(1)
		return respondWriteRefused(c, err)
	}

	// Check for empty body
	if len(body) == 0 {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Empty request body",
		})
	}

	if !h.buffer.HasDecimalColumns() {
		return h.writeTyped(c, body, database, precision, vw, ticket)
	}

	// Decimal columns (ingest.decimal_columns) are converted by the buffer's
	// typing from any value: records, then that typing.
	// Parse line protocol with timestamp precision
	records := h.parser.ParseBatchWithPrecision(body, precision)

	if len(records) == 0 {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "No valid records in request",
		})
	}

	// A point with a tag or field named "time" is dropped, and the rest are
	// written, as InfluxDB does: a field would silently replace the
	// timestamp, a tag would fail the write part-way. The answer is then a
	// "partial write" 400.
	// So is a point with a name Arc cannot read back (#1342): one that is not
	// valid UTF-8, "time" in another letter case, or one differing only in
	// letter case from another column of the measurement.
	names := ingest.NewRecordNameFilter(writableKnownColumns(c, h.rbacManager, database, h.buffer.KnownColumns(database)))
	var timeDrops map[string]int
	kept := records[:0]
	for _, rec := range records {
		if _, found := ingest.LPRecordTimeKey(rec); found {
			if timeDrops == nil {
				timeDrops = map[string]int{}
			}
			timeDrops[rec.Measurement]++
			continue
		}
		if !names.Keep(rec) {
			continue
		}
		kept = append(kept, rec)
	}
	records = kept
	drops := names.Drops()
	for measurement, n := range timeDrops {
		drops = append(drops, ingest.LPDrop{Measurement: measurement, Reason: ingest.LPDropTime, Points: n})
	}
	dropped := 0
	for _, d := range drops {
		dropped += d.Points
	}
	if len(records) == 0 {
		h.totalErrors.Add(1)
		logPointDrops(h.logger, "Line protocol", database, drops)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": partialWriteMessage(drops, dropped, false)})
	}

	h.totalRecords.Add(int64(len(records)))

	// Convert to columnar format grouped by measurement
	if err := ingest.CheckDenseCells(records); err != nil {
		h.totalErrors.Add(1)
		metrics.Get().IncIngestErrors()
		h.logger.Warn().Err(err).Str("database", database).Msg("Line protocol write refused")
		return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{"error": err.Error()})
	}
	columnarByMeasurement := ingest.BatchToColumnar(records)

	// The measurements in a fixed order: RBAC reads them, and the write loop
	// below goes through them in this order, so a write that stops part-way
	// can say which were written (#1437). This path runs only with decimal
	// columns configured; the typed path sorts its list the same way.
	measurements := make([]string, 0, len(columnarByMeasurement))
	for measurement := range columnarByMeasurement {
		measurements = append(measurements, measurement)
	}
	sort.Strings(measurements)

	// Check RBAC permissions for all measurements being written (only if RBAC is enabled)
	if h.rbacManager != nil { // not license-gated; see CheckWritePermissions
		if err := h.checkWritePermissions(c, database, measurements); err != nil {
			h.totalErrors.Add(1)
			return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
				"error": err.Error(),
			})
		}
	}

	// Validate measurement names (prevent control chars that break S3 XML responses)
	for measurement := range columnarByMeasurement {
		if !isValidMeasurementName(measurement) {
			h.totalErrors.Add(1)
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": fmt.Sprintf("invalid measurement name %q: must start with a letter and contain only alphanumeric characters, underscores, or hyphens", measurement),
			})
		}
	}

	// A column changed between string and binary refuses the whole request
	// (#440), not the measurement it is in after the others were written. A
	// change that lands after this check (a concurrent writer) is refused by
	// the write itself: that measurement is dropped and the others written
	// (writeLPMeasurements, #1437).
	for _, record := range columnarByMeasurement {
		if err := h.buffer.CheckColumnsTextBinary(database, record.Measurement, record.Columns); err != nil {
			h.totalErrors.Add(1)
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
		}
	}

	// Refuse the whole request up front if the ingest gate is closed (the
	// fence and stream-takeover pauses, #1207) or the WAL volume is under disk
	// pressure (#676), rather than part-way through the measurements below.
	// The admitted context skips the per-call gate and disk pressure checks,
	// so neither closing mid-request can split it (#1422). Any other failure
	// part-way stops the write, answered with what was written
	// (writeLPMeasurements, #1437).
	// A visible write takes its waiter slot here (#1759): refused, nothing
	// is written.
	if !vw.acquire() {
		h.totalErrors.Add(1)
		return respondIngestRefused(c, ingest.ErrWaitVisibleBusy)
	}
	defer vw.release()
	writeCtx, release, err := h.buffer.AdmitWholeRequest(c.Context(), int64(len(body)))
	if err != nil {
		h.totalErrors.Add(1)
		return respondWriteRefused(c, err)
	}
	defer release()
	writeCtx = vw.context(writeCtx)

	// One buffer call per measurement, so a failure can follow measurements
	// already buffered (#1437): see writeLPMeasurements.
	written := len(records)
	var stop *lpStop
	written, dropped, drops, stop = h.writeLPMeasurements(measurements, written, dropped, drops, func(m string) (int, error) {
		record := columnarByMeasurement[m]
		return len(record.Columns["time"]), lpWriteRecord(h.buffer, writeCtx, database, record)
	})
	if stop != nil {
		if len(stop.written) > 0 {
			vw.notWaited(c, visibleReasonStopped)
		}
		return h.answerLPStop(c, lpProtocolName, database, stop, drops)
	}

	// Record global metrics
	m := metrics.Get()
	m.IncLineProtocolRequests()
	m.IncLineProtocolRecords(int64(written))
	m.IncLineProtocolBytes(int64(len(body)))
	m.IncIngestRecords(int64(written))
	m.IncIngestBytes(int64(len(body)))
	m.IncIngestBatches()

	if dropped > 0 {
		h.totalErrors.Add(1)
		logPointDrops(h.logger, "Line protocol", database, drops)
		vw.notWaited(c, visibleReasonPartial)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": partialWriteMessage(drops, dropped, true),
		})
	}

	if vw != nil {
		return h.answerVisible(c, vw, release, ticket, written)
	}

	// InfluxDB returns 204 No Content on success
	return c.SendStatus(fiber.StatusNoContent)
}

// writeTyped writes a line-protocol body parsed straight into typed columns
// (no per-line maps or boxed values). Each column is typed by its first value
// in the body, as before. A point that cannot be written as one row (a `time`
// key, two keys landing in one column, a value that does not fit its column's
// type) is dropped, the rest are written, and the answer is a "partial write"
// 400, as InfluxDB does.
func (h *LineProtocolHandler) writeTyped(c *fiber.Ctx, body []byte, database, precision string, vw *visibleWrite, ticket *writeTicket) error {
	batches, rows, drops, err := h.parser.ParseLPWriteKnown(body, precision, writableKnownColumns(c, h.rbacManager, database, h.buffer.KnownColumns(database)))
	if err != nil {
		h.totalErrors.Add(1)
		metrics.Get().IncIngestErrors()
		if errors.Is(err, ingest.ErrLPCellBudget) {
			h.logger.Warn().Err(err).Str("database", database).Int("body_bytes", len(body)).Msg("Line protocol write refused")
			return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{"error": err.Error()})
		}
		h.logger.Error().Err(err).Str("database", database).Msg("Failed to parse line protocol")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{"error": "Write failed: " + err.Error()})
	}
	dropped := 0
	for _, d := range drops {
		dropped += d.Points
	}

	total := 0
	measurements := make([]string, 0, len(batches))
	for m, n := range rows {
		total += n
		measurements = append(measurements, m)
	}
	if total == 0 {
		h.totalErrors.Add(1)
		if dropped > 0 {
			h.logDrops(database, drops)
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": partialWriteMessage(drops, dropped, false)})
		}
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "No valid records in request"})
	}
	sort.Strings(measurements)

	h.totalRecords.Add(int64(total))

	if h.rbacManager != nil { // not license-gated; see CheckWritePermissions
		if err := h.checkWritePermissions(c, database, measurements); err != nil {
			h.totalErrors.Add(1)
			return c.Status(fiber.StatusForbidden).JSON(fiber.Map{"error": err.Error()})
		}
	}
	// Validate measurement names (prevent control chars that break S3 XML responses)
	for _, m := range measurements {
		if !isValidMeasurementName(m) {
			h.totalErrors.Add(1)
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": fmt.Sprintf("invalid measurement name %q: must start with a letter and contain only alphanumeric characters, underscores, or hyphens", m),
			})
		}
	}

	// See the record path above (#440).
	for _, m := range measurements {
		if err := h.buffer.CheckTypedTextBinary(database, m, batches[m]); err != nil {
			h.totalErrors.Add(1)
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
		}
	}

	// Refuse the whole request up front if the ingest gate is closed (the
	// fence and stream-takeover pauses, #1207) or the WAL volume is under disk
	// pressure (#676), and check neither again per measurement (#1422); see
	// the record path above.
	if !vw.acquire() { // #1759, see the record path
		h.totalErrors.Add(1)
		return respondIngestRefused(c, ingest.ErrWaitVisibleBusy)
	}
	defer vw.release()
	writeCtx, release, err := h.buffer.AdmitWholeRequest(c.Context(), int64(len(body)))
	if err != nil {
		h.totalErrors.Add(1)
		return respondWriteRefused(c, err)
	}
	defer release()
	writeCtx = vw.context(writeCtx)

	// One buffer call per measurement, so a failure can follow measurements
	// already buffered (#1437): see writeLPMeasurements.
	var stop *lpStop
	total, dropped, drops, stop = h.writeLPMeasurements(measurements, total, dropped, drops, func(m string) (int, error) {
		return rows[m], lpWriteTyped(h.buffer, writeCtx, database, m, batches[m], rows[m])
	})
	if stop != nil {
		if len(stop.written) > 0 {
			vw.notWaited(c, visibleReasonStopped)
		}
		return h.answerLPStop(c, lpProtocolName, database, stop, drops)
	}

	m := metrics.Get()
	m.IncLineProtocolRequests()
	m.IncLineProtocolRecords(int64(total))
	m.IncLineProtocolBytes(int64(len(body)))
	m.IncIngestRecords(int64(total))
	m.IncIngestBytes(int64(len(body)))
	m.IncIngestBatches()

	if dropped > 0 {
		h.totalErrors.Add(1)
		h.logDrops(database, drops)
		vw.notWaited(c, visibleReasonPartial)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": partialWriteMessage(drops, dropped, true)})
	}
	if vw != nil {
		return h.answerVisible(c, vw, release, ticket, total)
	}
	return c.SendStatus(fiber.StatusNoContent)
}

// answerVisible answers a visible write that returned without error (#1759)
// after releasing its WAL reservation, its room under
// ingest.max_write_bytes_in_flight (#2031) and the request body: the parsed
// body is a copy (decompressRequest), and nothing reads the raw body after it.
func (h *LineProtocolHandler) answerVisible(c *fiber.Ctx, vw *visibleWrite, release func(), ticket *writeTicket, rows int) error {
	release()
	ticket.release()
	c.Request().ResetBody()
	return vw.answer(c, int64(rows), true)
}

// logDrops logs a write's dropped points (see logPointDrops).
func (h *LineProtocolHandler) logDrops(database string, drops []ingest.LPDrop) {
	logPointDrops(h.logger, "Line protocol", database, drops)
}

// Stats returns Line Protocol handler statistics
func (h *LineProtocolHandler) Stats(c *fiber.Ctx) error {
	return c.JSON(fiber.Map{
		"status": "success",
		"stats": fiber.Map{
			"total_requests":      h.totalRequests.Load(),
			"total_records":       h.totalRecords.Load(),
			"total_bytes":         h.totalBytes.Load(),
			"total_bytes_gzipped": h.totalBytesGzipped.Load(),
			"total_errors":        h.totalErrors.Load(),
		},
	})
}

// Health returns health status
func (h *LineProtocolHandler) Health(c *fiber.Ctx) error {
	return c.JSON(fiber.Map{
		"status":  "healthy",
		"service": "line_protocol_writer",
	})
}

// Flush triggers a buffer flush
func (h *LineProtocolHandler) Flush(c *fiber.Ctx) error {
	err := h.buffer.FlushAll(c.Context())
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Flush failed: " + err.Error(),
		})
	}

	return c.JSON(fiber.Map{
		"status":  "success",
		"message": "All buffers flushed",
	})
}

// GetStats returns stats as a map (for programmatic access)
func (h *LineProtocolHandler) GetStats() map[string]int64 {
	return map[string]int64{
		"total_requests":      h.totalRequests.Load(),
		"total_records":       h.totalRecords.Load(),
		"total_bytes":         h.totalBytes.Load(),
		"total_bytes_gzipped": h.totalBytesGzipped.Load(),
		"total_errors":        h.totalErrors.Load(),
	}
}

// decompressGzip was the LP-specific gzip decoder. It duplicated the
// package-level decompressGzipPooled helper in tle.go (same pool,
// same shape) — gemini round 4 finding. The method is now removed
// and all call sites go through decompressRequest, which delegates
// to decompressGzipPooled. Keeping this comment as a tombstone so
// future code review sees the decision rather than wondering why LP
// has its own pooled-gzip helper next door (it doesn't anymore).

// The buffer calls of a line-protocol write, swapped by tests to fail a
// chosen measurement (#1437).
var (
	lpWriteTyped  = (*ingest.ArrowBuffer).WriteTypedColumnarDirect
	lpWriteRecord = (*ingest.ArrowBuffer).WriteColumnarRecord
)

// lpStop is a line-protocol write whose buffer call for measurement failed.
// written are the measurements buffered before it, in write order; empty when
// nothing was.
// lpProtocolName is line protocol's name in logs and answers.
const lpProtocolName = "Line protocol"

type lpStop struct {
	measurement string
	err         error
	written     []string
	rowsWritten int64
}

// writeLPMeasurements writes a line-protocol body's measurements in order,
// one buffer call each (write returns the measurement's rows and the call's
// error), and returns rows, dropped and drops updated for what it left out.
//
// A measurement refused for its content before the WAL (#440, #1342, #1424)
// is dropped and the others are still written: a partial write, as for a
// point that cannot be stored. Any other failure stops the write: the stop
// says what was buffered before it, because an answer that reads as "nothing
// was written" would have the client resend, and write the buffered part
// again (#1437). When every measurement was refused for its content, the stop
// carries the first refusal and nothing written.
//
// The success path adds rows and moves on: what was written is worked out
// from the index only when a call fails.
func (h *LineProtocolHandler) writeLPMeasurements(measurements []string, rows, dropped int, drops []ingest.LPDrop, write func(string) (int, error)) (int, int, []ingest.LPDrop, *lpStop) {
	var contentDropped map[string]bool
	var firstContent *lpStop
	var rowsWritten int64
	for i, m := range measurements {
		n, err := write(m)
		if err == nil {
			rowsWritten += int64(n)
			continue
		}
		if ingest.IsContentRefusal(err) {
			if contentDropped == nil {
				contentDropped = map[string]bool{}
				firstContent = &lpStop{measurement: m, err: err}
			}
			contentDropped[m] = true
			drops = append(drops, ingest.LPDrop{Measurement: m, Reason: err.Error(), Points: n})
			dropped += n
			rows -= n
			continue
		}
		stop := &lpStop{measurement: m, err: err, rowsWritten: rowsWritten}
		for _, w := range measurements[:i] {
			if !contentDropped[w] {
				stop.written = append(stop.written, w)
			}
		}
		return rows, dropped, drops, stop
	}
	if firstContent != nil && len(contentDropped) == len(measurements) {
		return rows, dropped, drops, firstContent
	}
	return rows, dropped, drops, nil
}

// answerLPStop answers a line-protocol write that stopped. With nothing
// written it is the answer the failure always had: nothing was written, so a
// refusal's "retry" is true. With part written, see respondWriteStopped.
//
// protocol names the write in logs. The line-protocol counters move only for
// lpProtocolName, the remote-write records counter only for
// remoteWriteProtocolName; the remote-write handler counts its requests and
// errors itself.
func (h *LineProtocolHandler) answerLPStop(c *fiber.Ctx, protocol, database string, stop *lpStop, drops []ingest.LPDrop) error {
	lp := protocol == lpProtocolName
	if lp {
		h.totalErrors.Add(1)
	}
	err := stop.err
	if len(stop.written) > 0 {
		if len(drops) > 0 {
			logPointDrops(h.logger, protocol, database, drops)
		}
		m := metrics.Get()
		switch protocol {
		case lpProtocolName:
			m.IncLineProtocolRecords(stop.rowsWritten)
		case remoteWriteProtocolName:
			m.IncPromRemoteWriteRecords(stop.rowsWritten)
		}
		m.IncIngestRecords(stop.rowsWritten)
		return respondWriteStopped(c, h.logger, protocol, database, &ingest.WriteStoppedError{
			Err: err, RowsWritten: stop.rowsWritten, RecordsWritten: stop.rowsWritten,
			// In name order already: both paths write the sorted list.
			Written: stop.written, StoppedAt: stop.measurement, Drops: drops,
		})
	}
	// Logged by reason, not as an ingest error (#1268).
	if ingest.IsWriteRefusal(err) {
		return respondWriteRefused(c, err)
	}
	// A client error (#440, #1342, #1424, #1475), refused before the WAL.
	if ingest.IsContentRefusal(err) {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
	}
	metrics.Get().IncIngestErrors()
	h.logger.Error().Err(err).Str("database", database).Str("measurement", stop.measurement).Msg("Failed to write to Arrow buffer")
	// Schema-churn rejection is retryable — surface as 503 so upstream
	// senders back off rather than treating this as a permanent server
	// error. See ingest.ErrSchemaChurnExceeded. A write that arrives after
	// its shard was flushed by shutdown is refused: 503 so the client
	// retries (elsewhere, during a rolling restart) instead of treating a
	// shutdown race as a permanent server error. Nothing of this request
	// was buffered; with the WAL on and no WAL coverage, the refused record
	// itself is kept in the WAL (counted WAL-only) and replayed at the next
	// start, so the retry can duplicate it.
	if errors.Is(err, ingest.ErrBufferClosing) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": "Write rejected (server shutting down): " + err.Error()})
	}
	if errors.Is(err, ingest.ErrSchemaChurnExceeded) {
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": "Write rejected (schema churn): " + err.Error()})
	}
	return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{"error": "Write failed: " + err.Error()})
}
