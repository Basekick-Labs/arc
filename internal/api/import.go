package api

import (
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// ImportResult holds the result of a bulk import operation
type ImportResult struct {
	Database          string   `json:"database"`
	Measurement       string   `json:"measurement"`
	RowsImported      int64    `json:"rows_imported"`
	PartitionsCreated int      `json:"partitions_created"`
	TimeRangeMin      string   `json:"time_range_min,omitempty"`
	TimeRangeMax      string   `json:"time_range_max,omitempty"`
	Columns           []string `json:"columns"`
	DurationMs        int64    `json:"duration_ms"`
}

// LPImportResult holds the result of a Line Protocol bulk import operation
type LPImportResult struct {
	Database     string   `json:"database"`
	Measurements []string `json:"measurements"`
	RowsImported int64    `json:"rows_imported"`
	Precision    string   `json:"precision"`
	DurationMs   int64    `json:"duration_ms"`
}

// TLEImportResult holds the result of a TLE bulk import operation
type TLEImportResult struct {
	Database       string   `json:"database"`
	Measurement    string   `json:"measurement"`
	SatelliteCount int      `json:"satellite_count"`
	RowsImported   int64    `json:"rows_imported"`
	ParseWarnings  []string `json:"parse_warnings,omitempty"`
	DurationMs     int64    `json:"duration_ms"`
}

// ImportHandler handles bulk CSV, Parquet, Line Protocol, and TLE file imports.
//
// All formats parse rows in-process and ingest through the ArrowBuffer pipeline
// (the same path as streaming writes). No import path issues DuckDB queries
// against the uploaded file, so imports do not require the upload directory to
// be in the DuckDB sandbox allowlist. (The allowlist entry that still exists is
// retained solely for delete.go's S3 COPY ... TO staging — see cmd/arc/main.go.)
type ImportHandler struct {
	logger zerolog.Logger

	// arrowBuffer is the streaming ingest pipeline used by every import format.
	arrowBuffer *ingest.ArrowBuffer

	// authManager holds the concrete *auth.AuthManager. See
	// MsgPackHandler.authManager for the full rationale. Imports use
	// admin-tier auth because they rewrite historical data.
	authManager *auth.AuthManager
	rbacManager RBACChecker
	router      *cluster.Router
	// clusterMode is cluster.enabled: types=native is refused on a cluster
	// (#2013), also on a node whose coordinator did not start (no router).
	clusterMode bool
	// maxPayloadSize is server.max_payload_size; 0 when not set (tests). A
	// gzipped TLE import decodes to at most it (#2030).
	maxPayloadSize int64

	// Stats
	totalRequests atomic.Int64
	totalRecords  atomic.Int64
	totalErrors   atomic.Int64
}

// SetMaxPayloadSize sets server.max_payload_size, which also bounds what a
// gzipped TLE import decodes to (#2030).
func (h *ImportHandler) SetMaxPayloadSize(n int64) { h.maxPayloadSize = n }

// NewImportHandler creates a new ImportHandler. The ArrowBuffer must be set via
// SetArrowBuffer before any import is served.
func NewImportHandler(logger zerolog.Logger) *ImportHandler {
	return &ImportHandler{
		logger: logger.With().Str("component", "import-handler").Logger(),
	}
}

// SetArrowBuffer sets the ArrowBuffer for Line Protocol import
func (h *ImportHandler) SetArrowBuffer(buf *ingest.ArrowBuffer) {
	h.arrowBuffer = buf
}

// SetAuthAndRBAC sets the auth and RBAC managers. See
// MsgPackHandler.SetAuthAndRBAC for the full rationale.
func (h *ImportHandler) SetAuthAndRBAC(authManager *auth.AuthManager, rbacManager RBACChecker) {
	h.authManager = authManager
	h.rbacManager = rbacManager
}

// SetRouter configures cluster write forwarding for import requests.
// SetClusterMode records cluster.enabled (#2013).
func (h *ImportHandler) SetClusterMode(enabled bool) {
	h.clusterMode = enabled
}

func (h *ImportHandler) SetRouter(router *cluster.Router) {
	h.router = router
}

// forwardWriteIfNeeded sends an import to a writer when this node may not
// take it (#1070): a reader or compactor forwards it like any other write,
// and a standby writer forwards it to the primary (#1270). It runs before the
// handler reads the upload, so nothing has been written when it forwards.
// Sent once, never retried, bounded by cluster.import_forward_timeout_ms
// (Router.RouteImport).
// handled=false: import locally.
func (h *ImportHandler) forwardWriteIfNeeded(c *fiber.Ctx) (bool, error) {
	switch WriteForwardDecision(h.router, c) {
	case ForwardAlreadyForwarded:
		h.totalErrors.Add(1)
		return true, RespondAlreadyForwarded(c)
	case ForwardToPeer:
		if importTooLargeToForward(c) {
			h.totalErrors.Add(1)
			return true, respondImportTooLarge(c)
		}
		// Built only here, once the import is forwarded (#1629), on the
		// router's lifetime: a write-class forward needs no cancel of its own.
		fctx := h.router.Lifetime()
		req, release, err := BuildHTTPRequest(c, fctx)
		if err != nil {
			h.totalErrors.Add(1)
			h.logger.Error().Err(err).Msg("Failed to build import request for forwarding")
			return true, c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"error": "Failed to prepare request for forwarding",
			})
		}

		defer release()

		resp, err := h.router.RouteImport(fctx, req)
		if err == cluster.ErrLocalNodeCanHandle {
			break
		}
		if err != nil {
			if !errors.Is(err, cluster.ErrWriteForwardUnavailable) && !errors.Is(err, cluster.ErrWriteForwardAmbiguous) {
				h.logger.Error().Err(err).Msg("Failed to route import request")
			}
			h.totalErrors.Add(1)
			return true, respondWriteForwardError(c, err)
		}
		return true, CopyResponse(c, resp)
	}
	if _, ok := h.router.StandbyWriteTarget(); ok && c.Get(ForwardedByHeader) == "" && importTooLargeToForward(c) {
		h.totalErrors.Add(1)
		return true, respondImportTooLarge(c)
	}
	return forwardStandbyImport(h.router, c)
}

// maxForwardedImportBody is the largest upload forwarded: maxImportSize plus
// room for the multipart framing around the file. A larger one holds a file
// the writer would refuse with 413 after it crossed the cluster network
// (#1070). ingest.max_import_size should be the same on every node: this is
// the forwarding node's own value.
func maxForwardedImportBody() int {
	if n := forwardedImportBodyOverride; n > 0 {
		return n
	}
	return maxImportSize() + 1<<20
}

// forwardedImportBodyOverride replaces maxForwardedImportBody when set (tests).
var forwardedImportBodyOverride int

func importTooLargeToForward(c *fiber.Ctx) bool {
	return len(c.Request().Body()) > maxForwardedImportBody()
}

func respondImportTooLarge(c *fiber.Ctx) error {
	return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{
		"error": importTooLargeMessage(maxImportSize()),
	})
}

// RegisterRoutes registers import API routes. Import endpoints write
// historical data and use admin-tier auth (not write-tier) — bulk
// imports can rewrite or supplant existing partitions, so the
// stricter gate is appropriate.
func (h *ImportHandler) RegisterRoutes(app *fiber.App) {
	adminAuth := withAdminAuth(h.authManager)

	app.Post("/api/v1/import/csv", adminAuth, h.handleCSVImport)
	app.Post("/api/v1/import/parquet", adminAuth, h.handleParquetImport)
	app.Post("/api/v1/import/lp", adminAuth, h.handleLineProtocolImport)
	app.Post("/api/v1/import/tle", adminAuth, h.handleTLEImport)
	app.Get("/api/v1/import/stats", h.Stats)

	h.logger.Info().Msg("Import routes registered")
}

// handleLineProtocolImport handles Line Protocol file upload and import.
// Uses the same ArrowBuffer ingest pipeline as streaming LP ingestion.
func (h *ImportHandler) handleLineProtocolImport(c *fiber.Ctx) error {
	h.totalRequests.Add(1)
	// x-arc-wait is not supported on imports (#1759).
	if handled, err := refuseWaitVisible(c); handled {
		return err
	}
	if handled, err := h.forwardWriteIfNeeded(c); handled {
		return err
	}
	start := time.Now()

	// c.Get / c.Query are zero-copy aliases into the fasthttp request buffer.
	// This database name is retained past the handler by the async Arrow buffer
	// as the storage-path DB directory, so clone it before it can escape (a
	// concurrent request reusing the buffer would otherwise redirect the write).
	// See the full explanation in msgpack.go.
	database := c.Get("x-arc-database")
	if database == "" {
		database = c.Query("db")
	}
	database = strings.Clone(database)
	if database == "" {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "database is required (set x-arc-database header or db query param)",
		})
	}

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

	if h.arrowBuffer == nil {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "line protocol import not available (ingest pipeline not configured)",
		})
	}

	// measurement is optional for LP — lines contain measurement names
	measurementFilter := c.Query("measurement")
	if measurementFilter != "" && !isValidMeasurementName(measurementFilter) {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": fmt.Sprintf("invalid measurement name %q: must start with a letter and contain only alphanumeric characters, underscores, or hyphens", measurementFilter),
		})
	}

	precision := c.Query("precision", "ns")
	if precision != "ns" && precision != "us" && precision != "ms" && precision != "s" {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": fmt.Sprintf("invalid precision %q: must be ns, us, ms, or s", precision),
		})
	}

	upload, ierr := importUploadFrom(c)
	if ierr != nil {
		h.totalErrors.Add(1)
		return h.importErrorResponse(c, ierr)
	}

	// Validation pass: everything that would fail the import is refused
	// here, before a row is written. It keeps only the measurements and the
	// kind of each field, not the rows.
	scan, ierr := scanLPImport(upload, precision, measurementFilter, h.arrowBuffer.IsDecimalColumn, writableKnownColumns(c, h.rbacManager, database, h.arrowBuffer.KnownColumns(database)))
	if ierr != nil {
		h.totalErrors.Add(1)
		return h.importErrorResponse(c, ierr)
	}

	if h.rbacManager != nil { // not license-gated; see CheckWritePermissions
		if err := CheckWritePermissions(c, h.rbacManager, h.logger, database, scan.measurements); err != nil {
			h.totalErrors.Add(1)
			return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
				"error": err.Error(),
			})
		}
	}

	// Refuse the whole import up front if writes are fenced (#1207), the WAL
	// volume is under disk pressure (#676), or the rows waiting to be flushed
	// are near ingest.max_buffered_bytes (#1468); the admitted context keeps
	// pressure that starts part-way from splitting it.
	writeCtx, release, err := h.arrowBuffer.AdmitImport(c.Context(), scan.bytes)
	if err != nil {
		h.totalErrors.Add(1)
		return respondWriteRefused(c, err)
	}
	defer release()

	// Write pass, chunk by chunk, paced to the flushes.
	w, err := newImportWriter(writeCtx, h.arrowBuffer, database)
	if err != nil {
		h.totalErrors.Add(1)
		if ingest.IsWriteRefusal(err) { // every write slot stayed busy (#1429)
			return respondWriteRefused(c, err)
		}
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{"error": "import rejected (retry): " + err.Error()})
	}
	defer w.close()
	if err := w.finish(writeLPImport(writeCtx, w, upload, database, precision, measurementFilter, scan.kinds)); err != nil {
		h.totalErrors.Add(1)
		if pe, ok := asImportPartial(err); ok {
			// Part of the import is written: a retryable answer (503,
			// Retry-After, the fenced or refused header) would promise
			// nothing was, and a re-run duplicates the written rows
			// (#1070).
			h.logger.Error().Err(pe.Err).
				Str("database", database).
				Str("stopped_at", pe.StoppedAt).
				Int64("rows_written", pe.RowsWritten).
				Strs("written", pe.Measurements).
				Msg("LP import: failed part-way")
			return respondImportPartial(c, pe)
		}
		if ingest.IsWriteRefusal(err) {
			return respondWriteRefused(c, err) // logged by reason (#1268)
		}
		if errors.Is(err, ingest.ErrColumnTypeChange) {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
		}
		if errors.Is(err, ingest.ErrLPCellBudget) {
			h.logger.Warn().Err(err).Str("database", database).Msg("LP import refused")
			return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{"error": err.Error()})
		}
		h.logger.Error().Err(err).Str("database", database).Msg("LP import: failed to write to buffer")
		// 503 for the two retryable buffer states: nothing of this import
		// was written (a partial import answered above).
		if errors.Is(err, ingest.ErrBufferClosing) || errors.Is(err, ingest.ErrSchemaChurnExceeded) {
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"error": fmt.Sprintf("import rejected (retry): %v", err),
			})
		}
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": fmt.Sprintf("failed to ingest line protocol: %v", err),
		})
	}
	totalRows := w.rows
	importedMeasurements := w.order

	// Hand what is still buffered of the import to the flush, its write slot
	// already free for the next import (#1429). Rows with a WAL copy are
	// answered for at once, their files following as the flushes finish;
	// rows without one are answered for once their flushes are done
	// (#1888).
	if err := w.finalFlush(c.Context()); err != nil {
		h.totalErrors.Add(1)
		h.logger.Error().Err(err).Str("database", database).Msg("LP import: flush failed")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": importFlushFailed + ": " + err.Error(),
		})
	}

	durationMs := time.Since(start).Milliseconds()
	h.totalRecords.Add(totalRows)

	h.logger.Info().
		Str("database", database).
		Strs("measurements", importedMeasurements).
		Int64("rows", totalRows).
		Str("precision", precision).
		Int64("duration_ms", durationMs).
		Msg("Line protocol import completed")

	return c.JSON(fiber.Map{
		"status": "ok",
		"result": LPImportResult{
			Database:     database,
			Measurements: importedMeasurements,
			RowsImported: totalRows,
			Precision:    precision,
			DurationMs:   durationMs,
		},
	})
}

// importOptions holds configuration for an import operation
type importOptions struct {
	format     string // "csv" or "parquet"
	timeColumn string
	timeFormat string // "", "epoch_s", "epoch_ms", "epoch_us", "epoch_ns"
	delimiter  string
	skipRows   int
	// nativeTypes: types=native on a Parquet import stores DATE and
	// TIMESTAMP columns as those types (#2013).
	nativeTypes bool
}

// importError wraps import errors with HTTP status context
type importError struct {
	StatusCode int
	Message    string
	Err        error
}

func (e *importError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("%s: %v", e.Message, e.Err)
	}
	return e.Message
}

// Unwrap exposes the cause, so errors.Is sees a refused write (#1268, #676).
func (e *importError) Unwrap() error { return e.Err }

// importFlushFailed answers an import whose rows were all written to the
// buffer and whose flush then failed: they may still be stored, and running the
// file again writes them again (#1070).
const importFlushFailed = "failed to flush imported data; the rows were accepted and may still be stored, check before running the file again"

// importErrorResponse returns the appropriate HTTP error response for an import error
func (h *ImportHandler) importErrorResponse(c *fiber.Ctx, err error) error {
	if ie, ok := err.(*importError); ok {
		switch {
		case errors.Is(ie.Err, ingest.ErrIngestFenced):
			ingest.LogRefusal(c.Path(), ie.Err)
			c.Locals(ingestFencedLocal, true)
			c.Set(IngestFencedHeader, "1")
			c.Set(fiber.HeaderRetryAfter, "5")
		case ingest.IsWriteRefusal(ie.Err):
			// WAL disk pressure and the like (#676): the headers of
			// respondIngestRefused; the status is ie.StatusCode (503).
			ingest.LogRefusal(c.Path(), ie.Err)
			c.Locals(ingestRefusedLocal, true)
			c.Set(IngestRefusedHeader, ingest.RefusalReason(ie.Err))
			c.Set(fiber.HeaderRetryAfter, "5")
		}
		return c.Status(ie.StatusCode).JSON(fiber.Map{
			"error": ie.Error(),
		})
	}
	return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
		"error": err.Error(),
	})
}

// handleTLEImport handles TLE file upload and import.
// Uses the same ArrowBuffer ingest pipeline as streaming TLE ingestion.
func (h *ImportHandler) handleTLEImport(c *fiber.Ctx) error {
	h.totalRequests.Add(1)
	// x-arc-wait is not supported on imports (#1759).
	if handled, err := refuseWaitVisible(c); handled {
		return err
	}
	if handled, err := h.forwardWriteIfNeeded(c); handled {
		return err
	}
	start := time.Now()

	// strings.Clone: c.Get/c.Query alias the fasthttp buffer and this database is
	// retained past the handler by the async Arrow buffer (see msgpack.go).
	database := c.Get("x-arc-database")
	if database == "" {
		database = c.Query("db")
	}
	database = strings.Clone(database)
	if database == "" {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "database is required (set x-arc-database header or db query param)",
		})
	}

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

	if h.arrowBuffer == nil {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "TLE import not available (ingest pipeline not configured)",
		})
	}

	// TLE records span lines, so the file is parsed at once (TLE files are
	// small); read straight from the request body, one copy (#1070 follow-up).
	upload, uerr := importUploadFrom(c)
	if uerr != nil {
		h.totalErrors.Add(1)
		return h.importErrorResponse(c, uerr)
	}
	data, err := upload.readAll()
	if err != nil {
		h.totalErrors.Add(1)
		if errors.Is(err, errImportTooLarge) {
			return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{
				"error": importTooLargeMessage(maxImportSize()),
			})
		}
		// A body cut short: the file part ends before its closing delimiter.
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "failed to read uploaded file: " + err.Error(),
		})
	}

	// Detect and decompress gzip (magic bytes: 0x1f 0x8b). A TLE file is
	// parsed whole, so it decodes to at most server.max_payload_size as well
	// as ingest.max_import_size (#2030): a gzipped file cannot hold more in
	// memory than an uncompressed upload could carry.
	tleCap := bodyDecodeCap(h.maxPayloadSize, maxImportSize())
	if len(data) >= 2 && data[0] == 0x1f && data[1] == 0x8b {
		decompressed, gzErr := decompressGzipPooled(data, tleCap)
		if gzErr != nil {
			h.totalErrors.Add(1)
			if isBodyTooLarge(gzErr) {
				return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{
					"error": fmt.Sprintf("the TLE file decompresses past %d bytes (%s), the smaller of ingest.max_import_size and server.max_payload_size", tleCap, formatBytes(int64(tleCap))),
				})
			}
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"error": "failed to decompress gzip file: " + gzErr.Error(),
			})
		}
		data = decompressed
	}

	// Enforce size limit on uncompressed data (decompressed gzip may exceed it)
	if len(data) > maxImportSize() {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{
			"error": importTooLargeMessage(maxImportSize()),
		})
	}

	if len(data) == 0 {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "file is empty",
		})
	}

	// Measurement name from header (default: satellite_tle). Clone for the same
	// aliasing reason as database above; clone only the request-provided value,
	// not the static default (which does not alias the request buffer).
	measurement := c.Get("x-arc-measurement")
	if measurement == "" {
		measurement = "satellite_tle"
	} else {
		measurement = strings.Clone(measurement)
	}
	if !isValidMeasurementName(measurement) {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": fmt.Sprintf("invalid measurement name %q: must start with a letter and contain only alphanumeric characters, underscores, or hyphens", measurement),
		})
	}

	// Parse TLE data
	parser := ingest.NewTLEParser()
	tleRecords, warnings := parser.ParseTLEFile(data)
	if len(tleRecords) == 0 {
		h.totalErrors.Add(1)
		errMsg := "no valid TLE records found in file"
		if len(warnings) > 0 {
			errMsg = fmt.Sprintf("no valid TLE records found in file (warnings: %v)", warnings)
		}
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": errMsg,
		})
	}

	satelliteCount := len(tleRecords)

	// Convert directly to typed columnar format (single pass, no []interface{})
	batch, numRecords := ingest.TLERecordsToTypedColumnar(tleRecords)

	// Check RBAC permissions
	if h.rbacManager != nil { // not license-gated; see CheckWritePermissions
		if err := CheckWritePermissions(c, h.rbacManager, h.logger, database, []string{measurement}); err != nil {
			h.totalErrors.Add(1)
			return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
				"error": err.Error(),
			})
		}
	}

	// Write directly to the ArrowBuffer ingest pipeline (typed path)
	totalRows := int64(numRecords)
	// Admit the whole request, its size reserved against the WAL volume's
	// free space (#676); a fence, disk pressure or the buffered-bytes limit
	// (#1468) refuses it here.
	writeCtx, release, aerr := h.arrowBuffer.AdmitImport(c.Context(), int64(len(data)))
	if aerr != nil {
		h.totalErrors.Add(1)
		return respondWriteRefused(c, aerr)
	}
	defer release()
	// The import's own outcome (#1888): its rows without a WAL copy are
	// waited for below, and only a failure of those fails it.
	outcome := &ingest.FlushOutcome{}
	if err := h.arrowBuffer.WriteTypedColumnarDirect(ingest.WithFlushOutcome(writeCtx, outcome), database, measurement, batch, numRecords); err != nil {
		h.totalErrors.Add(1)
		if ingest.IsWriteRefusal(err) {
			return respondWriteRefused(c, err) // logged by reason (#1268)
		}
		if errors.Is(err, ingest.ErrColumnTypeChange) {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
		}
		h.logger.Error().Err(err).
			Str("database", database).
			Str("measurement", measurement).
			Msg("TLE import: failed to write to buffer")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": fmt.Sprintf("failed to ingest measurement %q: %v", measurement, err),
		})
	}

	// Flush this import's measurement, not the whole node: a node-wide flush
	// cut every other writer's buffers into small files and failed this
	// import on any of their flush errors. Then the same wait and verdict as
	// the other imports (#1888).
	flushErr := h.arrowBuffer.FlushMeasurements(c.Context(), database, []string{measurement})
	if err := h.arrowBuffer.ImportVerdict(c.Context(), outcome, database, []string{measurement}, flushErr); err != nil {
		h.totalErrors.Add(1)
		h.logger.Error().Err(err).Str("database", database).Msg("TLE import: flush failed")
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": importFlushFailed + ": " + err.Error(),
		})
	}

	durationMs := time.Since(start).Milliseconds()
	h.totalRecords.Add(totalRows)

	h.logger.Info().
		Str("database", database).
		Str("measurement", measurement).
		Int("satellites", satelliteCount).
		Int64("rows", totalRows).
		Int("warnings", len(warnings)).
		Int64("duration_ms", durationMs).
		Msg("TLE import completed")

	return c.JSON(fiber.Map{
		"status": "ok",
		"result": TLEImportResult{
			Database:       database,
			Measurement:    measurement,
			SatelliteCount: satelliteCount,
			RowsImported:   totalRows,
			ParseWarnings:  warnings,
			DurationMs:     durationMs,
		},
	})
}

// Stats returns import handler statistics
func (h *ImportHandler) Stats(c *fiber.Ctx) error {
	return c.JSON(fiber.Map{
		"status": "success",
		"stats": fiber.Map{
			"total_requests": h.totalRequests.Load(),
			"total_records":  h.totalRecords.Load(),
			"total_errors":   h.totalErrors.Load(),
		},
	})
}
