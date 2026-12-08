package api

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync/atomic"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	"github.com/klauspost/compress/gzip"
	"github.com/klauspost/compress/zstd"
	"github.com/rs/zerolog"
)

// TLEHandler handles streaming TLE (Two-Line Element) write requests.
// TLE data is parsed into the satellite_tle measurement with orbital elements
// as fields and satellite identifiers as tags.
type TLEHandler struct {
	buffer *ingest.ArrowBuffer
	parser *ingest.TLEParser
	logger zerolog.Logger

	// authManager holds the concrete *auth.AuthManager. See
	// MsgPackHandler.authManager for the full rationale.
	authManager *auth.AuthManager
	rbacManager RBACChecker

	// Cluster routing support
	router *cluster.Router

	// Stats
	totalRequests atomic.Int64
	totalRecords  atomic.Int64
	totalBytes    atomic.Int64
	totalErrors   atomic.Int64

	// maxPayloadSize is server.max_payload_size; 0 when not set (tests). A
	// body decodes to at most it, and at most 100MB (bodyDecodeCap, #2030).
	maxPayloadSize int64
}

// SetMaxPayloadSize sets server.max_payload_size, which bounds what a body
// decodes to (bodyDecodeCap, #2030).
func (h *TLEHandler) SetMaxPayloadSize(n int64) {
	h.maxPayloadSize = n
}

// NewTLEHandler creates a new TLE handler
func NewTLEHandler(buffer *ingest.ArrowBuffer, logger zerolog.Logger) *TLEHandler {
	return &TLEHandler{
		buffer: buffer,
		parser: ingest.NewTLEParser(),
		logger: logger.With().Str("component", "tle-handler").Logger(),
	}
}

// SetAuthAndRBAC sets the auth and RBAC managers. See
// MsgPackHandler.SetAuthAndRBAC for the full rationale.
func (h *TLEHandler) SetAuthAndRBAC(authManager *auth.AuthManager, rbacManager RBACChecker) {
	h.authManager = authManager
	h.rbacManager = rbacManager
}

// SetRouter sets the cluster router for request forwarding.
// When set, write requests from reader nodes will be forwarded to writer nodes.
func (h *TLEHandler) SetRouter(router *cluster.Router) {
	h.router = router
}

// RegisterRoutes registers TLE routes. The write endpoint is gated by
// withAnyResourceWriteAuth when auth is enabled — per CLAUDE.md, mutating
// endpoints MUST have an explicit write-tier auth middleware. It admits a
// token holding write on anything, RBAC included (#1559); handleWrite then
// checks the measurement it writes.
func (h *TLEHandler) RegisterRoutes(app *fiber.App) {
	app.Post("/api/v1/write/tle", withAnyResourceWriteAuth(h.authManager, h.rbacManager), h.handleWrite)
	app.Get("/api/v1/write/tle/stats", h.Stats)

	h.logger.Info().Msg("TLE routes registered")
}

// handleWrite processes TLE data and writes to the Arrow buffer
func (h *TLEHandler) handleWrite(c *fiber.Ctx) error {
	h.totalRequests.Add(1)
	// x-arc-wait is not supported here (#1759).
	if handled, err := refuseWaitVisible(c); handled {
		h.totalErrors.Add(1)
		return err
	}

	// strings.Clone: c.Get is zero-copy (aliases the fasthttp header buffer);
	// this database name is retained past the handler by the async Arrow buffer
	// (WriteTypedColumnarDirect) as the storage-path DB directory, so a
	// concurrent request reusing the buffer could redirect the write. Copy at the
	// boundary. See the full explanation in msgpack.go. Only the request-provided
	// value aliases the buffer; the static "default" fallback does not, so we
	// clone only when the header was actually present.
	database := c.Get("x-arc-database")
	if database == "" {
		database = "default"
	} else {
		database = strings.Clone(database)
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

	// Check if this request should be forwarded to a writer node
	switch WriteForwardDecision(h.router, c) {
	case ForwardAlreadyForwarded:
		// Already-forwarded marker on a node that cannot ingest locally:
		// a routing loop or a spoofed X-Arc-Forwarded-By header. Return a
		// deterministic error instead of a doomed local write attempt.
		h.totalErrors.Add(1)
		return RespondAlreadyForwarded(c)
	case ForwardToPeer:
		h.logger.Debug().Msg("Forwarding TLE write request to writer node")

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
	// Shared decompressRequest helper (below) handles gzip/zstd/
	// uncompressed dispatch with a hard 100MB output cap, the streaming
	// LimitReader-bounded zstd path, and the defensive copy of fasthttp-
	// owned bytes on the uncompressed branch. See lineprotocol.go for
	// the security rationale of each invariant.
	rawBody := c.Request().Body()
	originalSize := len(rawBody)
	h.totalBytes.Add(int64(originalSize))

	// Room under ingest.max_write_bytes_in_flight (#2031), before the body is
	// decoded; settled to what it decodes to before the parse.
	decodeCap := bodyDecodeCap(h.maxPayloadSize, decodeDefaultMaxSize)
	ticket, err := admitWrite(c, h.buffer, rawBody, decodeCap, false)
	if err != nil {
		h.totalErrors.Add(1)
		return respondWriteRefused(c, err)
	}
	defer ticket.release()

	body, codec, err := decompressRequest(rawBody, decodeCap)
	if err != nil {
		h.totalErrors.Add(1)
		return answerBodyError(c, h.logger, codec, err)
	}
	if err := ticket.settle(c.Context(), int64(len(body))); err != nil {
		h.totalErrors.Add(1)
		return respondWriteRefused(c, err)
	}

	if len(body) == 0 {
		h.totalErrors.Add(1)
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": "Empty request body",
		})
	}

	// Measurement name from header (default: satellite_tle). Clone for the same
	// reason as database above; clone only the request-provided value, not the
	// static default (which does not alias the request buffer).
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
	tleRecords, warnings := h.parser.ParseTLEFile(body)
	if len(tleRecords) == 0 {
		h.totalErrors.Add(1)
		errMsg := "No valid TLE records in request"
		if len(warnings) > 0 {
			errMsg = fmt.Sprintf("No valid TLE records in request (warnings: %v)", warnings)
		}
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"error": errMsg,
		})
	}

	if len(warnings) > 0 {
		h.logger.Warn().Strs("warnings", warnings).Msg("TLE parse warnings")
	}

	// Convert directly to typed columnar format (single pass, pre-allocated, no []interface{})
	batch, numRecords := ingest.TLERecordsToTypedColumnar(tleRecords)
	h.totalRecords.Add(int64(numRecords))

	// Check RBAC permissions
	if h.rbacManager != nil { // not license-gated; see CheckWritePermissions
		if err := CheckWritePermissions(c, h.rbacManager, h.logger, database, []string{measurement}); err != nil {
			h.totalErrors.Add(1)
			return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
				"error": err.Error(),
			})
		}
	}

	// Write directly to the buffer (typed path — skips convertColumnsToTyped)
	// Admit the whole request, its size reserved against the WAL volume's
	// free space (#676); a fence or disk pressure refuses it here.
	writeCtx, release, aerr := h.buffer.AdmitRequest(c.Context(), int64(len(body)))
	if aerr != nil {
		h.totalErrors.Add(1)
		return respondWriteRefused(c, aerr)
	}
	defer release()
	if err := h.buffer.WriteTypedColumnarDirect(writeCtx, database, measurement, batch, numRecords); err != nil {
		h.totalErrors.Add(1)
		// Logged by reason, not as an ingest error (#1268).
		if ingest.IsWriteRefusal(err) {
			return respondWriteRefused(c, err)
		}
		// A client error (#440), refused before the WAL.
		if errors.Is(err, ingest.ErrColumnTypeChange) {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
		}
		metrics.Get().IncIngestErrors()
		h.logger.Error().
			Err(err).
			Str("database", database).
			Str("measurement", measurement).
			Int("records", len(tleRecords)).
			Msg("Failed to write TLE data to Arrow buffer")
		// A write that arrives after its shard was flushed by shutdown is
		// refused, not lost: the record is still in the WAL. 503 so the client
		// retries (elsewhere, during a rolling restart) instead of treating a
		// shutdown race as a permanent server error.
		if errors.Is(err, ingest.ErrBufferClosing) {
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"error": "Write rejected (server shutting down): " + err.Error(),
			})
		}
		// See lineprotocol.go for ErrSchemaChurnExceeded → 503 rationale.
		if errors.Is(err, ingest.ErrSchemaChurnExceeded) {
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"error": "Write rejected (schema churn): " + err.Error(),
			})
		}
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"error": "Write failed: " + err.Error(),
		})
	}

	// Record global metrics
	m := metrics.Get()
	m.IncIngestRecords(int64(len(tleRecords)))
	m.IncIngestBytes(int64(len(body)))
	m.IncIngestBatches()

	return c.SendStatus(fiber.StatusNoContent)
}

// Stats returns TLE handler statistics
func (h *TLEHandler) Stats(c *fiber.Ctx) error {
	return c.JSON(fiber.Map{
		"status": "success",
		"stats": fiber.Map{
			"total_requests": h.totalRequests.Load(),
			"total_records":  h.totalRecords.Load(),
			"total_bytes":    h.totalBytes.Load(),
			"total_errors":   h.totalErrors.Load(),
		},
	})
}

// decompressRequest dispatches on the compression magic bytes at the
// head of rawBody and returns a fresh, hard-capped []byte plus a
// short codec label ("gzip", "zstd", or "" for uncompressed) suitable
// for structured logging.
//
// All three branches return slices that are safe to retain past
// handler return — the gzip and zstd helpers allocate fresh, and the
// uncompressed branch makes a defensive copy out of the fasthttp-
// owned rawBody (see lineprotocol.go for the silent-aliasing
// rationale).
//
// maxSize is a hard ceiling on the *post-decompression* size and is
// applied symmetrically to all three branches:
//   - gzip / zstd: enforced inside the streaming decoder via LimitReader
//     so a bomb is rejected before allocation.
//   - uncompressed: enforced before the defensive copy so an attacker
//     cannot force a multi-GB allocation by sending a giant raw body.
//
// Pass 0 for the default 100MB cap (decodeDefaultMaxSize); the write
// handlers pass bodyDecodeCap. err carries the wrapped underlying
// decoder error so handlers can include it in the JSON response for
// client diagnosis.
func decompressRequest(rawBody []byte, maxSize int) (body []byte, codec string, err error) {
	if maxSize <= 0 {
		maxSize = decodeDefaultMaxSize
	}
	switch {
	case len(rawBody) >= 2 && rawBody[0] == 0x1f && rawBody[1] == 0x8b:
		body, err = decompressGzipPooled(rawBody, maxSize)
		return body, "gzip", err
	case len(rawBody) >= 4 && rawBody[0] == 0x28 && rawBody[1] == 0xB5 && rawBody[2] == 0x2F && rawBody[3] == 0xFD:
		body, err = decompressZstdPooled(rawBody, maxSize)
		return body, "zstd", err
	default:
		// Uncompressed — enforce the same maxSize cap as the codec
		// branches before making the defensive copy. Without this
		// check, an uncompressed multi-GB body would be both accepted
		// AND copied (the defensive copy is the OOM vector). Symmetric
		// hardening per gemini round 6.
		if len(rawBody) > maxSize {
			return nil, "", &payloadTooLargeError{maxSize: maxSize}
		}
		out := append([]byte(nil), rawBody...)
		return out, "", nil
	}
}

// decodeDefaultMaxSize is decompressRequest's output cap when the caller
// passes 0 (100MB) — must match the codec helpers' own default.
const decodeDefaultMaxSize = 100 * 1024 * 1024

// bodyDecodeCap is the most a write body may decode to: server.max_payload_size
// (maxPayload), at most ceiling; ceiling when maxPayload is not set (a handler
// built without SetMaxPayloadSize, as in tests). Line protocol and TLE use
// decodeDefaultMaxSize as the ceiling (#2030), Prometheus remote write its own
// (remoteWritePayloadLimit): on a small instance, where max_payload_size is
// what keeps a write inside memory, a compressed body cannot decode past it.
func bodyDecodeCap(maxPayload int64, ceiling int) int {
	if maxPayload <= 0 || maxPayload > int64(ceiling) {
		return ceiling
	}
	return int(maxPayload)
}

// payloadTooLargeError is decompressRequest's error for an uncompressed body
// over its cap. Its text is the one the helper returned before it existed.
type payloadTooLargeError struct{ maxSize int }

func (e *payloadTooLargeError) Error() string {
	return fmt.Sprintf("payload exceeds %s limit", formatBytes(int64(e.maxSize)))
}

// isBodyTooLarge reports a decompressRequest error for a body over its cap,
// compressed or not: answered 413, where a corrupt body is answered 400.
func isBodyTooLarge(err error) bool {
	var dec *decompressedPayloadTooLargeError
	var raw *payloadTooLargeError
	return errors.As(err, &dec) || errors.As(err, &raw)
}

// answerBodyError answers a decompressRequest error: 413 for a body over its
// cap (#2030; a client such as Telegraf splits its batch on 413 and drops it
// on 400), 400 for a corrupt one. codec is "" when the body was not
// compressed.
func answerBodyError(c *fiber.Ctx, logger zerolog.Logger, codec string, err error) error {
	errMsg := "Failed to read request body: " + err.Error()
	if codec != "" {
		errMsg = "Failed to decompress " + codec + " data: " + err.Error()
	}
	if isBodyTooLarge(err) {
		logger.Warn().Err(err).Str("codec", codec).Msg("Write body over its size limit refused")
		return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{
			"error": errMsg + " (server.max_payload_size). Consider batching into smaller requests.",
		})
	}
	logger.Error().Err(err).Str("codec", codec).Msg("Failed to accept request body")
	return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": errMsg})
}

// decompressedPayloadTooLargeError is what decompressGzipPooled and
// decompressZstdPooled return when the decompressed body passes maxSize, so a
// handler can answer 413 for it and 400 for a corrupt body. Its text is the
// one these helpers returned before it existed.
//
// window is set instead when a zstd frame's window, not its output, is over
// maxSize (see decompressZstdPooled).
type decompressedPayloadTooLargeError struct {
	maxSize int
	window  uint64
}

func (e *decompressedPayloadTooLargeError) Error() string {
	if e.window > 0 {
		return fmt.Sprintf("the zstd frame's %s window exceeds the %s limit", formatBytes(int64(e.window)), formatBytes(int64(e.maxSize)))
	}
	return fmt.Sprintf("decompressed payload exceeds %s limit", formatBytes(int64(e.maxSize)))
}

// decompressGzipPooled decompresses gzip data using pooled readers to minimize allocations.
// Shared across handlers — uses lpGzipReaderPool (declared in lineprotocol.go).
// maxSize limits the decompressed output; pass 0 for the default 100MB limit.
func decompressGzipPooled(data []byte, maxSize int) ([]byte, error) {
	if maxSize <= 0 {
		maxSize = 100 * 1024 * 1024 // 100MB default
	}

	var reader *gzip.Reader
	var err error
	if pooled := lpGzipReaderPool.Get(); pooled != nil {
		reader = pooled.(*gzip.Reader)
		err = reader.Reset(bytes.NewReader(data))
	} else {
		reader, err = gzip.NewReader(bytes.NewReader(data))
	}
	if err != nil {
		if reader != nil {
			lpGzipReaderPool.Put(reader)
		}
		return nil, err
	}

	result, err := io.ReadAll(io.LimitReader(reader, int64(maxSize)+1))
	if err != nil {
		lpGzipReaderPool.Put(reader)
		return nil, err
	}

	if len(result) > maxSize {
		lpGzipReaderPool.Put(reader)
		return nil, &decompressedPayloadTooLargeError{maxSize: maxSize}
	}

	lpGzipReaderPool.Put(reader)
	return result, nil
}

// zstdMaxWindow bounds the window a zstd frame may declare. The decoder
// allocates the declared window up front, so without it a 10-byte frame
// declaring a 512 MB window allocated 512 MB, and the pooled decoder kept it.
// zstd levels 1-19 use at most an 8 MB window and level 20 32 MB; levels 21
// and 22 (--ultra) and --long mode use larger ones, and a body compressed
// that way is refused (errZstdWindow).
const zstdMaxWindow = 32 << 20

// zstdDecodeAll is the decode decompressZstdPooled recovers around; a var so
// a test can make it panic. klauspost/compress 1.20.2 fixed the crafted
// frame that used to (GHSA-fpmh-frq8-7rj8), so no real input is known to
// reach the recover any more.
var zstdDecodeAll = func(d *zstd.Decoder, data []byte) ([]byte, error) {
	return d.DecodeAll(data, nil)
}

// decompressZstdPooled decompresses an untrusted zstd request body with a
// pooled decoder for maxSize (zstdDecoderPool in msgpack.go), into a fresh
// []byte the caller owns.
//
// maxSize is a hard ceiling on the *decompressed output*; pass 0 for the
// default 100MB. DecodeAll enforces it while decoding: the decoder's
// WithDecoderMaxMemory is its output limit, checked against a frame's
// declared size before allocating and against the output as blocks decode,
// so a bomb (frames without a declared size, or many concatenated frames)
// stops at the limit (TestDecompressZstdBombsStopAtTheLimit).
//
// Everything runs on the caller's goroutine. A streaming decoder with the
// default concurrency decodes on a goroutine of its own, where a decoder
// panic cannot be recovered and ends the process: klauspost/compress
// <= 1.20.1 panics on a crafted frame (GHSA-fpmh-frq8-7rj8), and one request
// crashed Arc. Here a panic is recovered and returned as a decode error, and
// that decoder is dropped. DecodeAll is also faster than the stream was.
func decompressZstdPooled(data []byte, maxSize int) (out []byte, err error) {
	if maxSize <= 0 {
		maxSize = 100 * 1024 * 1024 // 100MB default
	}

	pool := zstdDecoderPool(maxSize)
	var decoder *zstd.Decoder
	if pooled := pool.Get(); pooled != nil {
		decoder = pooled.(*zstd.Decoder)
	} else {
		decoder, err = zstd.NewReader(nil,
			// DecodeAll never starts goroutines; concurrency 1 keeps a
			// streaming decode (Reset/Read) on the caller's goroutine too,
			// should one ever be added.
			zstd.WithDecoderConcurrency(1),
			zstd.WithDecoderMaxMemory(uint64(maxSize)),
			zstd.WithDecoderMaxWindow(zstdMaxWindow))
		if err != nil {
			return nil, fmt.Errorf("failed to create zstd decoder: %w", err)
		}
	}

	defer func() {
		if r := recover(); r != nil {
			// Not returned to the pool: its state is half-built.
			out, err = nil, fmt.Errorf("failed to decompress zstd: corrupt input (%v)", r)
		}
	}()

	out, err = zstdDecodeAll(decoder, data)
	// DecodeAll leaves the decoder reusable after an error (its block
	// decoders go back in a defer), so it returns to the pool either way.
	pool.Put(decoder)
	switch {
	case errors.Is(err, zstd.ErrWindowSizeExceeded):
		// The decoder caps the window at maxSize too: klauspost lowers
		// WithDecoderMaxWindow to WithDecoderMaxMemory. Under a limit below
		// zstdMaxWindow, a frame with an ordinary window (zstd -3 on a large
		// batch uses 2 MB) is refused for its size, not for how it was
		// compressed. Smaller batches get smaller windows when the frame
		// states its size (EncodeAll, the CLI on a file), so it is a 413 a
		// client can split on; a streamed frame declares its window whatever
		// its size, so under a limit below 2 MB splitting does not help. Only
		// a window over zstdMaxWindow is a 400.
		if w := zstdFirstFrameWindow(data); maxSize < zstdMaxWindow && w > uint64(maxSize) && w <= zstdMaxWindow {
			return nil, &decompressedPayloadTooLargeError{maxSize: maxSize, window: w}
		}
		return nil, fmt.Errorf("failed to decompress zstd: %w", errZstdWindow)
	case errors.Is(err, zstd.ErrDecoderSizeExceeded):
		return nil, &decompressedPayloadTooLargeError{maxSize: maxSize}
	case err != nil:
		return nil, fmt.Errorf("failed to decompress zstd: %w", err)
	}
	return out, nil
}

// zstdFirstFrameWindow is the window the first frame of data declares, or 0
// when its header cannot be read.
func zstdFirstFrameWindow(data []byte) uint64 {
	var h zstd.Header
	if h.Decode(data) != nil {
		return 0
	}
	return h.WindowSize
}

// errZstdWindow names the window limit, so a client compressing with
// --ultra or --long learns which setting to change.
var errZstdWindow = fmt.Errorf("the frame's window is larger than %d MB; compress with level 20 or lower, without --long", zstdMaxWindow>>20)
