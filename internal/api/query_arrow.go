//go:build duckdb_arrow

package api

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/compute"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/pruning"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
	"github.com/valyala/fasthttp"
)

// streamArrowIPCFunc indirects streamArrowIPC so tests can drive the
// response writer's panic path (#716). Production always uses the real one.
var streamArrowIPCFunc = streamArrowIPC

// arcxArrowDispatch is replaceable in tests so the experimental hand-off
// can be exercised without the native arcx engine.
var arcxArrowDispatch = (*QueryHandler).tryArcxRouterArrow

// releaseArrowStreamResourcesFunc indirects the cleanup so tests can count how
// many times it runs (#733). Production always uses the real one.
var releaseArrowStreamResourcesFunc = releaseArrowStreamResources

// arrowTrailerWarnOnce gates the AddTrailer failure log so a fasthttp
// upgrade that ever rejects the trailer name does not produce a Warn per
// request.
var arrowTrailerWarnOnce sync.Once

// arrowExecutionTimeTrailer is the HTTP response trailer carrying server-
// side query execution time (milliseconds) on the Arrow IPC endpoint.
// Clients consume the full Arrow stream then read this trailer.
const arrowExecutionTimeTrailer = "Arc-Execution-Time-Ms"

// arrowBatchSize is the number of rows per Arrow record batch.
// Smaller batches reduce peak memory usage and enable streaming.
// 10K rows is a good balance between overhead and memory efficiency.
const arrowBatchSize = 10000

// transportWriter distinguishes "the socket went away" from "the encoder
// failed". Both surface as an error out of ipc.Writer.Write, and only the
// former means nobody is listening. Wrapping the sink is the only way to tell:
// a batch larger than the stream's 256 KB buffer writes straight through, so
// a hangup can land on Write as well as on the later Flush.
type transportWriter struct {
	w   *bufio.Writer
	err error
}

func (t *transportWriter) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	if err != nil {
		t.err = err
	}
	return n, err
}

// poisonArrowStream writes an Arrow IPC message header that can never be
// satisfied, so a client decoding the stream fails instead of accepting a
// short read as a complete result (#721).
//
// A truncated Arrow stream is otherwise indistinguishable from a complete one:
// cut on a record-batch boundary it decodes with no error, and the paths that
// still reach ipcWriter.Close() emit a valid end-of-stream marker on top. The
// eight bytes here are the encapsulated-message format from the Arrow spec, a
// 0xFFFFFFFF continuation token followed by a metadata length, so a reader hits
// EOF partway through a message it was promised.
//
// The length must be non-zero, since zero after the continuation token is
// itself the end-of-stream marker, and small, because readers allocate it
// before reading.
func poisonArrowStream(w *bufio.Writer, logger zerolog.Logger) {
	if w == nil {
		return
	}
	// The trailing byte matters: io.ReadFull returns a plain io.EOF when it
	// reads nothing at all, and arrow-go treats that as a clean end of stream.
	// One byte of the promised metadata makes the read genuinely short, which
	// surfaces as an unexpected EOF the reader reports.
	if _, err := w.Write([]byte{0xFF, 0xFF, 0xFF, 0xFF, 0x40, 0x00, 0x00, 0x00, 0x00}); err != nil {
		logger.Debug().Err(err).Msg("Could not mark the Arrow IPC stream truncated; the client is already gone")
		return
	}
	if err := w.Flush(); err != nil {
		logger.Debug().Err(err).Msg("Could not flush the Arrow IPC truncation marker")
	}
}

// arrowTrailerRegistrationWarnings is the warning logged when fasthttp refuses
// to register a trailer, keyed by trailer name.
var arrowTrailerRegistrationWarnings = map[string]string{
	arrowStreamTruncatedTrailer: "Failed to register Arrow truncation trailer; clients will not see the reason a stream was cut",
	arrowExecutionTimeTrailer:   "Failed to register Arrow execution-time trailer; clients will not see server-side timing",
	arrowRowsCappedTrailer:      "Failed to register Arrow row-cap trailer; clients will not see that a governance cap truncated the result",
}

// registerArrowResponseTrailers declares every Arrow IPC trailer before the
// body starts. It walks arrowTrailerNames, the list a #1570 forward relays, so
// a trailer cannot be declared here without also being forwarded.
func registerArrowResponseTrailers(header *fasthttp.ResponseHeader, logger zerolog.Logger) {
	for _, name := range arrowTrailerNames {
		if err := header.AddTrailer(name); err != nil {
			arrowTrailerWarnOnce.Do(func() {
				logger.Warn().Err(err).Str("trailer", name).Msg(arrowTrailerRegistrationWarnings[name])
			})
		}
	}
}

// releaseArrowStreamResources frees everything the Arrow IPC response owns:
// the DuckDB-backed reader, the pooled connection behind it, and the query
// timeout context. Order matters — the reader's Release closes the result set
// and statement that live on this connection, so returning the connection to
// the pool first would hand another query a connection with an open result.
//
// It recovers on its own behalf (#716). Its single caller is a defer inside the
// Arrow IPC stream writer, so it runs after the handler returned, outside
// Fiber's recover, and, on the panic path, during the unwind with a panic
// already in flight: a second panic
// raised here would either kill the process or, if caught by the caller's
// recover, replace the root-cause panic value, since recover() only ever yields
// the most recent one. Do not remove the recover on the grounds that the happy
// path cannot panic; the unwind is the case it exists for.
func releaseArrowStreamResources(
	reader array.RecordReader,
	conn interface{ Close() error },
	cancel context.CancelFunc,
	logger zerolog.Logger,
) {
	defer func() {
		if r := recover(); r != nil {
			logger.Error().Interface("panic", r).
				Msg("Arrow IPC resource cleanup panicked; connection or reader may be leaked")
		}
	}()
	// Nil checks are not academic: conn is held as an interface, so a typed
	// nil pointer is itself non-nil here and would nil-panic inside cleanup.
	if reader != nil {
		reader.Release()
	}
	if conn != nil {
		conn.Close()
	}
	if cancel != nil {
		cancel()
	}
}

// streamArrowIPC writes Arrow record batches as IPC frames to w. It returns
// the number of rows consumed and the error that stopped the stream, if any.
// The caller retains ownership of reader and performs request-level cleanup.
//
// maxRows, when > 0, is the governance row cap (#702): the batch that would
// cross it is sliced at the boundary and the stream stops there, matching the
// truncation semantics drainArrowBatches applies on the msgpack path.
func streamArrowIPC(
	ctx context.Context,
	w *bufio.Writer,
	reader array.RecordReader,
	schema *arrow.Schema,
	castInfo *decimalCastInfo,
	dictEnabled bool,
	ipcCompression string,
	maxRows int,
	logger zerolog.Logger,
) (int64, error) {
	// The IPC writer is created lazily on the first batch: when
	// dictionary encoding is requested, the output schema depends on a
	// cardinality analysis of that batch (see newArrowDictTransformer).
	var ipcWriter *ipc.Writer
	var dictXform *arrowDictTransformer
	// Dictionary columns use REPLACEMENT dictionaries (arrow-go's
	// default): the writer skips re-sending an unchanged dictionary and
	// re-sends the full dictionary when it grows. Deliberately NOT
	// WithDictionaryDeltas — polars cannot read delta batches (verified
	// against polars 1.43; pyarrow reads both).
	// Everything the encoder writes goes through tw, so a socket failure can
	// be told apart from an encoder failure when classifying the error below.
	tw := &transportWriter{w: w}
	newIPCWriter := func(outSchema *arrow.Schema) *ipc.Writer {
		opts := []ipc.Option{ipc.WithSchema(outSchema)}
		switch ipcCompression {
		case "zstd":
			opts = append(opts, ipc.WithZstd())
		case "lz4":
			opts = append(opts, ipc.WithLZ4())
		}
		return ipc.NewWriter(tw, opts...)
	}

	var totalRows int64
	var streamErr error
streamLoop:
	for reader.Next() {
		// Per-batch ctx check: a timeout firing or client disconnect
		// must short-circuit instead of draining DuckDB into a
		// buffer the client is no longer reading. See review/
		// query-path-criticals C5. Non-blocking select with labeled
		// break is the idiomatic Go cancellation pattern (gemini r1).
		select {
		case <-ctx.Done():
			streamErr = fmt.Errorf("stream cancelled at row %d: %w", totalRows, ctx.Err())
			break streamLoop
		default:
		}

		batch := reader.RecordBatch()
		if batch == nil {
			break
		}

		// Each iteration runs as its own function so the records it owns
		// are freed by one defer (#716). Straight-line releases are
		// skipped when anything inside panics, and DuckDB-backed records
		// hold C-allocated buffers the GC will not reclaim. The cgo
		// reader path, castDecimalBatch, the dictionary transformer and
		// NewSlice can all raise, so this is the panic surface that a
		// caller-side defer cannot cover.
		//
		// Returns true when the caller should stop iterating; streamErr
		// carries the reason when stopping is a failure.
		stop := func() bool {
			var slicedBatch, castedBatch, encodedBatch arrow.Record
			defer func() {
				if encodedBatch != nil {
					encodedBatch.Release()
				}
				if castedBatch != nil {
					castedBatch.Release()
				}
				if slicedBatch != nil {
					slicedBatch.Release()
				}
			}()

			// Governance row cap (#702): slice the batch that would cross
			// the cap and stop draining.
			if maxRows > 0 {
				remaining := int64(maxRows) - totalRows
				// Defensive: the post-flush stop below means the loop
				// should never re-enter with the cap already reached.
				// This keeps the row count correct if that is removed.
				if remaining <= 0 {
					return true
				}
				if batch.NumRows() > remaining {
					slicedBatch = batch.NewSlice(0, remaining)
					batch = slicedBatch
				}
			}
			totalRows += batch.NumRows()

			// castInfo != nil replaces batch with a record this iteration
			// owns. The original reader.Record() is NOT released here:
			// reader.Next() releases the prior record automatically.
			if castInfo != nil {
				var castErr error
				castedBatch, castErr = castDecimalBatchAt(batch, castInfo, totalRows-batch.NumRows())
				if castErr != nil {
					streamErr = wrapDecimalCastError(castErr, "failed to cast decimal columns at row %d", totalRows)
					return true
				}
				batch = castedBatch
			}

			// First batch: decide dictionary columns (if requested) and
			// create the writer with the final output schema.
			if ipcWriter == nil {
				outSchema := schema
				if dictEnabled {
					// Analysis runs on the (possibly decimal-casted) batch
					// so the transformer's schema matches what it receives.
					dictXform = newArrowDictTransformer(batch, &logger)
					if dictXform != nil {
						outSchema = dictXform.schema
					}
				}
				ipcWriter = newIPCWriter(outSchema)
			}

			writeBatch := batch
			if dictXform != nil {
				var encErr error
				encodedBatch, encErr = dictXform.transform(batch)
				if encErr != nil {
					streamErr = fmt.Errorf("failed to dictionary-encode batch at row %d: %w", totalRows, encErr)
					return true
				}
				writeBatch = encodedBatch
			}

			if err := ipcWriter.Write(writeBatch); err != nil {
				// A hangup can surface here when a batch overflows the
				// stream's 256 KB buffer and writes straight through. Tag it
				// so the caller treats it as a client disconnect rather than
				// a server-side failure worth alerting on.
				if tw.err != nil {
					streamErr = fmt.Errorf("stream write failed at row %d: %w: %w", totalRows, errClientDisconnected, err)
				} else {
					streamErr = fmt.Errorf("failed to write arrow batch at row %d: %w", totalRows, err)
				}
				return true
			}
			// Capture Flush error: fasthttp's RequestCtx.Done() only fires
			// on server shutdown (not per-request client disconnect), so
			// the underlying bufio.Writer's error on the closed connection
			// is our signal that the client has gone away. Wrap with the
			// sentinel so the caller logs at Warn (not Error) for this
			// expected ops noise.
			if err := w.Flush(); err != nil {
				streamErr = fmt.Errorf("stream flush failed at row %d: %w: %w", totalRows, errClientDisconnected, err)
				return true
			}
			// Cap reached: stop before reader.Next() materializes another
			// DuckDB batch that would only be discarded (same early break
			// as drainArrowBatches).
			return maxRows > 0 && totalRows >= int64(maxRows)
		}()
		if stop {
			break
		}
	}

	if streamErr == nil {
		if err := reader.Err(); err != nil {
			streamErr = fmt.Errorf("arrow reader error after %d rows: %w", totalRows, err)
		}
	}

	// Zero-batch result: no writer was created in the loop. Emit an
	// empty stream with the base schema so clients still get a valid
	// Arrow IPC response.
	if ipcWriter == nil {
		ipcWriter = newIPCWriter(schema)
	}
	if dictXform != nil {
		defer dictXform.release()
	}

	// A failed stream must not be closed cleanly (#721). ipc.Writer.Close
	// emits the end-of-stream marker, which would make a short result read as
	// a complete one: an Arrow stream cut on a batch boundary decodes without
	// error, and this path is always on a boundary because every batch is
	// flushed. Mark the body unsatisfiable instead, so the client's decode
	// fails rather than quietly returning fewer rows than the query matched.
	// This covers the zero-batch case too, where the schema-only stream would
	// otherwise read as a legitimate empty result.
	//
	// A client that has already gone is skipped: there is nobody to tell, and
	// writing to a dead socket only produces noise.
	if streamErr != nil && !errors.Is(streamErr, errClientDisconnected) {
		poisonArrowStream(w, logger)
		return totalRows, streamErr
	}

	if err := ipcWriter.Close(); err != nil {
		// Warn (not Error): when the loop broke because the client
		// disconnected, ipcWriter.Close is guaranteed to fail flushing
		// trailing IPC metadata over the already-closed connection.
		// That's the same client-disconnect event already captured in
		// streamErr — emitting Error here would defeat the ops-noise
		// reduction.
		logger.Warn().Err(err).Msg("Failed to close Arrow IPC writer")
	}
	return totalRows, streamErr
}

type contextArrowRecordReader struct {
	array.RecordReader
	ctx      context.Context
	maxRows  int
	rowsRead int64
}

func (r *contextArrowRecordReader) RecordBatch() arrow.RecordBatch {
	record := r.RecordReader.RecordBatch()
	if record != nil {
		r.rowsRead += record.NumRows()
	}
	return record
}

// Record is the deprecated spelling of RecordBatch. Without this override a
// caller using it would reach the embedded reader directly, rowsRead would stay
// zero, and Err would report a deadline that expired after a capped result as a
// truncation.
func (r *contextArrowRecordReader) Record() arrow.RecordBatch { return r.RecordBatch() }

func (r *contextArrowRecordReader) Err() error {
	if err := r.RecordReader.Err(); err != nil {
		return err
	}
	// Like the DuckDB streamer, reaching the cap is a successful end to the
	// response; a deadline that expires after the capped batch must not turn
	// that valid IPC stream into a truncated one.
	if rowCapReached(r.maxRows, r.rowsRead) {
		return nil
	}
	return r.ctx.Err()
}

// serveArcxArrowIPCResult hands an ArcX record reader to the same IPC streamer
// used by DuckDB. Keeping the cap and trailer handling here lets the ArcX hook
// use the tested streaming semantics without linking its private engine into
// the ordinary test build.
//
// It returns false, having released reader and touched nothing else, when
// streamCtx has already ended: arcxengine.QueryStream takes no context, so a
// deadline or cancel that lands while the engine runs is only noticed here. The
// caller then falls back to DuckDB with the same context, whose execution
// fails at once and answers 504 (deadline) or 500 (cancel) before any body,
// with the same registry disposition and metrics as a DuckDB query.
//
// Invariants carried over from the inline writer it replaces (#717, #731):
//   - The helper owns reader. The imported C stream reader's Release is NOT a
//     no-op: it frees the current batch and drops the engine stream, whose
//     Drop stops arcx's decode workers. Only the stream struct has a GC
//     cleanup, so a reader abandoned before EOF (the governance cap, a cancel,
//     an error) leaks that batch and parks the workers until a GC runs.
//     The writer's deferred block releases it through
//     releaseArrowStreamResourcesFunc, which recovers during a panic unwind.
//   - FFI cliff: runtime.KeepAlive(reader) stays the LAST statement of that
//     deferred block, so nothing can collect the reader before the final read.
//   - The async writer OWNS cancel. It runs after the handler returned; a
//     caller that cancelled eagerly would end streamCtx before the first
//     batch (schema-only body plus a spurious mid-stream cancel).
//   - fctx is the fasthttp RequestCtx captured by the caller. The pooled
//     fiber.Ctx is recycled once the handler returns, so nothing here may
//     reach for it (use-after-free).
//   - The registry entry was registered before the engine was chosen (#731);
//     onComplete/onFail are its only disposition, including on a panic.
func (h *QueryHandler) serveArcxArrowIPCResult(
	fctx *fasthttp.RequestCtx,
	streamCtx context.Context,
	cancel context.CancelFunc,
	reader array.RecordReader,
	governanceMaxRows int,
	start time.Time,
	onRows func(int64),
	onDisconnect func(),
	onComplete func(int),
	onFail func(string),
) (served bool) {
	if streamCtx.Err() != nil {
		releaseArrowStreamResourcesFunc(reader, nil, nil, h.logger)
		return false
	}
	schema := reader.Schema()
	fctx.Response.Header.SetContentType("application/vnd.apache.arrow.stream")
	registerArrowResponseTrailers(&fctx.Response.Header, h.logger)
	trailers := newResponseTrailers()

	var streamW *bufio.Writer
	outcome := newQueryStreamOutcome(metrics.QueryEngineArcx, start)
	streamReadsFiles(fctx)
	h.setDirectBodyStream(fctx, cancel, trailers, "arcx_serve_arrow_ipc", func() {
		poisonArrowStream(streamW, h.logger)
		trailers.setIfAbsent(arrowStreamTruncatedTrailer, "stream writer panicked")
		trailers.setIfAbsent(
			arrowExecutionTimeTrailer,
			strconv.FormatInt(time.Since(start).Milliseconds(), 10),
		)
		if onFail != nil {
			onFail("stream writer panicked")
		}
	}, func(w *bufio.Writer) {
		streamW = w
		defer func() {
			releaseArrowStreamResourcesFunc(reader, nil, cancel, h.logger)
			runtime.KeepAlive(reader) // LAST: nothing may collect the FFI-backed reader before this.
		}()

		rows, streamErr := streamArrowIPCFunc(
			streamCtx, w, &contextArrowRecordReader{
				RecordReader: reader,
				ctx:          streamCtx,
				maxRows:      governanceMaxRows,
			},
			schema, nil, false, "", governanceMaxRows, h.logger,
		)
		execMs := time.Since(start).Milliseconds()
		trailers.set(arrowExecutionTimeTrailer, strconv.FormatInt(execMs, 10))
		if onRows != nil {
			onRows(rows)
		}

		if streamErr != nil {
			outcome.fail()
			if errors.Is(streamErr, context.DeadlineExceeded) {
				metrics.Get().IncQueryTimeouts()
			}
			if isClientError(streamErr) && onDisconnect != nil {
				onDisconnect()
			}
			if !errors.Is(streamErr, errClientDisconnected) {
				trailers.set(arrowStreamTruncatedTrailer, sqlutil.SanitizeErrText(streamErr.Error()))
			}
			if onFail != nil {
				onFail(streamErr.Error())
			}
			h.streamErrEvent(streamErr).Err(streamErr).
				Int64("rows_sent", rows).
				Int64("execution_time_ms", execMs).
				Msg("ArcX Arrow IPC stream truncated after headers committed")
			return
		}

		if rowCapReached(governanceMaxRows, rows) {
			trailers.set(arrowRowsCappedTrailer, strconv.Itoa(governanceMaxRows))
		}
		outcome.succeed(rows)
		if onComplete != nil {
			onComplete(int(rows))
		}
	}, outcome.fail)
	return true
}

// executeQueryArrow handles POST /api/v1/query/arrow - returns Arrow IPC stream
// Optimized to stream rows directly into Arrow batches without intermediate buffering.
func (h *QueryHandler) executeQueryArrow(c *fiber.Ctx) error {
	start := time.Now()
	// x-arc-freshness: refused before the forward (#1760, fresh_flush.go).
	if status, msg := h.freshnessRefusal(c); status != 0 {
		return c.Status(status).JSON(fiber.Map{"success": false, "error": msg})
	}
	m := metrics.Get()
	// Counted here, at the same point as the JSON path (executeQuery), so that
	// arc_query_requests_total covers both query endpoints. Without it the
	// Arrow path incremented only arc_query_errors_total, so errors/requests
	// could exceed 1 — or divide by zero — on an Arrow-only workload (#801).
	m.IncQueryRequests()
	decimalMode, err := requestDecimalMode(c)
	if err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"success": false, "error": err.Error()})
	}

	// A node that cannot serve queries (a compactor) forwards, as
	// executeQuery does (#1567); with no peer that accepts a forwarded Arrow
	// query it runs the query here, as before.
	switch QueryForwardDecision(h.router, c) {
	case ForwardAlreadyForwarded:
		m.IncQueryErrors()
		return RespondAlreadyForwarded(c)
	case ForwardToPeer:
		if handled, err := h.forwardArrowQuery(c); handled {
			return err
		}
	}

	// Parse request body
	var req QueryRequest
	if err := c.BodyParser(&req); err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Invalid request body: " + err.Error(),
		})
	}

	// Validate SQL (empty, max length, dangerous patterns)
	canonicalSQL, err := ValidateSQLRequest(req.SQL)
	if err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   err.Error(),
		})
	}
	req.SQL = canonicalSQL

	// Opt-in stream encodings. Both change the bytes the client must be able
	// to parse, so they are strictly request-driven — no config default:
	//   x-arc-arrow-dictionary: true  → dictionary-encode low-cardinality
	//     string columns (schema becomes dictionary<int32, utf8> for them)
	//   x-arc-arrow-compression: zstd|lz4 → Arrow IPC buffer compression
	dictEnabled := isTruthyHeader(c.Get("x-arc-arrow-dictionary"))
	// strings.Clone is REQUIRED: c.Get aliases the fasthttp header buffer,
	// and ToLower/TrimSpace return the ORIGINAL string when unchanged (e.g.
	// "zstd"). ipcCompression is captured by the stream writer closure
	// and read after the handler returns — same aliasing class as the
	// x-arc-database wrong-DB corruption bug.
	ipcCompression := strings.Clone(strings.ToLower(strings.TrimSpace(c.Get("x-arc-arrow-compression"))))
	switch ipcCompression {
	case "", "zstd", "lz4":
	default:
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "invalid x-arc-arrow-compression: must be zstd or lz4",
		})
	}

	// Extract x-arc-database header for optimized query path
	headerDB := c.Get("x-arc-database")
	if err := validateHeaderDatabase(headerDB); err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "invalid x-arc-database header: " + err.Error(),
		})
	}

	// If header is set, reject cross-database syntax (db.table not allowed)
	if headerDB != "" && hasCrossDatabaseSyntax(req.SQL) {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "Cross-database queries (db.table syntax) not allowed when x-arc-database header is set",
		})
	}

	// RBAC-gate SHOW commands, mirroring executeQuery / estimateQuery. SHOW
	// commands carry no FROM/JOIN table references, so checkQueryPermissions
	// would pass them through unchecked. The Arrow IPC endpoint has no SHOW
	// result handler (handleShowDatabases/handleShowTables emit JSON), so we
	// gate on the same permission and return a 400 directing callers to
	// /api/v1/query. normalizeSQLForShow masks literals before stripping
	// comments so a comment marker inside a quoted db name can't truncate it.
	showNormalised := normalizeSQLForShow(req.SQL)
	// No permission check left to make: the route door required read
	// somewhere, and /api/v1/query shows each caller only the databases it
	// may see (#1562).
	if showDatabasesPattern.MatchString(showNormalised) {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "SHOW DATABASES is not supported on the Arrow endpoint; use /api/v1/query instead",
		})
	}
	if matches := showTablesPattern.FindStringSubmatch(showNormalised); matches != nil {
		database := "default"
		if len(matches) > 1 && matches[1] != "" {
			database = matches[1]
		} else if headerDB != "" {
			database = headerDB
		}
		if err := validateIdentifier(database); err != nil {
			m.IncQueryErrors()
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"success": false,
				"error":   "invalid database name: " + err.Error(),
			})
		}
		if err := h.checkMeasurementPermission(c, database, "*", "read"); err != nil {
			m.IncQueryErrors()
			return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
				"success": false,
				"error":   fmt.Sprintf("access denied: no read permission for database '%s'", database),
			})
		}
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   "SHOW TABLES/MEASUREMENTS is not supported on the Arrow endpoint; use /api/v1/query instead",
		})
	}

	// Check RBAC permissions for all tables referenced in the query
	if err := h.checkQueryPermissions(c, req.SQL, "read"); err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
			"success": false,
			"error":   err.Error(),
		})
	}

	// Enterprise query governance (#702): rate limits, quotas, the MaxRows
	// row cap, and the policy timeout apply here the same as on
	// POST /api/v1/query. The 429 uses this endpoint's fiber.Map error
	// shape, matching every other error it returns.
	governanceMaxRows, governanceTimeout, governanceRejection := h.checkQueryGovernance(c)
	if governanceRejection != nil {
		return c.Status(fiber.StatusTooManyRequests).JSON(fiber.Map{
			"success": false,
			"error":   governanceRejection.reason,
		})
	}

	// Convert SQL to storage paths (with caching)
	// If headerDB is set, uses optimized path that skips db.table regex patterns
	//
	// The rejection must be answered HERE, before the arcx hook and before
	// ArrowQueryContext: once either commits to a body stream the status
	// code is already on the wire, and the only way left to report a failure is
	// a trailer the client may not read.
	//
	// A governance policy's MaxDuration overrides the global timeout (#702).
	// Its deadline bounds the transform and the execution (#1482).
	effectiveTimeout := h.queryTimeout
	if governanceTimeout > 0 {
		effectiveTimeout = governanceTimeout
	}
	deadline := requestDeadline(effectiveTimeout)
	// One now() for the request: the file list and the arcx router's time
	// bounds read the same instant (pruning.WithQueryNow).
	queryNow := h.requestNow()
	transformCtx, cancelTransform := transformContext(c.Context(), deadline)
	transformCtx = pruning.WithQueryNow(transformCtx, queryNow)
	// A read in flight until its statement is bound (internal/readgate).
	entered, leave := h.reads.EnterAt()
	// Held until an arcx-served stream ends, when there is one (#1858).
	defer holdRead(c.Context(), leave)()
	convertedSQL, _, emittedRefs, err := h.getTransformedSQLWithRefs(transformCtx, req.SQL, headerDB)
	cancelTransform()
	if err != nil {
		m.IncQueryErrors()
		if errors.Is(err, errQueryTimedOut) {
			m.IncQueryTimeouts()
			h.logTransformTimeout(req.SQL, effectiveTimeout)
		}
		return c.Status(transformErrorStatus(err)).JSON(fiber.Map{
			"success": false,
			"error":   err.Error(),
		})
	}
	if err := h.checkEmittedQueryPermissions(c, "read", emittedRefs); err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
			"success": false,
			"error":   err.Error(),
		})
	}

	h.logger.Debug().
		Str("original_sql", sqlutil.ForLog(req.SQL)).
		Str("converted_sql", sqlutil.ForLog(convertedSQL)).
		Str("header_db", headerDB).
		Msg("Executing Arrow query")

	// Captured here, before the stream writer commits: the pooled fiber.Ctx is
	// recycled by the time the stream closure runs, so reading the token out of
	// it there would be a use-after-free. The registry entry below needs them too.
	tokenName := getTokenName(c)
	tokenID := getTokenID(c)

	// Register before choosing an engine. An arcx-served query must have
	// the same query ID, cancellation context and history as a DuckDB query.
	// The registry must not be completed here: streaming starts after this
	// handler returns, so the stream writer owns the terminal disposition.
	var queryID string
	// The request's context, not Background: with SetLifetime it is the
	// handler's lifetime, which shutdown cancels (#1644).
	baseCtx := c.UserContext()
	if h.queryRegistry != nil {
		var queryCtx context.Context
		queryID, queryCtx = h.queryRegistry.Register(
			c.UserContext(), req.SQL, tokenID, tokenName, c.IP(),
		)
		c.Set("X-Arc-Query-ID", queryID)
		baseCtx = queryCtx
	}

	ctx := baseCtx
	var cancel context.CancelFunc
	switch {
	case !deadline.IsZero():
		ctx, cancel = context.WithDeadline(baseCtx, deadline)
	case queryID != "":
		ctx, cancel = context.WithCancel(baseCtx)
	}
	if cancel == nil {
		ctx, cancel = context.WithCancel(ctx)
	}
	// The arcx router reads the transform's instant from here.
	ctx = pruning.WithQueryNow(ctx, queryNow)
	// Stopped if this node loses its cluster read lease (readgate.Bind).
	cancel = h.reads.Bind(entered, ctx, cancel)
	recordDisconnect := h.watchQueryClientDisconnect(ctx, c.Context().Conn(), queryID, cancel, metrics.DisconnectPathArrowIPC)

	// The arcx hook may install an asynchronous stream writer. A successful
	// hand-off transfers ownership of cancel and registry disposition to it.
	// A decline falls through to DuckDB with the SAME context and query ID.
	arcxOnRows := func(rows int64) {
		h.logGovernanceRowCap("arrow_ipc", convertedSQL, tokenID, tokenName, governanceMaxRows, rows)
		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.RecordRowCap(queryID, reachedRowCap(governanceMaxRows, rows))
		}
	}
	// A completed arcx stream logs what a completed DuckDB stream logs (the
	// Info line and logSlowQuery at the end of the DuckDB writer below), with
	// the same fields, measured from the same start. Built here rather than in
	// the hook so the arcx_engine-only file does not need its own copy.
	arcxOnComplete := func(rows int) {
		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.Complete(queryID, rows)
		}
		h.logger.Info().
			Int64("row_count", int64(rows)).
			Int64("execution_time_ms", time.Since(start).Milliseconds()).
			Msg("Arrow streaming query completed")
		h.logSlowQuery(convertedSQL, start, rows, tokenName)
	}
	var arcxOnFail func(string)
	if h.queryRegistry != nil && queryID != "" {
		arcxOnFail = func(message string) {
			if errors.Is(ctx.Err(), context.DeadlineExceeded) {
				h.queryRegistry.TimedOut(queryID)
			} else {
				h.queryRegistry.Fail(queryID, sqlutil.SanitizeErrText(message))
			}
		}
	}

	// A synchronous panic is caught here, before Fiber's recover middleware.
	// Without this guard its registry entry would remain running forever.
	arcxHandled := func() bool {
		// arcx serves integer sums as int64 (Arc's default decimal contract)
		// and never produces a decimal column: an exact request (#1784) runs on
		// DuckDB, so its stream matches the decimal128 schema a Flight SQL
		// prepare reported.
		if decimalMode == decimalModeExact {
			return false
		}
		defer func() {
			if recovered := recover(); recovered != nil {
				if arcxOnFail != nil {
					arcxOnFail("arcx hook panicked")
				}
				if cancel != nil {
					cancel()
				}
				panic(recovered)
			}
		}()
		return arcxArrowDispatch(
			h, c, ctx, cancel, start, req.SQL, headerDB, convertedSQL,
			governanceMaxRows, arcxOnRows, recordDisconnect, arcxOnComplete, arcxOnFail,
		)
	}()
	if arcxHandled {
		return nil
	}

	// Execute query using DuckDB's native Arrow API — returns record batches
	// directly from DuckDB's internal columnar chunks, no row-by-row scanning.
	reader, conn, err := h.db.ArrowQueryContext(ctx, convertedSQL)
	// Match the JSON query contract (classifyNoFiles): a measurement with no
	// data yet is an empty result; a partition removed mid-query is a
	// retryable 503; a missing schema anchor stays an error.
	if err != nil && ctx.Err() == nil {
		switch h.classifyNoFiles(err) {
		case noFilesEmpty:
			reader, err = array.NewRecordReader(arrow.NewSchema([]arrow.Field{}, nil), nil)
		case noFilesVanished:
			if cancel != nil {
				cancel()
			}
			m.RecordQueryFailure(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
			if h.queryRegistry != nil && queryID != "" {
				h.queryRegistry.Fail(queryID, vanishedPartitionMessage)
			}
			c.Set(fiber.HeaderRetryAfter, "1")
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"success": false,
				"error":   vanishedPartitionMessage,
			})
		}
	}
	if err != nil {
		// Read the cause before releasing the context: cancel() below turns
		// ctx.Err() into Canceled for every failure, which would misfile a
		// plain execution error as an operator cancel.
		ctxErr := ctx.Err()
		if cancel != nil {
			cancel()
		}
		if effectiveTimeout > 0 && ctxErr == context.DeadlineExceeded {
			m.RecordQueryFailure(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
			m.IncQueryTimeouts()
			if h.queryRegistry != nil && queryID != "" {
				h.queryRegistry.TimedOut(queryID)
			}
			h.logger.Error().Err(err).Str("sql", sqlutil.ForLog(req.SQL)).Dur("timeout", effectiveTimeout).Msg("Arrow query timed out")
			return c.Status(fiber.StatusGatewayTimeout).JSON(fiber.Map{
				"success": false,
				"error":   "Query timed out",
			})
		}
		if ctxErr == context.Canceled && h.endedByShutdown(queryID) {
			// Shutdown cancelled it (#1644): the registry records it as
			// cancelled, and the metrics as a failed execution, as on every
			// query route (#1292), so success + errors = requests holds.
			m.RecordQueryFailure(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
			h.logger.Warn().Str("sql", sqlutil.ForLog(req.SQL)).Str("query_id", queryID).Msg("Arrow query cancelled at shutdown")
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"success": false,
				"error":   "Server shutting down",
			})
		}
		if ctxErr == context.Canceled {
			// Cancelled through the registry (DELETE /api/v1/queries/:id or a
			// client disconnect), which already recorded the disposition.
			// go-duckdb materializes the Arrow result inside QueryContext, so an
			// operator cancel that lands during
			// execution — the common case for a long query — surfaces here as an
			// error return, not as a mid-stream break with a truncation trailer.
			m.RecordQueryFailure(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
			h.logger.Warn().Str("sql", sqlutil.ForLog(req.SQL)).Str("query_id", queryID).Msg("Arrow query cancelled")
			return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
				"success": false,
				"error":   "Query cancelled",
			})
		}
		m.RecordQueryFailure(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.Fail(queryID, sqlutil.SanitizeErrText(err.Error()))
		}
		h.logger.Error().Err(err).Str("sql", sqlutil.ForLog(req.SQL)).Msg("Arrow query execution failed")
		return c.Status(queryFailureStatusCode(err)).JSON(fiber.Map{
			"success": false,
			"error":   clientErrText(h.logger, err),
		})
	}

	// A value the response cannot carry in the first batch is answered as a
	// 400 here, before any header or trailer is set (#1784).
	releaseResult := func() {
		reader.Release()
		if conn != nil {
			conn.Close()
		}
		if cancel != nil {
			cancel()
		}
	}
	peeked, overflow := reader, error(nil)
	if decimalMode != decimalModeExact {
		peeked, overflow = peekDecimalOverflowGuarded(reader, governanceMaxRows, releaseResult, func() {
			if h.queryRegistry != nil && queryID != "" {
				h.queryRegistry.Fail(queryID, "handler panicked")
			}
		})
	}
	if overflow != nil {
		releaseResult()
		m.IncQueryErrors()
		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.Fail(queryID, sqlutil.SanitizeErrText(overflow.Error()))
		}
		h.logger.Warn().Err(overflow).Str("sql", sqlutil.ForLog(req.SQL)).Msg("Arrow query refused: a decimal value does not fit int64")
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
			"success": false,
			"error":   overflow.Error(),
		})
	}
	reader = peeked

	schema := reader.Schema()

	// Normalize decimal columns in the schema — DuckDB returns SUM(integer) as
	// decimal(38,0) which many Arrow clients (e.g. Grafana) cannot handle.
	// castInfo is nil when there is nothing to cast: no decimal columns, or
	// x-arc-decimals: exact with only decimals it keeps (zero overhead).
	castInfo := normalizeDecimalSchemaForMode(schema, decimalMode)
	if castInfo != nil {
		schema = castInfo.schema
	}

	c.Set("Content-Type", "application/vnd.apache.arrow.stream")

	// Capture the fasthttp RequestCtx once. c *fiber.Ctx is pooled and
	// reset after this handler returns; the stream writer runs after the
	// handler exits (when fasthttp writes the body), so any call to
	// c.Context() inside the closure observes a recycled context (nil
	// pointer panic in practice — verified by integration test against
	// clickbench). The fasthttp RequestCtx itself stays valid until the
	// stream writer returns.
	fctx := c.Context()
	respHeader := &fctx.Response.Header

	// Register before the body starts; the ArcX response uses the same helper.
	registerArrowResponseTrailers(respHeader, h.logger)

	// Trailer values are collected here and published from the connection
	// goroutine when the body ends (#729). Setting them directly on respHeader
	// from the stream writer is a data race against fasthttp serialising the
	// response head.
	trailers := newResponseTrailers()

	streamCtx := ctx
	// streamW lets the panic path reach the same writer the body used, so it
	// can mark the stream truncated. safeStream's onPanic takes no arguments,
	// and widening it would churn five other call sites that have no writer to
	// mark.
	//
	// Cleanup is an ordinary defer inside the writer, which is what every other
	// stream writer in this package already does (#733). It used to run from
	// onPanic as well as straight-line at the end of the writer, so a panic
	// after the straight-line call ran it twice. That was harmless only because
	// all three resources tolerate a second call, which no test pinned and the
	// array.RecordReader interface does not promise.
	//
	// It also covers a panic inside onPanic ahead of where the release used to
	// sit, which skipped it and stranded the pooled connection. That one is
	// reasoned, not tested: nothing in onPanic can be made to panic from a test
	// without adding a seam for it.
	//
	// One thing the old shape did that this does not: releaseArrowStreamResources
	// installs its recover first, so a panic in reader.Release skipped the
	// conn.Close and cancel below it, and a later panic then retried them
	// through onPanic. That retry is gone. It is not worth restoring, but the
	// change is not strictly better on every panic path.
	var streamW *bufio.Writer
	outcome := newQueryStreamOutcome(metrics.QueryEngineDuckDB, start)
	h.setDirectBodyStream(fctx, cancel, trailers, "query_arrow_ipc", func() {
		// A recovered panic leaves a stream the client would otherwise read as
		// complete: fasthttp still writes the terminating chunk, and a cut on
		// a batch boundary decodes without error (#721).
		//
		// The body marker is the signal a client acts on, and it is always
		// written: streamW is assigned before anything in the writer that can
		// panic, so it is never nil by the time a recovered panic reaches here.
		// The trailer adds the reason, which this path carried not at all until
		// #729 made setting one from this goroutine safe, and which the error
		// path has always carried.
		//
		// setIfAbsent, so a stream that failed with a real error and then
		// panicked on its way out still reports the error.
		poisonArrowStream(streamW, h.logger)
		trailers.setIfAbsent(arrowStreamTruncatedTrailer, "stream writer panicked")
		// Nothing reaps active registry entries, so a panicking query would
		// otherwise stay listed as running forever (#717 shape, executeQuery).
		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.Fail(queryID, "stream writer panicked")
		}
	}, func(w *bufio.Writer) {
		// Registered before anything that can panic, so it runs exactly once
		// whether the writer returns normally or unwinds (#733).
		// A no-files fallback has a synthetic reader and a nil *sql.Conn.
		// Do not box that typed nil: cleanup would call Close on it and
		// recover a panic before reaching cancel, leaving the timer alive.
		var streamConn interface{ Close() error }
		if conn != nil {
			streamConn = conn
		}
		defer releaseArrowStreamResourcesFunc(reader, streamConn, cancel, h.logger)
		streamW = w
		totalRows, streamErr := streamArrowIPCFunc(
			streamCtx, w, reader, schema, castInfo, dictEnabled, ipcCompression, governanceMaxRows, h.logger,
		)

		// Publish authoritative server-side timing as a chunked-transfer
		// trailer. Set even on the error path so partial results carry
		// time-until-failure. On a hard client disconnect the trailer is
		// silently dropped, same as any other post-body byte.
		//
		// Recorded on `trailers`, not on the response header: the header is
		// fasthttp's while it writes the response (#729), and
		// directBodyStream publishes them once this writer returns. fiber.Ctx
		// is pooled and reset before this closure runs, so it is equally off
		// limits.
		execMs := time.Since(start).Milliseconds()
		trailers.set(arrowExecutionTimeTrailer, strconv.FormatInt(execMs, 10))

		// Reported before the error branch below: a stream can reach the cap
		// and then fail on the way out, so the operator-side record has to
		// fire on both paths or it would go missing in the one case where the
		// result is both capped and truncated (#724). The trailer below stays
		// on the success path only, because a failed body is poisoned and
		// must not be advertised as valid up to the cap.
		h.logGovernanceRowCap("arrow_ipc", convertedSQL, tokenID, tokenName, governanceMaxRows, totalRows)
		// Recorded before the disposition, on both paths, for the same reason
		// as the log line above: a capped-then-truncated result must show the
		// cap in history (#724).
		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.RecordRowCap(queryID, reachedRowCap(governanceMaxRows, totalRows))
		}

		if streamErr != nil {
			outcome.fail()
			// Disposition, mirroring executeQuery: a deadline that fires
			// mid-stream is a timeout (and counts as one — the pre-stream
			// branch above already did, this path never had it); everything
			// else is a failure with the sanitized cause. After a registry
			// cancel the entry is already in history and Fail is a no-op.
			if errors.Is(streamErr, context.DeadlineExceeded) {
				m.IncQueryTimeouts()
				if h.queryRegistry != nil && queryID != "" {
					h.queryRegistry.TimedOut(queryID)
				}
			} else if h.queryRegistry != nil && queryID != "" {
				h.queryRegistry.Fail(queryID, sqlutil.SanitizeErrText(streamErr.Error()))
			}
			// Per-handler client-disconnect counter (#426). The watcher and this
			// streaming-error path share a once-only recorder.
			if isClientError(streamErr) {
				recordDisconnect()
			}
			// Tell the client its Arrow stream is short (#721). Skipped only
			// when the socket is already gone: a server-side timeout is a
			// client-side error class here but the caller is still waiting,
			// so it must be told, which is why this keys off the disconnect
			// sentinel rather than isClientError.
			// streamArrowIPC has already marked the body itself; the
			// marker has to precede the end-of-stream bytes, so it cannot
			// be written from out here.
			if !errors.Is(streamErr, errClientDisconnected) {
				trailers.set(arrowStreamTruncatedTrailer, sqlutil.SanitizeErrText(streamErr.Error()))
			}
			// Warn for client-disconnect / timeout (expected ops noise);
			// Error for everything else (real server-side problem worth
			// alerting on).
			h.streamErrEvent(streamErr).Err(streamErr).
				Int64("rows_sent", totalRows).
				Int64("execution_time_ms", execMs).
				Msg("Arrow IPC stream truncated after headers committed; client received partial result")
			return
		}

		// Governance row cap (#724): an Arrow IPC stream that stopped at the
		// cap is a valid, cleanly terminated stream, so nothing in the body
		// distinguishes it from a complete result. Set on the success path
		// only: a failed stream is already poisoned and carries
		// arrowStreamTruncatedTrailer, which tells the client the opposite
		// thing (do not trust this body at all).
		if rowCapReached(governanceMaxRows, totalRows) {
			trailers.set(arrowRowsCappedTrailer, strconv.Itoa(governanceMaxRows))
		}

		// Mirror the JSON path's completion accounting (executeQuery). Without
		// it the Arrow endpoint counted only its failures, so a successful
		// Arrow query was invisible to every query counter and Arrow
		// throughput could not be graphed at all (#801).
		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.Complete(queryID, int(totalRows))
		}
		outcome.succeed(totalRows)

		h.logger.Info().
			Int64("row_count", totalRows).
			Int64("execution_time_ms", execMs).
			Msg("Arrow streaming query completed")
		// query.slow_query_threshold_ms covered only the JSON path until #309.
		h.logSlowQuery(convertedSQL, start, int(totalRows), tokenName)
	}, outcome.fail)

	return nil
}

// decimalCastInfo holds the modified schema and per-column cast targets for
// queries that return decimal columns (e.g. SUM/AVG on integer columns).
type decimalCastInfo struct {
	schema  *arrow.Schema
	targets []arrow.DataType // nil entry = no cast needed for that column index
}

// normalizeDecimalSchema inspects the schema for decimal columns and returns
// a decimalCastInfo with a substituted schema if any are found, or nil if
// there are no decimal columns (zero overhead on the common path).
//
//   - decimal(x, 0) → int64  (SUM/COUNT of integers), unless exact mode retains
//     a precision greater than 18
//   - decimal(x, y) → float64 (AVG or user-configured decimals)
func normalizeDecimalSchema(schema *arrow.Schema) *decimalCastInfo {
	return normalizeDecimalSchemaForMode(schema, decimalModeDefault)
}

// normalizeDecimalSchemaForMode retains wide integral decimals only when the
// caller explicitly requested an exact Arrow result. All other decimal
// columns keep the historical integer/float conversion. It returns nil when
// no column is cast: no decimal at all, or (exact) only retained ones, so
// their batches are streamed as DuckDB built them.
func normalizeDecimalSchemaForMode(schema *arrow.Schema, mode string) *decimalCastInfo {
	hasDecimal := false
	for i := 0; i < schema.NumFields(); i++ {
		// Match the arrow.DecimalType interface, not *arrow.Decimal128Type:
		// arrow-go also has Decimal32/64/256, and a decimal that slips
		// through here is neither normalized nor encodable (the msgpack
		// encoder has no decimal case), so it would go out as a string
		// under a numeric-looking type name.
		if _, ok := schema.Field(i).Type.(arrow.DecimalType); ok {
			hasDecimal = true
			break
		}
	}
	if !hasDecimal {
		return nil
	}

	targets := make([]arrow.DataType, schema.NumFields())
	fields := make([]arrow.Field, schema.NumFields())
	cast := false
	for i := 0; i < schema.NumFields(); i++ {
		f := schema.Field(i)
		if dt, ok := f.Type.(arrow.DecimalType); ok {
			if mode == decimalModeExact && dt.GetScale() == 0 && dt.GetPrecision() > 18 {
				fields[i] = f
				continue
			}
			cast = true
			if dt.GetScale() == 0 {
				targets[i] = arrow.PrimitiveTypes.Int64
			} else {
				targets[i] = arrow.PrimitiveTypes.Float64
			}
			fields[i] = arrow.Field{Name: f.Name, Type: targets[i], Nullable: f.Nullable, Metadata: f.Metadata}
		} else {
			fields[i] = f
		}
	}
	if !cast {
		return nil
	}

	md := schema.Metadata()
	return &decimalCastInfo{
		schema:  arrow.NewSchema(fields, &md),
		targets: targets,
	}
}

// castDecimalBatch replaces decimal columns in the batch with int64 or float64.
// A Decimal128 column cast to float64 goes through castDecimal128ToFloat64,
// which rounds each value to the nearest float64 (#2014); every other cast
// uses arrow-go's compute.CastArray (handles nulls via bitmap).
// The returned record must be Released by the caller.
func castDecimalBatch(batch arrow.Record, info *decimalCastInfo) (arrow.Record, error) {
	cols := make([]arrow.Array, batch.NumCols())
	toRelease := make([]arrow.Array, 0, batch.NumCols())

	ctx := compute.WithAllocator(context.Background(), memory.DefaultAllocator)

	for i, target := range info.targets {
		if target == nil {
			cols[i] = batch.Column(i)
			continue
		}
		var casted arrow.Array
		var err error
		if target.ID() == arrow.FLOAT64 {
			if values, ok := batch.Column(i).(*array.Decimal128); ok {
				casted, err = castDecimal128ToFloat64(values)
			} else {
				casted, err = compute.CastArray(ctx, batch.Column(i), compute.SafeCastOptions(target))
			}
		} else {
			casted, err = compute.CastArray(ctx, batch.Column(i), compute.SafeCastOptions(target))
		}
		if err != nil {
			// Release any arrays we already allocated
			for _, a := range toRelease {
				a.Release()
			}
			return nil, err
		}
		cols[i] = casted
		toRelease = append(toRelease, casted)
	}

	rec := array.NewRecord(info.schema, cols, batch.NumRows())
	for _, a := range toRelease {
		a.Release()
	}
	return rec, nil
}

func castDecimal128ToFloat64(values *array.Decimal128) (*array.Float64, error) {
	builder := array.NewFloat64Builder(memory.DefaultAllocator)
	defer builder.Release()

	scale := values.DataType().(*arrow.Decimal128Type).Scale
	builder.Reserve(values.Len())
	for i := 0; i < values.Len(); i++ {
		if values.IsNull(i) {
			builder.AppendNull()
			continue
		}

		converted, err := decimal128ToFloat64(values.Value(i), scale)
		if err != nil {
			return nil, fmt.Errorf("convert decimal at row %d: %w", i+1, err)
		}
		builder.Append(converted)
	}

	return builder.NewFloat64Array(), nil
}

// sqlTypeToArrowType converts SQL type names to Arrow types
func sqlTypeToArrowType(sqlType string) arrow.DataType {
	sqlType = strings.ToUpper(sqlType)
	switch {
	case strings.Contains(sqlType, "INT64"), strings.Contains(sqlType, "BIGINT"):
		return arrow.PrimitiveTypes.Int64
	case strings.Contains(sqlType, "INT32"), strings.Contains(sqlType, "INTEGER"), strings.Contains(sqlType, "INT"):
		return arrow.PrimitiveTypes.Int64 // Use Int64 for safety
	case strings.Contains(sqlType, "FLOAT"), strings.Contains(sqlType, "DOUBLE"), strings.Contains(sqlType, "REAL"):
		return arrow.PrimitiveTypes.Float64
	case strings.Contains(sqlType, "BOOL"):
		return arrow.FixedWidthTypes.Boolean
	case strings.Contains(sqlType, "TIMESTAMP"), strings.Contains(sqlType, "DATETIME"):
		return arrow.FixedWidthTypes.Timestamp_us
	case strings.Contains(sqlType, "DATE"):
		return arrow.FixedWidthTypes.Date32
	default:
		return arrow.BinaryTypes.String
	}
}

// appendValueToBuilder appends a value to the appropriate Arrow builder
func appendValueToBuilder(builder array.Builder, val interface{}, _ arrow.DataType) {
	if val == nil {
		builder.AppendNull()
		return
	}

	switch b := builder.(type) {
	case *array.Int64Builder:
		switch v := val.(type) {
		case int64:
			b.Append(v)
		case int32:
			b.Append(int64(v))
		case int:
			b.Append(int64(v))
		case float64:
			b.Append(int64(v))
		default:
			b.AppendNull()
		}
	case *array.Float64Builder:
		switch v := val.(type) {
		case float64:
			b.Append(v)
		case float32:
			b.Append(float64(v))
		case int64:
			b.Append(float64(v))
		case int:
			b.Append(float64(v))
		default:
			b.AppendNull()
		}
	case *array.StringBuilder:
		switch v := val.(type) {
		case string:
			b.Append(v)
		case []byte:
			b.Append(string(v))
		case time.Time:
			b.Append(v.Format(time.RFC3339Nano))
		default:
			b.Append(fmt.Sprintf("%v", v))
		}
	case *array.BooleanBuilder:
		switch v := val.(type) {
		case bool:
			b.Append(v)
		default:
			b.AppendNull()
		}
	case *array.TimestampBuilder:
		switch v := val.(type) {
		case time.Time:
			b.Append(arrow.Timestamp(v.UnixMicro()))
		case string:
			if t, err := time.Parse(time.RFC3339Nano, v); err == nil {
				b.Append(arrow.Timestamp(t.UTC().UnixMicro()))
			} else {
				b.AppendNull()
			}
		default:
			b.AppendNull()
		}
	case *array.Date32Builder:
		switch v := val.(type) {
		case time.Time:
			b.Append(arrow.Date32FromTime(v))
		default:
			b.AppendNull()
		}
	default:
		builder.AppendNull()
	}
}

// registerArrowRoutes registers Arrow-specific query endpoints. The Arrow path
// is a user-facing read endpoint and gets the catch-up gate (#392) like the
// JSON paths.
func (h *QueryHandler) registerArrowRoutes(app *fiber.App, readAuth fiber.Handler) {
	app.Post("/api/v1/query/arrow", readAuth, h.checkReplicationReady, h.executeQueryArrow)
}
