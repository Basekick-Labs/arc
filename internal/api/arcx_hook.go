// arcx router hook — tagged wiring that connects the query handler to the
// standalone arcx engine via internal/arcxrouter. Built only with `arcx_engine`;
// without the tag, arcx_hook_stub.go's no-op takes over and stock Arc is
// byte-identical (the single call site in handleQuery compiles to a no-op).
//
// This file — NOT query.go — owns all the arcx wiring (Deps construction, the
// Metrics adapter, mode parsing), so the hot-path query.go gains only one
// tag-neutral method call.

//go:build cgo && arcx_engine

package api

import (
	"bufio"
	"context"
	"os"
	"runtime"
	"sync"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/basekick-labs/arc/internal/arcxrouter"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/pruning"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// arcxMode is parsed once from ARC_ROUTER. Default (empty/unknown) is shadow when
// the engine is built in — observe, never serve, until a human sets serve.
var (
	arcxModeOnce sync.Once
	arcxModeVal  arcxrouter.Mode
)

func arcxMode() arcxrouter.Mode {
	arcxModeOnce.Do(func() {
		raw := os.Getenv("ARC_ROUTER")
		arcxModeVal = arcxrouter.ParseMode(raw)
	})
	return arcxModeVal
}

// queryNowOf is the instant the request's transform read now() at
// (pruning.WithQueryNow), or zero, with which the router routes no now().
func queryNowOf(ctx context.Context) time.Time {
	t, _ := pruning.QueryNow(ctx)
	return t
}

// tryArcxRouter is the handleQuery hook. It decides eligibility on the RAW user
// SQL (rawSQL, before rewriteDateTrunc mangles date_trunc into epoch math) and,
// when eligible, runs the router. Returns handled=true only when the router
// served the response itself (serve mode, green shape); shadow mode and all
// declines return false so the caller's existing DuckDB dispatch runs untouched.
func (h *QueryHandler) tryArcxRouter(
	c *fiber.Ctx,
	ctx context.Context,
	cancel context.CancelFunc,
	start time.Time,
	rawSQL, headerDB, convertedSQL string,
	governanceMaxRows int,
	onComplete func(int),
	onFail func(string),
) (handled bool) {
	mode := arcxMode()
	if mode == arcxrouter.ModeOff {
		return false
	}
	// arcx takes its sandbox allowlist and its shadow oracle from DuckDB. Every
	// server wires one; a handler built without it (tests) keeps the caller's
	// own path, as the stock build does (#1016).
	if h.db == nil {
		return false
	}
	deps := arcxrouter.Deps{
		Storage:      h.storage,
		Pruner:       h.pruner,
		Exclude:      h.openCompactionExclusions,
		DB:           h.db,
		Logger:       h.logger,
		Metrics:      arcxMetrics{logger: h.logger},
		Mode:         mode,
		ConvertedSQL: convertedSQL,
		Now:          queryNowOf(ctx),
		IsAnchorFor:  h.fieldSchema.IsLocalAnchorFor,
		// Capture the per-request governance cap, timeout ctx/cancel, and registry
		// callbacks in the streamer closure so the arcx serve path enforces the SAME
		// cap/timeout and records the SAME metrics as the DuckDB path (a hardcoded 0
		// cap + missing metrics were a governance escape + a registry leak).
		ServeStream: func(fc *fiber.Ctx, reader array.RecordReader, s time.Time) bool {
			return h.serveArcxResult(fc, ctx, cancel, reader, s, governanceMaxRows, convertedSQL, onComplete, onFail)
		},
		AllowedDirs: h.db.AllowedDirectories(),
	}
	d := arcxrouter.Decide(rawSQL, headerDB, deps)
	if !d.Eligible {
		return false
	}
	if err := h.checkEmittedQueryPermissions(c, "read", []TableReference{{Database: d.Ctx.Database, Measurement: d.Ctx.Measurement}}); err != nil {
		h.logger.Warn().Err(err).Msg("arcx query scope was not authorised; falling back to DuckDB")
		return false
	}
	handled, refusal := arcxrouter.Run(c, d, deps, mode, start)
	if refusal != nil {
		// The engine refused a file (cf-1): answer with that error, never DuckDB.
		// Handled: the caller must not run its DuckDB dispatch, and leaves cancel to us.
		h.respondArcxRefusal(c, cancel, refusal, start, onFail)
		return true
	}
	return handled
}

// tryArcxRouterArrow is the hook for the raw Arrow-IPC endpoint
// (/api/v1/query/arrow), which has its own handler outside handleQuery. In serve
// mode on a green shape it streams arcx's record as Arrow IPC — arcx's most
// natural output (zero transcode). Returns handled=true only when it served; in
// shadow mode it runs the compare and returns false; declines/errors return false
// so the caller's DuckDB IPC path serves. execCtx must be the caller's
// background-derived context (NOT the pooled Fiber ctx — used inside the async
// stream writer). start is the handler's start, so Arc-Execution-Time-Ms and the
// latency histogram measure from the same origin as the DuckDB Arrow path.
func (h *QueryHandler) tryArcxRouterArrow(
	c *fiber.Ctx,
	execCtx context.Context,
	cancel context.CancelFunc,
	start time.Time,
	rawSQL, headerDB, convertedSQL string,
	governanceMaxRows int,
	onRows func(int64),
	onDisconnect func(),
	onComplete func(int),
	onFail func(string),
) (handled bool) {
	mode := arcxMode()
	if mode == arcxrouter.ModeOff {
		return false
	}
	// arcx takes its sandbox allowlist and its shadow oracle from DuckDB. Every
	// server wires one; a handler built without it (tests) keeps the caller's
	// own path, as the stock build does (#1016).
	if h.db == nil {
		return false
	}
	deps := arcxrouter.Deps{
		Storage:      h.storage,
		Pruner:       h.pruner,
		Exclude:      h.openCompactionExclusions,
		DB:           h.db,
		Logger:       h.logger,
		Metrics:      arcxMetrics{logger: h.logger},
		Mode:         mode,
		ConvertedSQL: convertedSQL,
		Now:          queryNowOf(execCtx),
		IsAnchorFor:  h.fieldSchema.IsLocalAnchorFor,
		AllowedDirs:  h.db.AllowedDirectories(),
	}
	d := arcxrouter.Decide(rawSQL, headerDB, deps)
	if !d.Eligible {
		return false
	}
	if err := h.checkEmittedQueryPermissions(c, "read", []TableReference{{Database: d.Ctx.Database, Measurement: d.Ctx.Measurement}}); err != nil {
		h.logger.Warn().Err(err).Msg("arcx Arrow query scope was not authorised; falling back to DuckDB")
		return false
	}
	reader, refusal, served := arcxrouter.RunArrow(execCtx, d, deps, mode)
	if refusal != nil {
		// cf-1: the endpoint's JSON error, as for a DuckDB failure before any body;
		// never the DuckDB fallback.
		h.respondArcxArrowRefusal(c, cancel, refusal, start, onFail)
		return true
	}
	if !served {
		return false
	}
	// The helper owns the reader and the asynchronous stream: it releases the
	// reader and keeps it reachable until the final read, applies the
	// governance cap and publishes the DuckDB Arrow path's trailers. It
	// declines, with the reader released, when execCtx ended while the engine
	// ran; DuckDB then answers 504 or 500 before any body. Only here is it known
	// whether arcx answered, so the serve outcome is counted here (RunArrow
	// leaves it to its caller): a too-slow engine is `canceled`, not `served`.
	served = h.serveArcxArrowIPCResult(
		c.Context(), execCtx, cancel, reader, governanceMaxRows, start,
		onRows, onDisconnect, onComplete, onFail,
	)
	outcome := metrics.ServeServed
	if !served {
		outcome = metrics.ServeCanceled
	}
	deps.Metrics.ArcxServeOutcome(d.Shape, outcome)
	return served
}

// serveArcxResult streams a single arcx arrow.Record to the response in the
// request's wire format, reusing Arc's existing Arrow→wire streamers
// (streamArrowJSON / streamMsgPackFromBatches) — no re-implementation of encoding.
// arcx's native output is Arrow, so this is a thin adapter: wrap the one record as
// an array.RecordReader and hand it to the same code the DuckDB Arrow path uses.
//
// MEMORY SAFETY: the record is arcx-owned and the router releases its reference as
// soon as Run returns, but the stream writer runs the encode after the
// handler returns. So we Retain the record here and Release it inside the async
// callback — owning the buffer lifetime across the async boundary. Without the
// Retain, the arcx buffers would be freed while the encoder still reads them (the
// use-after-free the design doc flags as the FFI cliff).
// serveArcxResult streams a STREAMING arcx result (array.RecordReader, un-concatenated
// batches) to the response, reusing Arc's Arrow→wire transcoders. It enforces the same
// governance cap and records the same metrics/registry completion as the DuckDB path.
//
// FFI MEMORY CLIFF: the reader is backed by arcx-owned Arrow buffers imported over the C
// Data Interface. Only the C stream struct has a GC cleanup, so a reader that goes
// unreachable while the async encoder still reads is a use-after-free (process-fatal,
// in-process cgo). The load-bearing guarantee is runtime.KeepAlive(reader) as the LAST
// statement of each async callback. This function owns the reader and releases it on
// every path: Release (arrow-go v18 cdata) is NOT a no-op. It frees the current batch,
// which has no cleanup of its own, and drops the engine stream, whose Drop stops arcx's
// decode workers. A reader abandoned before EOF (the governance cap, a drain error, a
// cancel) and never released leaks that batch and parks the workers until a GC runs. `cancel` is the
// request's timeout cancel — owned here (called after the async writer finishes), not by
// the caller, because the stream writer runs after the handler returns.
func (h *QueryHandler) serveArcxResult(
	c *fiber.Ctx,
	streamCtx context.Context,
	cancel context.CancelFunc,
	reader array.RecordReader,
	start time.Time,
	governanceMaxRows int,
	// convertedSQL is carried for logSlowQuery only — the same slow-query record the
	// DuckDB wire paths emit (F1). It is the already-rewritten SQL, never re-executed.
	convertedSQL string,
	onComplete func(int),
	onFail func(string),
) (handled bool) {
	schema := reader.Schema()
	// `start` is the query's true start (captured BEFORE the engine ran) so
	// execution_time_ms covers engine work, not just serialization.
	timestamp := time.Now().UTC().Format(time.RFC3339)
	// UAF trap (same class the Arrow-IPC path below documents): the pooled Fiber
	// *Ctx is recycled once this handler returns, but the stream writer runs
	// AFTER that — reading `c` inside the closure (getTokenName → UserValue on
	// the released RequestCtx) segfaults the process. Capture every ctx-derived
	// value the async writers need BEFORE committing the stream writer.
	tokenName := getTokenName(c)
	tokenID := getTokenID(c)

	if isMsgPackWire(c) {
		// MAJOR-4: msgpack must drain SYNCHRONOUSLY here — BEFORE committing headers —
		// so a mid-drain error is a clean 500, not a truncated 200 (the DuckDB msgpack
		// path's contract). drainArrowBatches enforces the governance cap and Retains
		// each batch (defending the reader's auto-release-on-Next). KeepAlive holds the
		// FFI buffers alive across the drain.
		// `nil` decimalCastInfo: main added decimal->int64/float64 normalization for the
		// DuckDB path, but arcx can never produce a Decimal column -- it DECLINES the type
		// at bind (arcx/src/bind.rs) and at scan (arcx/src/scan.rs), so such a query never
		// reaches this hook. Nothing to normalize.
		batches, rowCount, derr := drainArrowBatches(streamCtx, reader, governanceMaxRows, nil)
		runtime.KeepAlive(reader)
		if derr != nil {
			for _, b := range batches {
				b.Release()
			}
			releaseArrowStreamResourcesFunc(reader, nil, cancel, h.logger)
			runtime.KeepAlive(reader)
			metrics.Get().RecordQueryFailure(metrics.QueryEngineArcx, time.Since(start).Microseconds())
			// Nothing is on the wire yet, so a removed plan file can still
			// be the retryable 503 (#1357).
			_ = h.respondArcxMsgPackDrainError(c, derr, timestamp, start, onFail)
			return true // we produced the (error) response
		}
		c.Set(fiber.HeaderContentType, msgpackContentType)
		outcome := newQueryStreamOutcome(metrics.QueryEngineArcx, start)
		h.setDirectBodyStream(c.Context(), cancel, nil, "arcx_serve_msgpack", func() {
			// A panic skips the dispositions below, leaving the query
			// registered as running forever (#717).
			if onFail != nil {
				onFail("stream writer panicked")
			}
		}, func(w *bufio.Writer) {
			defer func() {
				for _, b := range batches {
					b.Release()
				}
				// drainArrowBatches stops at the cap without reaching EOF,
				// so the reader still holds its current batch and stream.
				releaseArrowStreamResourcesFunc(reader, nil, cancel, h.logger)
				// LAST: hold the FFI buffers past the final read (the
				// encoder goroutines read the batches until the stream
				// returns), as the JSON callback does.
				runtime.KeepAlive(reader)
			}()
			// w is the stream's pooled 256 KiB buffer (setDirectBodyStream).
			bw := w
			_, serr := streamMsgPackFromBatches(streamCtx, bw, schema, batches, rowCount, governanceMaxRows, nil, start, timestamp)
			serr = firstStreamWriteError(serr, bw.Flush())
			serr = firstStreamWriteError(serr, w.Flush())
			if serr != nil {
				// As the arcx JSON callback: the success envelope is on the
				// wire, so this is a truncated stream, counted as an error and
				// logged at the stream error's level (an encoder panic is a
				// server fault, not a Warn).
				outcome.fail()
				h.streamErrEvent(serr).Err(serr).
					Int("rows_sent", rowCount).
					Float64("execution_time_ms", float64(time.Since(start).Milliseconds())).
					Msg("arcx serve: msgpack stream truncated after headers committed; client received partial result")
				if onComplete != nil {
					onComplete(rowCount)
				}
				return
			}
			// F1: emit the SAME metrics the DuckDB msgpack path does
			// (query_msgpack.go). Without these, flipping to serve makes served
			// queries vanish from dashboards — you cannot tell whether arcx is
			// working, which is disqualifying for a production flip.
			outcome.succeed(int64(rowCount))
			if onComplete != nil {
				onComplete(rowCount)
			}
			h.logGovernanceRowCap("msgpack", convertedSQL, tokenID, tokenName, governanceMaxRows, int64(rowCount))
			h.logSlowQuery(convertedSQL, start, rowCount, tokenName)
		}, outcome.fail)
		return true
	}

	// JSON: streamArrowJSON consumes the reader directly (true streaming — pulls batches
	// as it encodes, so the concat is skipped). It enforces the governance cap and returns
	// the row count; we check reader.Err() after it to catch a mid-stream engine error
	// (else a truncated result serves as success — gotcha #4).
	c.Set("Content-Type", "application/json")
	outcome := newQueryStreamOutcome(metrics.QueryEngineArcx, start)
	streamReadsFiles(c.Context())
	h.setDirectBodyStream(c.Context(), cancel, nil, "arcx_serve_json", func() {
		// A panic skips the dispositions below, leaving the query registered
		// as running forever (#717).
		if onFail != nil {
			onFail("stream writer panicked")
		}
	}, func(w *bufio.Writer) {
		defer func() {
			// streamArrowJSON stops at the governance cap without reaching EOF:
			// release the reader so its current batch and engine stream are freed
			// now, not left to a GC cleanup (only the stream struct has one).
			releaseArrowStreamResourcesFunc(reader, nil, cancel, h.logger)
			// LAST: keep the FFI-backed reader reachable until after the encoder's final
			// read.
			runtime.KeepAlive(reader)
		}()
		rc, serr := streamArrowJSON(streamCtx, w, reader, governanceMaxRows, nil, start, timestamp)
		serr = firstStreamWriteError(serr, w.Flush())
		// Reported before the branch below: a stream can reach the cap and
		// then fail on the way out, and the envelope marks it capped either
		// way, so the operator-side record has to fire on both paths (#724).
		h.logGovernanceRowCap("arrow_json", convertedSQL, tokenID, tokenName, governanceMaxRows, int64(rc))
		if serr != nil {
			// F4: headers (and `"success":true`) are already committed, so the CLIENT
			// has been told this succeeded. Marking the registry Fail here would make
			// the two disagree. Record it as a truncated stream — the same shape the
			// DuckDB path uses (query_arrow_json.go) — so the alarm is honest without
			// contradicting what the client was sent.
			outcome.fail()
			h.streamErrEvent(serr).Err(serr).
				Int("rows_sent", rc).
				Float64("execution_time_ms", float64(time.Since(start).Milliseconds())).
				Msg("arcx serve: json stream truncated after headers committed; client received partial result")
			if onComplete != nil {
				onComplete(rc)
			}
		} else if rerr := reader.Err(); rerr != nil {
			// A mid-stream engine error surfaced via the stream errno: Next() ended early,
			// indistinguishable from clean EOF at the transcoder. Alarm — never serve
			// partial-as-success silently. Same reasoning as above: the success envelope
			// is already on the wire, so this is a truncation, not a request failure.
			outcome.fail()
			h.logger.Error().Err(rerr).
				Int("rows_sent", rc).
				Msg("arcx serve: json stream engine error mid-drain (partial result served)")
			if onComplete != nil {
				onComplete(rc)
			}
		} else {
			// F1: the DuckDB path's completion metrics.
			outcome.succeed(int64(rc))
			if onComplete != nil {
				onComplete(rc)
			}
			h.logSlowQuery(convertedSQL, start, rc, tokenName)
		}
	}, outcome.fail)
	return true
}

// arcxMetrics implements the router's Metrics interface on the closed-label
// counter tables in internal/metrics (arcx_shadow, arcx_serve, arcx_plan,
// arcx_decline — JSON metrics only, no Prometheus exposition yet) plus
// structured logs.
type arcxMetrics struct {
	logger zerolog.Logger
}

// Each outcome bumps a real counter as well as logging. Logs alone were not enough:
// `skipped` is Debug, so at the default level a shed sample was invisible and read
// as "it matched" — which is how a deterministic shadow bug looked intermittent and
// why its fix could not be validated by eye. See internal/metrics/arcx_shadow.go.
func (m arcxMetrics) ArcxShadowMatch(shape string) {
	metrics.Get().IncArcxShadowOutcome(metrics.ShadowMatch)
	m.logger.Debug().Str("shape", shape).Msg("arcx shadow: match")
}
func (m arcxMetrics) ArcxShadowArgDivergence(shape string) {
	metrics.Get().IncArcxShadowOutcome(metrics.ShadowArgDiff)
	m.logger.Warn().Str("shape", shape).Msg("arcx shadow: arg-item divergence metric (tie candidate)")
}
func (m arcxMetrics) ArcxShadowOracleDivergence(shape string) {
	metrics.Get().IncArcxShadowOutcome(metrics.ShadowOracleDiff)
	m.logger.Warn().Str("shape", shape).Msg("arcx shadow: oracle-unstable divergence metric")
}
func (m arcxMetrics) ArcxShadowTieDivergence(shape string) {
	metrics.Get().IncArcxShadowOutcome(metrics.ShadowTieDiff)
	m.logger.Warn().Str("shape", shape).Msg("arcx shadow: top-N tie-at-cut divergence metric")
}
func (m arcxMetrics) ArcxShadowMismatch(shape string) {
	metrics.Get().IncArcxShadowOutcome(metrics.ShadowMismatch)
	m.logger.Warn().Str("shape", shape).Msg("arcx shadow: mismatch metric")
}
func (m arcxMetrics) ArcxShadowError(shape string) {
	metrics.Get().IncArcxShadowOutcome(metrics.ShadowError)
	m.logger.Warn().Str("shape", shape).Msg("arcx shadow: error metric")
}
func (m arcxMetrics) ArcxServeOutcome(shape, outcome string) {
	// Kept out of the shadow counters so a serve-mode dashboard does not report
	// "shadow errors" while no shadow run exists. Only the alarm bucket logs: the
	// router already logged the cause, and `served` fires on every served query.
	if outcome == metrics.ServeDeclined {
		// A decline counts only through ArcxDecline, which moves arcx_decline with
		// it; one counted here would leave the serve row behind `declined` for good.
		m.logger.Error().Str("shape", shape).
			Msg("arcx serve: a decline reached ArcxServeOutcome; not counted (declines count through ArcxDecline)")
		return
	}
	metrics.Get().IncArcxServeOutcome(outcome)
	if outcome == metrics.ServeError {
		m.logger.Warn().Str("shape", shape).Msg("arcx serve: error metric")
	}
}
func (m arcxMetrics) ArcxPlanOutcome(shape, outcome string) {
	metrics.Get().IncArcxPlanOutcome(shape, outcome)
}
func (m arcxMetrics) ArcxShadowOracleError(shape string) {
	metrics.Get().IncArcxShadowOutcome(metrics.ShadowOracleError)
	m.logger.Warn().Str("shape", shape).Msg("arcx shadow: oracle error metric")
}
func (m arcxMetrics) ArcxShadowErrorAgree(shape string) {
	metrics.Get().IncArcxShadowOutcome(metrics.ShadowErrorAgree)
}
func (m arcxMetrics) ArcxShadowErrorCorrupt(shape string) {
	// The router already logged the refusal at Error, with its detail.
	metrics.Get().IncArcxShadowOutcome(metrics.ShadowErrorCorrupt)
}
func (m arcxMetrics) ArcxShadowPanic(shape string) {
	metrics.Get().IncArcxShadowOutcome(metrics.ShadowPanic)
	m.logger.Error().Str("shape", shape).Msg("arcx shadow: recovered panic metric")
}
func (m arcxMetrics) ArcxShadowSkipped(shape, reason string) {
	metrics.Get().IncArcxShadowOutcome(reason)
	// Debug, not Warn: a skipped sample is expected under load or on a huge result —
	// it is not evidence that arcx is wrong. The COUNTER is what makes it visible,
	// and the reason is what makes it actionable.
	m.logger.Debug().Str("shape", shape).Str("reason", reason).Msg("arcx shadow: sample skipped")
}
func (m arcxMetrics) ArcxDecline(shape, mode, class string) {
	// One call moves arcx_decline[mode][class] and the mode's `declined` bucket, so
	// the row equals the bucket at rest. The router already logged the decline.
	metrics.Get().IncArcxDecline(mode, class)
}
func (m arcxMetrics) ArcxLatency(engine, shape string, micros int64) {
	m.logger.Debug().Str("engine", engine).Str("shape", shape).Int64("micros", micros).Msg("arcx latency")
}

// recordArcxShapeCensus classifies one query for the decline census and bumps
// the closed-set counter. Called from handleQuery BEFORE the parallel/single
// dispatch — placement is load-bearing (see CensusClassify): the parallel
// executor takes exactly the simple single-table population arcx targets, so a
// census taken at the arcx hook would systematically miss it.
//
// Emits NO query text anywhere — reason is a compile-time constant, tokens an
// integer. `off` keeps its zero-cost kill-switch meaning: no census either.
func (h *QueryHandler) recordArcxShapeCensus(rawSQL, headerDB string, now time.Time) {
	if arcxMode() == arcxrouter.ModeOff {
		return
	}
	reason, tokens := arcxrouter.CensusClassifyAt(rawSQL, headerDB, now)
	metrics.Get().IncArcxShapeCensus(reason)
	h.logger.Debug().Str("reason", reason).Int("tokens", tokens).Msg("arcx census")
}
