// Tagged router: the real Decide/Run that drives the arcx engine. Built only with
// `arcx_engine` (and cgo). Without the tag, router_stub.go's no-ops take over and
// stock Arc is byte-identical.
//
// Shape of the integration (see arcx/docs/2026-07-05-router-phase1.md):
//   - Decide (cheap, cgo-free logic reused from eligibility.go) runs on every
//     query; the eligibility recognizer short-circuits the common non-eligible
//     case on a string pass.
//   - Run, in shadow mode (default), runs arcx AND a second cheap DuckDB oracle
//     execution, compares them, alarms on mismatch, and returns handled=false so
//     the caller's existing DuckDB dispatch serves the response untouched.
//   - Run, in serve mode, streams arcx's result for green shapes and returns
//     handled=true; declines/errors fall back to DuckDB. A file the engine REFUSED
//     (cf-1: proven bad, or over a decode limit) is the exception: Run returns the
//     refusal and the caller answers the query with an error, because handing that
//     file to DuckDB is exactly what the refusal exists to prevent.
//
// The router pulls what it needs (storage, db, logger, metadata) via an explicit
// Deps struct passed from the handleQuery hook — NOT via exported accessors on
// QueryHandler, so query.go gains no exported surface and the hot-path file stays
// otherwise untouched.

//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"io/fs"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/pruning"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// Deps is everything the tagged router needs from the query handler, passed
// explicitly so query.go exposes no new exported methods.
type Deps struct {
	Storage storage.Backend
	Pruner  *pruning.PartitionPruner
	// Exclude names storage keys under a "db/measurement/" prefix the engine
	// must not read: one side of each compaction whose output and inputs are
	// both in storage (api.wrapOpenCompactions). Optional.
	Exclude func(ctx context.Context, prefix string) []string
	DB      OracleDB
	Logger  zerolog.Logger
	Metrics Metrics
	Mode    Mode
	// IsAnchorFor reports whether a path is exactly the schema anchor this process
	// materializes for database/measurement (fieldschema.Registry.IsLocalAnchorFor,
	// nil-safe; a disabled registry puts no anchor in the SQL to find). nil: `SELECT *`
	// is not served.
	IsAnchorFor func(path, database, measurement string) bool
	// ConvertedSQL is the rewrite the caller already computed for this query
	// (the oracle SQL for shadow compare). time_bucket and date_trunc arrive in
	// it as epoch arithmetic, not as the functions; before #1352 that
	// arithmetic rounded sub-second rows into the next bucket, so a shadow
	// mismatch on minute or second buckets over sub-second data was the
	// oracle's error, not arcx's.
	ConvertedSQL string
	// Now is the request's pinned instant (pruning.WithQueryNow), the one the
	// transform built ConvertedSQL's file list at: a now() time bound is
	// evaluated here, never at a clock. Zero: such a bound declines.
	Now time.Time
	// ServeStream writes an arcx result to the response in the request's wire
	// format (JSON or msgpack), reusing Arc's existing Arrow→wire streamers. It
	// lives on the api side because those streamers are package-private there;
	// the router hands back the streaming RECORD READER (un-concatenated batches —
	// the single-batch concat is the serial tail this slice removes). The api side
	// owns the governance cap/timeout, the metrics/onComplete callbacks, and the
	// runtime.KeepAlive that holds the FFI-backed reader alive across the async wire
	// writer, and it releases the reader when the writer is done (Release frees the
	// current batch and drops the engine stream; only the stream struct has a GC
	// cleanup). `start`
	// is when the query began (BEFORE the engine ran) so execution_time_ms covers the
	// engine work. Returns true if it served. nil in shadow-only wiring.
	ServeStream func(c *fiber.Ctx, reader array.RecordReader, start time.Time) bool
	// AllowedDirs is DuckDB's sandbox allowlist, passed straight through to the
	// arcx engine's per-query Context. arcx does NOT inherit DuckDB's
	// allowed_directories, so this is the ONLY thing stopping arcx from being a
	// filesystem-sandbox bypass around Arc's CVE fix. Populated by the hook from
	// (*database.DuckDB).AllowedDirectories(); empty ⇒ engine denies every path.
	AllowedDirs []string
}

// Handler is the concrete dependency bundle in the tagged build.
type Handler = Deps

// OracleDB is the subset of *database.DuckDB the compare oracle uses: a plain
// row-returning query (tag-independent; deliberately not the duckdb_arrow path).
type OracleDB interface {
	QueryContext(ctx context.Context, query string, args ...interface{}) (*sql.Rows, error)
}

// Metrics is the observability surface. Kept as an interface so the handler wires
// its Prometheus collectors without the router importing them.
type Metrics interface {
	ArcxShadowMatch(shape string)
	ArcxShadowMismatch(shape string)
	// agg-4: a shadow diff confined to arg_max/arg_min cells (tie-divergence
	// candidate — WARN-class, never the mismatch alarm).
	ArcxShadowArgDivergence(shape string)
	// ArcxShadowOracleDivergence: a value-only difference beyond tolerance on an
	// aggregate where DuckDB 1.5.6 disagrees with ITSELF across thread counts
	// (agg-6b: covar_pop, covar_samp, regr_sxy, regr_intercept under
	// cancellation). WARN + metric, never the mismatch alarm.
	ArcxShadowOracleDivergence(shape string)
	// ArcxShadowTieDivergence: a grouped top-N whose LIMIT cut fell inside a tie
	// class returned a different (equally valid) member of that class (res-2).
	ArcxShadowTieDivergence(shape string)
	ArcxShadowError(shape string)
	// ArcxShadowErrorCorrupt: the shadow engine run REFUSED a file (cf-1). Not the
	// `error` alarm, and DuckDB is not re-run to compare error classes: re-running it
	// on that file is the cost the refusal exists to avoid.
	ArcxShadowErrorCorrupt(shape string)
	// ArcxServeOutcome: one serve-mode engine call's outcome, `outcome` one of
	// metrics.Serve{Served,Error,FileRemoved,NoStreamer,Canceled,Corrupt,Limit}; a
	// decline is ArcxDecline's, which moves arcx_serve.declined itself. Every engine
	// call on a serve path lands in exactly one, so the counts sum to calls; RunArrow's
	// caller records served/canceled (see RunArrow). metrics.ServeStreamRefused is the
	// exception: a stream-time outcome of a call already counted served, outside the
	// sum (metrics/arcx_serve.go). Kept
	// apart from the shadow outcomes: feeding a serve error into the shadow
	// counter made a serve-mode dashboard read "shadow errors > 0" while no shadow
	// comparison ran.
	ArcxServeOutcome(shape, outcome string)
	// ArcxPlanOutcome: one request's planning outcome (arcx_plan): `planned`, or why
	// the router refused (the engine's files could differ from DuckDB's read). Not the
	// engine's `declined`, which counts after planning. shape is the decision's, or
	// `star` for a `SELECT *` scan.
	ArcxPlanOutcome(shape, outcome string)
	// ArcxShadowOracleError: the DuckDB oracle failed. Says nothing about arcx,
	// but must be counted or the outcome buckets no longer sum to attempts.
	ArcxShadowOracleError(shape string)
	// ArcxShadowErrorAgree: arcx raised an error and DuckDB, re-running the user's
	// query, raised one of the same DuckDB error class (shadowEngineError). An error
	// was the answer; neither the engine-error alarm nor an oracle failure.
	ArcxShadowErrorAgree(shape string)
	// ArcxShadowPanic: a shadow goroutine panicked and was recovered.
	ArcxShadowPanic(shape string)
	// ArcxShadowSkipped: a shadow sample was deliberately not taken (at the concurrency
	// cap, or the result exceeded ShadowMaxRows). NOT an error and NOT a mismatch —
	// conflating a skipped sample with a wrong answer would train operators to ignore
	// shadow alarms, which is the one thing shadow mode exists to provide.
	// `reason` is one of metrics.ShadowSkipped{Shed,Cap,Host} — split because a
	// shed sample (sampling under load) means something operationally different
	// from a capped result or a host-side failure, and conflating them is what
	// made a deterministic bug look intermittent.
	ArcxShadowSkipped(shape, reason string)
	// ArcxDecline: the engine declined a query it was handed, in `mode`
	// (metrics.DeclineMode{Shadow,Serve}), under `class` (ErrUnsupported.Class).
	// The ONLY way a decline is counted: it moves arcx_decline[mode][class] and that
	// mode's `declined` bucket together, so each arcx_decline row equals it at rest.
	ArcxDecline(shape, mode, class string)
	ArcxLatency(engine, shape string, micros int64)
}

// Decision is the router's verdict for a query. Carries structured components,
// not SQL — Run builds the arcx engine SQL from Unit + the expanded path array.
type Decision struct {
	Eligible  bool
	Ctx       arcxengine.Context
	Shape     string
	Unit      string         // date_trunc agg only
	Col       string         // min/max/count(col) only — the bare column, user's spelling
	Cols      []string       // scan only: projected columns (as written)
	Preds     []scanPred     // scan only: AND-conjoined WHERE predicates (flat case)
	WhereText string         // re-serialized WHERE: boolean tree for scan (2b-2), or a time-range filter for date_trunc agg (PR-A)
	OrderBy   []scanOrderKey // scan only: ORDER BY keys
	Limit     int            // LIMIT n: scan (0 = none); grouped only under HasLimit (res-2)
	AggItems  []string       // scan_agg only: re-serialized aggregate items, select-list order
	// res-1: per-item `AS` alias ("" = none), parallel to AggItems; AggItems stay
	// the bare call text (HAVING matching, tolerance and key detection read them).
	AggAliases []string
	// res-1: alias of the single aggregate of a footer shape (count(*), min/max/count).
	AggAlias string
	// scan_agg_grouped only: the bare tag keys, select order (mk-1: up to
	// maxTagKeys, with or without a bucket since mt-1). The builder re-validates each.
	TagKeys []string
	// agg-3 bucket key parts (empty = no bucket) — the builder re-emits from
	// these validated parts, never from an item's text.
	BucketUnit string
	BucketCol  string
	// res-2 (was agg-3c's single ascending OrderByItem): grouped ORDER BY keys
	// by 1-based select position. The builder re-validates each position and
	// emits direction and null order explicitly. HasLimit carries an explicit
	// grouped LIMIT in Limit (LIMIT 0 is a real limit — adversarial B2).
	OrderKeys []OrderKey
	HasLimit  bool
	// arcX go-1: grouped OFFSET (0 = none — DuckDB treats OFFSET 0 as absent). Emitted
	// after LIMIT, also in the tie-break verification query, so both ask for one window.
	Offset int64
	// memberOracle (shadow only, never set by the recognizer): the gl-1 membership
	// base — the engine SQL with union_by_name=true and no LIMIT / OFFSET, which
	// member.go wraps to re-aggregate only arcx's returned keys.
	memberOracle bool
	// memberSQL (shadow only): that base, built by planEngine over the SAME path
	// array the engine read, so the key-targeted check reads the engine's files. (The
	// row COUNT comes from the user query, DuckDB's own file expansion, so an ingest
	// between the reads can still move it — the race every shadow comparison has.)
	// "" when the decision is not an unordered grouped LIMIT / OFFSET.
	memberSQL string
	// fullOracle (shadow only, with tieBreakOracle): replace LIMIT and OFFSET with a
	// row cap (fullVerifyMaxRows + 1) so the verification sees every group's DuckDB
	// values (go-1 M-B, tolerant last key).
	fullOracle bool
	// tieBreakOracle (shadow only, never set by the recognizer): build the
	// DuckDB verification query for a top-N tie at the cut — the engine SQL with
	// union_by_name=true and the engine's tie-break (every group key, GROUP BY
	// order, ASC NULLS LAST) appended, so DuckDB's answer is deterministic.
	tieBreakOracle bool
	// agg-3c: the rebuilt bucket item text is NOT carried — the builder
	// rebuilds it from the validated parts below; TagKeys holds the TAG keys.
	// agg-3b epoch-math bucket: width in whole seconds (0 = not this form) and
	// the mandatory alias — the builder re-emits from these validated parts.
	EpochWidthSecs int
	BucketAlias    string
	// agg-5a: re-serialized HAVING over the select items ("" = none).
	HavingText string
	// res-3: non-empty when the HAVING references an item whose DuckDB value
	// legitimately moves between runs — "arg" (arg_*/max_by/min_by ties) or
	// "oracle" (Kahan sums, covar_pop/covar_samp/regr_sxy/regr_intercept, shape
	// statistics). Such a HAVING can put a group in one side's result and not the
	// other's; the shadow files a one-sided group as argdiff/oraclediff (WARN)
	// instead of a row-count mismatch, while groups on both sides still compare
	// with the normal cell rules. The recognizer refuses these with LIMIT or an
	// aggregate ORDER BY target.
	HavingUnstable string
	// res-3b: the number of aggregates the HAVING references that are not in the
	// select list (hidden items the engine computes and projects away). Non-zero
	// allows a select list with no aggregate at all.
	HavingHidden int
	// rt-1a: the literal each now() time bound became, in
	// query order, and the instant they were read at (Deps.Now). The engine SQL
	// carries the literals; the shadow oracle pins its own now() to Now and
	// compares only when it pinned exactly len(NowLits) of them.
	NowLits []string
	Now     time.Time
	// bn-1b: an unaliased date_trunc bucket's result column, renamed from the name the
	// engine gives it to the name Arc's DuckDB path gives it (zero = none). Computed by
	// the recognizer from the query's text; engineStream applies it to every engine
	// result, served or shadowed.
	Relabel columnRelabel
	// date_trunc_count only: the query ends ORDER BY 1. The footer builder sends it
	// to the engine, and the shadow compares the rows in order, DuckDB's NULL bucket
	// last.
	OrderByBucket bool
}

// Decide is the cheap per-query pre-filter. It never calls the engine; it only
// recognizes the shape (string pass) and resolves the single measurement.
func Decide(sql, headerDB string, h Handler) Decision {
	// Mode gate first: off is a true zero-cost kill switch (H2).
	if h.Mode == ModeOff {
		return Decision{}
	}
	m, ok := eligibleShapeAt(sql, h.Now)
	if !ok {
		return Decision{}
	}
	// The recognizer already captured the single FROM token; split it into
	// (database, measurement) and fold headerDB for the bare form — mirroring
	// checkQueryPermissions' resolution (query.go:1220), self-contained so we
	// don't need Arc's unexported extractTableReferences.
	database, measurement, ok := resolveMeasurementToken(m.measurement, headerDB)
	if !ok {
		return Decision{}
	}
	return Decision{
		Eligible: true,
		Ctx: arcxengine.Context{
			Database:    database,
			Measurement: measurement,
			TimeColumn:  timeColumn,
			// Thread DuckDB's sandbox allowlist into the engine — without it every
			// arcx path-open is denied (fail-closed), and WITH the wrong list arcx
			// would be a bypass around Arc's CVE fix.
			AllowedDirs: h.AllowedDirs,
		},
		Shape:          m.shape,
		Unit:           m.unit,
		Col:            m.col,
		Cols:           m.cols,
		Preds:          m.preds,
		WhereText:      m.whereText,
		HavingText:     m.havingText,
		HavingUnstable: m.havingUnstable,
		HavingHidden:   m.havingHidden,
		OrderBy:        m.orderBy,
		Limit:          m.limit,
		AggItems:       m.aggItems,
		AggAliases:     m.aggAliases,
		AggAlias:       m.aggAlias,
		TagKeys:        m.tagKeys,
		BucketUnit:     m.bucketUnit,
		BucketCol:      m.bucketCol,
		OrderKeys:      m.orderKeys,
		HasLimit:       m.hasLimit,
		Offset:         m.offset,
		EpochWidthSecs: m.epochWidthSecs,
		BucketAlias:    m.bucketAlias,
		NowLits:        m.nowLits,
		Now:            h.Now,
		Relabel:        m.relabel,
		OrderByBucket:  m.orderByBucket,
	}
}

// Run executes the decision. In shadow it returns (false, nil): the caller serves
// DuckDB. In serve it returns handled=true when it streamed an arcx result, and a
// non-nil refusal when the engine refused a file (cf-1): the caller then answers the
// query with that error and MUST NOT run DuckDB. (false, nil) is a fallback.
func Run(c *fiber.Ctx, d Decision, h Handler, mode Mode, start time.Time) (handled bool, refusal *arcxengine.ErrCorrupt) {
	if !d.Eligible || mode == ModeOff {
		return false, nil
	}
	ctx := c.UserContext()

	plan, outcome := h.planEngineOutcome(ctx, d)
	h.countPlan(d, outcome)
	if outcome != planPlanned {
		// Refused (logged with its reason): DuckDB answers.
		return false, nil
	}

	switch mode {
	case ModeShadow:
		h.runShadowAsync(ctx, d, plan)
		return false, nil // DuckDB always serves in shadow
	case ModeServe:
		return h.runServe(c, ctx, d, plan, start)
	default:
		return false, nil
	}
}

// RunArrow is the router entry for the raw Arrow-IPC endpoint, which streams
// arcx's record itself (IPC writing lives in the api package) rather than going
// through ServeStream. It returns the arcx record ONLY in serve mode on a green
// shape; the caller owns it and MUST Release it after streaming. In shadow mode it
// runs the compare and returns (nil,false); on decline/error/off it returns
// (nil,nil,false) so the caller falls back to DuckDB, except a refused file (cf-1):
// (nil, refusal, false), which the caller answers as an error WITHOUT running
// DuckDB. `ctx` is the caller's (already context.Background-derived, not the pooled
// Fiber ctx) execution context.
func RunArrow(ctx context.Context, d Decision, h Handler, mode Mode) (reader array.RecordReader, refusal *arcxengine.ErrCorrupt, served bool) {
	if !d.Eligible || mode == ModeOff {
		return nil, nil, false
	}
	plan, outcome := h.planEngineOutcome(ctx, d)
	h.countPlan(d, outcome)
	if outcome != planPlanned {
		return nil, nil, false
	}
	switch mode {
	case ModeShadow:
		h.runShadowAsync(ctx, d, plan)
		return nil, nil, false // DuckDB serves in shadow
	case ModeServe:
		r, refused := h.serveQuery(d, plan, "arcx serve (arrow)")
		if refused != nil {
			return nil, refused, false
		}
		if r == nil {
			return nil, nil, false
		}
		// Not counted here: the caller may still turn the reader down (the
		// request ended while the engine ran), so it records served or canceled.
		// A file removed while the stream runs surfaces from Err as a
		// *FileVanishedError (#1357).
		r = h.vanishChecked(r, d, plan)
		// caller owns r: it streams the reader to the IPC wire, MUST Release it
		// when done (a reader stopped before EOF, at the governance cap or on a
		// cancel, otherwise leaks its current batch and keeps the engine's
		// workers until a GC), and MUST runtime.KeepAlive(r) past the last batch
		// — the FFI use-after-free cliff.
		return r, nil, true
	default:
		return nil, nil, false
	}
}

// buildEngineSQL expands the measurement to a concrete .parquet path array (F5 —
// the engine declines globs) and constructs canonical arcx SQL from the parsed
// parts. Returns ok=false if the backend isn't local (the engine has no
// object-store reader yet — Phase 4) or no parquet files exist.
func (h Deps) buildEngineSQL(ctx context.Context, d Decision) (string, bool) {
	plan, ok := h.planEngine(ctx, d)
	return plan.sql, ok
}

// enginePlan is the engine SQL and the files it names: entries are
// backend-relative and each file's absolute path is basePath + "/" + entry,
// exactly the string written into the SQL. The serve path keeps them to tell
// a file removed mid-read from an engine fault (vanishedPlanFile).
type enginePlan struct {
	sql      string
	basePath string
	entries  []string
	// pathArray: the quoted file list in sql, kept so a shadow verification query can
	// read exactly the files the engine read (memberSQLFor).
	pathArray string
}

// planEngine is buildEngineSQL keeping the file list.
func (h Deps) planEngine(ctx context.Context, d Decision) (enginePlan, bool) {
	plan, outcome := h.planEngineOutcome(ctx, d)
	return plan, outcome == planPlanned
}

// planEngineOutcome is planEngine with its arcx_plan outcome: planPlanned, or the
// refusal reason. Every refusal is logged here; the caller counts (once per request).
func (h Deps) planEngineOutcome(ctx context.Context, d Decision) (enginePlan, string) {
	decline := func(why refusal) (enginePlan, string) {
		h.logPlanDecline(d, why)
		return enginePlan{}, why.reason
	}
	// Local-FS only: the engine opens local files directly and has no S3/Azure
	// reader. A non-local backend must decline (→ DuckDB), not be handed paths it
	// can't open. This is a correctness gate, not an optimization.
	local, ok := h.Storage.(*storage.LocalBackend)
	if !ok {
		return decline(refuse(planNotLocal, "the storage backend is not local"))
	}
	basePath := local.GetBasePath()

	prefix := d.Ctx.Database + "/" + d.Ctx.Measurement + "/"
	// `*`'s column order is the read's FIRST file followed by the columns only the
	// data files carry (union_by_name is first-seen). DuckDB's read lists the
	// measurement's schema anchor first; the engine must list the SAME one, taken from
	// the SQL DuckDB runs rather than a second registry lookup, which a TTL refresh, a
	// concurrent ingest or the transform cache can make disagree. With no anchor there
	// the first file is whichever data file each side lists first, which need not
	// agree: `*` is not served. Checked before the listing, which it makes moot.
	var isAnchor func(string) bool
	if h.IsAnchorFor != nil {
		isAnchor = func(p string) bool { return h.IsAnchorFor(p, d.Ctx.Database, d.Ctx.Measurement) }
	}
	// tier-guard (reads.go): both engines must read the same files.
	storagePath, err := storage.GetStoragePath(local, d.Ctx.Database, d.Ctx.Measurement)
	if err != nil {
		return decline(refuse(planNoStoragePath, "no local storage path for the measurement"))
	}
	hotPrefix := filepath.ToSlash(strings.TrimSuffix(storagePath, "**/*.parquet"))
	reads, why := tierGuard(h.ConvertedSQL, hotPrefix, isAnchor)
	if why.refused() {
		return decline(why)
	}
	star := d.Shape == ShapeScan && isStarProjection(d.Cols)
	var anchor string
	if star {
		if anchor, why = starAnchor(reads, isAnchor); why.refused() {
			return decline(why)
		}
	}
	// read-expansion (engine_paths.go): the engine reads exactly what DuckDB's read
	// matches now, or the query is not planned.
	if len(reads) != 1 {
		return decline(refuse(planNotOneRead, "the rewritten SQL does not hold exactly one read_parquet"))
	}
	var dataPaths []string
	for _, p := range reads[0] {
		if isAnchor == nil || !isAnchor(p) {
			dataPaths = append(dataPaths, p)
		}
	}
	// Exclusions are snapshotted before the listing: an input is excluded only once
	// its replacement output is in storage.
	skip := map[string]bool{}
	if h.Exclude != nil {
		for _, key := range h.Exclude(ctx, prefix) {
			skip[key] = true
		}
	}
	entries, why, err := expandRead(ctx, local, prefix, hotPrefix, dataPaths)
	if err != nil {
		// The request's own deadline or cancel is not a storage fault.
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return decline(refuse(planCanceled, "the request ended while the router listed: "+err.Error()))
		}
		// The same unreadable directory refuses as `unreadable` on a partition read;
		// keep one label for one cause.
		if errors.Is(err, fs.ErrPermission) {
			return decline(refuse(planUnreadable, "a directory under the measurement cannot be read: "+err.Error()))
		}
		h.Logger.Warn().Err(err).Str("prefix", prefix).Msg("arcx: storage list failed; declining")
		return decline(refuse(planListError, "the storage listing failed: "+err.Error()))
	}
	if why.refused() {
		return decline(why)
	}
	for _, e := range entries {
		if skip[e] {
			// The router's own open-compaction snapshot, taken after the rewrite's: the
			// two need not agree on which side of a compaction to read (tierGuard refuses
			// the rewrite's wrapper), and for `*` DuckDB still unions an excluded file's
			// columns.
			return decline(refuse(planOpenCompactionSnapshot, "open-compaction files are excluded from the engine's list"))
		}
	}
	var arr strings.Builder
	arr.WriteByte('[')
	n := 0
	if star {
		arr.WriteString(quotePath(anchor))
		arr.WriteString(", ")
	}
	for _, e := range entries {
		if n > 0 {
			arr.WriteString(", ")
		}
		// List returns backend-relative paths; the engine needs absolute paths it
		// can open (and that still carry the db/measurement/Y/M/D[/H] structure
		// its partition parser anchors on). Prepend the base path.
		arr.WriteString(quotePath(basePath + "/" + e))
		n++
	}
	arr.WriteByte(']')
	if n == 0 {
		// Defensive: tierGuard guarantees a data path and every expansion refuses an
		// empty match.
		return decline(refuse(planNoFiles, "no file to read"))
	}

	sql, ok := engineSQLFor(d, arr.String())
	if !ok {
		return decline(refuse(planEngineSQL, "the engine SQL could not be built"))
	}
	return enginePlan{sql: sql, basePath: basePath, entries: entries, pathArray: arr.String()}, planPlanned
}

// memberSQLFor is the gl-1 membership base for a shadow run over the plan's own path
// array — the engine SQL with union_by_name=true and no LIMIT / OFFSET — or "" when the
// decision is not an unordered LIMIT. Built at the shadow call sites only: serve never
// runs the check, so it never pays for a second path-array-sized string. "" on failure
// too: the shadow then skips the check, never matches.
func memberSQLFor(d Decision, plan enginePlan) string {
	if !isUnorderedLimit(d) {
		return ""
	}
	md := d
	md.memberOracle = true
	s, _ := engineSQLFor(md, plan.pathArray)
	return s
}

// isUnorderedLimit: a grouped LIMIT and/or OFFSET without ORDER BY (arcX gl-1),
// whose shadow check is membership (member.go), not identity. True for an OFFSET
// alone too: the engine keeps every group then (its window has no LIMIT), but the
// rows skipped are still its choice, so the shadow still checks membership.
func isUnorderedLimit(d Decision) bool {
	return d.Shape == ShapeScanAggGrouped && len(d.OrderKeys) == 0 && (d.HasLimit || d.Offset > 0)
}

// logPlanDecline records why a query was not planned: it goes to DuckDB.
func (h Deps) logPlanDecline(d Decision, why refusal) {
	h.Logger.Debug().Str("shape", d.Shape).Str("database", d.Ctx.Database).
		Str("measurement", d.Ctx.Measurement).Str("reason", why.reason).Str("detail", why.detail).
		Msg("arcx: not planned; declining")
}

// planShape is the arcx_plan row for a decision: its shape, or `star` for a
// `SELECT *` scan.
func planShape(d Decision) string {
	if d.Shape == ShapeScan && isStarProjection(d.Cols) {
		return "star"
	}
	return d.Shape
}

// countPlan records one request's planning outcome in arcx_plan. Called once per
// request, at Run and RunArrow; the shadow verification re-plan does not count.
func (h Deps) countPlan(d Decision, outcome string) {
	if h.Metrics != nil {
		h.Metrics.ArcxPlanOutcome(planShape(d), outcome)
	}
}

// engineSQLFor builds the arcx SQL for a decision over a quoted path array, and
// re-validates the evaluated now() literals it must carry (nowLitsEmitted).
func engineSQLFor(d Decision, pathArray string) (string, bool) {
	sql, ok := shapeSQLFor(d, pathArray)
	if !ok || !nowLitsEmitted(d, sql) {
		return "", false
	}
	return sql, true
}

// nowLitsEmitted re-validates a decision's evaluated now() literals at the SQL
// boundary, as the builders re-validate everything else: each is the engine's
// strict RFC3339-UTC literal for an instant in years 0001-9999 that formats
// back to itself, and the SQL quotes it. A literal the engine would not read
// as a timestamp would be compared as a string.
func nowLitsEmitted(d Decision, sql string) bool {
	if len(d.NowLits) > 0 && d.Now.IsZero() {
		return false
	}
	for _, lit := range d.NowLits {
		t, err := time.Parse(nowLitLayout, lit)
		if err != nil || t.Format(nowLitLayout) != lit || !engineTimestampLit.MatchString(lit) ||
			t.Year() < 1 || t.Year() > 9999 || !strings.Contains(sql, "'"+lit+"'") {
			return false
		}
	}
	return true
}

// shapeSQLFor builds the arcx SQL for each shape.
func shapeSQLFor(d Decision, pathArray string) (string, bool) {
	switch d.Shape {
	case ShapeCountStar:
		as, ok := aliasSuffix(d.AggAlias)
		if !ok {
			return "", false
		}
		return "SELECT count(*)" + as + " FROM read_parquet(" + pathArray + ")", true
	case ShapeDateTruncCent:
		// Unit spelling preserved verbatim so the engine reproduces DuckDB's
		// derived column name. Column is the "time" convention (F1). An optional
		// WHERE carries a re-serialized time-range filter (PR-A); the engine
		// re-lexes it, validates the RFC3339-UTC literal, and classifies path-first.
		var b strings.Builder
		b.WriteString("SELECT date_trunc('")
		b.WriteString(escapeStringLiteral(d.Unit))
		b.WriteString("', time), count(*) FROM read_parquet(")
		b.WriteString(pathArray)
		b.WriteByte(')')
		if d.WhereText != "" {
			b.WriteString(" WHERE ")
			b.WriteString(d.WhereText)
		}
		b.WriteString(" GROUP BY 1")
		// The user's ORDER BY 1 goes to the engine (its footer matcher takes it), so
		// the served order is asked for rather than read off the engine's bucket map.
		if d.OrderByBucket {
			b.WriteString(" ORDER BY 1")
		}
		return b.String(), true
	case ShapeMinCol, ShapeMaxCol, ShapeCountCol:
		// The engine's parser expects the column as a BARE identifier. d.Col came
		// from the tokenizer as an identifier ([A-Za-z_][A-Za-z0-9_.]*), so it's
		// injection-safe by construction; guard defensively anyway.
		if !isBareIdent(d.Col) {
			return "", false
		}
		fn := map[string]string{ShapeMinCol: "min", ShapeMaxCol: "max", ShapeCountCol: "count"}[d.Shape]
		as, ok := aliasSuffix(d.AggAlias)
		if !ok {
			return "", false
		}
		return "SELECT " + fn + "(" + d.Col + ")" + as + " FROM read_parquet(" + pathArray + ")", true
	case ShapeScan:
		return buildScanSQL(d, pathArray)
	case ShapeScanAgg:
		return buildScanAggSQL(d, pathArray)
	case ShapeScanAggGrouped:
		return buildGroupedSQL(d, pathArray)
	default:
		return "", false
	}
}

// aliasSuffix renders ` AS <alias>` for a re-validated res-1 alias ("" → "").
func aliasSuffix(a string) (string, bool) {
	if a == "" {
		return "", true
	}
	if !isAggAlias(a) {
		return "", false
	}
	return " AS " + a, true
}

// itemAlias returns the alias for item i ("" when the slice is shorter).
func itemAlias(aliases []string, i int) string {
	if i < len(aliases) {
		return aliases[i]
	}
	return ""
}

// buildScanAggSQL constructs the engine SQL for an ungrouped aggregation (agg-1):
//
//	SELECT <agg items> FROM read_parquet([<paths>]) [WHERE <tree>]
//
// Every item came from matchScanAgg's token-validated re-serialization; re-validate
// the exact form here anyway (defense in depth vs a hand-built Decision) — decline
// rather than emit unsafe SQL. The WHERE text was built by reserializeWhere (every
// token re-validated, strings re-escaped), same as the scan's tree path.
func buildScanAggSQL(d Decision, pathArray string) (string, bool) {
	if len(d.AggItems) == 0 || len(d.AggItems) > maxScanAggItems {
		return "", false
	}
	var b strings.Builder
	b.WriteString("SELECT ")
	hasExpr, hasCountDistinct := false, false
	for i, item := range d.AggItems {
		if !isAggItem(item) {
			return "", false
		}
		if _, ok := aggExprItem(item); ok {
			hasExpr = true
		}
		hasCountDistinct = hasCountDistinct || strings.HasPrefix(item, "count(DISTINCT ")
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(item)
		as, ok := aliasSuffix(itemAlias(d.AggAliases, i))
		if !ok {
			return "", false
		}
		b.WriteString(as)
	}
	if hasExpr && !exprsBesideCountDistinctOK(hasCountDistinct) {
		return "", false
	}
	b.WriteString(" FROM read_parquet(")
	b.WriteString(pathArray)
	b.WriteByte(')')
	if d.WhereText != "" {
		b.WriteString(" WHERE ")
		b.WriteString(d.WhereText)
	}
	return b.String(), true
}

// buildGroupedSQL constructs the engine SQL for the allow-listed grouped class:
// `SELECT <items> FROM read_parquet([...]) [WHERE <tree>] GROUP BY <keys>`. Items
// re-validate as agg-1 aggregate items (`isAggItem`), the rebuilt bucket, or
// exactly one of the bare tag keys (or an ex-1 expression key); with no aggregate
// item, either a hidden HAVING aggregate or dt-1's keys-only form (SELECT DISTINCT
// arrives here as its GROUP BY over every key);
// decline rather than emit unsafe SQL — same defense-in-depth as the other
// builders. WhereText is reserializeWhere's rebuilt-from-validated-tokens text,
// the same already-reviewed injection surface the scan/agg builders emit.
func buildGroupedSQL(d Decision, pathArray string) (string, bool) {
	// Key set: at most one BUCKET (rebuilt here from validated parts —
	// unit/width allow-set, bare-ident col/alias — never from source text) and
	// up to maxTagKeys bare TAG keys (mk-1; beside a bucket too since mt-1); at
	// least one key. Per-key matched flags (a single flag breaks at two keys —
	// agg-3c adversarial #7).
	var bucketText string
	switch {
	case d.EpochWidthSecs != 0:
		if d.EpochWidthSecs < 1 || d.EpochWidthSecs > 31_622_400 ||
			!isBareIdent(d.BucketCol) || !isBareIdent(d.BucketAlias) {
			return "", false
		}
		w := strconv.Itoa(d.EpochWidthSecs)
		bucketText = "to_timestamp((epoch_ns(" + d.BucketCol + ") // 1000000000 // " + w + ") * " + w + ") AS " + d.BucketAlias
	case d.BucketUnit != "":
		if !fixedWidthUnits[strings.ToLower(d.BucketUnit)] || !isBareIdent(d.BucketCol) {
			return "", false
		}
		bucketText = "date_trunc('" + d.BucketUnit + "', " + d.BucketCol + ")"
		// agg-5a: carry the alias through to the engine so the OUTPUT column keeps
		// the name the user asked for (Grafana needs `time`). Rebuilt from the
		// validated token, like every other part of this SQL.
		if d.BucketAlias != "" {
			if !isBareIdent(d.BucketAlias) {
				return "", false
			}
			bucketText += " AS " + d.BucketAlias
		}
	}
	if len(d.TagKeys) > maxTagKeys {
		return "", false
	}
	for i, k := range d.TagKeys {
		if !isBareIdent(k) {
			return "", false
		}
		for _, prev := range d.TagKeys[:i] {
			if strings.EqualFold(prev, k) {
				return "", false // a repeated key: the engine declines it too
			}
		}
	}
	// At least one key of any kind: checked after the item loop, which finds the
	// ex-1 expression keys (Q43's only key is one). dt-1: a key alone is the
	// keys-only form (SELECT DISTINCT host).
	if len(d.AggItems) == 0 {
		return "", false
	}
	sawBucket, sawAgg, countDistinct := false, false, false
	sawTag := make([]bool, len(d.TagKeys))
	// arcX ex-1: the expression keys (computed, or an aliased bare key) and the
	// computed aggregate arguments, re-validated by re-parsing (expr.go).
	var exprKeys, exprAggArgs []scalarExpr
	// keyPositions, in select order, drives BOTH the engine's GROUP BY and the
	// tie-oracle suffix below: the engine tie-breaks in its GROUP BY order, so the
	// two must come from one list (mk-1 adversarial b). A computed key is in it like
	// any other: the oracle's ORDER BY names it by position, so DuckDB breaks ties on
	// the computed value (a CASE string by bytes), as arcx does.
	keyPositions := []int{}
	var b strings.Builder
	b.WriteString("SELECT ")
	for i, item := range d.AggItems {
		alias := itemAlias(d.AggAliases, i)
		tag := tagIndex(d.TagKeys, item, sawTag)
		switch {
		case isAggItem(item):
			sawAgg = true
			countDistinct = countDistinct || strings.HasPrefix(item, "count(DISTINCT ")
			if e, ok := aggExprItem(item); ok {
				exprAggArgs = append(exprAggArgs, e)
			}
		case bucketText != "" && item == bucketText && !sawBucket && alias == "":
			sawBucket = true
			keyPositions = append(keyPositions, i+1)
		case tag >= 0 && alias == "":
			sawTag[tag] = true
			keyPositions = append(keyPositions, i+1)
		default:
			// res-1 aliases ride aggregate items and, since ex-1, expression keys only.
			e, ok := exprKeyItem(item, alias)
			if !ok {
				return "", false
			}
			for _, k := range exprKeys {
				if sameExpr(k, e) {
					return "", false // a repeated key: the engine declines it too
				}
			}
			if e.kind == exprCol {
				for _, k := range d.TagKeys {
					if strings.EqualFold(k, e.col) {
						return "", false
					}
				}
			}
			exprKeys = append(exprKeys, e)
			keyPositions = append(keyPositions, i+1)
		}
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(item)
		as, ok := aliasSuffix(alias)
		if !ok {
			return "", false
		}
		b.WriteString(as)
	}
	// A select list without an aggregate is valid when the HAVING carries one (a
	// hidden item, res-3b), or as dt-1's keys-only form: bare or aliased column
	// keys, no HAVING — the recognizer's v1 scope, and SELECT DISTINCT's lowering.
	if !sawAgg {
		hiddenOnly := d.HavingHidden > 0 && d.HavingText != ""
		keysOnly := d.HavingHidden == 0 && d.HavingText == "" && bucketText == "" &&
			countColKeys(exprKeys) == len(exprKeys)
		if !hiddenOnly && !keysOnly {
			return "", false
		}
	}
	if bucketText != "" && !sawBucket {
		return "", false
	}
	for _, seen := range sawTag {
		if !seen {
			return "", false // every tag key must be projected exactly once
		}
	}
	if len(keyPositions) == 0 {
		return "", false
	}
	if len(exprKeys) > 0 || len(exprAggArgs) > 0 {
		if bucketText != "" || len(keyPositions) > maxGroupKeys ||
			len(d.TagKeys)+countColKeys(exprKeys) > maxTagKeys ||
			!exprsBesideCountDistinctOK(countDistinct || havingCountDistinct(d.HavingText)) {
			return "", false
		}
	}
	b.WriteString(" FROM read_parquet(")
	b.WriteString(pathArray)
	if d.tieBreakOracle || d.memberOracle {
		b.WriteString(", union_by_name=true") // what Arc's own reads use
	}
	b.WriteString(")")
	if d.WhereText != "" {
		b.WriteString(" WHERE ")
		b.WriteString(d.WhereText)
	}
	// GROUP BY / ORDER BY by POSITION: valid for every key form and emits no
	// identifier text at all.
	b.WriteString(" GROUP BY ")
	for i, kp := range keyPositions {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(strconv.Itoa(kp))
	}
	// agg-5a: HAVING between GROUP BY and ORDER BY. The text was rebuilt from
	// validated parts by reserializeHaving — item text for aggregates, validated
	// bare identifiers for keys, re-emitted literals — so nothing of the user's
	// spelling reaches the engine SQL here either.
	if d.HavingText != "" {
		b.WriteString(" HAVING ")
		b.WriteString(d.HavingText)
	}
	if len(d.OrderKeys) > maxOrderKeys {
		return "", false
	}
	for i, k := range d.OrderKeys {
		if k.Pos < 1 || k.Pos > len(d.AggItems) || orderTargetRefused(d.AggItems[k.Pos-1]) {
			return "", false
		}
		if i == 0 {
			b.WriteString(" ORDER BY ")
		} else {
			b.WriteString(", ")
		}
		b.WriteString(strconv.Itoa(k.Pos))
		// Direction and null order always explicit (DuckDB's defaults are
		// ASC / NULLS LAST; the engine assumes exactly those).
		if k.Desc {
			b.WriteString(" DESC")
		} else {
			b.WriteString(" ASC")
		}
		if k.NullsFirst {
			b.WriteString(" NULLS FIRST")
		} else {
			b.WriteString(" NULLS LAST")
		}
	}
	if d.tieBreakOracle {
		if len(d.OrderKeys) == 0 {
			return "", false
		}
		for _, kp := range keyPositions {
			b.WriteString(", ")
			b.WriteString(strconv.Itoa(kp))
			b.WriteString(" ASC NULLS LAST")
		}
	}
	if d.Offset < 0 {
		return "", false
	}
	if d.memberOracle {
		// arcX gl-1: the whole grouped result's definition, cut by member.go to the
		// returned keys — never a LIMIT here (DuckDB's pick would be arbitrary).
		if len(d.OrderKeys) != 0 || d.tieBreakOracle || d.fullOracle {
			return "", false
		}
		return b.String(), true
	}
	if d.fullOracle {
		// Only ever a tie-break verification read; capped one past its own row
		// ceiling so an oversized result is detected (a skip), never streamed whole.
		if !d.tieBreakOracle {
			return "", false
		}
		b.WriteString(" LIMIT ")
		b.WriteString(strconv.Itoa(fullVerifyMaxRows + 1))
		return b.String(), true
	}
	if d.HasLimit {
		if d.Limit < 0 || d.Limit > maxTopNLimit {
			return "", false
		}
		b.WriteString(" LIMIT ")
		b.WriteString(strconv.Itoa(d.Limit))
	}
	if d.Offset > 0 {
		b.WriteString(" OFFSET ")
		b.WriteString(strconv.FormatInt(d.Offset, 10))
	}
	return b.String(), true
}

// tagIndex returns the index in keys of the not-yet-seen tag key whose spelling
// equals item exactly, or -1. Exact, not case-folded: the recognizer carries each
// key with its select-list spelling.
func tagIndex(keys []string, item string, seen []bool) int {
	for j, k := range keys {
		if !seen[j] && item == k {
			return j
		}
	}
	return -1
}

// isAggItem re-validates one re-serialized aggregate item: `count(*)`,
// `{count|sum|min|max|avg}(<bare ident>)` or `count(<ident>['<key>'])` (map-2) with
// the fn lowercased — exactly what matchScanAgg emits. The grouped matcher never
// emits the subscript form (its agg arm requires `)` right after the ident), so
// the gate for grouped map aggregates is that matcher, not this re-check.
func isAggItem(item string) bool {
	if item == "count(*)" {
		return true
	}
	open := strings.IndexByte(item, '(')
	if open < 0 || !strings.HasSuffix(item, ")") {
		return false
	}
	inner := item[open+1 : len(item)-1]
	fn := item[:open]
	// arcX ex-1: a computed argument (`sum(col ± lit)`, `fn(strlen(col))`) re-parses,
	// completely, to exactly itself (expr.go). Checked first: `count(strlen(x))` is
	// not a column reference.
	if _, ok := aggExprItem(item); ok {
		return true
	}
	switch {
	// `count` also takes a map subscript `m['k']` (map-2) and the cd-1 form
	// `DISTINCT <col>` (exactly readCountDistinct's emission); every other unary
	// aggregate (agg-1 set, mean, the agg-6a moments) stays bare.
	case fn == "count":
		if col, ok := strings.CutPrefix(inner, "DISTINCT "); ok {
			return isColumnRef(col)
		}
		return isColumnRef(inner)
	// agg-7: `quantile_*(col, q)` — exactly a bare ident and a fraction.
	case quantileAggFns[fn]:
		a, q, ok := strings.Cut(inner, ", ")
		if !ok || !isBareIdent(a) || strings.Contains(a, ".") {
			return false
		}
		toks, tok := tokenize(q)
		return tok && len(toks) == 1 && isQuantileLit(toks[0]) && toks[0].orig == q
	// agg-6b2: a predicate argument must re-parse to exactly itself.
	case predArgAggFns[fn] && !isBareIdent(inner):
		return isPredArgItem(item)
	case unaryAggFns[fn]:
		return isBareIdent(inner)
	// agg-4: the two-arg by-time aggregates — EXACTLY two bare idents,
	// re-serialized as `fn(a, b)`. The 3-arg top-N form, arg_max_null, and
	// no-underscore argmax/argmin exist on DuckDB and must NOT match.
	case twoArgAggFns[fn] || binaryMomentFns[fn]:
		a, b, ok := strings.Cut(inner, ", ")
		return ok && isBareIdent(a) && isBareIdent(b)
	}
	return false
}

// isArgItem reports whether a re-serialized item is an agg-4 by-time aggregate
// — the shadow compare treats a mismatch confined to these cells as an
// arg-tie divergence candidate (WARN), never the ERROR alarm: DuckDB's tie
// choice is run-to-run nondeterministic at high thread counts (oracle-probed)
// while arcx is pinned deterministic, so ambiguous ties diverge legitimately
// (~0.1% of groups on real data).
// isOracleUnstableItem reports whether a re-serialized item is one of the four
// agg-6b aggregates whose DuckDB 1.5.6 result moves across thread counts by more
// than the 1e-9 tolerance under cancellation (a covariance near zero at large
// mean/σ; an intercept far smaller than slope·x̄ — measured 2.3e-9 … 1.6e-5,
// plannings/arcX agg-6b plan, adversarial B1). A value-only difference on these
// cells is filed as `oraclediff:` (WARN), the `argdiff:` precedent; NULL-ness,
// NaN-ness and kind differences still alarm.
func isOracleUnstableItem(item string) bool {
	// agg-6b' adds the Kahan sums: on cancelling data DuckDB's own fsum swings by
	// orders of magnitude across thread counts (plan-adversarial M1).
	for _, p := range []string{"covar_pop(", "covar_samp(", "regr_sxy(", "regr_intercept(",
		"fsum(", "sumkahan(", "kahan_sum(", "favg("} {
		if strings.HasPrefix(item, p) {
			return true
		}
	}
	return false
}

// isPinnedNaNItem: the three bivariate aggregates whose DuckDB answer for ±Inf input
// depends on its own partitioning (arcX moments-nd M3). arcx pins them to NaN on any
// non-finite input, so arcx NaN vs a DuckDB ±Inf on these is the known divergence and
// is filed as `oraclediff:` (WARN), not a mismatch alarm.
func isPinnedNaNItem(item string) bool {
	for _, p := range []string{"covar_pop(", "covar_samp(", "regr_sxy("} {
		if strings.HasPrefix(item, p) {
			return true
		}
	}
	return false
}

func isArgItem(item string) bool {
	for _, p := range []string{"arg_max(", "arg_min(", "max_by(", "min_by("} {
		if strings.HasPrefix(item, p) {
			return true
		}
	}
	return false
}

// buildScanSQL constructs the engine SQL for a general single-table scan:
//
//	SELECT <cols> FROM read_parquet([<paths>]) [WHERE <col> <op> <lit> AND ...]
//
// Every column (projection AND predicate) must be a bare identifier or a map
// subscript `col['key']` (map-1; isColumnRef) — they came
// from the tokenizer as identifiers, so injection-safe by construction, but we
// guard defensively. String literals are single-quote escaped; numeric literals
// are validated as integers. Declines (ok=false) on any non-bare column or
// malformed literal rather than emit unsafe SQL.
func buildScanSQL(d Decision, pathArray string) (string, bool) {
	if len(d.Cols) == 0 {
		return "", false
	}
	var b strings.Builder
	b.WriteString("SELECT ")
	if isStarProjection(d.Cols) {
		b.WriteString(starProjection)
	} else {
		for i, col := range d.Cols {
			// A projection item is either a bare column or a recognized computed function
			// re-serialized by matchProjFunc (`length(col)`, 2f-0). Re-validate both here
			// (defense in depth vs a hand-built Decision) — a bare ident, or a proj-func
			// item whose form re-parses cleanly.
			if !isColumnRef(col) && !isProjFuncItem(col) {
				return "", false
			}
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(col)
		}
	}
	b.WriteString(" FROM read_parquet(")
	b.WriteString(pathArray)
	b.WriteByte(')')

	// A boolean-tree WHERE (2b-2) is emitted from its pre-validated, re-serialized text
	// (built by reserializeWhere, which already re-escaped strings + re-validated every
	// token). Mutually exclusive with the flat Preds path.
	if d.WhereText != "" {
		b.WriteString(" WHERE ")
		b.WriteString(d.WhereText)
	} else if len(d.Preds) > 0 {
		b.WriteString(" WHERE ")
		for i, p := range d.Preds {
			if !isColumnRef(p.col) {
				return "", false
			}
			if i > 0 {
				b.WriteString(" AND ")
			}
			b.WriteString(p.col)
			if p.isNull {
				if p.negated {
					b.WriteString(" IS NOT NULL")
				} else {
					b.WriteString(" IS NULL")
				}
				continue
			}
			if !isCmpOp(p.op) {
				return "", false
			}
			b.WriteByte(' ')
			b.WriteString(p.op)
			b.WriteByte(' ')
			if p.isStr {
				b.WriteByte('\'')
				b.WriteString(escapeStringLiteral(p.str))
				b.WriteByte('\'')
			} else if p.isFloat {
				// DOUBLE comparison literal — validate the `digit.digit` shape at emit
				// time (defense in depth vs a hand-built Decision). The former ±0.0
				// rejection is lifted (int-coercion slice: the engine normalizes both
				// operands, oracle-matched on the full specials matrix).
				if !isFloatLiteral(p.num) {
					return "", false
				}
				b.WriteString(p.num)
			} else {
				if !isIntLiteral(p.num) {
					return "", false
				}
				b.WriteString(p.num)
			}
		}
	}

	if len(d.OrderBy) > 0 {
		b.WriteString(" ORDER BY ")
		for i, k := range d.OrderBy {
			if !isBareIdent(k.col) {
				return "", false
			}
			if i > 0 {
				b.WriteString(", ")
			}
			b.WriteString(k.col)
			if k.desc {
				b.WriteString(" DESC")
			} else {
				b.WriteString(" ASC")
			}
		}
	}

	if d.Limit > 0 {
		b.WriteString(" LIMIT ")
		b.WriteString(strconv.Itoa(d.Limit))
	}

	return b.String(), true
}

// shadowSlots bounds CONCURRENT shadow runs. Shadow costs a second full DuckDB query on
// the same bounded `*sql.DB` pool plus a full arcx run, so unbounded concurrency doubles
// pool pressure exactly when the server is busiest. A shadow run that cannot get a slot is
// DROPPED (non-blocking send): shadow is a sampling signal, and shedding it under load is
// strictly better than adding latency to real queries.
var shadowSlots = make(chan struct{}, 2)

// runShadow runs arcx and a cheap DuckDB oracle, compares, and records metrics.
// It never serves — the caller's DuckDB dispatch does. Synchronous for the first
// cut (immediate, deterministic correctness signal).
// runShadowAsync launches runShadow OFF the request path. It was synchronous, which put a
// second full DuckDB query plus a full arcx run inside every request in the DEFAULT mode —
// doubling latency and pool pressure on a path that never serves. The context is DETACHED
// (context.WithoutCancel) because the request's ctx is cancelled the moment the handler
// returns, which would cancel the oracle query we just launched.
func (h Deps) runShadowAsync(ctx context.Context, d Decision, plan enginePlan) {
	select {
	case shadowSlots <- struct{}{}:
	default:
		h.Metrics.ArcxShadowSkipped(d.Shape, metrics.ShadowSkippedShed)
		return // at capacity: shed this sample rather than slow the request
	}
	detached := context.WithoutCancel(ctx)
	go func() {
		defer func() { <-shadowSlots }()
		// Shadow must never take Arc down: it runs off-request, so a panic here would
		// otherwise be an unrecovered goroutine panic = process exit.
		defer func() {
			if r := recover(); r != nil {
				h.Logger.Error().Interface("panic", r).Msg("arcx shadow: recovered panic")
				h.Metrics.ArcxShadowPanic(d.Shape)
			}
		}()
		// gl-1: the membership base is built here, after the slot is taken, so a shed
		// sample never pays for a second path-array-sized string on the request path.
		d.memberSQL = memberSQLFor(d, plan)
		h.runShadow(detached, d, plan.sql)
	}()
}

func (h Deps) runShadow(ctx context.Context, d Decision, engineSQL string) {
	if _, ok := h.oracleSQL(d); !ok {
		// rt-1a: no oracle reads the router's instant, so nothing would test its
		// answer. Our limitation, not arcx's: a host-side skip, before the engine runs.
		h.Logger.Warn().Str("shape", d.Shape).Int("now_operands", len(d.NowLits)).
			Msg("arcx shadow: skipped, " + nowPinSkip)
		h.Metrics.ArcxShadowSkipped(d.Shape, metrics.ShadowSkippedHost)
		return
	}
	arcxStart := time.Now()
	// Drive the STREAMING path in shadow (the default mode) so the FFI-import + reader
	// machinery is exercised on every shadow query — otherwise the streaming serve path
	// would first run in prod only at the serve-flip (its riskiest moment). Drain the
	// reader into ONE record for the existing comparators (which take a single Record).
	reader, err := engineStream(engineSQL, d)
	if err != nil {
		if class, declined := countEngineDecline(h.Metrics, d.Shape, metrics.DeclineModeShadow, err); declined {
			// Expected engine decline (e.g. hour-over-daily, F2). Not an alarm —
			// eligibility over-claimed; a tightening signal.
			withDecline(h.Logger.Warn(), class, err).Str("shape", d.Shape).Str("sql", sqlutil.ForLog(engineSQL)).
				Msg("arcx shadow: engine declined an eligible shape")
			return
		}
		if refusal, ok := arcxengine.AsCorrupt(err); ok {
			h.shadowRefusal(d, engineSQL, refusal)
			return
		}
		h.shadowEngineError(ctx, d, engineSQL, err, "arcx shadow: engine ERROR")
		return
	}
	rec, err := drainReaderToRecord(reader, shadowRowCap(len(reader.Schema().Fields())))
	// KeepAlive: the reader (holding FFI-backed arcx buffers) must stay reachable until
	// AFTER the drain reads the last batch, so an early collection is a use-after-free.
	// Release afterwards: a drain stopped at ShadowMaxRows has not reached EOF, and the
	// reader's current batch (no GC cleanup of its own) and the engine stream (whose
	// Drop stops arcx's workers) are freed only by Release. drainReaderToRecord has
	// already copied what it needs into rec.
	runtime.KeepAlive(reader)
	reader.Release()
	if errors.Is(err, errShadowTruncated) {
		// Too big to compare in memory. A SKIP, not an error and not a mismatch — arcx
		// may well be correct here; we simply declined to hold the result. Alarming would
		// train the operator to ignore shadow alarms.
		h.Logger.Debug().Str("shape", d.Shape).Int("cap", ShadowMaxRows).
			Msg("arcx shadow: skipped, result exceeds the shadow row cap")
		h.Metrics.ArcxShadowSkipped(d.Shape, metrics.ShadowSkippedCap)
		return
	}
	if errors.Is(err, errShadowAssembly) {
		// WE failed to assemble the comparison input (a concatenation error). Not
		// "arcx is wrong" and not "arcx errored" — a host-side bug must not be
		// attributed to the engine (gotcha #4). WARN + skip.
		h.Logger.Warn().Err(err).Str("shape", d.Shape).Str("sql", sqlutil.ForLog(engineSQL)).
			Msg("arcx shadow: skipped, could not assemble the arcx result")
		h.Metrics.ArcxShadowSkipped(d.Shape, metrics.ShadowSkippedHost)
		return
	}
	if refusal, ok := arcxengine.AsCorrupt(err); ok {
		h.shadowRefusal(d, engineSQL, refusal)
		return
	}
	if err != nil {
		h.shadowEngineError(ctx, d, engineSQL, err, "arcx shadow: stream drain ERROR")
		return
	}
	arcxMicros := time.Since(arcxStart).Microseconds()
	defer rec.Release()
	h.Metrics.ArcxLatency("arcx", d.Shape, arcxMicros)

	oracleStart := time.Now()
	diff, err := h.compareToOracle(ctx, d, rec)
	oracleMicros := time.Since(oracleStart).Microseconds()
	if err != nil {
		// The oracle itself failed — can't compare. Log, don't alarm arcx for it.
		// arcX ex-1: this is also where a known oracle divergence lands. `//` and `%`
		// by zero are NULL on DuckDB 1.5.6 (Arc's oracle) and in arcx, but RAISE on
		// DuckDB 2.0 by default; under a 2.0 oracle arcx's NULLs would meet a DuckDB
		// error here — an oracle_error, never the mismatch alarm (the engine's
		// tech-lead policy, answer over error: plan docs/2026-12-25-expressions.md).
		h.Logger.Warn().Err(err).Str("shape", d.Shape).Msg("arcx shadow: oracle query failed; skipping compare")
		h.Metrics.ArcxShadowOracleError(d.Shape)
		return
	}
	h.Metrics.ArcxLatency("duckdb", d.Shape, oracleMicros)

	if diff != "" {
		// agg-4 tie policy: a mismatch confined to arg_max/arg_min CELLS is a
		// tie-divergence CANDIDATE (DuckDB nondeterministic, arcx pinned) —
		// WARN + its own metric, never the ERROR alarm. The comparators tag
		// such diffs with the "argdiff:" prefix after verifying no non-arg
		// cell differs. Residual risk (a real arg bug on tie-free data lands
		// here too) is recorded in the agg-4 plan doc; a WARN-rate spike is
		// itself the signal, and the differential harness carries the strict
		// membership checks.
		//
		// agg-8 shape statistics (skewness/kurtosis/kurtosis_pop) go further:
		// ANY cell difference (value, NULL-ness, NaN-ness) is oraclediff, because
		// DuckDB 1.5.6's raw sums are garbage on constant/high-offset data. The
		// accepted residual risk: a real engine bug in those three never alarms
		// here — the engine's exact-reference fixtures are the guard, and an
		// oraclediff-rate spike (log message names the column) is the signal.
		if strings.HasPrefix(diff, skipCapPrefix) {
			// go-1: the full tie verification read would exceed its row cap — a skip
			// for size, like the drain's truncation above, not a host failure.
			h.Logger.Debug().Str("shape", d.Shape).Str("reason", strings.TrimPrefix(diff, skipCapPrefix)).
				Msg("arcx shadow: skipped for size (a verification read past its cap)")
			h.Metrics.ArcxShadowSkipped(d.Shape, metrics.ShadowSkippedCap)
			return
		}
		if strings.HasPrefix(diff, skipPrefix) {
			// The comparator could not render the arcx side (host-side failure).
			// Same reasoning as errShadowAssembly above: never the mismatch alarm.
			h.Logger.Warn().Str("shape", d.Shape).Str("reason", strings.TrimPrefix(diff, skipPrefix)).
				Msg("arcx shadow: skipped, could not render the arcx result")
			h.Metrics.ArcxShadowSkipped(d.Shape, metrics.ShadowSkippedHost)
			return
		}
		if strings.HasPrefix(diff, "oraclediff:") {
			h.Logger.Warn().
				Str("shape", d.Shape).
				Str("diff", strings.TrimPrefix(diff, "oraclediff:")).
				Msg("arcx shadow: divergence on an oracle-unstable aggregate — value drift, or NULL/NaN-ness on a shape statistic (values withheld)")
			h.Metrics.ArcxShadowOracleDivergence(d.Shape)
			return
		}
		if strings.HasPrefix(diff, "tiediff:") {
			// res-2 / go-1: a top-N whose LIMIT or OFFSET cut falls inside a tie class. DuckDB
			// picks among tied groups arbitrarily; arcx breaks ties by group key.
			// Grouped: every row outside the cut's tie class matched. Scan: the rows
			// equal DuckDB's answer to the user's query with arcx's tie-break appended.
			h.Logger.Warn().
				Str("shape", d.Shape).
				Str("diff", strings.TrimPrefix(diff, "tiediff:")).
				Msg("arcx shadow: top-N tie at the LIMIT/OFFSET cut (values withheld)")
			h.Metrics.ArcxShadowTieDivergence(d.Shape)
			return
		}
		if strings.HasPrefix(diff, "argdiff:") {
			h.Logger.Warn().
				Str("shape", d.Shape).
				Str("diff", strings.TrimPrefix(diff, "argdiff:")).
				Msg("arcx shadow: arg-item divergence (tie candidate, values withheld)")
			h.Metrics.ArcxShadowArgDivergence(d.Shape)
			return
		}
		oracleLog, _ := h.oracleSQL(d)
		h.Logger.Error().
			Str("shape", d.Shape).
			Str("engine_sql", sqlutil.ForLog(engineSQL)).
			Str("oracle_sql", sqlutil.ForLog(oracleLog)).
			Str("diff", diff).
			Msg("arcx shadow: MISMATCH vs DuckDB")
		h.Metrics.ArcxShadowMismatch(d.Shape)
		return
	}
	h.Metrics.ArcxShadowMatch(d.Shape)
}

// shadowRefusal files a shadow run whose engine REFUSED a file (cf-1). The user's
// response is DuckDB's in shadow mode (the shadow contract), so this cannot keep
// DuckDB off the file; it only declines to make DuckDB read it a SECOND time, which
// is what shadowEngineError's error-class re-run would do. Error level: a refused file
// fails every serve-mode query that reads it, so the operator needs to find it now.
// The detail (path, row group, column; only the base name mid-stream) goes to its own
// field: the global error marshaller keeps the first line of Err() only.
func (h Deps) shadowRefusal(d Decision, engineSQL string, refusal *arcxengine.ErrCorrupt) {
	h.Logger.Error().Str("shape", d.Shape).Str("kind", refusal.Kind).Str("refusal", refusal.Msg).
		Str("detail", refusal.Detail).Str("sql", sqlutil.ForLog(engineSQL)).
		Msg("arcx shadow: the engine refused a file (corrupt or over a decode limit); DuckDB answered the query, and in serve mode it would fail")
	h.Metrics.ArcxShadowErrorCorrupt(d.Shape)
}

// errorAgreeTimeout bounds the DuckDB re-run that decides whether an arcx error is
// one DuckDB raises too (the shadow context has no deadline).
const errorAgreeTimeout = 60 * time.Second

// shadowEngineError files a shadow run whose ENGINE failed (not a decline). An error
// is a legitimate answer when DuckDB raises the same one: arcX ex-1 raises DuckDB's
// typed overflow error at the same point and with the same text ("Out of Range Error:
// Overflow in addition of INT16 (32767 + 1)!" for `SMALLINT + 1`; `INT_MIN - 1`; a
// GROUPED `sum(x + 1)`). So the user's query is re-run on DuckDB, and the pair counts
// as error_agree only when both errors carry the same DuckDB error class (the text
// before the first ':', e.g. `Out of Range Error`). An arcx overflow next to an
// unrelated DuckDB failure (a missing file, memory, a closed pool, a compaction race)
// is a different class and alarms as `error`, as does a DuckDB answer or a re-run
// that could not finish. Only the class is compared: past it, DuckDB's text can quote
// data values.
//
// Not covered (hs-1): an integer sum past BIGINT. arcx raises "integer sum overflows
// BIGINT", which matches Arc's API contract — in serve mode Arc errors on both paths,
// because its JSON/msgpack transcoder refuses a HUGEINT beyond int64. But this re-run
// goes through database/sql, which returns DuckDB's raw HUGEINT without error, so in
// shadow mode that query alarms as `error`. A policy question, not an engine fault.
func (h Deps) shadowEngineError(ctx context.Context, d Decision, engineSQL string, engineErr error, msg string) {
	if h.DB != nil && h.ConvertedSQL != "" {
		if duckErr := h.oracleError(ctx, d); duckErr != nil && sameErrorClass(engineErr, duckErr) {
			h.Logger.Info().Err(engineErr).Str("shape", d.Shape).
				Msg("arcx shadow: arcx and DuckDB raised the same class of error for this query (agreement; DuckDB's message withheld)")
			h.Metrics.ArcxShadowErrorAgree(d.Shape)
			return
		}
	}
	h.Logger.Error().Err(engineErr).Str("shape", d.Shape).Str("sql", sqlutil.ForLog(engineSQL)).Msg(msg)
	h.Metrics.ArcxShadowError(d.Shape)
}

// oracleError runs the user's query on DuckDB to completion and returns the error
// DuckDB itself raised, or nil. An error can surface at QueryContext or only while
// rows stream (an overflow in a later chunk), so the result is drained. A timeout or
// cancellation is not DuckDB raising: nil, so the arcx error alarms.
func (h Deps) oracleError(ctx context.Context, d Decision) error {
	oracleSQL, ok := h.oracleSQL(d)
	if !ok {
		// No faithful re-run: never agreement, so the arcx error alarms.
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, errorAgreeTimeout)
	defer cancel()
	rows, err := h.DB.QueryContext(ctx, oracleSQL)
	if err == nil {
		for rows.Next() {
		}
		err = rows.Err()
		if cerr := rows.Close(); err == nil {
			err = cerr
		}
	}
	if ctx.Err() != nil {
		return nil
	}
	return err
}

// errorClass is a DuckDB error class: the text before the first ':' when it names
// one (`Out of Range Error`, `IO Error`, `Binder Error`), after the arcx bridge's own
// "arcx: " prefix. "" when the message carries none (arcx's own wording, such as the
// BIGINT-sum error), which agrees with nothing.
func errorClass(msg string) string {
	msg = strings.TrimPrefix(msg, "arcx: ")
	class, _, ok := strings.Cut(msg, ":")
	if !ok || !strings.HasSuffix(class, " Error") || strings.ContainsAny(class, "\n(") {
		return ""
	}
	return class
}

// sameErrorClass: do the engine's and DuckDB's errors carry the same DuckDB class?
func sameErrorClass(engineErr, duckErr error) bool {
	c := errorClass(engineErr.Error())
	return c != "" && c == errorClass(duckErr.Error())
}

// columnNameDiff compares DuckDB's result column names with arcx's ("" = same;
// index only in the message — names may be data-bearing). No divergence is
// exempted: a served name that differs from the DuckDB path's is a user-visible
// change, which is why an unaliased bucket Arc's date_trunc rewrite renames is
// relabelled to that name (bn-1b, Decision.Relabel) rather than excused here.
func columnNameDiff(oracleCols []string, rec arrow.Record) string {
	if len(oracleCols) != int(rec.NumCols()) {
		return "" // the cell comparators report the arity difference
	}
	for i, c := range oracleCols {
		if rec.ColumnName(i) != c {
			return "result column " + strconv.Itoa(i) + " name differs (names withheld)"
		}
	}
	return ""
}

// scanTieVerifyTimeout bounds the st-1 tie re-run (the shadow context has no deadline).
const scanTieVerifyTimeout = 60 * time.Second

// trailingScanLimit is the routed scan's final `LIMIT n` — matchScan accepts only
// `… ORDER BY … LIMIT n` at the very end, so it is where the tie-break splices in.
var trailingScanLimit = regexp.MustCompile(`(?i)\s+LIMIT\s+\d+\s*;?\s*$`)

// withScanTieBreak splices the engine's deterministic tie-break — every OUTPUT position
// (a computed `length(x)` breaks ties on its value, as the engine does), ascending, NULLS
// LAST — into the USER's query, just before its final LIMIT.
func withScanTieBreak(userSQL string, ncols int) (string, bool) {
	loc := trailingScanLimit.FindStringIndex(userSQL)
	if loc == nil || ncols < 1 {
		return "", false
	}
	var tb strings.Builder
	for i := 1; i <= ncols; i++ {
		tb.WriteString(", ")
		tb.WriteString(strconv.Itoa(i))
		tb.WriteString(" ASC NULLS LAST")
	}
	return userSQL[:loc[0]] + tb.String() + userSQL[loc[0]:], true
}

// verifyScanTie: arcX st-1. An ordered scan with a LIMIT whose rows differ from the user's
// query: rows tied on the ORDER keys come back in an arbitrary order (and, at the cut, an
// arbitrary subset) from DuckDB, while arcx breaks ties on every output column. Re-ask
// DuckDB with the USER's query plus exactly that tie-break and require an EXACT in-order
// match: then the difference was the legitimate tie choice (`tiediff`); anything else —
// a wrong row even if tied with the boundary, or a router translation bug (a lost DESC, a
// dropped predicate, an over-pruned file list) — is the mismatch alarm. Built from the
// user's SQL, never from the engine SQL: a re-run that shares the engine's translation
// would launder its bugs (deep review H1). The ORDER keys need not be selected (Q25);
// under the total order duplicates are identical adjacent rows. A failed re-run is the
// oracle-error path, as for the grouped verifier.
func (h Deps) verifyScanTie(ctx context.Context, d Decision, rec arrow.Record) (string, error) {
	// The result's own width, not len(d.Cols): a `*` (sel-1) is one Cols entry and
	// every output column, and a tie-break short of the engine's leaves the rest of
	// the order to DuckDB's whim.
	oracleSQL, ok := h.oracleSQL(d)
	if !ok {
		return skipPrefix + nowPinSkip, nil
	}
	sql, ok := withScanTieBreak(oracleSQL, int(rec.NumCols()))
	if !ok {
		return skipPrefix + "could not build the scan tie verification query", nil
	}
	ctx, cancel := context.WithTimeout(ctx, scanTieVerifyTimeout)
	defer cancel()
	rows, err := h.DB.QueryContext(ctx, sql)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	oracle, err := scanRowsFromRows(rows, int(rec.NumRows())+1)
	if err != nil {
		return "", err
	}
	if n := int(rec.NumRows()); len(oracle) > n {
		return fmt.Sprintf("scan tie verification: row count: arcx=%d duckdb>%d", n, n), nil
	}
	switch v := compareScanOrdered(rec, oracle); {
	case v == "":
		return "tiediff:scan rows tied on the ORDER BY keys came back in a different order or subset (verified against the tie-break; values withheld)", nil
	case strings.HasPrefix(v, skipPrefix):
		return v, nil
	default:
		return "scan tie verification: " + v, nil
	}
}

// verifyTopNTie: the user's query (DuckDB's answer) kept a different member of
// the tie class at the LIMIT cut. Rows only arcx returned were never checked
// against anything (review H1: a top-N heap that keeps the evicted value puts
// a WRONG row exactly there), so re-ask DuckDB deterministically — the engine
// SQL with the engine's own tie-break — and require a row-for-row match. Only
// then is the divergence the legitimate tie choice (`tiediff`). Runs only on a
// tie at the cut; any other ordered result needs no second query.
func (h Deps) verifyTopNTie(ctx context.Context, d Decision, rec arrow.Record, keyCols []int, tieDiff string) (string, error) {
	vd := d
	vd.tieBreakOracle = true
	oracle, skip, err := h.groupedOracle(ctx, vd, keyCols)
	if skip != "" || err != nil {
		return skip, err
	}
	v := compareGroupedOrderedMode(rec, oracle, d.AggItems, keyCols, d.OrderKeys, d.HasLimit, d.Limit, d.Offset, true)
	if strings.HasPrefix(v, "tiediff:") {
		// Only a tolerant float last key gets here, and its one-sided rows were
		// never checked (arcX go-1 M-B — also tightens the pre-existing tail case).
		return h.verifyTopNTieFull(ctx, d, rec, keyCols, tieDiff)
	}
	return classifyVerify(v, tieDiff), nil
}

// fullVerifyTimeout bounds the M-B full-result read: the shadow context is detached
// (no deadline), and this query is the one whose size is not bounded by the window.
const fullVerifyTimeout = 60 * time.Second

// fullVerifyMaxRows caps the M-B full-result read well below ShadowMaxRows: the read is
// held as []groupedRow (big.Int cells) in one of the two shadow slots for a LIMIT-sized
// answer, so a million-group result would cost hundreds of MB for a 10-row compare.
// Past it the verification is a skip_cap, not a verdict.
const fullVerifyMaxRows = 200_000

// verifyTopNTieFull: the strict pass could not check a near-tie on a tolerant last
// key, so fetch DuckDB's whole ordered grouped result (tie-break, no LIMIT, no OFFSET,
// capped at fullVerifyMaxRows) and check every arcx row against it (verifyWindowFull).
// Runs only on that path. A query error or timeout returns as an error (the
// oracle-error path), or as a skip if it hits while the file list is built; never
// a match or a tie.
func (h Deps) verifyTopNTieFull(ctx context.Context, d Decision, rec arrow.Record, keyCols []int, tieDiff string) (string, error) {
	vd := d
	vd.tieBreakOracle = true
	vd.fullOracle = true
	ctx, cancel := context.WithTimeout(ctx, fullVerifyTimeout)
	defer cancel()
	full, skip, err := h.groupedOracle(ctx, vd, keyCols)
	if skip != "" || err != nil {
		return skip, err
	}
	if len(full) > fullVerifyMaxRows {
		return skipCapPrefix + "full top-N tie verification exceeds its row cap", nil
	}
	v := verifyWindowFull(rec, full, d.AggItems, keyCols, d.OrderKeys, d.HasLimit, d.Limit, d.Offset)
	if v == "" {
		// Every arcx row is a DuckDB group with matching cells at a tied position.
		// Inside an EXACT tie any members are a valid SQL answer, so a window shifted
		// within one cannot be told apart here; the engine's differential tests pin
		// the exact window. Hence "consistent with", not "verified".
		return tieDiff + " (consistent with DuckDB's full result)", nil
	}
	return classifyVerify(v, tieDiff), nil
}

// verifyMembership is the gl-1 shadow check (member.go). DuckDB's choice of rows for an
// unordered LIMIT is arbitrary, so it is never compared directly; what SQL promises is:
//
//  1. arcx returns as many groups as DuckDB (rows: the user query's own result, read
//     one past arcx's count);
//  2. when DuckDB returned every group (no OFFSET, fewer rows than the LIMIT), arcx
//     returns exactly those — a strict comparison against the USER's query;
//  3. otherwise: no group repeats in arcx's answer; re-aggregating arcx's keys through
//     the router-built base reproduces arcx's rows (an engine fault); and re-aggregating
//     DuckDB's OWN keys through the same base reproduces DuckDB's rows. The last ties
//     the router-built query to the user's: a dropped WHERE, a wrong item or a missing
//     file changes the base's answer for DuckDB's groups (Arc deep review H1 — without
//     it, arcx was only re-checked against its own input).
//
// Each key-targeted query binds at most memberVerifyMaxKeys keys; past that a stride
// sample is bound and a clean result is a skip_cap, never a match on partial evidence.
// A query error or timeout is an oracle error.
func (h Deps) verifyMembership(ctx context.Context, d Decision, rec arrow.Record, rows *sql.Rows) (string, error) {
	n := int(rec.NumRows())
	var keyCols []int
	buckets := map[int]bool{}
	hasBucket := d.BucketUnit != "" || d.EpochWidthSecs != 0
	for i, item := range d.AggItems {
		if isAggItem(item) {
			continue
		}
		keyCols = append(keyCols, i)
		// The one non-tag key item is the time bucket — when there is one. An ex-1
		// expression key is never beside a bucket (the recognizer and builder refuse
		// it) and binds by value, not as epoch µs.
		if hasBucket && !slices.Contains(d.TagKeys, item) {
			buckets[i] = true
		}
	}
	duck, err := groupedFromRowsN(rows, keyCols, n+1)
	if err != nil {
		return "", err
	}
	if n == 0 || len(duck) != n {
		return memberDiff(n, len(duck), ""), nil
	}
	if d.Offset == 0 && (!d.HasLimit || n < d.Limit) {
		// DuckDB returned every group: the answer is fully determined, so compare
		// strictly against the user's own query.
		return memberDiff(n, n, compareGrouped(rec, duck, d.AggItems, keyCols, d.HavingUnstable)), nil
	}
	if d.memberSQL == "" {
		return skipPrefix + "could not build the membership base query", nil
	}
	// No group may repeat — over EVERY row, locally, keys only: a repeated key leaves
	// the count unchanged, and past the cap the targeted query only sees a sample.
	if dup, err := arcxKeysRepeat(rec, keyCols); err != nil {
		return skipPrefix + "arcx grouped decode error: " + err.Error(), nil
	} else if dup {
		return memberDiff(n, n, "a group key repeats in arcx's answer (values withheld)"), nil
	}
	ctx, cancel := context.WithTimeout(ctx, fullVerifyTimeout)
	defer cancel()

	// arcx's rows through the base: an engine fault.
	aIdx, aSampled := pickRows(n)
	aKeys, ok := recordKeys(rec, keyCols, buckets, aIdx)
	if !ok {
		return skipPrefix + "a key value the membership check cannot bind", nil
	}
	sub := rec
	if aSampled {
		s, err := takeRows(rec, aIdx)
		if err != nil {
			return skipPrefix + "could not sample the arcx result: " + err.Error(), nil
		}
		defer s.Release()
		sub = s
	}
	oracleA, err := h.memberOracle(ctx, d, keyCols, buckets, aKeys)
	if err != nil {
		return "", err
	}
	if v := memberDiff(n, n, compareGrouped(sub, oracleA, d.AggItems, keyCols, d.HavingUnstable)); v != "" {
		return v, nil
	}

	// DuckDB's own rows through the same base: a router fault.
	dIdx, dSampled := pickRows(n)
	dSub := make([]groupedRow, len(dIdx))
	for i, r := range dIdx {
		dSub[i] = duck[r]
	}
	oracleD, err := h.memberOracle(ctx, d, keyCols, buckets, groupedRowKeys(dSub))
	if err != nil {
		return "", err
	}
	switch v := compareGroupedRows(dSub, oracleD, d.AggItems, keyCols, d.HavingUnstable); {
	case v == "":
	case strings.HasPrefix(v, skipPrefix), strings.HasPrefix(v, "argdiff:"), strings.HasPrefix(v, "oraclediff:"):
		return v, nil
	default:
		return "unordered LIMIT: the router-built query disagrees with DuckDB's own answer: " + v, nil
	}
	if aSampled || dSampled {
		return skipCapPrefix + fmt.Sprintf("unordered LIMIT: count, unique keys and stride samples of %d of %d groups (arcx's and DuckDB's) verified — not a full membership proof", memberVerifyMaxKeys, n), nil
	}
	return "", nil
}

// memberOracle runs one key-targeted membership query (member.go) and decodes it.
func (h Deps) memberOracle(ctx context.Context, d Decision, keyCols []int, buckets map[int]bool, keys [][]memberKey) ([]groupedRow, error) {
	q, args, ok := memberQuery(d.memberSQL, len(d.AggItems), keyCols, buckets, keys)
	if !ok {
		return nil, errMembershipQuery
	}
	orows, err := h.DB.QueryContext(ctx, q, args...)
	if err != nil {
		// Class only in the shadow's diff and log: DuckDB's conversion errors quote
		// column values and bound parameters.
		return nil, errMembershipQuery
	}
	defer orows.Close()
	out, err := groupedFromRows(orows, keyCols)
	if err != nil {
		return nil, errMembershipQuery
	}
	return out, nil
}

// arcxKeysRepeat reports whether any group key appears twice in rec, decoding the key
// columns only (no aggregate cells).
func arcxKeysRepeat(rec arrow.Record, keyCols []int) (bool, error) {
	cols := make([]arrow.Array, len(keyCols))
	fields := make([]arrow.Field, len(keyCols))
	idx := make([]int, len(keyCols))
	for j, kc := range keyCols {
		if kc < 0 || kc >= int(rec.NumCols()) {
			return false, fmt.Errorf("key col %d out of %d", kc, rec.NumCols())
		}
		cols[j] = rec.Column(kc)
		fields[j] = rec.Schema().Field(kc)
		idx[j] = j
	}
	keysOnly := array.NewRecord(arrow.NewSchema(fields, nil), cols, rec.NumRows())
	defer keysOnly.Release()
	all, err := groupedFromArcx(keysOnly, idx)
	if err != nil {
		return false, err
	}
	normalizeNullParts(all)
	sort.Slice(all, func(i, j int) bool { return groupedLess(&all[i], &all[j]) })
	for i := 1; i < len(all); i++ {
		if groupedKeyEq(&all[i-1], &all[i]) {
			return true, nil
		}
	}
	return false, nil
}

// groupedRowKeys turns decoded rows' key parts into bound membership keys: a
// time-bucket part is already epoch µs (groupedFromRows), which is what the query
// compares the bucket column with.
func groupedRowKeys(rows []groupedRow) [][]memberKey {
	out := make([][]memberKey, len(rows))
	for i, r := range rows {
		out[i] = make([]memberKey, len(r.keys))
		for j, p := range r.keys {
			switch {
			case p.isNull:
				out[i][j] = memberKey{null: true}
			case p.isI:
				out[i][j] = memberKey{v: p.i}
			default:
				out[i][j] = memberKey{v: p.s}
			}
		}
	}
	return out
}

// errMembershipQuery is the gl-1 membership query's failure, by class (see above). Arc's
// database layer may still log the driver's own message at its query-failure log.
var errMembershipQuery = errors.New("unordered LIMIT membership query failed (driver message withheld from the shadow diff: it can quote key values)")

// groupedOracle runs one shadow verification query built from the decision. A
// non-empty skip means the query could not be built (our side, never an alarm).
func (h Deps) groupedOracle(ctx context.Context, vd Decision, keyCols []int) ([]groupedRow, string, error) {
	sql, ok := h.buildEngineSQL(ctx, vd)
	if !ok {
		return nil, skipPrefix + "could not build the top-N tie verification query", nil
	}
	rows, err := h.DB.QueryContext(ctx, sql)
	if err != nil {
		return nil, "", err
	}
	defer rows.Close()
	out, err := groupedFromRows(rows, keyCols)
	return out, "", err
}

// classifyVerify maps a verification comparator result: WARN-class cell policies and
// our own failures pass through (never upgraded), a match files the tie, anything
// else is the mismatch alarm.
func classifyVerify(v, tieDiff string) string {
	switch {
	case strings.HasPrefix(v, "argdiff:"), strings.HasPrefix(v, "oraclediff:"), strings.HasPrefix(v, skipPrefix):
		return v
	case v == "":
		return tieDiff
	default:
		return "top-N tie verification: " + v
	}
}

// nowPinSkip is the skip reason when the oracle's now() could not be pinned to
// exactly the operands the router evaluated (oracleSQL).
const nowPinSkip = "the oracle's now() could not be pinned to the router's operands"

// oracleSQL is the DuckDB oracle for d: ConvertedSQL, with its now() pinned
// to d.Now when the router evaluated any
// (pinOracleNow). ok is false when the pin did not replace exactly the operands
// the router evaluated: one left unpinned would be read at DuckDB's later
// instant, one pinned that the router did not read is a query it did not
// evaluate, and either way the compare would not test the router's answer.
func (h Deps) oracleSQL(d Decision) (string, bool) {
	return pinnedOracleSQL(h.ConvertedSQL, d.Now, len(d.NowLits))
}

// compareToOracle runs the DuckDB oracle for this query and compares its result to
// arcx's `rec`, returning the diff string ("" == match) or an oracle error. Scalar
// shapes (min/max/count(col)) use the single-cell comparison; count(*)/agg use the
// (bucket, count) canonical form.
func (h Deps) compareToOracle(ctx context.Context, d Decision, rec arrow.Record) (string, error) {
	oracleSQL, ok := h.oracleSQL(d)
	if !ok {
		return skipPrefix + nowPinSkip, nil
	}
	rows, err := h.DB.QueryContext(ctx, oracleSQL)
	if err != nil {
		return "", err
	}
	defer rows.Close()

	// res-1 (adversarial M3): result column NAMES reach clients verbatim, and
	// aliases make them user-controlled — compare them too (the cell comparators
	// below are positional).
	if cols, err := rows.Columns(); err == nil {
		if diff := columnNameDiff(cols, rec); diff != "" {
			return diff, nil
		}
	}
	// bn-1b (c): and their types, which the positional cell comparators below
	// normalize away (resultTypeDiff).
	if cts, err := rows.ColumnTypes(); err == nil {
		duckTypes := make([]string, len(cts))
		for i, ct := range cts {
			duckTypes[i] = ct.DatabaseTypeName()
		}
		if diff := resultTypeDiff(duckTypes, rec.Schema()); diff != "" {
			return diff, nil
		}
	}

	if d.Shape == ShapeScan {
		// A `*` (sel-1) can differ in WIDTH, which columnNameDiff leaves to the cell
		// comparators; they don't see it on a zero-row result, and the tie re-run would
		// fail on an out-of-range ORDER term. Width first.
		if cols, err := rows.Columns(); err == nil && len(cols) != int(rec.NumCols()) {
			return fmt.Sprintf("column count: arcx=%d duckdb=%d", rec.NumCols(), len(cols)), nil
		}
		oracle, err := scanRowsFromRows(rows, int(rec.NumRows())+1)
		if err != nil {
			return "", err
		}
		if n := int(rec.NumRows()); len(oracle) > n {
			return fmt.Sprintf("row count: arcx=%d duckdb>%d", n, n), nil
		}
		if len(d.OrderBy) > 0 && d.Limit > 0 {
			// arcX st-1: with a LIMIT the window is part of the answer — compare in order.
			// Without one there is no cut: every tied row is present, so the multiset
			// compare below stays the check (the engine does not tie-break there).
			diff := compareScanOrdered(rec, oracle)
			if diff == "" || strings.HasPrefix(diff, skipPrefix) {
				return diff, nil
			}
			// A different row COUNT can never be a tie choice (review M3): alarm on it.
			if strings.HasPrefix(diff, "row count:") {
				return diff, nil
			}
			return h.verifyScanTie(ctx, d, rec)
		}
		return compareScan(rec, oracle), nil
	}
	if d.Shape == ShapeScanAgg {
		oracle, err := aggFromRows(rows)
		if err != nil {
			return "", err
		}
		return compareAgg(rec, oracle, d.AggItems), nil
	}
	if isUnorderedLimit(d) {
		return h.verifyMembership(ctx, d, rec, rows)
	}
	if d.Shape == ShapeScanAggGrouped {
		// keys are every NON-aggregate item (bare tags and/or a bucket
		// — the item texts were re-serialized by the recognizer, so isAggItem
		// is the robust discriminator; no bucket-text reconstruction needed).
		var keyCols []int
		for i, item := range d.AggItems {
			if !isAggItem(item) {
				keyCols = append(keyCols, i)
			}
		}
		oracle, err := groupedFromRows(rows, keyCols)
		if err != nil {
			return "", err
		}
		if len(d.OrderKeys) > 0 && d.HavingUnstable != "" {
			// res-3: key-only ORDER BY, no LIMIT (recognizer-enforced).
			return compareGroupedKeyOrdered(rec, oracle, d.AggItems, keyCols, d.OrderKeys, d.HavingUnstable), nil
		}
		if len(d.OrderKeys) > 0 {
			// res-2: the order is part of the answer — never re-sorted.
			diff := compareGroupedOrdered(rec, oracle, d.AggItems, keyCols, d.OrderKeys, d.HasLimit, d.Limit, d.Offset)
			if strings.HasPrefix(diff, "tiediff:") {
				return h.verifyTopNTie(ctx, d, rec, keyCols, diff)
			}
			return diff, nil
		}
		return compareGrouped(rec, oracle, d.AggItems, keyCols, d.HavingUnstable), nil
	}
	if isScalarShape(d.Shape) {
		oracle, err := scalarFromRows(rows)
		if err != nil {
			return "", err
		}
		return compareScalar(rec, oracle, d.Shape), nil
	}
	oracle, err := canonicalFromRows(rows)
	if err != nil {
		return "", err
	}
	return compareResults(rec, oracle, d.OrderByBucket), nil
}

// runServe streams arcx's result for a green shape. Falls back (handled=false) on
// decline; on a real error it alarms and falls back too (Phase 1 keeps DuckDB the
// safety net rather than surfacing arcx errors to users). A refused file is the one
// engine failure that does NOT fall back: it is returned for the caller to answer.
func (h Deps) runServe(c *fiber.Ctx, ctx context.Context, d Decision, plan enginePlan, start time.Time) (bool, *arcxengine.ErrCorrupt) {
	reader, refusal := h.serveQuery(d, plan, "arcx serve")
	if refusal != nil {
		// Before the streamer check: a refusal never falls back, wired or not.
		return false, refusal
	}
	if reader == nil {
		return false, nil
	}
	if h.ServeStream == nil {
		// No streamer wired (shadow-only build/config) — release the reader (this
		// frees its current batch and drops the engine stream) and fall back.
		reader.Release()
		h.Metrics.ArcxServeOutcome(d.Shape, metrics.ServeNoStreamer)
		return false, nil
	}
	// ServeStream owns the reader across the async wire writer: it must
	// runtime.KeepAlive(reader) until AFTER the last batch is encoded — a reader
	// that goes unreachable mid-encode is the design doc's FFI use-after-free
	// cliff — and it releases the reader when the writer is done. The router does
	// NOT defer-release here; the reader's lifetime is the streamer's, held for the
	// in-flight response.
	// A file removed while the stream runs surfaces from Err as a
	// *FileVanishedError (#1357).
	handled := h.ServeStream(c, h.vanishChecked(reader, d, plan), start)
	outcome := metrics.ServeServed
	if !handled {
		outcome = metrics.ServeCanceled
	}
	h.Metrics.ArcxServeOutcome(d.Shape, outcome)
	return handled, nil
}

// serveQuery runs the engine for a serve path, and has three results:
//   - a reader: the caller owns it and counts what happens to it (served /
//     no_streamer / canceled);
//   - a refusal (cf-1): logged and counted (corrupt / limit) here; the caller answers
//     the query with it and does NOT fall back to DuckDB;
//   - neither: logged and counted (declined / file_removed / error) here; the caller
//     falls back to DuckDB.
//
// Every engine call lands in one bucket.
func (h Deps) serveQuery(d Decision, plan enginePlan, path string) (array.RecordReader, *arcxengine.ErrCorrupt) {
	t0 := time.Now()
	reader, err := engineStream(plan.sql, d)
	if err == nil {
		return reader, nil
	}
	if class, declined := countEngineDecline(h.Metrics, d.Shape, metrics.DeclineModeServe, err); declined {
		h.logServeDecline(d, time.Since(t0), path, class, err)
		return nil, nil
	}
	return nil, h.serveFailure(d, plan, path, err)
}

// serveFailure files a serve-path engine failure that is not a decline: logged and
// counted, and the refusal returned when it is one (nil: fall back to DuckDB).
func (h Deps) serveFailure(d Decision, plan enginePlan, path string, err error) *arcxengine.ErrCorrupt {
	// The refusal is checked BEFORE the removed-file check, and is terminal even if
	// some plan file has since been removed. The removed-file check searches the
	// error's whole text for a plan path, and a refusal's detail carries text read
	// from the file (a column name): a crafted name spelling another plan file's path,
	// with that file removed mid-query, would otherwise turn the refusal into a DuckDB
	// fallback.
	if refusal, ok := arcxengine.AsCorrupt(err); ok {
		h.logServeRefusal(d, plan, path, refusal)
		outcome := metrics.ServeCorrupt
		if refusal.Kind == arcxengine.KindLimit {
			outcome = metrics.ServeLimit
		}
		h.Metrics.ArcxServeOutcome(d.Shape, outcome)
		return refusal
	}
	if h.logRemovedBeforeRead(d, plan, err) {
		h.Metrics.ArcxServeOutcome(d.Shape, metrics.ServeFileRemoved)
		return nil
	}
	h.Logger.Error().Err(err).Str("shape", d.Shape).Str("sql", sqlutil.ForLog(plan.sql)).
		Msg(path + ": engine ERROR; falling back to DuckDB")
	h.Metrics.ArcxServeOutcome(d.Shape, metrics.ServeError)
	return nil
}

// logServeRefusal is the operator's record of a refused file: Error level, because
// every serve-mode query that reads the file now fails until it is removed or
// rewritten, and the detail in its own field, because the global error marshaller
// keeps only Err()'s first line. An entry refusal's detail names the full path; a
// stream refusal (here, one on the first batch; later ones in vanishChecked)
// carries only the base name, resolved against the query's own file list.
func (h Deps) logServeRefusal(d Decision, plan enginePlan, path string, refusal *arcxengine.ErrCorrupt) {
	logRefusal(h.Logger.Error().Str("sql", sqlutil.ForLog(plan.sql)), d.Shape, path,
		refusedPlanFiles(refusal, plan.basePath, plan.entries), refusal)
}

// logRefusal writes the refusal line. files, when set, are the plan files a
// mid-stream refusal's base name resolves to (refusedPlanFiles).
func logRefusal(ev *zerolog.Event, shape, path string, files []string, refusal *arcxengine.ErrCorrupt) {
	ev = ev.Str("shape", shape).Str("kind", refusal.Kind).Str("refusal", refusal.Msg).Str("detail", refusal.Detail)
	if len(files) > 0 {
		ev = ev.Strs("files", files)
	}
	ev.Msg(path + ": engine REFUSED a file (corrupt or over a decode limit); the query fails, NOT handed to DuckDB. Remove or rewrite the file named in detail/files")
}

// refusedPlanFiles is the plan's file(s) whose base name is a mid-stream refusal's
// detail (the stream carrier names no directory). Usually one; several only if two
// partitions hold files of the same name. Empty for an entry refusal, whose detail
// already holds the path.
func refusedPlanFiles(refusal *arcxengine.ErrCorrupt, basePath string, entries []string) []string {
	base := refusal.Detail
	if base == "" || strings.ContainsAny(base, "/\\\n") {
		return nil
	}
	var out []string
	for _, e := range entries {
		if filepath.Base(e) == base {
			out = append(out, basePath+"/"+e)
		}
	}
	return out
}

// engineStream runs sql on the engine and serves its result under its delivered
// schema (every field nullable, as on Arc's DuckDB path, and d's relabel): the one
// place an engine result enters the router, for serveQuery and runShadow alike, so
// the schema served and the schema the shadow compares are the same. A relabel the
// engine's schema does not fit releases the reader and returns the *RelabelError,
// which both callers file as an engine error (serve: the ERROR log, the error
// outcome and DuckDB's answer, before any byte is written; shadow: the error alarm).
func engineStream(sql string, d Decision) (array.RecordReader, error) {
	r, err := arcxengine.QueryStream(sql, d.Ctx)
	if err != nil {
		return nil, err
	}
	rr, err := relabelStream(r, d.Relabel)
	if err != nil {
		r.Release()
		runtime.KeepAlive(r)
		return nil, err
	}
	return rr, nil
}

// logServeDecline records an engine decline on a serve path. Falling back is the
// router contract (gotcha #4); the line exists because a shape can route and still
// decline mid-scan (mk-1: the group ceiling, until gm-3), and serve mode otherwise
// leaves no trace. arcx_elapsed is the engine work the fallback threw away. Since
// ur-1 the engine says why: decline_class always, the reason only through Err
// (withDecline), empty from an older engine. The count is arcx_decline[serve]
// (serveQuery). Debug, because it fires on every such query; the message
// concatenation runs even when debug is off, one small allocation per decline,
// against an engine run already wasted.
func (h Deps) logServeDecline(d Decision, elapsed time.Duration, path, class string, err error) {
	withDecline(h.Logger.Debug(), class, err).Str("shape", d.Shape).Int("tag_keys", len(d.TagKeys)).
		Dur("arcx_elapsed", elapsed).
		Msg(path + ": engine declined an eligible shape; falling back to DuckDB")
}

// vanishChecked wraps a serve-mode engine reader so a mid-stream failure
// caused by a removed plan file is reported as a *FileVanishedError, and
// logged once here with the path and the engine's own text: the error the
// api writes to the client and to its own log line carries neither.
//
// cf-1: a mid-stream REFUSAL (the engine refused a file after the response
// started) is logged and counted (stream_refused) here, once, for every wire
// format: each of them reads Err when its stream ends. The response keeps its
// mid-stream shape (a truncated JSON body, a msgpack 500, the Arrow IPC
// truncation trailer), with the refusal's client line as its reason.
func (h Deps) vanishChecked(r array.RecordReader, d Decision, plan enginePlan) array.RecordReader {
	// The closures live as long as the stream: they capture what they use, not the
	// Deps, the Decision or the plan's SQL (a path-array-sized string). The mid-stream
	// refusal line names the files instead of the SQL.
	shape, logger, m := d.Shape, h.Logger, h.Metrics
	basePath, entries := plan.basePath, plan.entries
	return wrapVanishCheck(r, basePath, entries, func(path string, cause error) {
		logger.Warn().Err(cause).Str("shape", shape).Str("path", path).
			Msg("arcx serve: a file the query was reading was removed while it ran (compaction, retention or a delete); the client is told to retry")
	}, func(refusal *arcxengine.ErrCorrupt) {
		logRefusal(logger.Error(), shape, "arcx serve (mid-stream)", refusedPlanFiles(refusal, basePath, entries), refusal)
		m.ArcxServeOutcome(shape, metrics.ServeStreamRefused)
	})
}

// logRemovedBeforeRead handles an engine error from QueryStream that a removed
// plan file explains (aggregate shapes and ORDER BY scans execute inside
// QueryStream, so this is where their removed file shows up). It logs at Warn
// rather than as an engine ERROR and reports true; the caller falls back to
// DuckDB, which lists the files again and answers the query (or its own 503 if
// it races another removal).
func (h Deps) logRemovedBeforeRead(d Decision, plan enginePlan, err error) bool {
	path, ok := vanishedPlanFile(err, plan.basePath, plan.entries)
	if !ok {
		return false
	}
	h.Logger.Warn().Err(err).Str("shape", d.Shape).Str("path", path).
		Msg("arcx serve: a file the query planned was removed before arcx read it (compaction, retention or a delete); falling back to DuckDB")
	return true
}
