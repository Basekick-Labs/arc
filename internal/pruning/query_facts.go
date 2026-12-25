package pruning

import (
	"context"
	"crypto/sha256"
	"strings"
	"sync"
	"sync/atomic"
)

// timeRangeScans counts scanTimeBoundsAt calls: a test seam, read through
// TimeRangeScans, that pins how many times a query's SQL is scanned for its
// range, whichever path reads it.
var timeRangeScans atomic.Int64

// TimeRangeScans returns how many times any query's SQL has been scanned for
// its time range since the process started. Tests take the difference across
// one rewrite.
func TimeRangeScans() int64 { return timeRangeScans.Load() }

// queryFactsCtxKey keys the per-query memo WithQueryFacts installs.
type queryFactsCtxKey struct{}

// queryFacts memoises what the pruner reads from a query's SQL alone — its
// time range, whether that range is relative to now, and the SQL's hash for
// the partition-cache key — so a query is scanned once, not once per table
// reference (#1479).
//
// The rewriter calls the pruner once per table reference, always with the
// same SQL, and each call used to re-scan the whole query: quadratic in the
// query's length for a query made of many short references. A comma join
// (`FROM x,x,x,…`) took 9.8 s at the default 10 KB query limit.
//
// Every value here depends on the SQL only, never on the table, so sharing it
// across references cannot change a result. The time range is read at the
// first reference's now; a range only exists for a single-table query (see
// scanTimeBoundsAt), so in practice it is shared by one reference's calls:
// the cold-tier guard, then either the tier split or the partition pruning.
type queryFacts struct {
	mu  sync.Mutex
	sql string
	// by is indexed by whether a bare current_timestamp is read as now()
	// (facts): the one input that is not the SQL.
	by       [2]queryFactsRead
	computed int
}

type queryFactsRead struct {
	have      bool
	timeRange *TimeRange
	relative  bool
	sqlHash   [sha256.Size]byte
}

// WithQueryFacts returns ctx with a per-query memo for the pruner's SQL-only
// work attached. Install it once per query, at the start of the rewrite, on a
// context that lives for that query only. A context that already carries one
// is returned unchanged. The memo is keyed by the SQL text, so a context
// reused for another query recomputes rather than returning stale facts.
func WithQueryFacts(ctx context.Context) context.Context {
	if _, ok := ctx.Value(queryFactsCtxKey{}).(*queryFacts); ok {
		return ctx
	}
	return context.WithValue(ctx, queryFactsCtxKey{}, &queryFacts{})
}

// QueryFactsComputed reports how many times the memo on ctx computed the
// facts, or -1 when ctx carries none. A test seam: one query must compute
// them once, however many tables it references.
func QueryFactsComputed(ctx context.Context) int {
	qf, ok := ctx.Value(queryFactsCtxKey{}).(*queryFacts)
	if !ok {
		return -1
	}
	qf.mu.Lock()
	defer qf.mu.Unlock()
	return qf.computed
}

// facts returns the SQL-only facts for sql, from ctx's memo when it holds
// them for this SQL, computing and storing them otherwise. Without a memo it
// computes them, as every call did before #1479. It does not depend on
// p.enabled: the cold-tier guard and the tier split read the range whether
// or not partition pruning is on.
//
// The range is read at ctx's pinned instant (WithQueryNow) when it has one,
// so it is the instant the arcx router evaluates the same bounds at.
//
// The memo compares the SQL with ==. The rewriter passes the same string to
// every call, and on amd64 and arm64 (the platforms Arc ships; its DuckDB
// bindings exist for no others) runtime.memequal returns at once for two
// strings that share their bytes. On an architecture without that fast path
// the comparison would cost the SQL's length per reference again.
//
// A bare current_timestamp read as now() (WithCurrentTimestampAsNow) is the
// one fact that is not the SQL's alone, for SQL that names it: it keys the
// memo, and changes the hash, so a partition list pruned by it is never
// served to a read where the column may exist (its anchor gained the column
// since, say). The cold-tier guard reads without it and the pruning with
// it, so the memo keeps both.
func (p *PartitionPruner) facts(ctx context.Context, sql string) (tr *TimeRange, relative bool, hash [sha256.Size]byte) {
	ctNow := readsCurrentTimestamp(ctx) && strings.Contains(strings.ToLower(sql), "current_timestamp")
	qf, ok := ctx.Value(queryFactsCtxKey{}).(*queryFacts)
	if !ok {
		return extractTimeRangeAt(sql, nowFor(ctx), ctNow), relativeTimeWord.MatchString(sql), factsHash(sql, ctNow)
	}
	qf.mu.Lock()
	defer qf.mu.Unlock()
	if qf.sql != sql {
		qf.sql = sql
		qf.by = [2]queryFactsRead{}
	}
	r := &qf.by[0]
	if ctNow {
		r = &qf.by[1]
	}
	if !r.have {
		r.timeRange = extractTimeRangeAt(sql, nowFor(ctx), ctNow)
		r.relative = relativeTimeWord.MatchString(sql)
		r.sqlHash = factsHash(sql, ctNow)
		r.have = true
		qf.computed++
	}
	return r.timeRange, r.relative, r.sqlHash
}

// ExtractTimeRangeCtx is ExtractTimeRange through ctx's per-query memo (see
// WithQueryFacts): the query is scanned once however many tables it
// references.
func (p *PartitionPruner) ExtractTimeRangeCtx(ctx context.Context, sql string) *TimeRange {
	tr, _, _ := p.facts(ctx, sql)
	return tr
}

// factsHash is the SQL's hash for the partition-cache key, distinct when a
// bare current_timestamp was read as now() (facts).
func factsHash(sql string, ctNow bool) [sha256.Size]byte {
	if !ctNow {
		return sha256.Sum256([]byte(sql))
	}
	return sha256.Sum256([]byte(sql + "\x00current_timestamp=now()"))
}
