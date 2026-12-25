package pruning

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

// pr-ct: a bare current_timestamp is a column in DuckDB when the table has
// one, so it bounds the read only when the caller proved there is none.
func TestBareCurrentTimestampBoundsOnlyWithoutAColumn(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	ct := "SELECT * FROM db.cpu WHERE time > CURRENT_TIMESTAMP - INTERVAL '5 minutes' ORDER BY time DESC LIMIT 100"
	nowQ := "SELECT * FROM db.cpu WHERE time > now() - INTERVAL '5 minutes'"
	about5 := func(tr *TimeRange, q string) {
		t.Helper()
		if tr == nil {
			t.Fatalf("no range for %q", q)
		}
		if d := time.Since(tr.Start); d < 4*time.Minute || d > 6*time.Minute {
			t.Fatalf("start %v (%v ago) for %q, want about 5 minutes ago", tr.Start, d, q)
		}
	}
	// No schema: a column of that name may exist; no bound.
	for _, q := range []string{ct, "SELECT * FROM cpu WHERE time < current_timestamp", "SELECT * FROM cpu WHERE current_timestamp > time AND host = 'a'", "SELECT * FROM cpu WHERE time BETWEEN current_timestamp - INTERVAL 1 HOUR AND current_timestamp"} {
		if tr := p.ExtractTimeRange(q); tr != nil {
			t.Errorf("%q: range %+v, want none (a current_timestamp column)", q, tr)
		}
		if tr := ExtractTimeRangeAt(q, time.Now()); tr != nil {
			t.Errorf("%q: DELETE window %+v, want none", q, tr)
		}
		if tr := p.ExtractTimeRangeCtx(WithQueryFacts(context.Background()), q); tr != nil {
			t.Errorf("%q: ctx range %+v, want none", q, tr)
		}
	}
	// The complete anchor lacks the column: the bound is kept.
	ctx := WithCurrentTimestampAsNow(WithQueryFacts(context.Background()))
	about5(p.ExtractTimeRangeCtx(ctx, ct), ct)
	about5(p.ExtractTimeRangeCtx(WithCurrentTimestampAsNow(context.Background()), ct), ct)
	// now() is call syntax, which no column shadows: unchanged either way.
	about5(p.ExtractTimeRange(nowQ), nowQ)
	about5(p.ExtractTimeRangeCtx(ctx, nowQ), nowQ)
	// A qualified or quoted reference is the column (or unknown): never a bound.
	for _, q := range []string{"SELECT * FROM cpu WHERE time < t.current_timestamp", `SELECT * FROM cpu WHERE time < "current_timestamp"`} {
		if tr := p.ExtractTimeRangeCtx(ctx, q); tr != nil {
			t.Errorf("%q: range %+v, want none", q, tr)
		}
	}
}

// The memo and the partition-cache hash carry the flag: a range read with it
// is never handed to a read without it, on the same context or SQL.
func TestQueryFactsKeyTheCurrentTimestampFlag(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	q := "SELECT * FROM cpu WHERE time > current_timestamp - INTERVAL 1 HOUR"
	memo := WithQueryFacts(context.Background())
	with := WithCurrentTimestampAsNow(memo)
	tr1, _, h1 := p.facts(with, q)
	tr2, _, h2 := p.facts(memo, q)
	if tr1 == nil || tr2 != nil {
		t.Fatalf("with the flag %v, without %v; want a range, then none", tr1, tr2)
	}
	if h1 == h2 {
		t.Fatal("the partition-cache hash does not tell the two reads apart")
	}
	if _, _, h3 := p.facts(context.Background(), q); h3 != h2 {
		t.Fatal("the hash without the flag changed")
	}
}

// The transform cache key moves with a bare current_timestamp's hours, as
// with now(): the pruning it keys may have read it as now().
func TestCacheEpochReadsCurrentTimestampAsNow(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	ct := p.CacheEpoch("SELECT * FROM cpu WHERE time < current_timestamp - INTERVAL '10 minutes'")
	nw := p.CacheEpoch("SELECT * FROM cpu WHERE time < now() - INTERVAL '10 minutes'")
	if ct != nw || !strings.Contains(ct, ":") {
		t.Fatalf("epoch %q, want the now() epoch %q with the range's hours", ct, nw)
	}
}
