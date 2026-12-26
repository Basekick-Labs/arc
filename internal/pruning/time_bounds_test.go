package pruning

import (
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
)

func mustT(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := parseDateTime(s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

// Shapes that pruned before and must keep pruning: dashboards (Grafana's
// $__timeFilter, relative windows), with other filters ANDed alongside.
func TestTimeRangeKeepsPruningCommonShapes(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	for _, tc := range []struct {
		sql, start, end string
	}{
		{"SELECT * FROM db.cpu WHERE (time) >= '2026-10-20T10:00:00Z' AND (time) < '2026-10-20T11:00:00Z'", "2026-10-20T10:00:00Z", "2026-10-20T11:00:00Z"},
		{"SELECT * FROM db.cpu WHERE time >= '2026-10-20 10:00:00' AND time < '2026-10-20 11:00:00' AND host IN ('a','b')", "2026-10-20T10:00:00Z", "2026-10-20T11:00:00Z"},
		{"SELECT * FROM db.cpu WHERE time >= '2026-10-20 10:00:00' AND (host='a' OR host='b') AND time < '2026-10-20 11:00:00'", "2026-10-20T10:00:00Z", "2026-10-20T11:00:00Z"},
		{"SELECT * FROM db.cpu WHERE \"time\" >= '2026-10-20 10:00:00' AND \"time\" < '2026-10-20 11:00:00'", "2026-10-20T10:00:00Z", "2026-10-20T11:00:00Z"},
		{"SELECT * FROM db.cpu c WHERE (c.time >= '2026-10-20 10:00:00' AND c.time < '2026-10-20 11:00:00') AND host = 'x'", "2026-10-20T10:00:00Z", "2026-10-20T11:00:00Z"},
		{"SELECT * FROM db.cpu WHERE '2026-10-20 10:00:00' <= time AND '2026-10-20 11:00:00' > time", "2026-10-20T10:00:00Z", "2026-10-20T11:00:00Z"},
		{"SELECT * FROM db.cpu WHERE time >= '2026-10-20 10:00:00'::timestamp AND time < TIMESTAMP '2026-10-20 11:00:00'", "2026-10-20T10:00:00Z", "2026-10-20T11:00:00Z"},
		{"SELECT * FROM db.cpu WHERE time BETWEEN '2026-10-20 10:00:00' AND '2026-10-20 10:59:59' GROUP BY host", "2026-10-20T10:00:00Z", "2026-10-20T10:59:59.000001Z"},
		{"SELECT time_bucket(INTERVAL '1 minute', time) b, count(*) FROM db.cpu WHERE time >= '2026-10-20 10:00:00' AND time < '2026-10-20 11:00:00' GROUP BY b ORDER BY b LIMIT 10", "2026-10-20T10:00:00Z", "2026-10-20T11:00:00Z"},
	} {
		tr := p.ExtractTimeRange(tc.sql)
		if tr == nil {
			t.Errorf("no range for %q", tc.sql)
			continue
		}
		if !tr.Start.Equal(mustT(t, tc.start)) || !tr.End.Equal(mustT(t, tc.end)) {
			t.Errorf("range %v..%v for %q, want %s..%s", tr.Start, tr.End, tc.sql, tc.start, tc.end)
		}
	}
	// Relative windows, quoted and unquoted.
	for _, q := range []string{
		"SELECT * FROM db.cpu WHERE time > now() - INTERVAL '5 minutes'",
		"SELECT * FROM db.cpu WHERE time >= NOW() - INTERVAL 5 MINUTE AND host = 'a'",
	} {
		tr := p.ExtractTimeRange(q)
		if tr == nil {
			t.Errorf("no range for %q", q)
			continue
		}
		if d := time.Since(tr.Start); d < 4*time.Minute || d > 6*time.Minute {
			t.Errorf("start %v (%v ago) for %q, want about 5 minutes ago", tr.Start, d, q)
		}
	}
}

// Shapes that read a range narrower than the rows the query returns. Each one
// lost rows on main; now each gives no range (or, for inclusive ends, a range
// that reaches the end's hour).
func TestTimeRangeNeverNarrowerThanTheQuery(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	for _, q := range []string{
		"SELECT * FROM db.cpu WHERE time >= '2026-10-20 10:00:00' OR host = 'a'",
		"SELECT * FROM db.cpu WHERE host = 'a' OR time >= '2026-10-20 10:00:00' AND host = 'b'",
		"SELECT * FROM db.cpu WHERE downtime >= '2026-10-20 10:00:00'",
		"SELECT * FROM db.cpu WHERE end_time >= '2026-10-20 10:00:00'",
		"SELECT * FROM db.cpu WHERE timestamp >= '2026-10-20 10:00:00'",
		"SELECT * FROM db.cpu WHERE ts::timestamp >= '2026-10-20 10:00:00'",
		"SELECT * FROM db.cpu WHERE NOT (time >= '2026-10-20 10:00:00')",
		"SELECT * FROM db.cpu WHERE time >= '2026-10-20 11:00:00'::timestamp - INTERVAL '3 hours'",
		"SELECT * FROM db.cpu WHERE time > now() - INTERVAL '1 day' - INTERVAL '6 hours'",
		"SELECT * FROM db.cpu WHERE time > now() - INTERVAL '10 minutes' * 3",
		"SELECT * FROM db.cpu WHERE host = 'a'\n-- AND time >= '2026-10-20 10:00:00'\n",
		"SELECT * FROM db.cpu WHERE host = 'a' /* AND time >= '2026-10-20 10:00:00' */",
		"SELECT * FROM db.cpu WHERE CASE WHEN time >= '2026-10-20 10:00:00' THEN true ELSE host = 'a' END",
		"SELECT * FROM db.cpu WHERE host = 'a' QUALIFY time >= '2026-10-20 10:00:00'",
		"SELECT * FROM db.cpu WHERE (time >= '2026-10-20 10:00:00' OR time < '2026-10-20 08:00:00')",
		"SELECT * FROM db.cpu c JOIN db.mem m ON true WHERE c.time >= '2026-10-20 10:00:00'",
		"SELECT * FROM db.cpu c, db.mem m WHERE c.time >= '2026-10-20 10:00:00'",
		"SELECT time FROM db.cpu WHERE time >= '2026-10-20 10:00:00' UNION ALL SELECT time FROM db.mem",
		"WITH m AS (SELECT * FROM db.mem) SELECT * FROM db.cpu, m WHERE cpu.time >= '2026-10-20 10:00:00'",
		"SELECT * FROM db.mem WHERE time < (SELECT max(time) FROM db.cpu WHERE time >= '2026-10-20 11:00:00')",
		"SELECT * FROM (SELECT time, lag(time) OVER (ORDER BY time) p FROM db.cpu) WHERE time >= '2026-10-20 10:00:00'",
		"SELECT * FROM (SELECT host, max(time) AS time FROM db.cpu GROUP BY host) s WHERE time >= '2026-10-20 10:00:00'",
		"SELECT * FROM db.cpu WHERE host IN (SELECT host FROM db.mem WHERE time >= '2026-10-20 10:00:00')",
		"SELECT * FROM db.cpu WHERE time NOT BETWEEN '2026-10-20 10:00:00' AND '2026-10-20 11:00:00'",
	} {
		if tr := p.ExtractTimeRange(q); tr != nil && !tr.StartAssumed {
			t.Errorf("range %v..%v for %q, want none", tr.Start, tr.End, q)
		}
	}
	// Inclusive end on an hour boundary reaches that hour.
	for _, q := range []string{
		"SELECT * FROM db.cpu WHERE time >= '2026-10-20 08:00:00' AND time <= '2026-10-20 10:00:00'",
		"SELECT * FROM db.cpu WHERE time BETWEEN '2026-10-20 08:00:00' AND '2026-10-20 10:00:00'",
	} {
		tr := p.ExtractTimeRange(q)
		if tr == nil || !tr.End.After(mustT(t, "2026-10-20 10:00:00")) {
			t.Errorf("inclusive end not past 10:00 for %q: %+v", q, tr)
		}
	}
	// End only: the start is the partition floor, never 2020.
	tr := p.ExtractTimeRange("SELECT * FROM db.cpu WHERE time < '2024-01-01'")
	if tr == nil || !tr.StartAssumed || tr.Start.After(mustT(t, "1971-01-01")) {
		t.Errorf("end-only range %+v, want an assumed start at the partition floor", tr)
	}
}

// Each guard of the scanner, on a query that reads a too-narrow range without
// it (the structural shapes above are covered by more than one guard).
func TestTimeRangeGuards(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	for name, q := range map[string]string{
		// AND binds tighter than OR: (time >= X AND host='a') OR host='b'.
		"top-level OR after AND": "SELECT * FROM db.cpu WHERE time >= '2026-10-20 10:00:00' AND host = 'a' OR host = 'b'",
		// A comment's text is not masked, so only an unquoted interval in it
		// could read as a bound.
		"commented unquoted interval":       "SELECT * FROM db.cpu WHERE host = 'a'\n-- AND time > now() - INTERVAL 5 MINUTE\n",
		"block-commented unquoted interval": "SELECT * FROM db.cpu WHERE host = 'a' /* AND time > now() - INTERVAL 5 MINUTE */",
		// QUALIFY filters window results, not the rows read.
		"QUALIFY with AND": "SELECT * FROM db.cpu WHERE host = 'a' QUALIFY host = 'b' AND time >= '2026-10-20 10:00:00'",
		"HAVING with AND":  "SELECT host FROM db.cpu WHERE host <> 'z' GROUP BY host HAVING count(*) > 1 AND max(time) >= '2026-10-20 10:00:00'",
	} {
		if tr := p.ExtractTimeRange(q); tr != nil {
			t.Errorf("%s: range %v..%v, want none", name, tr.Start, tr.End)
		}
	}
}

// exact is false when a term mentions the time column without being a bare
// bound: the bounds found are then not the query's whole time predicate.
func TestTimeRangeExactness(t *testing.T) {
	for q, want := range map[string]bool{
		"SELECT * FROM db.cpu WHERE time >= '2026-10-20 10:00:00' AND time < '2026-10-20 11:00:00' AND downtime > 5":                       true,
		"SELECT * FROM db.cpu WHERE time >= '2026-10-20 10:00:00' AND time < '2026-10-20 11:00:00' AND host = 'a'":                         true,
		"SELECT * FROM db.cpu WHERE time >= '2026-10-20 10:00:00' AND date_trunc('hour', time) = '2026-10-20 10:00:00'":                    false,
		"SELECT * FROM db.cpu WHERE time >= '2026-10-20 10:00:00' AND time < '2026-10-20 11:00:00' AND NOT (time = '2026-10-20 10:30:00')": false,
	} {
		b, ok := scanTimeBounds(q)
		if !ok || b.exact != want {
			t.Errorf("exact=%v ok=%v for %q, want exact=%v", b.exact, ok, q, want)
		}
	}
}

// The exact-shape check behind the empty-range proof and the open-ended
// shortcut reads through the scanner: a commented-out or QUALIFY bound is not
// part of the query's range.
func TestExactShapeIgnoresCommentsAndQualify(t *testing.T) {
	for _, q := range []string{
		"SELECT * FROM cpu WHERE time >= '2026-02-01' AND host = 'x' /* AND time < '2026-02-02' */",
		"SELECT * FROM cpu WHERE time >= '2026-02-01' AND host = 'x' -- AND time < '2026-02-02'",
		"SELECT * FROM cpu WHERE time >= '2026-02-01' AND host = 'x' QUALIFY time < '2026-02-02'",
	} {
		if IsExactTimeRange(q) {
			t.Errorf("IsExactTimeRange true for %q: its end is not part of the WHERE", q)
		}
	}
}

// Several bounds on one end: the narrowest holds for every row.
func TestTimeRangeIntersectsBounds(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	tr := p.ExtractTimeRange("SELECT * FROM db.cpu WHERE time >= '2026-10-20 08:00:00' AND time >= '2026-10-20 10:00:00' AND time < '2026-10-20 12:00:00' AND time < '2026-10-20 11:00:00'")
	if tr == nil || !tr.Start.Equal(mustT(t, "2026-10-20 10:00:00")) || !tr.End.Equal(mustT(t, "2026-10-20 11:00:00")) {
		t.Fatalf("range %+v, want 10:00..11:00", tr)
	}
}

// Shapes from the deep review, each wrong (or a panic) on an earlier
// version of the scanner.
func TestTimeRangeReviewShapes(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	for name, q := range map[string]string{
		// ANDs inside CASE … END, brackets and braces are not top-level.
		"CASE with AND":   "SELECT * FROM db.cpu WHERE CASE WHEN host='a' THEN v > 0 AND time >= '2024-06-01' AND v < 100 ELSE true END",
		"list with AND":   "SELECT * FROM db.cpu WHERE [v > 0 AND time >= '2024-06-01'][1]",
		"struct with AND": "SELECT * FROM db.cpu WHERE {'a': v > 0 AND time >= '2024-06-01'}.a",
		// A line comment ends at \r as well as \n.
		"CR-ended comment": "SELECT * FROM db.cpu WHERE time >= '2024-06-01' --x\rOR true",
		// A masked in-function FROM must not shift the comma-join window.
		"EXTRACT plus comma join": "SELECT EXTRACT(hour FROM c.time) h FROM cpu_long_measurement_name c, mem m WHERE c.time >= '2024-06-01'",
		// DuckDB ends a number or a literal before a keyword glued to it.
		"number glued to OR":  "SELECT * FROM db.cpu WHERE time >= '2024-06-01' AND v=1OR v=2",
		"literal glued to OR": "SELECT * FROM db.cpu WHERE time >= '2024-06-01' AND host='x'OR host='y'",
		// An interval far past any data.
		"overflowing interval": "SELECT * FROM db.cpu WHERE time > now() - interval '99999999999 hours'",
	} {
		if tr := p.ExtractTimeRange(q); tr != nil && !tr.StartAssumed {
			t.Errorf("%s: range %v..%v, want none", name, tr.Start, tr.End)
		}
	}
	// No panic on input whose lowercase is a different length, or on a
	// FILTER (WHERE …) before the FROM.
	for _, q := range []string{
		"SELECT * FROM db.cpu WHERE Kelvin = 1 AND time >= '2024-06-01'",
		"SELECT * FROM db.cpu WHERE \xff\xfe = 1 AND time >= '2024-06-01'",
		"SELECT count(*) FILTER (WHERE time >= '2024-06-01') FROM db.cpu",
	} {
		_ = p.ExtractTimeRange(q)
		_ = IsExactTimeRange(q)
	}
	// Still pruned: a trailing terminator, EXTRACT(… FROM time) in the
	// select list, and Grafana's form gets the exact-shape shortcuts.
	for _, q := range []string{
		"SELECT * FROM db.cpu WHERE time >= '2024-06-01' AND time < '2024-06-02';",
		"SELECT EXTRACT(hour FROM time) h, count(*) FROM db.cpu WHERE time >= '2024-06-01' AND time < '2024-06-02' GROUP BY h",
	} {
		if tr := p.ExtractTimeRange(q); tr == nil || tr.StartAssumed || tr.EndAssumed {
			t.Errorf("not pruned: %q (%+v)", q, tr)
		}
	}
	if !IsExactTimeRange("SELECT * FROM db.cpu WHERE (time) >= '2024-06-01T00:00:00Z' AND (time) < '2024-06-02T00:00:00Z'") {
		t.Error("Grafana's $__timeFilter form is not an exact range")
	}
	// An offset literal starts at the earlier of its two instants (rt-1b):
	// DuckDB's ::timestamp cast and a naive column drop the offset, a
	// TIMESTAMPTZ column applies it.
	for q, start := range map[string]string{
		"SELECT * FROM db.cpu WHERE time >= '2024-06-01T10:00:00+02:00'::timestamp": "2024-06-01T08:00:00Z",
		"SELECT * FROM db.cpu WHERE time >= '2024-06-01T10:00:00-05:00'":            "2024-06-01T10:00:00Z",
	} {
		if tr := p.ExtractTimeRange(q); tr == nil || tr.StartAssumed || !tr.Start.Equal(mustT(t, start)) {
			t.Errorf("%s: range %+v, want a start at %s", q, tr, start)
		}
	}
}

// A month interval ends where DuckDB ends it: Mar 31 minus one month is
// Feb 28 (29), not Mar 3.
func TestAddMonthsClamped(t *testing.T) {
	for _, tc := range []struct{ from, want string }{
		{"2026-03-31 10:00:00", "2026-02-28 10:00:00"},
		{"2024-03-31 10:00:00", "2024-02-29 10:00:00"},
		{"2026-01-31 00:00:00", "2025-12-31 00:00:00"},
		{"2026-05-15 12:30:00", "2026-04-15 12:30:00"},
	} {
		if got := addMonthsClamped(mustT(t, tc.from), -1); !got.Equal(mustT(t, tc.want)) {
			t.Errorf("%s - 1 month = %v, want %s", tc.from, got, tc.want)
		}
	}
}

// FuzzTimeBounds: no input may panic the scanner or the exact-shape check.
func FuzzTimeBounds(f *testing.F) {
	for _, s := range []string{
		"SELECT * FROM db.cpu WHERE time >= '2024-06-01' AND time < '2024-06-02'",
		"SELECT * FROM db.cpu WHERE Kelvin = 1 AND time >= '2024-06-01'",
		"SELECT count(*) FILTER (WHERE time >= 'x') FROM t",
		"SELECT * FROM t WHERE (time) >= 'a' AND ((b) AND c)) OR (",
		"SELECT * FROM t WHERE CASE WHEN a THEN b END AND time > now() - INTERVAL 5 MINUTE",
		"SELECT * FROM t WHERE time BETWEEN '1' AND",
		"SELECT count(*) FILTER (WHERE (a) FROM t WHERE time > 'x'",
		"SELECT x) filter ( FROM t WHERE time > 'x'",
		"SELECT count(*) FILTER (WHERE h IN (SELECT h FROM t)) FROM t WHERE time >= 'x'",
	} {
		f.Add(s)
	}
	p := NewPartitionPruner(zerolog.Nop())
	f.Fuzz(func(t *testing.T, s string) {
		_ = p.ExtractTimeRange(s)
		_, _, _ = bareTimeBounds(s)
		_ = trimOuterParens(s)
		_, _ = topLevelConjuncts(s)
		_ = hasTopLevelComma(s)
	})
}

// The relative-time path uses the clamp: one month before Mar 31 starts on
// the last day of February, as in DuckDB.
func TestRelativeMonthMatchesDuckDB(t *testing.T) {
	got, err := evaluateRelativeTimeAt(mustT(t, "2026-03-31 10:00:00"), "1", "month", false)
	if err != nil || !got.Equal(mustT(t, "2026-02-28 10:00:00")) {
		t.Fatalf("now() - 1 month on Mar 31 = %v (%v), want Feb 28", got, err)
	}
}

// #1360: an aggregate's FILTER (WHERE …) filters that aggregate's input, not
// the query's rows. It must neither stop the outer WHERE from being read
// (every such query read the whole measurement) nor ever be read as a bound.
func TestAggregateFilterKeepsTheOuterRange(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	const where = " FROM db.cpu WHERE time >= '2026-10-20 10:00:00' AND time < '2026-10-20 11:00:00'"
	for _, sel := range []string{
		"SELECT count(*) FILTER (WHERE status = 500)",
		"SELECT count(*), count(*) filter (where status = 500)",
		"SELECT count(*) FILTER\n  (WHERE status = 500), sum(v) FILTER(WHERE (a > 1) AND (b IN (1, 2)))",
		"SELECT count(*) FILTER (status = 500)",
		"SELECT count(*) FILTER (WHERE time < '2026-10-20 10:30:00')",
		"SELECT count(*) FILTER (WHERE status = 500) OVER (PARTITION BY host)",
		"SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY v) FILTER (WHERE v > 0)",
		"SELECT host, count(*) FILTER (WHERE v > 1) AS c",
	} {
		q := sel + where + " GROUP BY ALL"
		tr := p.ExtractTimeRange(q)
		if tr == nil {
			t.Errorf("no range for %q", q)
			continue
		}
		if !tr.Start.Equal(mustT(t, "2026-10-20T10:00:00Z")) || !tr.End.Equal(mustT(t, "2026-10-20T11:00:00Z")) {
			t.Errorf("range %v..%v for %q, want the outer WHERE's 10:00..11:00", tr.Start, tr.End, q)
		}
	}
	for _, q := range []string{
		// A bound only inside a FILTER bounds nothing the query reads.
		"SELECT count(*), count(*) FILTER (WHERE time >= '2026-10-20 10:00:00') FROM db.cpu",
		"SELECT count(*) FILTER (WHERE time >= '2026-10-20 10:00:00') FROM db.cpu WHERE host = 'a'",
		// A FILTER body that reads another table or the same one again: the
		// outer range would be applied to that read too and drop its rows.
		"SELECT count(*) FILTER (WHERE host IN (SELECT host FROM db.cpu WHERE time < '2024-01-01')), count(*) FROM db.cpu WHERE time >= '2024-06-01'",
		"SELECT count(*) FILTER (WHERE EXISTS (SELECT 1 FROM db.mem m JOIN db.disk d USING (host))) FROM db.cpu WHERE time >= '2024-06-01'",
		"SELECT count(*) FILTER (WHERE host IN (WITH x AS (SELECT 1) SELECT * FROM x)) FROM db.cpu WHERE time >= '2024-06-01'",
		"SELECT count(*) FILTER (WHERE host IN (FROM db.mem SELECT host)) FROM db.cpu WHERE time >= '2024-06-01'",
		// A subquery inside filter() the list function (refused by the
		// unblanked subquery check, whatever the blanking does).
		"SELECT * FROM db.cpu WHERE time >= '2024-06-01' AND len(filter(l, x -> x IN (SELECT 1))) > 0",
		// An unbalanced FILTER body.
		"SELECT count(*) FILTER (WHERE (a > 1) FROM db.cpu WHERE time >= '2024-06-01'",
	} {
		if tr := p.ExtractTimeRange(q); tr != nil {
			t.Errorf("range %v..%v for %q, want none", tr.Start, tr.End, q)
		}
	}
}

// A query with FILTER clauses reads exactly the range of the same query with
// the clauses removed.
func TestAggregateFilterRangeEqualsTheQueryWithout(t *testing.T) {
	p := NewPartitionPruner(zerolog.Nop())
	for _, tail := range []string{
		" FROM db.cpu WHERE time >= '2026-10-20 10:00:00' AND time < '2026-10-20 11:00:00' AND host = 'a'",
		" FROM db.cpu WHERE time > now() - INTERVAL '1 hour' GROUP BY host HAVING count(*) FILTER (WHERE v > 1) > 0",
		" FROM db.cpu WHERE time BETWEEN '2026-10-20 10:00:00' AND '2026-10-20 10:59:59' QUALIFY count(*) FILTER (WHERE time < '2026-10-20 10:30:00') OVER () > 0",
		" FROM db.cpu WHERE host = 'a' AND time >= '2026-10-20 10:00:00' ORDER BY count(*) FILTER (WHERE v > 1)",
	} {
		// Minutes, not instants: the now() tail is evaluated once per call.
		with := p.ExtractTimeRange("SELECT count(*) FILTER (WHERE (v > 1) AND status IN (1, 2)), sum(v) FILTER (WHERE time > '2000-01-01')" + tail)
		without := p.ExtractTimeRange("SELECT count(*), sum(v)" + tail)
		if (with == nil) != (without == nil) || (with != nil && (!with.Start.Truncate(time.Minute).Equal(without.Start.Truncate(time.Minute)) || !with.End.Truncate(time.Minute).Equal(without.End.Truncate(time.Minute)))) {
			t.Errorf("tail %q: with FILTER %+v, without %+v", tail, with, without)
		}
	}
}

func TestBlankAggregateFiltersKeepsPositions(t *testing.T) {
	in := "select count(*) filter (where (a) > 1), f(x) filter (b) from t where c"
	out := blankAggregateFilters(in)
	if len(out) != len(in) {
		t.Fatalf("length %d, want %d", len(out), len(in))
	}
	want := strings.Replace(strings.Replace(in, "filter (where (a) > 1)", strings.Repeat(" ", len("filter (where (a) > 1)")), 1), "filter (b)", strings.Repeat(" ", len("filter (b)")), 1)
	if out != want {
		t.Fatalf("got  %q\nwant %q", out, want)
	}
	if got := blankAggregateFilters("select filter(l, x -> x > 1) from t"); got != "select filter(l, x -> x > 1) from t" {
		t.Fatalf("the filter() function was blanked: %q", got)
	}
}
