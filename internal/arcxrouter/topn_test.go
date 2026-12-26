// res-2 companion: the grouped ORDER BY / LIMIT grammar.

package arcxrouter

import (
	"math"
	"reflect"
	"testing"
)

func TestGroupedTopNRecognized(t *testing.T) {
	cases := []struct {
		sql      string
		keys     []OrderKey
		limit    int
		hasLimit bool
	}{
		{"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2 DESC LIMIT 10",
			[]OrderKey{{Pos: 2, Desc: true}}, 10, true},
		// LIMIT 0 is a real limit (adversarial B2).
		{"SELECT host, avg(x) AS a FROM cpu GROUP BY host ORDER BY a DESC NULLS FIRST LIMIT 0",
			[]OrderKey{{Pos: 2, Desc: true, NullsFirst: true}}, 0, true},
		{"SELECT host, count(*), avg(x) FROM cpu GROUP BY host ORDER BY count(*) DESC, avg(x) LIMIT 5",
			[]OrderKey{{Pos: 2, Desc: true}, {Pos: 3}}, 5, true},
		{"SELECT date_trunc('hour', time) AS bucket, host, max(x) FROM cpu GROUP BY 1, 2 ORDER BY host, 1 DESC",
			[]OrderKey{{Pos: 2}, {Pos: 1, Desc: true}}, 0, false},
		{"SELECT host, COUNT(*) FROM cpu GROUP BY host ORDER BY count(*)",
			[]OrderKey{{Pos: 2}}, 0, false},
		{"SELECT host, max(x) FROM cpu GROUP BY host ORDER BY host ASC NULLS LAST, MAX(x) desc",
			[]OrderKey{{Pos: 1}, {Pos: 2, Desc: true}}, 0, false},
		// A predicate-argument aggregate by position (never by expression). The
		// refused-target declines below hold under a tag key too (tag_keyed_test.go).
		{"SELECT date_trunc('hour', time) AS bucket, count_if(x > 1) FROM cpu GROUP BY 1 ORDER BY 2 DESC LIMIT 3",
			[]OrderKey{{Pos: 2, Desc: true}}, 3, true},
		{"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2 DESC LIMIT 2147483647",
			[]OrderKey{{Pos: 2, Desc: true}}, maxTopNLimit, true},
	}
	for _, c := range cases {
		m, ok := eligibleShape(c.sql)
		if !ok || m.shape != ShapeScanAggGrouped {
			t.Fatalf("should be scan_agg_grouped: %s (got %q, %t)", c.sql, m.shape, ok)
		}
		if !reflect.DeepEqual(m.orderKeys, c.keys) || m.limit != c.limit || m.hasLimit != c.hasLimit {
			t.Fatalf("%s:\n got keys=%v limit=%d/%t\nwant keys=%v limit=%d/%t",
				c.sql, m.orderKeys, m.limit, m.hasLimit, c.keys, c.limit, c.hasLimit)
		}
	}
}

func TestGroupedTopNDeclines(t *testing.T) {
	for _, sql := range []string{
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2, 1, 2, 1, 2",                                     // five keys
		"SELECT host, avg(x) FROM cpu GROUP BY host ORDER BY avg(x), host",                                        // tolerant not last
		"SELECT host, avg(x) FROM cpu GROUP BY host ORDER BY 2 DESC, 1",                                           // same, by position
		"SELECT host, arg_max(v, time) FROM cpu GROUP BY host ORDER BY 2",                                         // refused target
		"SELECT host, max_by(v, time) AS m FROM cpu GROUP BY host ORDER BY m",                                     // refused, by alias
		"SELECT date_trunc('hour', time) AS bucket, fsum(x) FROM cpu GROUP BY 1 ORDER BY 2 DESC LIMIT 3",          // oracle-unstable
		"SELECT date_trunc('hour', time) AS bucket, skewness(x) FROM cpu GROUP BY 1 ORDER BY 2",                   // shape statistic
		"SELECT date_trunc('hour', time) AS bucket, covar_pop(x, y) FROM cpu GROUP BY 1 ORDER BY 2",               // cancellation-prone
		"SELECT host, max(x) FROM cpu GROUP BY host ORDER BY min(x)",                                              // hidden aggregate
		"SELECT date_trunc('hour', time) AS bucket, count_if(x > 1) FROM cpu GROUP BY 1 ORDER BY count_if(x > 1)", // predicate by expression
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 3",                                                 // out of range
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 0",                                                 // position 0
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2 LIMIT 2147483648",                                // over the cap
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2 LIMIT -1",                                        // negative
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2 LIMIT 1.5",                                       // non-integer
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2 NULLS",                                           // dangling NULLS
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2 DESC DESC",                                       // repeated direction
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY count(*) + 1",                                      // expression
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2 LIMIT 5 LIMIT 6",                                 // trailing clause
		// `AS desc` resolved by ORDER BY is a DuckDB parser error (review M2).
		"SELECT host, max(x) AS desc FROM cpu GROUP BY host ORDER BY desc",
		"SELECT host, max(x) AS asc FROM cpu GROUP BY host ORDER BY asc LIMIT 3",
		// res-2 session guard: an in-query read of default_order (since rt-2 a bare `default_order` column is a column, not the setting).
		"SELECT host, count(*) FROM cpu WHERE current_setting('default_order') = 'desc' GROUP BY host ORDER BY 2",
	} {
		if m, ok := eligibleShape(sql); ok && m.shape == ShapeScanAggGrouped {
			t.Fatalf("must not match scan_agg_grouped: %s", sql)
		}
	}
}

// arcX go-1: OFFSET after a grouped ORDER BY — either clause order, each once, ROW(S)
// only after the offset, a BIGINT literal >= 0, ORDER BY required.
func TestGroupedOffsetRecognized(t *testing.T) {
	const base = "SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2 DESC"
	for _, c := range []struct {
		tail     string
		limit    int
		hasLimit bool
		offset   int64
	}{
		{"", 0, false, 0},
		{"LIMIT 10 OFFSET 1000", 10, true, 1000},
		{"OFFSET 1000 LIMIT 10", 10, true, 1000},
		{"offset 3", 0, false, 3},
		{"OFFSET 3 ROWS LIMIT 2", 2, true, 3},
		{"LIMIT 2 OFFSET 3 ROW", 2, true, 3},
		{"LIMIT 0 OFFSET 5", 0, true, 5},
		{"LIMIT 1 OFFSET 0", 1, true, 0},
		{"LIMIT 1 OFFSET -0", 1, true, 0},
		{"LIMIT 1 OFFSET 9223372036854775807", 1, true, math.MaxInt64},
	} {
		sql := base + " " + c.tail
		m, ok := eligibleShape(sql)
		if !ok || m.shape != ShapeScanAggGrouped {
			t.Fatalf("should be scan_agg_grouped: %s (got %q, %t)", sql, m.shape, ok)
		}
		if m.limit != c.limit || m.hasLimit != c.hasLimit || m.offset != c.offset {
			t.Fatalf("%s: got limit=%d/%t offset=%d, want %d/%t %d", sql, m.limit, m.hasLimit, m.offset, c.limit, c.hasLimit, c.offset)
		}
	}
	for _, sql := range []string{
		base + " OFFSET 9223372036854775808", // past BIGINT: DuckDB errors
		base + " OFFSET -1",
		base + " OFFSET +1", // unary plus: ledgered (the engine declines it too)
		base + " OFFSET 1.5",
		base + " OFFSET NULL",
		base + " OFFSET",
		base + " LIMIT 1 OFFSET 1 OFFSET 1",
		base + " LIMIT 2 OFFSET 1 LIMIT 1",
		base + " OFFSET 1 ROWS ROWS",
		base + " LIMIT 1 ROWS",
		base + " OFFSET 1 LIMIT 1 ROWS",
		// A HAVING over an unstable item refuses any cut (res-3 H3/H4), OFFSET included.
		"SELECT host FROM cpu GROUP BY host HAVING arg_max(x, time) * 2 > 1 ORDER BY host OFFSET 1",
	} {
		if m, ok := eligibleShape(sql); ok && m.shape == ShapeScanAggGrouped {
			t.Fatalf("must not match scan_agg_grouped: %s", sql)
		}
	}
}

// arcX go-1: the ClickBench OFFSET queries. Q39 groups by one key; Q41 / Q42 by two
// bare keys, eligible since the multi-key recognizer (mk-1, #2114).
func TestClickBenchOffsetEligible(t *testing.T) {
	for _, c := range []struct {
		name   string
		sql    string
		offset int64
		keys   []OrderKey
	}{
		{"Q39", "SELECT URL, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= 15888 AND EventDate <= 15917 AND IsRefresh = 0 AND IsLink <> 0 AND IsDownload = 0 GROUP BY URL ORDER BY PageViews DESC LIMIT 10 OFFSET 1000",
			1000, []OrderKey{{Pos: 2, Desc: true}}},
		{"Q41", "SELECT URLHash, EventDate, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= 15888 AND EventDate <= 15917 AND IsRefresh = 0 AND TraficSourceID IN (-1, 6) AND RefererHash = 3594120000172545465 GROUP BY URLHash, EventDate ORDER BY PageViews DESC LIMIT 10 OFFSET 100",
			100, []OrderKey{{Pos: 3, Desc: true}}},
		{"Q42", "SELECT WindowClientWidth, WindowClientHeight, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= 15888 AND EventDate <= 15917 AND IsRefresh = 0 AND DontCountHits = 0 AND URLHash = 2868770270353813622 GROUP BY WindowClientWidth, WindowClientHeight ORDER BY PageViews DESC LIMIT 10 OFFSET 10000",
			10000, []OrderKey{{Pos: 3, Desc: true}}},
	} {
		m, ok := eligibleShape(c.sql)
		if !ok || m.shape != ShapeScanAggGrouped || m.limit != 10 || !m.hasLimit || m.offset != c.offset ||
			!reflect.DeepEqual(m.orderKeys, c.keys) {
			t.Fatalf("%s: got ok=%t shape=%q limit=%d/%t offset=%d keys=%v", c.name, ok, m.shape, m.limit, m.hasLimit, m.offset, m.orderKeys)
		}
	}
}
