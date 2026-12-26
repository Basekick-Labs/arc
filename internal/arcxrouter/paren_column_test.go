package arcxrouter

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

// gfWhere is $__timeFilter(time) as grafana-arc-datasource expands it on a UTC
// host (pkg/plugin/query.go): both bounds parenthesized, RFC3339 `Z` literals.
const gfWhere = "(time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-02T00:00:00Z'"

// gfPanels are the plugin's code-mode expansions, produced by its own
// ApplyMacros, where the parenthesized column was the only thing keeping the
// query on DuckDB. RAW14's `logs` is the plugin's own log-panel example.
var gfPanels = []struct{ name, q, shape string }{
	{"raw scan ORDER BY time", "SELECT time, usage_idle FROM cpu WHERE " + gfWhere + " ORDER BY time", ShapeScan},
	{"raw scan", "SELECT time, usage_idle FROM cpu WHERE " + gfWhere, ShapeScan},
	{"top-N log panel", "SELECT time, level, message FROM logs WHERE " + gfWhere + " ORDER BY time DESC LIMIT 100", ShapeScan},
	{"count(*)", "SELECT count(*) FROM cpu WHERE " + gfWhere, ShapeScanAgg},
	{"$__timeGroup AS time", "SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS time, avg(usage_idle) AS mean FROM cpu WHERE " + gfWhere + " GROUP BY 1 ORDER BY 1", ShapeScanAggGrouped},
	{"$__timeGroup daily", "SELECT to_timestamp((epoch_ns(time) // 1000000000 // 86400) * 86400) AS time, avg(usage_idle) AS mean FROM cpu WHERE " + gfWhere + " GROUP BY 1 ORDER BY 1", ShapeScanAggGrouped},
	{"$__timeGroup + one tag", "SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS time, host, avg(usage_idle) AS mean FROM cpu WHERE " + gfWhere + " GROUP BY 1, 2 ORDER BY 1", ShapeScanAggGrouped},
	{"date_trunc AS time + count(*)", "SELECT date_trunc('hour', time) AS time, count(*) FROM cpu WHERE " + gfWhere + " GROUP BY 1 ORDER BY 1", ShapeScanAggGrouped},
	{"IN filter", "SELECT time, usage_idle FROM cpu WHERE " + gfWhere + " AND host IN ('a','b') ORDER BY time", ShapeScan},
	{"template variable", "SELECT time, usage_idle FROM cpu WHERE " + gfWhere + " AND host = '$host' ORDER BY time", ShapeScan},
	{"from before midnight", "SELECT time, v FROM cpu WHERE (time) >= '2023-12-31T23:59:00Z' AND (time) < '2024-01-02T00:00:00Z' ORDER BY time", ShapeScan},
}

// bareForm is q with every parenthesized column written bare, by hand.
func bareForm(q string) string {
	return strings.NewReplacer("(time) >", "time >", "(time) <", "time <", "(host) =", "host =").Replace(q)
}

// Each plugin form routes, and to exactly what the bare-column query routes to:
// the same tokens reach the matchers, so every builder emits the same engine SQL.
func TestParenColumnGrafanaPanelsRouteAsTheBareQuery(t *testing.T) {
	for _, p := range gfPanels {
		m, ok := eligibleShape(p.q)
		if !ok {
			t.Errorf("%s: should route: %s", p.name, p.q)
			continue
		}
		if m.shape != p.shape {
			t.Errorf("%s: shape %q, want %q", p.name, m.shape, p.shape)
		}
		bm, bok := eligibleShape(bareForm(p.q))
		if !bok || !reflect.DeepEqual(m, bm) {
			t.Errorf("%s: paren and bare differ:\n paren %#v\n bare  %#v", p.name, m, bm)
		}
		if strings.Contains(m.whereText, "(time)") {
			t.Errorf("%s: whereText keeps the parentheses: %q", p.name, m.whereText)
		}
	}
}

func TestParenColumnAccepts(t *testing.T) {
	pin := time.Date(2024, 1, 1, 12, 30, 0, 0, time.UTC)
	for _, c := range []struct {
		q, bare string
		now     time.Time
	}{
		{
			"SELECT time, v FROM cpu WHERE (time) >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' ORDER BY time",
			"SELECT time, v FROM cpu WHERE time >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' ORDER BY time",
			time.Time{},
		},
		// rt-1a reads now() only after a bare `time <op>`: the collapse runs first.
		{
			"SELECT time, v FROM cpu WHERE (time) >= now() - INTERVAL '1 hour' ORDER BY time",
			"SELECT time, v FROM cpu WHERE time >= now() - INTERVAL '1 hour' ORDER BY time",
			pin,
		},
		{
			"SELECT time, v FROM cpu WHERE " + gfWhere + " OR (host) = 'x'",
			"SELECT time, v FROM cpu WHERE time >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' OR host = 'x'",
			time.Time{},
		},
		// Every predicate operator the follower set names, and "(" before.
		{
			"SELECT time, v FROM cpu WHERE (host) IS NOT NULL AND (host) NOT IN ('a') AND (host) LIKE 'w%' AND (v) BETWEEN 1 AND 2 AND ((host) != 'b' OR (v) <> 3)",
			"SELECT time, v FROM cpu WHERE host IS NOT NULL AND host NOT IN ('a') AND host LIKE 'w%' AND v BETWEEN 1 AND 2 AND (host != 'b' OR v <> 3)",
			time.Time{},
		},
		{"SELECT time, v FROM cpu WHERE (v) > 5", "SELECT time, v FROM cpu WHERE v > 5", time.Time{}},
	} {
		m, ok := eligibleShapeAt(c.q, c.now)
		bm, bok := eligibleShapeAt(c.bare, c.now)
		if !bok {
			t.Fatalf("the bare form must route: %s", c.bare)
		}
		if !ok || !reflect.DeepEqual(m, bm) {
			t.Errorf("%s: ok=%v, differs from the bare form:\n paren %#v\n bare  %#v", c.q, ok, m, bm)
		}
	}
}

// Declined, as before rt-1g: no range for the pruner (`((time))`, a dotted
// column), not a column (`time OR 1=1`, which the plugin's validator lets
// through), or a pair whose neighbours make it more than a no-op.
func TestParenColumnDeclines(t *testing.T) {
	for _, q := range []string{
		"SELECT time, v FROM cpu WHERE (time OR 1=1) >= '2024-01-01T00:00:00Z'",
		"SELECT time, v FROM cpu WHERE ((time)) >= '2024-01-01T00:00:00Z' AND ((time)) < '2024-01-02T00:00:00Z'",
		"SELECT time, v FROM cpu WHERE (cpu.time) >= '2024-01-01T00:00:00Z' AND (cpu.time) < '2024-01-02T00:00:00Z'",
		"SELECT time, v FROM cpu WHERE (time + 1) >= '2024-01-01T00:00:00Z'",
		"SELECT time, v FROM cpu WHERE (epoch_ms(time)) >= 1704067200000",
		"SELECT time, v FROM cpu WHERE (time) OR (1=1)",
		"SELECT time, v FROM cpu WHERE (time) >= '2024-01-01T00:00:00Z' OR (1=1)",
		"SELECT time, v FROM cpu WHERE (t.time) >= '2024-01-01T00:00:00Z' AND (t.time) < '2024-01-02T00:00:00Z'",
		"SELECT time, v FROM cpu WHERE foo (time) >= '2024-01-01T00:00:00Z'",
		"SELECT time, v FROM cpu WHERE host IN (a)",
		"SELECT time, v FROM cpu WHERE (v) = (w)",
		"SELECT time, v FROM cpu WHERE (null) IS NULL",
		"SELECT time, v FROM cpu WHERE (time) >= now() - INTERVAL '1 hour'", // no pin
		// Outside the WHERE the parentheses are left as they are.
		"SELECT (time), v FROM cpu WHERE time >= '2024-01-01T00:00:00Z'",
		"SELECT host, count(*) FROM cpu WHERE time >= '2024-01-01T00:00:00Z' GROUP BY (host)",
		"SELECT time, v FROM cpu WHERE time >= '2024-01-01T00:00:00Z' ORDER BY (time)",
		"SELECT host, count(*) FROM cpu GROUP BY host HAVING count(*) > 1 AND (host) = 'a'",
		// A quoted name that is no plain identifier stays unlexable (qi-2).
		`SELECT time, "disk free" FROM "cpu" WHERE (time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-02T00:00:00Z' ORDER BY time ASC`,
		// A non-UTC dashboard's calendar bucket: the tz guard, on the raw SQL.
		"SELECT timezone('Europe/Madrid', date_trunc('day', timezone('Europe/Madrid', time))) AS time, avg(usage_idle) AS mean FROM cpu WHERE " + gfWhere + " GROUP BY 1 ORDER BY 1",
	} {
		if m, ok := eligibleShape(q); ok {
			t.Errorf("should decline: %s (routed as %s, where %q)", q, m.shape, m.whereText)
		}
	}
}

// Arithmetic on a parenthesized column was served before rt-1g, verbatim, by the
// arith grammar. The follower set leaves it alone: the same emission, byte for byte.
func TestParenColumnArithmeticUnchanged(t *testing.T) {
	for _, c := range []struct{ q, where string }{
		{"SELECT time, v FROM cpu WHERE (v) * 2 > 5", "(v) * 2 > 5"},
		{"SELECT time, v FROM cpu WHERE (v) + 1 > 3", "(v) + 1 > 3"},
		{"SELECT time, v FROM cpu WHERE (v + 1) > 5", "(v + 1) > 5"},
		{"SELECT time, v FROM cpu WHERE (time + 1) >= 5", "(time + 1) >= 5"},
	} {
		m, ok := eligibleShape(c.q)
		if !ok || m.shape != ShapeScan || m.whereText != c.where {
			t.Errorf("%s: ok=%v shape=%q where=%q, want scan %q", c.q, ok, m.shape, m.whereText, c.where)
		}
	}
}

// A non-UTC Grafana host sends offset literals. The router accepts them (the
// engine declines them until rt-1b, and DuckDB answers).
func TestParenColumnOffsetLiteralsReachTheEngine(t *testing.T) {
	q := "SELECT time, usage_idle FROM cpu WHERE (time) >= '2024-01-01T01:00:00+01:00' AND (time) < '2024-01-02T01:00:00+01:00'"
	m, ok := eligibleShape(q)
	bm, _ := eligibleShape(bareForm(q))
	if !ok || !reflect.DeepEqual(m, bm) {
		t.Fatalf("should route as the bare form: %#v", m)
	}
}

// The rewrite itself, token for token: the pairs it collapses are exactly those
// the bare text lexes to, wherever a matcher would or would not take the result.
func TestCollapseParenColumnsTokens(t *testing.T) {
	for _, c := range []struct{ q, want string }{
		{"SELECT x FROM cpu WHERE NOT (v) = 1", "SELECT x FROM cpu WHERE NOT v = 1"},
		{"SELECT x FROM cpu WHERE (v) NOT LIKE 'a' AND (w) IN (1) OR (z) IS NULL", "SELECT x FROM cpu WHERE v NOT LIKE 'a' AND w IN (1) OR z IS NULL"},
		{"SELECT x FROM cpu WHERE ((v) = 1)", "SELECT x FROM cpu WHERE (v = 1)"},
		{"SELECT x FROM cpu WHERE (v) = 1 GROUP BY (v) HAVING count(*) > 1 AND (v) = 1 ORDER BY (v)", "SELECT x FROM cpu WHERE v = 1 GROUP BY (v) HAVING count(*) > 1 AND (v) = 1 ORDER BY (v)"},
		{"SELECT x FROM cpu WHERE ((v)) = 1 AND (a.b) = 1 AND (v) + 1 = 2 AND f(v) = 1", "SELECT x FROM cpu WHERE ((v)) = 1 AND (a.b) = 1 AND (v) + 1 = 2 AND f(v) = 1"},
		{"SELECT x FROM (SELECT v FROM cpu WHERE (v) = 1) WHERE (v) = 2", "SELECT x FROM (SELECT v FROM cpu WHERE (v) = 1) WHERE v = 2"},
		{"SELECT count(*) FILTER (WHERE (v) = 1) FROM cpu", "SELECT count(*) FILTER (WHERE (v) = 1) FROM cpu"},
	} {
		in, ok := tokenize(c.q)
		want, wok := tokenize(c.want)
		if !ok || !wok {
			t.Fatalf("lex: %s / %s", c.q, c.want)
		}
		if got := collapseParenColumns(in); !reflect.DeepEqual(got, want) {
			t.Errorf("%s:\n got  %v\n want %v", c.q, got, want)
		}
	}
}

// Nothing to collapse: the input slice itself comes back, no allocation.
func TestCollapseParenColumnsLeavesOtherQueriesAlone(t *testing.T) {
	for _, q := range []string{
		"SELECT time, v FROM cpu WHERE time >= '2024-01-01T00:00:00Z'",
		"SELECT count(*) FROM cpu",
		"SELECT time, v FROM cpu WHERE (v) * 2 > 5",
		"SELECT time FROM cpu WHERE (time",
		"SELECT time FROM cpu WHERE (time)",
		"SELECT time FROM cpu WHERE",
		"SELECT time FROM cpu WHERE w IS NOT (unknown) = true",
	} {
		toks, ok := tokenize(q)
		if !ok {
			t.Fatalf("lex: %s", q)
		}
		got := collapseParenColumns(toks)
		if len(got) != len(toks) || (len(toks) > 0 && &got[0] != &toks[0]) {
			t.Errorf("%s: rewritten", q)
		}
	}
}
