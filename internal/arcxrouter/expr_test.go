// arcX ex-1 recognizer tests: computed group keys and computed aggregate
// arguments (expr.go). Pure tokenizer tests — no engine, no cgo.

package arcxrouter

import (
	"reflect"
	"strconv"
	"strings"
	"testing"
)

// The seven ClickBench shapes ex-1 serves, as Arc receives them (bare `hits`).
var clickBenchEx1 = []struct {
	q       int
	sql     string
	shape   string
	items   []string
	aliases []string
	tags    []string
	order   []OrderKey
	limit   int
	offset  int64
	having  string
	where   string
}{
	{19, "SELECT UserID, (EventTime // 60) % 60 AS m, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, m, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10",
		ShapeScanAggGrouped,
		[]string{"UserID", "(EventTime // 60) % 60", "SearchPhrase", "count(*)"}, []string{"", "m", "", ""},
		[]string{"UserID", "SearchPhrase"}, []OrderKey{{Pos: 4, Desc: true}}, 10, 0, "", ""},
	{28, "SELECT CounterID, AVG(STRLEN(URL)) AS l, COUNT(*) AS c FROM hits WHERE URL <> '' GROUP BY CounterID HAVING COUNT(*) > 100000 ORDER BY l DESC LIMIT 25",
		ShapeScanAggGrouped,
		[]string{"CounterID", "avg(strlen(URL))", "count(*)"}, []string{"", "l", "c"},
		[]string{"CounterID"}, []OrderKey{{Pos: 2, Desc: true}}, 25, 0, "count(*) > 100000", "URL != ''"},
	{30, q30SQL(), ShapeScanAgg, q30Items(), make([]string, 90), nil, nil, 0, 0, "", ""},
	{35, "SELECT 1, URL, COUNT(*) AS c FROM hits GROUP BY 1, URL ORDER BY c DESC LIMIT 10",
		ShapeScanAggGrouped,
		[]string{"1", "URL", "count(*)"}, []string{"", "", "c"},
		[]string{"URL"}, []OrderKey{{Pos: 3, Desc: true}}, 10, 0, "", ""},
	{36, "SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, COUNT(*) AS c FROM hits GROUP BY ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3 ORDER BY c DESC LIMIT 10",
		ShapeScanAggGrouped,
		[]string{"ClientIP", "ClientIP - 1", "ClientIP - 2", "ClientIP - 3", "count(*)"}, []string{"", "", "", "", "c"},
		[]string{"ClientIP"}, []OrderKey{{Pos: 5, Desc: true}}, 10, 0, "", ""},
	{40, "SELECT TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, URL AS Dst, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= 15888 AND EventDate <= 15917 AND IsRefresh = 0 GROUP BY TraficSourceID, SearchEngineID, AdvEngineID, Src, Dst ORDER BY PageViews DESC LIMIT 10 OFFSET 1000",
		ShapeScanAggGrouped,
		[]string{"TraficSourceID", "SearchEngineID", "AdvEngineID", "CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END", "URL", "count(*)"},
		[]string{"", "", "", "Src", "Dst", "PageViews"},
		[]string{"TraficSourceID", "SearchEngineID", "AdvEngineID"}, []OrderKey{{Pos: 6, Desc: true}}, 10, 1000, "",
		"CounterID = 62 AND EventDate >= 15888 AND EventDate <= 15917 AND IsRefresh = 0"},
	{43, "SELECT (EventTime // 60) * 60 AS M, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 AND EventDate >= 15888 AND EventDate <= 15917 AND IsRefresh = 0 AND DontCountHits = 0 GROUP BY (EventTime // 60) * 60 ORDER BY (EventTime // 60) * 60 LIMIT 10 OFFSET 1000",
		ShapeScanAggGrouped,
		[]string{"(EventTime // 60) * 60", "count(*)"}, []string{"M", "PageViews"},
		nil, []OrderKey{{Pos: 1}}, 10, 1000, "",
		"CounterID = 62 AND EventDate >= 15888 AND EventDate <= 15917 AND IsRefresh = 0 AND DontCountHits = 0"},
}

// q30SQL is ClickBench Q30 verbatim: SUM(ResolutionWidth), then + 1 … + 89.
func q30SQL() string {
	var b strings.Builder
	b.WriteString("SELECT SUM(ResolutionWidth)")
	for k := 1; k <= 89; k++ {
		b.WriteString(", SUM(ResolutionWidth + ")
		b.WriteString(strconv.Itoa(k))
		b.WriteString(")")
	}
	b.WriteString(" FROM hits")
	return b.String()
}

func q30Items() []string {
	out := []string{"sum(ResolutionWidth)"}
	for k := 1; k <= 89; k++ {
		out = append(out, "sum(ResolutionWidth + "+strconv.Itoa(k)+")")
	}
	return out
}

func TestEx1ClickBenchRecognized(t *testing.T) {
	for _, c := range clickBenchEx1 {
		m, ok := eligibleShape(c.sql)
		if !ok || m.shape != c.shape {
			t.Fatalf("Q%d: shape %q ok=%t, want %q", c.q, m.shape, ok, c.shape)
		}
		if !reflect.DeepEqual(m.aggItems, c.items) || !reflect.DeepEqual(m.aggAliases, c.aliases) {
			t.Fatalf("Q%d: items %q aliases %q\nwant %q %q", c.q, m.aggItems, m.aggAliases, c.items, c.aliases)
		}
		if !reflect.DeepEqual(m.tagKeys, c.tags) || !reflect.DeepEqual(m.orderKeys, c.order) ||
			m.limit != c.limit || m.offset != c.offset || m.havingText != c.having || m.whereText != c.where {
			t.Fatalf("Q%d: tags %q order %v limit %d offset %d having %q where %q", c.q, m.tagKeys, m.orderKeys, m.limit, m.offset, m.havingText, m.whereText)
		}
	}
}

// Each ex-1 form the engine's grammar accepts routes, with its re-serialized items.
func TestEx1FormsAccepted(t *testing.T) {
	for _, c := range []struct {
		sql   string
		items []string
	}{
		// Keys: col ± lit, a negative literal, the two DivThen forms, a zero divisor
		// (NULL on DuckDB 1.5.6 and in arcx: served, never declined).
		{"SELECT x + 1, count(*) FROM m GROUP BY x + 1", []string{"x + 1", "count(*)"}},
		{"SELECT x+1 AS y, count(*) FROM m GROUP BY y", []string{"x + 1", "count(*)"}},
		{"SELECT x - -1, count(*) FROM m GROUP BY 1", []string{"x - -1", "count(*)"}},
		{"SELECT x + -5, count(*) FROM m GROUP BY x + -5", []string{"x + -5", "count(*)"}},
		{"SELECT (t // 60) % 60 AS k, count(*) FROM m GROUP BY k", []string{"(t // 60) % 60", "count(*)"}},
		{"SELECT (t//-7)*3 AS k, count(*) FROM m GROUP BY (t // -7) * 3", []string{"(t // -7) * 3", "count(*)"}},
		{"SELECT (t // 0) % 60 AS k, count(*) FROM m GROUP BY 1", []string{"(t // 0) % 60", "count(*)"}},
		// CASE: column / string / integer arms (column beside a literal).
		{"SELECT CASE WHEN a = 0 THEN r ELSE '' END AS s, count(*) FROM m GROUP BY s", []string{"CASE WHEN a = 0 THEN r ELSE '' END", "count(*)"}},
		{"SELECT CASE WHEN a > 1 OR b IS NULL THEN 'x' ELSE 'y' END AS s, count(*) FROM m GROUP BY 1", []string{"CASE WHEN a > 1 OR b IS NULL THEN 'x' ELSE 'y' END", "count(*)"}},
		{"SELECT case when a = 'it''s' then r else 5 end AS s, count(*) FROM m GROUP BY s", []string{"CASE WHEN a = 'it''s' THEN r ELSE 5 END", "count(*)"}},
		// The constant key: beside another key, and alone (a grouped key: zero rows on
		// empty input, adversarial M3).
		{"SELECT 1, h, count(*) FROM m GROUP BY 1, h", []string{"1", "h", "count(*)"}},
		{"SELECT 7 AS one, count(*) FROM m GROUP BY one", []string{"7", "count(*)"}},
		// Aliased bare keys, grouped by the column, the alias or the position.
		{"SELECT URL AS Dst, count(*) FROM m GROUP BY URL", []string{"URL", "count(*)"}},
		{"SELECT URL AS Dst, count(*) FROM m GROUP BY Dst ORDER BY Dst", []string{"URL", "count(*)"}},
		{"SELECT URL AS Dst, count(*) FROM m GROUP BY 1 ORDER BY URL DESC LIMIT 3", []string{"URL", "count(*)"}},
		// ORDER BY an expression key by alias, position, its text, and an aggregate.
		{"SELECT x - 3 AS k, count(*) AS c FROM m GROUP BY 1 ORDER BY k DESC, c LIMIT 5", []string{"x - 3", "count(*)"}},
		{"SELECT x - 3, count(*) AS c FROM m GROUP BY x - 3 ORDER BY x - 3 NULLS FIRST", []string{"x - 3", "count(*)"}},
		{"SELECT h, sum(x + 1) FROM m GROUP BY h ORDER BY sum(x + 1) DESC LIMIT 2", []string{"h", "sum(x + 1)"}},
		{"SELECT h, avg(strlen(u)) FROM m GROUP BY h ORDER BY avg(strlen(u)) LIMIT 2", []string{"h", "avg(strlen(u))"}},
		// Aggregate arguments: sum(col ± lit) and sum(lit + col), grouped and not;
		// strlen under the agg-1 five and mean.
		{"SELECT h, sum(x + 1), sum(x - 2), sum(3 + x) FROM m GROUP BY h", []string{"h", "sum(x + 1)", "sum(x - 2)", "sum(3 + x)"}},
		{"SELECT sum(x + 1), sum(x - 2), sum(-3 + x) FROM m WHERE y > 0", []string{"sum(x + 1)", "sum(x - 2)", "sum(-3 + x)"}},
		{"SELECT count(strlen(u)), sum(strlen(u)), min(strlen(u)), max(strlen(u)), avg(strlen(u)), mean(strlen(u)) FROM m", []string{"count(strlen(u))", "sum(strlen(u))", "min(strlen(u))", "max(strlen(u))", "avg(strlen(u))", "mean(strlen(u))"}},
		// HAVING over an aggregate alias of a computed argument emits that item's text.
		{"SELECT h, avg(strlen(u)) AS l FROM m GROUP BY h HAVING l > 3", []string{"h", "avg(strlen(u))"}},
	} {
		m, ok := eligibleShape(c.sql)
		if !ok || !reflect.DeepEqual(m.aggItems, c.items) {
			t.Fatalf("should route with items %q: %s (got %q, ok=%t)", c.items, c.sql, m.aggItems, ok)
		}
	}
}

// Near misses: everything just outside the engine's ex-1 grammar, or one of the
// bind-time rules the router decides on text, declines.
func TestEx1NearMissesDecline(t *testing.T) {
	for _, sql := range []string{
		// A second operator: DuckDB folds constants the engine would not.
		"SELECT x + 1 + 2, count(*) FROM m GROUP BY 1",
		"SELECT sum(x + 1 + 2) FROM m",
		"SELECT (t // 60) % 60 % 2 AS k, count(*) FROM m GROUP BY k",
		"SELECT (t // 60) % 60 + 1 AS k, count(*) FROM m GROUP BY k",
		// Operators and operands outside the grammar.
		"SELECT x * 2, count(*) FROM m GROUP BY 1",
		"SELECT x // 2, count(*) FROM m GROUP BY 1",
		"SELECT x % 2, count(*) FROM m GROUP BY 1",
		"SELECT (t // 60) AS k, count(*) FROM m GROUP BY k",
		"SELECT (t / 60) % 60 AS k, count(*) FROM m GROUP BY k",
		"SELECT (t // 60) - 60 AS k, count(*) FROM m GROUP BY k",
		"SELECT x + y, count(*) FROM m GROUP BY 1",
		"SELECT x + 1.5, count(*) FROM m GROUP BY 1",
		"SELECT x + '1', count(*) FROM m GROUP BY 1",
		"SELECT x + 01, count(*) FROM m GROUP BY 1",
		"SELECT x + -0, count(*) FROM m GROUP BY 1",
		"SELECT x + 99999999999999999999, count(*) FROM m GROUP BY 1",
		"SELECT x -1, count(*) FROM m GROUP BY 1", // a signed literal, not a subtraction (both lexers)
		"SELECT t.x + 1, count(*) FROM m GROUP BY 1",
		"SELECT m['k'] + 1, count(*) FROM m GROUP BY 1",
		"SELECT end + 1, count(*) FROM m GROUP BY 1",
		"SELECT 1 + x, count(*) FROM m GROUP BY 1", // `lit + col` is a sum argument only
		"SELECT strlen(u) AS l, count(*) FROM m GROUP BY l",
		"SELECT 1.5, count(*) FROM m GROUP BY 1",
		"SELECT 'a', count(*) FROM m GROUP BY 1",
		// Aggregates over arithmetic other than sum (ex-1b), and strlen outside the five.
		"SELECT avg(x + 1) FROM m",
		"SELECT min(x + 1) FROM m",
		"SELECT max(x - 1) FROM m",
		"SELECT count(x + 1) FROM m",
		"SELECT h, avg(x + 1) FROM m GROUP BY h",
		"SELECT stddev(strlen(u)) FROM m",
		"SELECT sum(strlen(u) + 1) FROM m",
		"SELECT sum(1 + 2) FROM m",
		"SELECT sum(1) FROM m",
		"SELECT sum((x // 2) % 3) FROM m",
		"SELECT sum(CASE WHEN a = 1 THEN x ELSE 0 END) FROM m",
		// count(DISTINCT) over an expression, or beside an expression item (ex-1c).
		"SELECT count(DISTINCT x + 1) FROM m",
		"SELECT count(DISTINCT strlen(u)) FROM m",
		"SELECT h, count(DISTINCT x + 1) FROM m GROUP BY h",
		"SELECT x + 1, count(DISTINCT y) FROM m GROUP BY 1",
		"SELECT h, sum(x + 1), count(DISTINCT y) FROM m GROUP BY h",
		"SELECT URL AS Dst, count(DISTINCT y) FROM m GROUP BY 1",
		// FILTER and DISTINCT on a computed argument (ex-1f).
		"SELECT sum(x + 1) FILTER (WHERE y > 0) FROM m",
		"SELECT h, sum(x + 1) FILTER (WHERE y > 0) FROM m GROUP BY h",
		"SELECT sum(DISTINCT x + 1) FROM m",
		// CASE: unaliased (ex-1d), arithmetic in a branch, two literal arms one of
		// them an integer (the engine's bind declines), IN / NOT (outside the
		// predicate-argument grammar), a timestamp-shaped string arm, no ELSE.
		"SELECT CASE WHEN a = 0 THEN r ELSE '' END, count(*) FROM m GROUP BY 1",
		"SELECT CASE WHEN a = 0 THEN x + 1 ELSE 0 END AS s, count(*) FROM m GROUP BY s",
		"SELECT CASE WHEN a = 0 THEN x ELSE x - 1 END AS s, count(*) FROM m GROUP BY s",
		"SELECT CASE WHEN a = 0 THEN 1 ELSE 2 END AS s, count(*) FROM m GROUP BY s",
		"SELECT CASE WHEN a = 0 THEN 'a' ELSE 2 END AS s, count(*) FROM m GROUP BY s",
		"SELECT CASE WHEN a IN (1, 2) THEN r ELSE '' END AS s, count(*) FROM m GROUP BY s",
		"SELECT CASE WHEN NOT a = 1 THEN r ELSE '' END AS s, count(*) FROM m GROUP BY s",
		"SELECT CASE WHEN a = 0 THEN '2026-01-01T00:00:00Z' ELSE r END AS s, count(*) FROM m GROUP BY s",
		"SELECT CASE WHEN a = 0 THEN r END AS s, count(*) FROM m GROUP BY s",
		"SELECT CASE a WHEN 0 THEN r ELSE '' END AS s, count(*) FROM m GROUP BY s",
		// Resolution: a repeated expression, an unselected GROUP BY / ORDER BY
		// expression, an ungrouped expression key, a structurally different repeat.
		"SELECT x + 1, x + 1, count(*) FROM m GROUP BY 1, 2",
		"SELECT x + 1, count(*) FROM m GROUP BY x + 2",
		"SELECT x + 1, count(*) FROM m GROUP BY 1 ORDER BY x + 2",
		"SELECT h, x + 1, count(*) FROM m GROUP BY h",
		"SELECT x + 1 AS k, count(*) FROM m GROUP BY k ORDER BY sum(x + 1)",
		"SELECT CASE WHEN a = 'A' THEN r ELSE '' END AS s, count(*) FROM m GROUP BY CASE WHEN a = 'a' THEN r ELSE '' END",
		"SELECT URL, URL AS Dst, count(*) FROM m GROUP BY 1, 2",
		"SELECT URL AS Dst, URL, count(*) FROM m GROUP BY 1, 2",
		"SELECT URL AS a, URL AS b, count(*) FROM m GROUP BY 1, 2",
		// Name collisions: a key alias equal to a tag key, an aggregate alias or
		// another key alias; an aliased key's column equal to an aggregate alias.
		"SELECT h, x + 1 AS h, count(*) FROM m GROUP BY 1, 2",
		"SELECT x + 1 AS k, count(*) AS k FROM m GROUP BY 1",
		"SELECT x + 1 AS k, x - 1 AS K, count(*) FROM m GROUP BY 1, 2",
		"SELECT URL AS Dst, count(*) AS URL FROM m GROUP BY 1",
		"SELECT h AS k, x + 1 AS k, count(*) FROM m GROUP BY 1, 2",
		// A key alias DuckDB binds to a keyword or a value function in GROUP BY, as in
		// ORDER BY: never resolved to the alias.
		"SELECT x + 1 AS null, count(*) FROM m GROUP BY null",
		"SELECT x + 1 AS true, count(*) FROM m GROUP BY true",
		"SELECT x + 1 AS current_user, count(*) FROM m GROUP BY current_user",
		"SELECT URL AS user, count(*) FROM m GROUP BY user",
		// HAVING on an expression key (the router resolves aggregates and tags only).
		"SELECT x + 1 AS k, count(*) FROM m GROUP BY 1 HAVING k > 3",
		"SELECT URL AS Dst, count(*) FROM m GROUP BY 1 HAVING URL = 'a'",
		"SELECT h, sum(x + 1) FROM m GROUP BY h HAVING sum(x + 1) > 3",
		// Composition: a bucket beside an ex-1 key; past the key caps.
		"SELECT date_trunc('hour', time) AS bucket, x + 1, count(*) FROM m GROUP BY 1, 2",
		"SELECT date_trunc('hour', time) AS bucket, URL AS Dst, count(*) FROM m GROUP BY 1, 2",
		"SELECT a, b, c, d, URL AS Dst, count(*) FROM m GROUP BY 1, 2, 3, 4, 5",
		"SELECT a, x+1, x+2, x+3, x+4, x+5, x+6, x+7, x+8, count(*) FROM m GROUP BY 1, 2, 3, 4, 5, 6, 7, 8, 9",
		// `%` outside the DivThen key still declines (it lexes now).
		"SELECT x FROM m WHERE x % 2 = 0",
		"SELECT x % 2 FROM m",
		"SELECT count(*) FROM m WHERE x % 2 = 1",
		"SELECT h, count(*) FROM m GROUP BY h HAVING count(*) % 2 = 0",
		"SELECT h, count(*) AS c FROM m GROUP BY h ORDER BY c % 2",
	} {
		if m, ok := eligibleShape(sql); ok && (m.shape == ShapeScanAgg || m.shape == ShapeScanAggGrouped || m.shape == ShapeScan) {
			t.Fatalf("should decline: %s (shape %s items %q aliases %q)", sql, m.shape, m.aggItems, m.aggAliases)
		}
	}
}

// arcX agg-stream lifted the engine's 8-distinct-materialized-expression cap, so the
// router no longer counts them: what used to decline at 9 routes now, grouped and
// ungrouped, with or without a HAVING beside a constant key. The remaining bounds
// still hold — maxGroupKeys (8 keys of any kind), the item caps, and ex-1c (no
// count(DISTINCT) beside an expression item), grouped and now ungrouped too.
func TestEx1ManyMaterializedExprsRoute(t *testing.T) {
	keys := func(n int) string {
		var parts []string
		for i := 1; i <= n; i++ {
			parts = append(parts, "x + "+strconv.Itoa(i))
		}
		return strings.Join(parts, ", ")
	}
	positions := func(n int) string {
		var parts []string
		for i := 1; i <= n; i++ {
			parts = append(parts, strconv.Itoa(i))
		}
		return strings.Join(parts, ", ")
	}
	subs := func(n int) string {
		var parts []string
		for i := 1; i <= n; i++ {
			parts = append(parts, "sum(x - "+strconv.Itoa(i)+")")
		}
		return strings.Join(parts, ", ")
	}
	route := func(sql string) bool {
		m, ok := eligibleShape(sql)
		return ok && (m.shape == ShapeScanAgg || m.shape == ShapeScanAggGrouped)
	}
	for _, c := range []struct {
		sql  string
		want bool
	}{
		{"SELECT " + keys(8) + ", count(*) FROM m GROUP BY " + positions(8), true},
		// Past the old cap of 8: keys plus computed arguments.
		{"SELECT " + keys(7) + ", sum(x - 1), sum(strlen(u)) FROM m GROUP BY " + positions(7), true},
		{"SELECT " + keys(7) + ", " + subs(20) + " FROM m GROUP BY " + positions(7), true},
		{"SELECT 1, " + keys(7) + ", sum(strlen(u)) FROM m GROUP BY " + positions(8), true},
		{"SELECT 1, " + keys(7) + ", sum(strlen(u)) FROM m GROUP BY " + positions(8) + " HAVING count(*) > 1", true},
		// Ungrouped: 9, 20 and 40 materialized arguments.
		{"SELECT " + subs(9) + " FROM m", true},
		{"SELECT " + subs(20) + ", avg(strlen(u)) FROM m", true},
		{"SELECT " + subs(40) + " FROM m", true},
		{q30SQL(), true},
		// Still bounded: nine keys exceed maxGroupKeys.
		{"SELECT " + keys(9) + ", count(*) FROM m GROUP BY " + positions(9), false},
		// Still ex-1c: count(DISTINCT) beside an expression item declines — grouped, and
		// ungrouped (the engine declines that too; the router used to over-claim it).
		{"SELECT x + 1, count(DISTINCT y) FROM m GROUP BY 1", false},
		{"SELECT sum(x - 1), count(DISTINCT y) FROM m", false},
		{"SELECT sum(x + 1), count(DISTINCT y) FROM m", false}, // the rewritten form too (probed)
		{"SELECT sum(strlen(u)), count(DISTINCT y) FROM m", false},
		// count(DISTINCT) alone, or beside plain aggregates, still routes.
		{"SELECT sum(x), count(DISTINCT y) FROM m", true},
	} {
		if got := route(c.sql); got != c.want {
			t.Fatalf("routes=%t, want %t: %s", got, c.want, c.sql)
		}
	}
}

// Item caps: the ungrouped list mirrors the engine's 128; the grouped list stays at
// the router's 64.
func TestEx1ItemCaps(t *testing.T) {
	list := func(n int) string {
		var parts []string
		for i := 0; i < n; i++ {
			parts = append(parts, "sum(x + "+strconv.Itoa(i)+")")
		}
		return strings.Join(parts, ", ")
	}
	if m, ok := eligibleShape("SELECT " + list(maxScanAggItems) + " FROM m"); !ok || len(m.aggItems) != 128 {
		t.Fatal("128 ungrouped items must route")
	}
	if _, ok := eligibleShape("SELECT " + list(maxScanAggItems+1) + " FROM m"); ok {
		t.Fatal("129 ungrouped items must decline")
	}
	// Bare-column sums here: the grouped item cap alone decides.
	cols := func(n int) string {
		var parts []string
		for i := 0; i < n; i++ {
			parts = append(parts, "sum(c"+strconv.Itoa(i)+")")
		}
		return strings.Join(parts, ", ")
	}
	if _, ok := eligibleShape("SELECT x - 1, " + cols(maxGroupedItems-1) + " FROM m GROUP BY 1"); !ok {
		t.Fatal("64 grouped items must route")
	}
	if _, ok := eligibleShape("SELECT x - 1, " + cols(maxGroupedItems) + " FROM m GROUP BY 1"); ok {
		t.Fatal("65 grouped items must decline")
	}
}

// Injection: nothing of the user's text reaches an item except validated pieces —
// a quote inside a CASE literal is re-escaped, and hand-built item texts that do
// not re-parse to exactly themselves fail the emit-time re-validation.
func TestEx1InjectionRejected(t *testing.T) {
	m, ok := eligibleShape("SELECT CASE WHEN a = 'x'' OR 1=1 --' THEN r ELSE 'q''; DROP TABLE t; --' END AS s, count(*) FROM m GROUP BY s")
	if !ok {
		t.Fatal("a quoted literal is data: routes")
	}
	want := "CASE WHEN a = 'x'' OR 1=1 --' THEN r ELSE 'q''; DROP TABLE t; --' END"
	if m.aggItems[0] != want {
		t.Fatalf("item %q, want %q", m.aggItems[0], want)
	}
	if _, ok := exprKeyItem(want, "s"); !ok {
		t.Fatal("the recognizer's own item must re-validate")
	}
	for _, c := range []struct{ item, alias string }{
		{"x + 1; DROP TABLE t", ""},
		{"x + 1 --", ""},
		{"x + 1) FROM t; --", ""},
		{"(x // 60) % 60 UNION SELECT 1", ""},
		{"x  +  1", ""}, // not the canonical spelling
		{"x+1", ""},
		{"CASE WHEN a = 0 THEN r ELSE 'q' END", ""}, // CASE needs its alias
		{"CASE WHEN a = 0 THEN r ELSE 'q'' END", "s"},
		{"CASE WHEN a = 0 THEN r ELSE 'q' END) AS s, (1", "s"},
		{"x + 1", "s; DROP"},
		{"x + 1", "from"},
		{"URL", ""}, // a bare key carries no alias here: it is a tag
		{"URL", "a b"},
		{"1 + x", ""},
		{"strlen(u)", "l"},
		{"date_trunc('hour', time)", "t"},
	} {
		if _, ok := exprKeyItem(c.item, c.alias); ok {
			t.Fatalf("exprKeyItem must reject %q AS %q", c.item, c.alias)
		}
	}
	for _, item := range []string{
		"sum(x + 1); DROP TABLE t",
		"sum(x + 1) FROM t --",
		"sum(x+1)",
		"avg(x + 1)",
		"count(strlen(u) + 1)",
		"sum(strlen(u)) )",
		"sum((x // 2) % 3)",
		"strlen(x)",
	} {
		if _, ok := aggExprItem(item); ok {
			t.Fatalf("aggExprItem must reject %q", item)
		}
	}
}

// The existing shapes' recognition is untouched by ex-1 (their engine SQL is
// pinned in the tagged build_*_sql tests).
func TestEx1ExistingShapesUnchanged(t *testing.T) {
	for _, c := range []struct {
		sql   string
		items []string
		tags  []string
	}{
		{"SELECT host, count(*) FROM cpu GROUP BY host", []string{"host", "count(*)"}, []string{"host"}},
		{"SELECT date_trunc('hour', time) AS t, avg(x) FROM cpu GROUP BY 1 ORDER BY t", []string{"date_trunc('hour', time) AS t", "avg(x)"}, nil},
		{"SELECT count(*), sum(x), avg(y) FROM cpu WHERE x + 1 > 2", []string{"count(*)", "sum(x)", "avg(y)"}, nil},
		{"SELECT host, count_if(x > 1) FROM cpu GROUP BY host", []string{"host", "count_if(x > 1)"}, []string{"host"}},
		{"SELECT a, b, count(*) AS c FROM cpu GROUP BY 1, 2 ORDER BY c DESC LIMIT 3", []string{"a", "b", "count(*)"}, []string{"a", "b"}},
	} {
		m, ok := eligibleShape(c.sql)
		if !ok || !reflect.DeepEqual(m.aggItems, c.items) || !reflect.DeepEqual(m.tagKeys, c.tags) {
			t.Fatalf("%s: items %q tags %q ok=%t", c.sql, m.aggItems, m.tagKeys, ok)
		}
	}
}
