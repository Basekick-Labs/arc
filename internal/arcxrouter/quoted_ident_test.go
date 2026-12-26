package arcxrouter

import (
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// qi-1: double-quoted identifiers, as grafana-arc-datasource's visual query builder
// writes every name. gfB is its $__timeGroup item, gfQW its quoted-free time filter.
const (
	gfB  = `to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS "time"`
	gfQW = `(time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-02T00:00:00Z'`
)

// gfBuilder: the builder's real expansions (the plugin's own ApplyMacros), RAW00 its
// default panel, and the builder's other aggregate and filter choices. route says
// whether qi-1 routes it; the declines name what keeps them on DuckDB.
var gfBuilder = []struct {
	name, q string
	route   bool
}{
	{"RAW00 default panel", `SELECT ` + gfB + `, "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY 1`, true},
	{"RAW02 raw scan", `SELECT time, "host", "usage_idle" FROM "cpu" WHERE ` + gfQW + ` ORDER BY time ASC`, true},
	{"RAW03 log panel", `SELECT time, "note" FROM "cpu" WHERE ` + gfQW + ` ORDER BY time DESC LIMIT 1000`, true},
	{"RAW04 hourly sum", `SELECT to_timestamp((epoch_ns(time) // 1000000000 // 3600) * 3600) AS "time", sum("v") AS "sum" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1 DESC`, true},
	{"RAW05 by tag", `SELECT "host", avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1`, true},
	{"RAW06 count", `SELECT count(*) AS "count" FROM "cpu" WHERE ` + gfQW, true},
	{"RAW07 tag filters", `SELECT avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND "host" = 'a' AND "region" = 'eu'`, true},
	{"SUBSEC", `SELECT to_timestamp((epoch_ns(time) // 1000000000 // 1) * 1) AS "time", avg(v) AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, true},
	{"RAW00 offset literals (non-UTC host)", `SELECT ` + gfB + `, "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE (time) >= '2024-01-01T01:00:00+01:00' AND (time) < '2024-01-02T01:00:00+01:00' GROUP BY 1, 2 ORDER BY 1`, true},
	{"median", `SELECT ` + gfB + `, median("v") AS "median" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, true},
	{"first", `SELECT ` + gfB + `, arg_min("v", time) AS "first" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, true},
	{"last", `SELECT ` + gfB + `, arg_max("v", time) AS "last" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, true},
	{"stddev", `SELECT ` + gfB + `, stddev_samp("v") AS "stddev" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, true},
	{"count(DISTINCT)", `SELECT ` + gfB + `, count(DISTINCT "host") AS "count_distinct" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, true},
	{"count(col)", `SELECT ` + gfB + `, count("v") AS "count" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, true},
	{"max and min", `SELECT ` + gfB + `, max("v") AS "max", min("v") AS "min" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, true},
	{"IS NULL", `SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND "host" IS NULL GROUP BY 1 ORDER BY 1`, true},
	{"!= OR IS NULL", `SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND ("host" != 'a' OR "host" IS NULL) GROUP BY 1 ORDER BY 1`, true},
	{"NOT LIKE OR IS NULL", `SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND ("host" NOT LIKE 'a%' OR "host" IS NULL) GROUP BY 1 ORDER BY 1`, true},
	{"numeric filter", `SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND "v" > 5 GROUP BY 1 ORDER BY 1`, true},
	{"IN filter", `SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND "host" IN ('a','b') GROUP BY 1 ORDER BY 1`, true},
	{"two tags, no bucket", `SELECT "host", "region", avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2`, true},
	// mt-1: the builder's multi-series default, a bucket and two tags.
	{"RAW01 bucket + 2 tags", `SELECT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS "time", "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 1`, true},
	{"hyphenated measurement", `SELECT ` + gfB + `, avg("v") AS "mean" FROM "rocket-01" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, true},
	// dt-1: the template-variable query (the tag-value dropdown).
	{"RAW08 DISTINCT", `SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE ` + gfQW + ` AND "region" = 'eu' ORDER BY 1 LIMIT 101`, true},

	// Still on DuckDB (the qi-1 ledger).
	{"spread", `SELECT ` + gfB + `, max("v") - min("v") AS "spread" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, false},
	{"percentile", `SELECT ` + gfB + `, quantile_cont("v", 95 / 100.0) AS "percentile" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, false},
	{"regexp_matches", `SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND regexp_matches("host", 'a.*') GROUP BY 1 ORDER BY 1`, false},
	{"coalesce(NOT IN)", `SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND coalesce("host" NOT IN ('a'), true) GROUP BY 1 ORDER BY 1`, false},
	{"timezone() bucket", `SELECT timezone('Europe/Madrid', date_trunc('day', timezone('Europe/Madrid', time))) AS "time", avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, false},
	{"alias with a space (qi-2)", `SELECT ` + gfB + `, avg("v") AS "CPU idle" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, false},
	{"hyphenated field (qi-2)", `SELECT ` + gfB + `, avg("disk-free") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, false},
	{"dotted field (qi-2)", `SELECT ` + gfB + `, avg("cpu.idle") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, false},
	{"Unicode field (qi-2)", `SELECT time, "ümlaut" FROM "cpu" WHERE ` + gfQW + ` ORDER BY time LIMIT 5`, false},
}

// dequote is q with its double quotes dropped: the bare spelling of a query whose
// quoted names are all plain identifiers.
func dequote(q string) string { return strings.ReplaceAll(q, `"`, "") }

// The builder's routed forms match exactly what their bare spelling matches: the
// same matchResult, so the same Decision and the same engine SQL. RAW00, the
// builder's default panel, is the milestone.
func TestQuotedBuilderExpansions(t *testing.T) {
	for _, b := range gfBuilder {
		m, ok := eligibleShape(b.q)
		if ok != b.route {
			t.Errorf("%s: routed=%v, want %v: %s", b.name, ok, b.route, b.q)
			continue
		}
		if !ok {
			continue
		}
		bm, bok := eligibleShape(dequote(b.q))
		if b.name == "hyphenated measurement" {
			// No bare spelling exists: compare with the same query over `cpu`.
			bm, bok = eligibleShape(strings.Replace(dequote(b.q), "rocket-01", "cpu", 1))
			bm.measurement = "rocket-01"
		}
		if !bok || !reflect.DeepEqual(m, bm) {
			t.Errorf("%s: quoted and bare differ:\n quoted %#v\n bare   %#v", b.name, m, bm)
		}
	}
	if m, ok := eligibleShape(gfBuilder[0].q); !ok || m.shape != ShapeScanAggGrouped || m.bucketAlias != "time" ||
		!reflect.DeepEqual(m.tagKeys, []string{"host"}) || m.aggAliases[2] != "mean" {
		t.Errorf("RAW00 must route as the bucket + tag grouped shape: %#v", m)
	}
}

// Names DuckDB binds the same quoted or not route as their bare spelling, in every
// name position: keyword-named columns, a quoted alias referenced in another case,
// a quoted name in another case than the stored column, a column named timezone,
// a parenthesized quoted column, a quoted time column against now().
func TestQuotedNamesRouteAsTheirBareSpelling(t *testing.T) {
	pin := time.Date(2024, 1, 1, 12, 30, 0, 0, time.UTC)
	for _, q := range []string{
		`SELECT "time", "value", "count", "type", "user" FROM "cpu" WHERE "value" > 1 AND "type" = 'x' ORDER BY "time" DESC LIMIT 5`,
		`SELECT "type", count("value") AS "count", sum("count") AS "sum" FROM cpu GROUP BY "type" ORDER BY "count" DESC`,
		`SELECT avg("value") AS "Mean" FROM cpu`,
		`SELECT "host", avg("v") AS "Mean" FROM cpu GROUP BY "host" ORDER BY "mean"`,
		`SELECT "host", avg("v") AS "Mean" FROM cpu GROUP BY 1 HAVING "MEAN" > 2 ORDER BY "Host"`,
		`SELECT "HOST", "Usage_Idle" FROM cpu WHERE "HOST" = 'a'`,
		`SELECT "timezone" FROM cpu`,
		`SELECT "timezone", count(*) FROM cpu GROUP BY "timezone"`,
		`SELECT time, v FROM cpu WHERE ("time") >= '2024-01-01T00:00:00Z' AND ("host") = 'a'`,
		`SELECT time, v FROM cpu WHERE "time" >= now() - INTERVAL '1 hour' ORDER BY time`,
		`SELECT count(DISTINCT "host") FROM cpu`,
		`SELECT min("v") AS "first" FROM cpu`,
		`SELECT count("v") FROM "cpu"`,
		`SELECT count(*) AS "n" FROM "cpu"`,
		`SELECT date_trunc('month', "time"), count(*) FROM "cpu" WHERE "time" >= '2024-01-01T00:00:00Z' GROUP BY 1`,
		`SELECT date_trunc('hour', time) AS "b", avg("v") FROM cpu GROUP BY 1 ORDER BY "b"`,
		`SELECT "v" + 1 AS "w", count(*) FROM cpu GROUP BY 1`,
		`SELECT count_if("ok"), bool_and("ok") FROM cpu WHERE "v" BETWEEN 1 AND 2`,
		`SELECT count_if("v" > 1 AND "host" IS NOT NULL) FROM cpu`,
		`SELECT quantile_cont("v", 0.5), corr("v", "w") FROM cpu`,
		`SELECT length("host"), substr("host", 1, 2), starts_with("host", 'a') FROM cpu`,
		`SELECT "tags"['k'] FROM cpu WHERE "tags"['k'] = 'v'`,
		`SELECT time, v FROM cpu WHERE "v" * 2 + 1 > 5`,
		`SELECT "host", max("v") FROM cpu GROUP BY "host" HAVING max("v") > 1 ORDER BY max("v") DESC NULLS FIRST LIMIT 3`,
	} {
		m, ok := eligibleShapeAt(q, pin)
		bm, bok := eligibleShapeAt(dequote(q), pin)
		if !bok {
			t.Fatalf("the bare spelling must route (the case is vacuous): %s", dequote(q))
		}
		if !ok || !reflect.DeepEqual(m, bm) {
			t.Errorf("%s: ok=%v, differs from the bare spelling:\n quoted %#v\n bare   %#v", q, ok, m, bm)
		}
	}
}

// A quoted word is an identifier to DuckDB, never grammar and never a function name:
// each of these is a DuckDB Parser Error, a call the router must not substitute or
// recognize, or a name the engine cannot be handed unquoted. All decline, though
// most of their bare spellings route.
func TestQuotedWordsAreNeverGrammarOrFunctions(t *testing.T) {
	pin := time.Date(2024, 1, 1, 12, 30, 0, 0, time.UTC)
	for _, q := range []string{
		// Grammar words.
		`SELECT "host", avg("v") FROM cpu GROUP BY 1 ORDER BY 2 DESC "nulls" "last"`,
		`SELECT "host", avg("v") FROM cpu GROUP BY 1 ORDER BY 2 DESC NULLS "first"`,
		`SELECT "host", avg("v") FROM cpu GROUP BY 1 ORDER BY 2 "desc"`,
		`SELECT time, v FROM cpu WHERE v "between" 1 AND 2`,
		`SELECT time, v FROM cpu WHERE v BETWEEN 1 "and" 2`,
		`SELECT time, v FROM cpu WHERE v > 1 "and" v < 2`,
		`SELECT "host", avg("v") FROM cpu GROUP BY 1 HAVING avg("v") "between" 1 AND 2`,
		`SELECT "host", avg("v") FROM cpu GROUP BY 1 HAVING "not" avg("v") > 1`,
		`SELECT time, v FROM cpu WHERE host "like" 'a%'`,
		`SELECT time, v FROM cpu WHERE host NOT "like" 'a%'`,
		`SELECT time, v FROM cpu WHERE host LIKE 'a%' "escape" '!'`,
		`SELECT time, v FROM cpu WHERE host "is" NULL`,
		`SELECT time, v FROM cpu WHERE host IS "not" NULL`,
		`SELECT time, v FROM cpu WHERE host "in" ('a')`,
		`SELECT count(*) "as" n FROM cpu`,
		`SELECT "select" FROM cpu`,
		`SELECT count(*) FROM cpu "where" v > 1`,
		`SELECT "host", count(*) FROM cpu "group" BY 1`,
		`SELECT "host", count(*) FROM cpu GROUP "by" 1`,
		`SELECT time, v FROM cpu ORDER BY time "limit" 5`,
		`SELECT "host", count(*) FROM cpu GROUP BY 1 LIMIT 5 "offset" 1`,
		`SELECT "host", count(*) FROM cpu GROUP BY 1 LIMIT 5 OFFSET 1 "rows"`,
		`SELECT count(DISTINCT "distinct") FROM cpu`,
		`SELECT time, v FROM cpu WHERE time >= now() - "interval" '1 hour'`,
		`SELECT time, v FROM cpu WHERE time >= now() - INTERVAL 1 "hour"`,
		// Function names.
		`SELECT time, v FROM cpu WHERE time >= "now"() - INTERVAL '1 hour'`,
		`SELECT time, v FROM cpu WHERE time >= "now"()`,
		`SELECT "count"(*) FROM cpu`,
		`SELECT "count"("v") FROM cpu`,
		`SELECT "avg"("v") FROM cpu`,
		`SELECT "sum"("v"), count(*) FROM cpu WHERE v > 1`,
		`SELECT "host", "max"("v") FROM cpu GROUP BY 1`,
		`SELECT "host", max("v") FROM cpu GROUP BY 1 HAVING "max"("v") > 1`,
		`SELECT "host", max("v") FROM cpu GROUP BY 1 ORDER BY "max"("v")`,
		`SELECT "date_trunc"('hour', time), count(*) FROM cpu GROUP BY 1`,
		`SELECT "date_trunc"('hour', time) AS b, avg(v) FROM cpu GROUP BY 1`,
		`SELECT "to_timestamp"((epoch_ns(time) // 1000000000 // 60) * 60) AS "time", avg(v) FROM cpu GROUP BY 1`,
		`SELECT to_timestamp(("epoch_ns"(time) // 1000000000 // 60) * 60) AS "time", avg(v) FROM cpu GROUP BY 1`,
		`SELECT "length"("host") FROM cpu`,
		`SELECT "median"("v") FROM cpu`,
		`SELECT "quantile_cont"("v", 0.5) FROM cpu`,
		`SELECT "arg_max"("v", time) FROM cpu`,
		`SELECT "count_if"("v" > 1) FROM cpu`,
		`SELECT "strlen"("host") AS l, count(*) FROM cpu GROUP BY 1`,
		`SELECT "timezone"('UTC', time) FROM cpu`,
		`SELECT current_setting("TimeZone")`,
		`SELECT count(*) FROM cpu WHERE "current_setting"('TimeZone') = 'UTC'`,
		// Names the engine cannot take unquoted, and malformed quoting.
		`SELECT "a b" FROM cpu`,
		`SELECT "x.y" FROM cpu`,
		`SELECT "q""t" FROM cpu`,
		`SELECT "" FROM cpu`,
		`SELECT "host FROM cpu`,
		`SELECT "host" FROM "cpu`,
		`SELECT "ümlaut" FROM cpu`,
		"SELECT \"a\x00b\" FROM cpu",
		`SELECT "1abc" FROM cpu`,
		`SELECT "disk-free" FROM cpu`,
		`SELECT time, v FROM cpu WHERE "rocket-01" = 'a'`,
		`SELECT time, v FROM cpu ORDER BY "a-b"`,
		`SELECT "mydb"."cpu" FROM cpu`,
		`SELECT count(*) FROM "mydb"."cpu"`,
		`SELECT count(*) FROM mydb."cpu"`,
	} {
		if m, ok := eligibleShapeAt(q, pin); ok {
			t.Errorf("should decline: %s (routed as %s)", q, m.shape)
		}
	}
}

// Every one of the 105 names DuckDB will not bind as a bare column (reserved and
// type_function keywords) is a column when quoted, and the engine has no quoted
// identifiers: quoted, each is unlexable, in a name position and after FROM.
func TestQuotedNonColumnKeywordsAreUnlexable(t *testing.T) {
	if n := len(duckdbNonColumnKeywords); n != 105 {
		t.Fatalf("duckdbNonColumnKeywords has %d names, the sweep proved 105", n)
	}
	kws := make([]string, 0, len(duckdbNonColumnKeywords))
	for kw := range duckdbNonColumnKeywords {
		kws = append(kws, kw)
	}
	sort.Strings(kws)
	for _, kw := range kws {
		for _, spelling := range []string{kw, strings.ToUpper(kw)} {
			for _, q := range []string{
				`SELECT "` + spelling + `" FROM cpu`,
				`SELECT count(*) FROM "` + spelling + `"`,
				`SELECT avg(v) AS "` + spelling + `" FROM cpu`,
			} {
				if _, ok := tokenize(q); ok {
					t.Errorf("lexed: %s", q)
				}
			}
		}
	}
}

// Quoting cannot smuggle bytes into the engine SQL: a name lexes only when it is a
// plain identifier (or, after FROM, an Arc measurement name), and everything else
// makes the query unlexable rather than being skipped or passed through.
func TestQuotedInjectionAttempts(t *testing.T) {
	for _, q := range []string{
		`SELECT "a"" OR 1=1 --" FROM cpu`,
		`SELECT "host"; DROP TABLE cpu; --" FROM cpu`,
		`SELECT "x"";DROP TABLE t;--" FROM cpu`,
		`SELECT "host" FROM "cpu""; DROP"`,
		`SELECT "host" FROM "cpu" WHERE "host" = 'a' OR "1"="1"`,
		`SELECT "host" FROM "../etc"`,
		`SELECT "host" FROM "cpu/../x"`,
		`SELECT "host" FROM "cpu' OR '1'='1"`,
		`SELECT "host" FROM "rocket-01; DROP"`,
		`SELECT "host" FROM "-rocket"`,
		`SELECT "host" FROM "rocket-"""`,
		`SELECT "host" FROM "__IDENT_0__"`,
		`SELECT "host" FROM "a__STR_1__-b"`,
		`SELECT "host" FROM "` + strings.Repeat("a", 129) + `"`,
		`SELECT "host" FROM "` + strings.Repeat("a", 64) + "-" + strings.Repeat("b", 64) + `"`,
		`SELECT "read_parquet"('/etc/passwd') FROM cpu`,
		`SELECT count(*) FROM "read_parquet"('/etc/passwd')`,
		`SELECT "host" FROM "cpu" -- "`,
		`SELECT "host" FROM "cpu" /* " */`,
		"SELECT \"host​\" FROM cpu",
		"SELECT \"ho\nst\" FROM cpu",
	} {
		if m, ok := eligibleShape(q); ok {
			t.Errorf("should decline: %q (routed as %s)", q, m.shape)
		}
	}
	// Whatever routes carries only bare names into the parts the builders emit.
	for _, b := range gfBuilder {
		if m, ok := eligibleShape(b.q); ok {
			for _, s := range append(append(append([]string{m.whereText, m.havingText, m.bucketCol, m.bucketAlias, m.col, m.aggAlias},
				m.cols...), m.aggItems...), append(m.aggAliases, m.tagKeys...)...) {
				if strings.Contains(s, `"`) {
					t.Errorf("%s: a quote reaches the emitted parts: %q", b.name, s)
				}
			}
		}
	}
}

// rt-1g's collapse treats a quoted column as the bare one, and so keeps its
// exceptions: `IS NOT ("unknown")` is not a parenthesized column.
func TestQuotedParenColumnKeepsTheIsNotException(t *testing.T) {
	for _, q := range []string{
		`SELECT time FROM cpu WHERE w IS NOT ("unknown") = true`,
		`SELECT time FROM cpu WHERE (("time")) >= '2024-01-01T00:00:00Z'`,
	} {
		toks, ok := tokenize(q)
		if !ok {
			t.Fatalf("lex: %s", q)
		}
		if got := collapseParenColumns(toks); len(got) != len(toks) {
			t.Errorf("%s: rewritten", q)
		}
	}
	toks, _ := tokenize(`SELECT time FROM cpu WHERE ("time") >= '2024-01-01T00:00:00Z'`)
	if got := collapseParenColumns(toks); len(got) != len(toks)-2 {
		t.Error(`("time") must collapse like (time)`)
	}
}

// The tokenizer's contract for a quoted name: de-quoted, `""` unescaped first, its
// own kind, the lowercased name for comparison; a hyphen only right after FROM.
func TestQuotedTokenLexing(t *testing.T) {
	toks, ok := tokenize(`SELECT "Host", "a_1" FROM "rocket-01" WHERE "v" > 1`)
	if !ok {
		t.Fatal("must lex")
	}
	want := []struct {
		i        int
		orig     string
		measOnly bool
	}{{1, "Host", false}, {3, "a_1", false}, {5, "rocket-01", true}, {7, "v", false}}
	for _, w := range want {
		tk := toks[w.i]
		if tk.kind != tokQuoted || tk.orig != w.orig || tk.lower != strings.ToLower(w.orig) || tk.measOnly != w.measOnly {
			t.Errorf("token %d: %#v, want quoted %q measOnly=%v", w.i, tk, w.orig, w.measOnly)
		}
	}
	if isNameTok(toks[5]) || !isMeasTok(toks[5]) {
		t.Error("a hyphenated token is a measurement name only")
	}
	// `""` unescapes before the grammar check: `"a""b"` is the name a"b, refused.
	if _, ok := tokenize(`SELECT "a""b" FROM cpu`); ok {
		t.Error(`"a""b" must not lex`)
	}
	// The FROM context is the keyword only: a quoted "from" is no keyword, and is one
	// of the 105 anyway.
	if _, ok := tokenize(`SELECT x "from" "rocket-01"`); ok {
		t.Error(`a hyphen after a quoted "from" must not lex`)
	}
	if _, ok := tokenize(`SELECT a FROM cpu WHERE b IS DISTINCT FROM "rocket-01"`); !ok {
		t.Error("after any FROM keyword a measurement name lexes (the matchers then refuse it there)")
	}
	if _, ok := eligibleShape(`SELECT a FROM cpu WHERE b IS DISTINCT FROM "rocket-01"`); ok {
		t.Error("a measurement-only token outside the measurement position must decline")
	}
}

// The measurement position resolves as Arc's own rewrite and RBAC do: a quoted name
// is the measurement under its real spelling, a hyphenated one included, against
// the x-arc-database header; the database part stays strict.
func TestQuotedMeasurementResolves(t *testing.T) {
	for _, c := range []struct {
		q, header, db, meas string
	}{
		{`SELECT count(*) FROM "cpu"`, "mydb", "mydb", "cpu"},
		{`SELECT count(*) FROM "CPU"`, "mydb", "mydb", "CPU"},
		{`SELECT count(*) FROM "rocket-01"`, "mydb", "mydb", "rocket-01"},
		{`SELECT count(*) FROM "rocket-01"`, "", "default", "rocket-01"},
		{`SELECT "host", avg("v") FROM "rocket-01" GROUP BY 1`, "mydb", "mydb", "rocket-01"},
		{`SELECT time, "v" FROM "a-b-c" WHERE "v" > 1 ORDER BY time`, "mydb", "mydb", "a-b-c"},
	} {
		m, ok := eligibleShape(c.q)
		db, meas, rok := resolveMeasurementToken(m.measurement, c.header)
		if !ok || !rok || db != c.db || meas != c.meas {
			t.Errorf("%s (header %q): routed=%v resolved=%v (%s, %s), want (%s, %s)", c.q, c.header, ok, rok, db, meas, c.db, c.meas)
		}
	}
	for _, c := range []struct{ tok, header string }{
		{"rocket-01", "my-db"},                   // the header is never widened
		{"my-db.cpu", ""},                        // unreachable from the tokenizer; still refused
		{"mydb.rocket-01", ""},                   // a hyphen only in the bare form
		{"-rocket", "mydb"},                      // Arc's validateIdentifier: a letter or _ first
		{"a__IDENT_0__-b", "mydb"},               // a mask placeholder
		{strings.Repeat("a", 127) + "-", "mydb"}, // 128 chars is the most Arc resolves
	} {
		_, _, ok := resolveMeasurementToken(c.tok, c.header)
		if want := c.tok == strings.Repeat("a", 127)+"-"; ok != want {
			t.Errorf("resolveMeasurementToken(%q, %q) ok=%v, want %v", c.tok, c.header, ok, want)
		}
	}
	if _, _, ok := resolveMeasurementToken(strings.Repeat("a", 128)+"-", "mydb"); ok {
		t.Error("129 characters: Arc's rewrite reads nothing for it")
	}
}

// rt-2's guards read a quoted name as the identifier it is: a column named timezone
// routes, the tz function and the setting do not, whatever the quoting.
func TestQuotedSessionGuards(t *testing.T) {
	for _, c := range []struct {
		sql  string
		want settingGuard
	}{
		{`SELECT "timezone"('UTC', time) FROM cpu`, guardTZ},
		{`SELECT "TimeZone" ('UTC', time) FROM cpu`, guardTZ},
		{`SELECT "timezone_hour"(time), count(*) FROM cpu GROUP BY 1`, guardTZ},
		{`SET "TimeZone" = 'America/New_York'`, guardTZ},
		{`SET SESSION "timezone" TO 'UTC'`, guardTZ},
		{`SELECT extract("timezone" FROM time) FROM cpu`, guardTZ},
		{`SELECT "icu_collate_de"("host") FROM cpu`, guardCollation},
		{`SET "default_collation" = 'nocase'`, guardCollation},
		{`SET "default_null_order" = 'nulls_first'`, guardNullOrder},
		{`SELECT "null_order"() FROM cpu`, guardNullOrder},
		// Unlexable quoted text takes the substring fallback.
		{`SELECT "time zone" FROM cpu`, guardTZ},
		{`SELECT "my timezone" FROM cpu`, guardTZ},
		// Columns.
		{`SELECT "timezone" FROM cpu`, guardNone},
		{`SELECT "TimeZone", count(*) FROM cpu GROUP BY "TimeZone"`, guardNone},
		{`SELECT "default_collation" FROM cpu`, guardNone},
		{`SELECT "tags"['timezone'] FROM cpu`, guardNone},
		{`SELECT current_setting("TimeZone")`, guardNone}, // a column argument; declines as a shape
	} {
		if got := sessionSettingGuard(c.sql); got != c.want {
			t.Errorf("guard=%d, want %d: %s", got, c.want, c.sql)
		}
		if c.want != guardNone {
			if _, ok := eligibleShape(c.sql); ok {
				t.Errorf("eligible despite its guard: %s", c.sql)
			}
		}
	}
	for _, q := range []string{`SELECT "timezone" FROM cpu`, `SELECT "TimeZone", count(*) FROM cpu GROUP BY "TimeZone"`} {
		m, ok := eligibleShape(q)
		bm, bok := eligibleShape(dequote(q))
		if !ok || !bok || !reflect.DeepEqual(m, bm) {
			t.Errorf("a column named timezone routes as its bare spelling: %s", q)
		}
	}
}
