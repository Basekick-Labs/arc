//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
)

// qiFixture is prod/<measurement> in Arc's hourly layout, written by DuckDB, and
// the deps to plan and serve it.
type qiFixture struct {
	deps Deps
	base string
}

// qiRows: one row per bound of the builder's time filter ± 1 µs, rows inside it with
// NULL tags and values, and a NULL time. The stored columns carry a mixed-case name
// (Host) and keyword names (value, count, type, timezone, user), which the builder quotes.
func qiRows() []string {
	ts := func(t time.Time) string {
		return "TIMESTAMPTZ '" + t.Format("2006-01-02 15:04:05.000000") + "+00'"
	}
	us := time.Microsecond
	var rows []string
	add := func(t string, host, region, note, typ, tz string, v float64, null bool) {
		n := strconv.Itoa(len(rows))
		val := strconv.FormatFloat(v, 'f', -1, 64)
		cnt := n
		if null {
			val, cnt = "NULL", "NULL"
		}
		q := func(s string) string {
			if s == "" {
				return "NULL"
			}
			return "'" + s + "'"
		}
		rows = append(rows, "("+t+", "+q(host)+", "+q(region)+", "+val+"::DOUBLE, "+val+"::DOUBLE, "+q(note)+", "+
			val+"::DOUBLE, "+cnt+"::BIGINT, "+q(typ)+", "+q(tz)+", "+q(host+"u")+")")
	}
	add(ts(gfFrom.Add(-us)), "a", "eu", "n0", "x", "UTC", 1, false)
	add(ts(gfFrom), "b", "eu", "n1", "y", "CET", 2, false)
	add(ts(gfFrom.Add(us)), "a", "us", "n2", "x", "UTC", 3, false)
	add(ts(gfFrom.Add(90*time.Second)), "", "eu", "", "y", "", 4, false)
	add(ts(gfFrom.Add(2*time.Hour)), "b", "", "n4", "", "CET", 0, true)
	add(ts(gfFrom.Add(2*time.Hour+30*time.Second)), "c", "us", "n5", "x", "UTC", 6, false)
	add(ts(gfFrom.Add(5*time.Hour)), "a", "eu", "n6", "y", "UTC", 7.5, false)
	add(ts(gfTo.Add(-us)), "c", "eu", "n7", "x", "CET", 8, false)
	add(ts(gfTo), "a", "us", "n8", "y", "UTC", 9, false)
	add("NULL::TIMESTAMPTZ", "d", "eu", "n9", "x", "UTC", 10, false)
	return rows
}

// newQIFixture writes qiRows into prod/cpu, prod/rocket-01 and prod/a--b (one file per hour;
// the NULL-time row goes into the first hour), and a case-drifted prod/drift whose
// first hour stores `host` and whose others store `Host`.
func newQIFixture(t *testing.T) qiFixture {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("SET GLOBAL TimeZone='UTC'"); err != nil {
		t.Fatal(err)
	}
	base := t.TempDir()
	hourOf := regexp.MustCompile(`TIMESTAMPTZ '(\d{4}-\d{2}-\d{2} \d{2})`)
	byHour := map[string][]string{}
	for _, r := range qiRows() {
		h := "2024-01-01 00"
		if m := hourOf.FindStringSubmatch(r); m != nil {
			h = m[1]
		}
		byHour[h] = append(byHour[h], r)
	}
	write := func(meas, hour, hostCol string, rows []string) {
		ht, err := time.Parse("2006-01-02 15", hour)
		if err != nil {
			t.Fatal(err)
		}
		dir := filepath.Join(base, "prod", meas, ht.Format("2006/01/02/15"))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		q := `COPY (SELECT * FROM (VALUES ` + strings.Join(rows, ", ") + `) v(time, "` + hostCol +
			`", region, usage_idle, v, note, "value", "count", "type", "timezone", "user")) TO '` +
			filepath.Join(dir, "f.parquet") + "' (FORMAT parquet)"
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	for hour, rows := range byHour {
		write("cpu", hour, "Host", rows)
		write("rocket-01", hour, "Host", rows)
		write("a--b", hour, "Host", rows)
		if hour == "2024-01-01 00" {
			write("drift", hour, "host", rows)
		} else {
			write("drift", hour, "Host", rows)
		}
	}
	deps := newLocalDeps(t, base)
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	deps.Now = gfPin
	return qiFixture{deps: deps, base: base}
}

// converted is the read Arc's rewrite puts in place of the quoted or bare FROM
// name (api's zz probe: every other quote is kept), so the oracle runs the user's
// quoted SQL.
func (f qiFixture) converted(t *testing.T, q string) string {
	t.Helper()
	for _, meas := range []string{"cpu", "rocket-01", "a--b", "drift"} {
		for _, from := range []string{`FROM "` + meas + `"`, "FROM " + meas + " ", "FROM " + meas} {
			if !strings.Contains(q, from) {
				continue
			}
			glob, err := storage.GetStoragePath(f.deps.Storage, "prod", meas)
			if err != nil {
				t.Fatal(err)
			}
			read := "FROM read_parquet(" + quotePath(glob) + ", hive_partitioning=false)"
			if strings.HasSuffix(from, " ") {
				read += " "
			}
			return strings.Replace(q, from, read, 1)
		}
	}
	t.Fatalf("no measurement in %s", q)
	return ""
}

// qiRun takes q through Decide → planEngine → the engine; the engine SQL holds no
// double quote.
func qiRun(t *testing.T, f qiFixture, q string) (Decision, Deps, arrow.Record) {
	t.Helper()
	deps := f.deps
	deps.ConvertedSQL = f.converted(t, q)
	d := Decide(q, "prod", deps)
	if !d.Eligible {
		t.Fatalf("%s: not routed", q)
	}
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok {
		t.Fatalf("%s: planEngine declined", q)
	}
	if strings.Contains(plan.sql, `"`) {
		t.Fatalf("%s: a double quote reaches the engine: %s", q, plan.sql)
	}
	d.memberSQL = memberSQLFor(d, plan)
	reader, err := arcxengine.QueryStream(plan.sql, d.Ctx)
	if err != nil {
		t.Fatalf("%s: engine (%v)\n%s", q, err, plan.sql)
	}
	rec, err := drainReaderToRecord(reader, ShadowMaxRows)
	reader.Release()
	if err != nil {
		t.Fatal(err)
	}
	return d, deps, rec
}

// qiE2E: the builder's routed shapes over the fixture's real column names, written
// as the builder writes them, plus keyword-named columns, a quoted alias referenced
// in another case, a quoted name in another case than the stored Host, a hyphenated
// measurement and a quoted time column against now().
var qiE2E = []string{
	// RAW00, the builder's default panel; "host" binds the stored Host.
	`SELECT ` + gfB + `, "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY 1`,
	`SELECT time, "host", "usage_idle" FROM "cpu" WHERE ` + gfQW + ` ORDER BY time ASC`,
	`SELECT time, "note" FROM "cpu" WHERE ` + gfQW + ` ORDER BY time DESC LIMIT 1000`,
	`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 3600) * 3600) AS "time", sum("v") AS "sum" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1 DESC`,
	`SELECT "host", avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1`,
	`SELECT count(*) AS "count" FROM "cpu" WHERE ` + gfQW,
	`SELECT avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND "host" = 'a' AND "region" = 'eu'`,
	`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 1) * 1) AS "time", avg(v) AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, median("v") AS "median" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, arg_min("v", time) AS "first" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, arg_max("v", time) AS "last" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, stddev_samp("v") AS "stddev" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, count(DISTINCT "host") AS "count_distinct" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, count("v") AS "count" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, max("v") AS "max", min("v") AS "min" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND "host" IS NULL GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND ("host" != 'a' OR "host" IS NULL) GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND ("host" NOT LIKE 'a%' OR "host" IS NULL) GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND "v" > 5 GROUP BY 1 ORDER BY 1`,
	`SELECT ` + gfB + `, avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` AND "host" IN ('a','b') GROUP BY 1 ORDER BY 1`,
	`SELECT "host", "region", avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2`,
	// The hyphenated measurement the builder allows.
	`SELECT ` + gfB + `, "host", avg("usage_idle") AS "mean" FROM "rocket-01" WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY 1`,
	`SELECT count(*) FROM "rocket-01"`,
	// `--` is a comment only outside quotes: here it is part of a measurement name.
	`SELECT time, "host" FROM "a--b" WHERE ` + gfQW + ` ORDER BY time`,
	`SELECT count(*) FROM "a--b"`,
	// Keyword-named columns, case, aliases.
	`SELECT time, "value", "count", "type", "timezone", "user" FROM "cpu" WHERE ` + gfQW + ` ORDER BY time`,
	`SELECT "user", count(*) AS "count" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`,
	`SELECT "type", sum("count") AS "count", avg("value") AS "value" FROM "cpu" WHERE ` + gfQW + ` GROUP BY "type" ORDER BY "count" DESC`,
	`SELECT "timezone", count(*) FROM "cpu" GROUP BY "timezone"`,
	`SELECT "host", avg("v") AS "Mean" FROM "cpu" GROUP BY "host" ORDER BY "mean" DESC`,
	`SELECT "HOST", "Usage_Idle" FROM "cpu" WHERE "HOST" = 'a' AND ` + gfQW + ` ORDER BY time`,
	`SELECT max("HOST") AS "M" FROM "cpu"`,
	`SELECT count("HOST") FROM "cpu"`,
	`SELECT time, "v" FROM "cpu" WHERE ("time") >= '2024-01-01T00:00:00Z' AND ("time") < '2024-01-02T00:00:00Z' ORDER BY time`,
	`SELECT time, "v" FROM "cpu" WHERE "time" >= now() - INTERVAL '1 hour' ORDER BY time`,
}

// Decide → planEngine → the engine → compareToOracle for the builder's routed shapes;
// the oracle runs the quoted SQL. The now() form's oracle pins exactly the operand
// the router evaluated, so its shadow compare is never skipped.
func TestQuotedEndToEnd(t *testing.T) {
	f := newQIFixture(t)
	ctx := context.Background()
	for _, q := range qiE2E {
		d, deps, rec := qiRun(t, f, q)
		if _, ok := deps.oracleSQL(d); !ok {
			t.Errorf("%s: the oracle's now() cannot be pinned: the shadow compare would be skipped", q)
		}
		if diff, err := deps.compareToOracle(ctx, d, rec); err != nil || diff != "" {
			t.Errorf("%s: diff %q err %v", q, diff, err)
		}
		rec.Release()
	}
}

// Grafana's default protocol: RAW00 served in serve mode through the Arrow entry,
// matching the oracle.
func TestQuotedRAW00ArrowServe(t *testing.T) {
	f := newQIFixture(t)
	ctx := context.Background()
	deps := f.deps
	deps.Mode = ModeServe
	deps.Metrics = &outcomeRecorder{}
	q := qiE2E[0]
	deps.ConvertedSQL = f.converted(t, q)
	d := Decide(q, "prod", deps)
	if !d.Eligible {
		t.Fatalf("not routed: %s", q)
	}
	reader, _, served := RunArrow(ctx, d, deps, ModeServe)
	if !served || reader == nil {
		t.Fatalf("not served: %s", q)
	}
	out, err := drainReaderToRecord(reader, ShadowMaxRows)
	reader.Release()
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	if out.NumRows() == 0 {
		t.Fatal("RAW00 served no rows: the fixture is vacuous")
	}
	if diff, err := deps.compareToOracle(ctx, d, out); err != nil || diff != "" {
		t.Errorf("diff %q err %v", diff, err)
	}
	if got := out.Schema().Field(1).Name; got != "Host" {
		t.Errorf("the tag column is named %q; DuckDB names a bare reference by the stored column, Host", got)
	}
}

// Case drift (`host` in one file, `Host` in another): DuckDB merges them, the engine
// declines the scans and aggregates (a filtered count included: it reads the files'
// schemas) and serves the footer counts, which match. A quoted name changes none of it: this predates qi-1, and Arc's ingest
// refuses case twins, so only older data drifts.
func TestQuotedCaseDrift(t *testing.T) {
	f := newQIFixture(t)
	ctx := context.Background()
	for _, q := range []string{
		`SELECT time, "host" FROM "drift" WHERE ` + gfQW + ` ORDER BY time`,
		`SELECT ` + gfB + `, "host", avg("usage_idle") AS "mean" FROM "drift" WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY 1`,
		`SELECT "host", avg("v") AS "mean" FROM "drift" GROUP BY 1`,
		`SELECT max("Host") FROM "drift"`,
		`SELECT min("HOST") AS "m" FROM "drift" WHERE ` + gfQW,
		`SELECT count(*) AS "count" FROM "drift" WHERE ` + gfQW,
	} {
		deps := f.deps
		deps.Mode = ModeServe
		rec := &outcomeRecorder{}
		deps.Metrics = rec
		deps.ConvertedSQL = f.converted(t, q)
		d := Decide(q, "prod", deps)
		if !d.Eligible {
			t.Fatalf("not routed: %s", q)
		}
		if r, _, served := RunArrow(ctx, d, deps, ModeServe); served || r != nil {
			if r != nil {
				r.Release()
			}
			t.Errorf("%s: served over case-drifted files; the engine must decline", q)
			continue
		}
		wantOutcomes(t, rec, metrics.ServeDeclined)
	}
	for _, q := range []string{
		`SELECT count("Host") FROM "drift"`,
		`SELECT count("host") AS "n" FROM "drift"`,
		`SELECT count(*) FROM "drift"`,
	} {
		d, deps, rec := qiRun(t, f, q)
		if diff, err := deps.compareToOracle(ctx, d, rec); err != nil || diff != "" {
			t.Errorf("%s: diff %q err %v", q, diff, err)
		}
		rec.Release()
	}
}

// Every builder emits, byte for byte, the engine SQL of the bare spelling.
func TestQuotedEngineSQLIsTheBareQuerys(t *testing.T) {
	const arr = "['/data/prod/cpu/2024/01/01/00/f.parquet']"
	shapes := map[string]bool{}
	var qs []string
	for _, b := range gfBuilder {
		if b.route {
			qs = append(qs, b.q)
		}
	}
	qs = append(qs, qiE2E...)
	qs = append(qs,
		`SELECT count(*) FROM "cpu"`, `SELECT count("v") AS "n" FROM "cpu"`, `SELECT max("v") FROM "cpu"`,
		`SELECT date_trunc('month', "time"), count(*) FROM "cpu" GROUP BY 1 ORDER BY 1`,
		`SELECT "host", max("v") FROM cpu GROUP BY "host" HAVING max("v") > 1 ORDER BY max("v") DESC NULLS FIRST LIMIT 3 OFFSET 1`,
		`SELECT "v" + 1 AS "w", count(*) FROM cpu GROUP BY 1`,
	)
	for _, q := range qs {
		bare := strings.NewReplacer("FROM rocket-01", "FROM cpu", "FROM a--b", "FROM cpu").Replace(dequote(q))
		d := Decide(q, "prod", Deps{Mode: ModeShadow, Now: gfPin})
		bd := Decide(bare, "prod", Deps{Mode: ModeShadow, Now: gfPin})
		if !d.Eligible || !bd.Eligible {
			t.Fatalf("not routed (quoted %v, bare %v): %s", d.Eligible, bd.Eligible, q)
		}
		got, ok := engineSQLFor(d, arr)
		want, bok := engineSQLFor(bd, arr)
		if !ok || !bok || got != want {
			t.Errorf("%s:\n quoted %q\n bare   %q", q, got, want)
		}
		shapes[d.Shape] = true
	}
	for _, s := range []string{ShapeScan, ShapeScanAgg, ShapeScanAggGrouped, ShapeDateTruncCent, ShapeCountStar, ShapeCountCol, ShapeMaxCol} {
		if !shapes[s] {
			t.Errorf("no %s query among the byte-identity cases", s)
		}
	}
}

// The DuckDB parser is the oracle for what a quoted word is: quote one identifier of
// a routed query at a time; whenever the router still routes it, DuckDB parses it
// to the same tree as the bare query (json_serialize_sql, source offsets aside) and
// the router matches it as the bare query. A quoted keyword or function name that
// routed would be a Parser Error or a different tree, and fail here.
func TestQuotedSingleIdentifierParseOracle(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	loc := regexp.MustCompile(`"query_location":[0-9]+,?`)
	tree := func(q string) (string, bool) {
		var js string
		if err := db.QueryRow("SELECT CAST(json_serialize_sql(CAST(? AS VARCHAR)) AS VARCHAR)", q).Scan(&js); err != nil {
			t.Fatalf("json_serialize_sql: %v", err)
		}
		return loc.ReplaceAllString(js, ""), !strings.Contains(js, `"error":true`)
	}
	pin := gfPin
	bases := []string{
		"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS time, host, avg(usage_idle) AS mean FROM cpu WHERE time >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' GROUP BY 1, 2 ORDER BY 1",
		"SELECT host, avg(v) AS mean FROM cpu WHERE v BETWEEN 1 AND 2 GROUP BY host HAVING avg(v) > 1 ORDER BY host DESC NULLS LAST, 2 ASC LIMIT 5 OFFSET 1",
		"SELECT host, count(DISTINCT region) AS n FROM cpu GROUP BY host ORDER BY n DESC",
		"SELECT time, host, v FROM cpu WHERE host IS NOT NULL AND host NOT LIKE 'a%' AND region IN ('eu') AND v <> 3 ORDER BY time DESC LIMIT 10",
		"SELECT time, v FROM cpu WHERE time >= now() - INTERVAL '1 hour' OR host = 'x'",
		"SELECT date_trunc('hour', time) AS b, max(v), min(v), count(*) FROM cpu GROUP BY 1 ORDER BY b",
		"SELECT count_if(v > 1 AND host IS NULL), bool_or(ok), quantile_cont(v, 0.5), arg_max(v, time) FROM cpu",
		"SELECT length(host), substr(host, 1, 2), contains(host, 'a') FROM cpu WHERE v * 2 + 1 > 5",
		"SELECT value, count, type, timezone FROM cpu WHERE value > 1 ORDER BY count",
		"SELECT count(*) AS n FROM cpu",
		"SELECT min(v) AS first FROM cpu",
	}
	span := regexp.MustCompile(`'(?:[^']|'')*'|[A-Za-z_][A-Za-z0-9_]*`)
	routed, declined, misses := 0, 0, 0
	for _, base := range bases {
		bm, bok := eligibleShapeAt(base, pin)
		if !bok {
			t.Fatalf("the base query must route: %s", base)
		}
		bt, ok := tree(base)
		if !ok {
			t.Fatalf("the base query must parse: %s", base)
		}
		for _, loc := range span.FindAllStringIndex(base, -1) {
			word := base[loc[0]:loc[1]]
			if word[0] == '\'' || (loc[0] > 0 && base[loc[0]-1] >= '0' && base[loc[0]-1] <= '9') {
				continue
			}
			q := base[:loc[0]] + `"` + word + `"` + base[loc[1]:]
			m, ok := eligibleShapeAt(q, pin)
			qt, parses := tree(q)
			if !ok {
				declined++
				if parses && qt == bt {
					misses++ // a name the router could have routed: declining is safe
				}
				continue
			}
			routed++
			if !parses || qt != bt {
				t.Errorf("routed, but DuckDB reads %q in %s differently (parses=%v)", word, q, parses)
			}
			if !reflect.DeepEqual(m, bm) {
				t.Errorf("routed %s unlike its bare query:\n quoted %#v\n bare   %#v", q, m, bm)
			}
		}
	}
	t.Logf("single-identifier quotings: %d routed (each the same tree and match), %d declined (%d of them DuckDB reads as the bare query)", routed, declined, misses)
	if routed == 0 {
		t.Fatal("vacuous: no quoted variant routed")
	}
}

// The census reads a quoted query as Decide does: the builder forms are eligible,
// the guard cases land in their guard buckets, a quoted call is fn_other, and quoted
// text that is no plain identifier is unlexable.
func TestQuotedCensus(t *testing.T) {
	for _, b := range gfBuilder {
		got, _ := CensusClassify(b.q, "prod")
		if b.route && got != "eligible" {
			t.Errorf("%s: census %q", b.name, got)
		}
		if !b.route && got == "eligible" {
			t.Errorf("%s: census eligible for a declined form", b.name)
		}
	}
	for _, c := range []struct{ q, want string }{
		{`SELECT "timezone"('UTC', time) FROM cpu`, "tz_setting"},
		{`SET "TimeZone" = 'UTC'`, "tz_setting"},
		{`SELECT "icu_collate_de"("host") FROM cpu`, "collation"},
		{`SELECT "time zone" FROM cpu`, "tz_setting"},
		{`SELECT "count"(*) FROM cpu`, "fn_other"},
		{`SELECT time, v FROM cpu WHERE time >= "now"()`, "fn_other"},
		{`SELECT current_setting("TimeZone")`, "fn_other"},
		{`SELECT "a b" FROM cpu`, "unlexable"},
		{`SELECT "disk-free" FROM cpu`, "unlexable"},
		{`SELECT "host", count(*) FROM cpu GROUP BY 1 ORDER BY 2 DESC "nulls" "last"`, "group_by"},
		{`SELECT DISTINCT "host" AS "value" FROM "cpu" ORDER BY 1 LIMIT 101`, "eligible"},
		{`SELECT DISTINCT ON ("host") "host" AS "value" FROM "cpu" ORDER BY 1 LIMIT 101`, "distinct"},
		{`SELECT count(*) FROM "rocket-01"`, "eligible"},
	} {
		if got, _ := CensusClassify(c.q, "prod"); got != c.want {
			t.Errorf("%s: census %q, want %q", c.q, got, c.want)
		}
	}
}
