//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/storage"
)

// gfPin is the request's instant for the now() form: now() - 1 hour is 11:30.
var gfPin = time.Date(2024, 1, 1, 12, 30, 0, 0, time.UTC)

var (
	gfFrom = time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	gfTo   = time.Date(2024, 1, 2, 0, 0, 0, 0, time.UTC)
)

// gfRow is one fixture row; a nil time is the NULL-time row.
type gfRow struct {
	t    *time.Time
	host string
}

// gfRows sit on each bound of $__timeFilter, one microsecond either side, and
// on now() - 1 hour; the NULL-time row is host x, the only one, so it is
// returned by the OR form alone.
func gfRows() []gfRow {
	at := func(t time.Time) *time.Time { return &t }
	us := time.Microsecond
	return []gfRow{
		{at(gfFrom.Add(-us)), "a"},
		{at(gfFrom), "b"},
		{at(gfFrom.Add(us)), "a"},
		{at(gfPin.Add(-time.Hour - us)), "b"},
		{at(gfPin.Add(-time.Hour)), "a"},
		{at(gfTo.Add(-us)), "b"},
		{at(gfTo), "a"},
		{at(gfTo.Add(us)), "b"},
		{nil, "x"},
	}
}

// newGFFixture writes gfRows into prod/cpu's hourly layout with DuckDB, as
// TIMESTAMPTZ; the NULL-time row goes into the first in-range hour's file.
func newGFFixture(t *testing.T) rtFixture {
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
	byHour := map[time.Time][]string{}
	for i, r := range gfRows() {
		hour := gfFrom
		ts := "NULL::TIMESTAMPTZ"
		if r.t != nil {
			hour = r.t.Truncate(time.Hour)
			ts = "TIMESTAMPTZ '" + r.t.Format("2006-01-02 15:04:05.000000") + "+00'"
		}
		n := strconv.Itoa(i)
		byHour[hour] = append(byHour[hour], "("+ts+", '"+r.host+"', "+n+".5::DOUBLE, "+n+"::DOUBLE, 'info', 'm"+n+"')")
	}
	for hour, vals := range byHour {
		dir := filepath.Join(base, "prod", "cpu", hour.Format("2006/01/02/15"))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		q := "COPY (SELECT * FROM (VALUES " + strings.Join(vals, ", ") +
			") v(time, host, usage_idle, v, level, message)) TO '" + filepath.Join(dir, "f.parquet") + "' (FORMAT parquet)"
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	deps := newLocalDeps(t, base)
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	deps.Now = gfPin
	glob, err := storage.GetStoragePath(deps.Storage, "prod", "cpu")
	if err != nil {
		t.Fatal(err)
	}
	return rtFixture{deps: deps, glob: glob}
}

func inWindow(r gfRow) bool { return r.t != nil && !r.t.Before(gfFrom) && r.t.Before(gfTo) }

// gfE2E: the plugin's code-mode shapes over cpu (the log panel's `logs` read
// as cpu), plus the mixed, now() and OR forms; keep is the rows each keeps,
// computed here, not by either engine, and checked on the scans and count.
var gfE2E = []struct {
	name, q string
	keep    func(gfRow) bool
	rows    bool // the result has one row per kept row
}{
	{"raw scan ORDER BY time", "SELECT time, usage_idle FROM cpu WHERE " + gfWhere + " ORDER BY time", inWindow, true},
	{"raw scan", "SELECT time, usage_idle FROM cpu WHERE " + gfWhere, inWindow, true},
	{"top-N log panel", "SELECT time, level, message FROM cpu WHERE " + gfWhere + " ORDER BY time DESC LIMIT 100", inWindow, true},
	{"count(*)", "SELECT count(*) FROM cpu WHERE " + gfWhere, inWindow, false},
	{"$__timeGroup AS time", "SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS time, avg(usage_idle) AS mean FROM cpu WHERE " + gfWhere + " GROUP BY 1 ORDER BY 1", inWindow, false},
	{"$__timeGroup + one tag", "SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS time, host, avg(usage_idle) AS mean FROM cpu WHERE " + gfWhere + " GROUP BY 1, 2 ORDER BY 1", inWindow, false},
	{"date_trunc + count(*)", "SELECT date_trunc('hour', time), count(*) FROM cpu WHERE " + gfWhere + " GROUP BY 1 ORDER BY 1", inWindow, false},
	{"IN filter", "SELECT time, usage_idle FROM cpu WHERE " + gfWhere + " AND host IN ('a','b') ORDER BY time", inWindow, true},
	{"mixed", "SELECT time, v FROM cpu WHERE (time) >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' ORDER BY time", inWindow, true},
	{"now()", "SELECT time, v FROM cpu WHERE (time) >= now() - INTERVAL '1 hour' ORDER BY time", func(r gfRow) bool {
		return r.t != nil && !r.t.Before(gfPin.Add(-time.Hour))
	}, true},
	{"OR (host)", "SELECT time, v FROM cpu WHERE " + gfWhere + " OR (host) = 'x'", func(r gfRow) bool {
		return inWindow(r) || r.host == "x"
	}, true},
}

// gfRun takes q through Decide → planEngine → the engine. The engine never
// sees a parenthesized column.
func gfRun(t *testing.T, f rtFixture, q string) (Decision, Deps, arrow.Record) {
	t.Helper()
	deps := f.deps
	deps.ConvertedSQL = f.converted(q)
	d := Decide(q, "prod", deps)
	if !d.Eligible {
		t.Fatalf("%s: not routed", q)
	}
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok {
		t.Fatalf("%s: planEngine declined", q)
	}
	if _, where, _ := strings.Cut(plan.sql, " WHERE "); strings.Contains(where, "(time)") || strings.Contains(where, "(host)") {
		t.Fatalf("%s: the engine SQL keeps a parenthesized column: %s", q, plan.sql)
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

// Decide → planEngine → the engine → compareToOracle for each code-mode shape,
// on rows at the `>=` and `<` bounds and a NULL time. The oracle runs the
// user's SQL, parentheses and all.
func TestParenColumnEndToEnd(t *testing.T) {
	f := newGFFixture(t)
	ctx := context.Background()
	for _, c := range gfE2E {
		want := 0
		for _, r := range gfRows() {
			if c.keep(r) {
				want++
			}
		}
		d, deps, rec := gfRun(t, f, c.q)
		diff, err := deps.compareToOracle(ctx, d, rec)
		if err != nil || diff != "" {
			t.Errorf("%s: diff %q err %v", c.name, diff, err)
		}
		if c.rows && int(rec.NumRows()) != want {
			t.Errorf("%s: %d rows, want %d", c.name, rec.NumRows(), want)
		}
		if c.name == "count(*)" {
			got, ok := rec.Column(0).(interface{ Value(int) int64 })
			if !ok || rec.NumRows() != 1 || int(got.Value(0)) != want {
				t.Errorf("%s: count %v, want %d", c.name, rec.Column(0), want)
			}
		}
		rec.Release()
	}
}

// The Arrow IPC endpoint's entry, Grafana's default protocol: served in serve
// mode, and the record matches the oracle.
func TestParenColumnArrowServe(t *testing.T) {
	f := newGFFixture(t)
	ctx := context.Background()
	deps := f.deps
	deps.Mode = ModeServe
	deps.Metrics = &outcomeRecorder{}
	for _, q := range []string{
		"SELECT time, usage_idle FROM cpu WHERE " + gfWhere + " ORDER BY time",
		"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS time, host, avg(usage_idle) AS mean FROM cpu WHERE " + gfWhere + " GROUP BY 1, 2 ORDER BY 1",
	} {
		deps.ConvertedSQL = f.converted(q)
		d := Decide(q, "prod", deps)
		if !d.Eligible {
			t.Fatalf("not routed: %s", q)
		}
		reader, _, served := RunArrow(ctx, d, deps, ModeServe)
		if !served || reader == nil {
			t.Fatalf("not served: %s", q)
		}
		rec, err := drainReaderToRecord(reader, ShadowMaxRows)
		reader.Release()
		if err != nil {
			t.Fatal(err)
		}
		if diff, err := deps.compareToOracle(ctx, d, rec); err != nil || diff != "" {
			t.Errorf("%s: diff %q err %v", q, diff, err)
		}
		rec.Release()
	}
}

// Every builder emits, byte for byte, the engine SQL of the bare-column query.
func TestParenColumnEngineSQLIsTheBareQuerys(t *testing.T) {
	const arr = "['/data/prod/cpu/2024/01/01/00/f.parquet']"
	qs := []string{
		"SELECT time, v FROM cpu WHERE (time) >= now() - INTERVAL '1 hour' ORDER BY time",
		"SELECT time, v FROM cpu WHERE " + gfWhere + " OR (host) = 'x'",
		"SELECT time, v FROM cpu WHERE (time) >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' ORDER BY time",
		"SELECT host, count(*) FROM cpu WHERE " + gfWhere + " GROUP BY host",
		"SELECT max(v), count(*) FROM cpu WHERE " + gfWhere + " AND (host) = 'w'",
	}
	shapes := map[string]bool{}
	for _, p := range gfPanels {
		qs = append(qs, p.q)
	}
	for _, q := range qs {
		d := Decide(q, "prod", Deps{Mode: ModeShadow, Now: gfPin})
		bd := Decide(bareForm(q), "prod", Deps{Mode: ModeShadow, Now: gfPin})
		if !d.Eligible || !bd.Eligible {
			t.Fatalf("not routed (paren %v, bare %v): %s", d.Eligible, bd.Eligible, q)
		}
		got, ok := engineSQLFor(d, arr)
		want, bok := engineSQLFor(bd, arr)
		if !ok || !bok || got != want {
			t.Errorf("%s:\n paren %q\n bare  %q", q, got, want)
		}
		shapes[d.Shape] = true
	}
	for _, s := range []string{ShapeScan, ShapeScanAgg, ShapeScanAggGrouped, ShapeDateTruncCent} {
		if !shapes[s] {
			t.Errorf("no %s query among the byte-identity cases", s)
		}
	}
}

// The census reads the query as Decide does: the code-mode plugin forms are
// eligible, and the session guard still runs first, on the raw SQL.
func TestParenColumnCensus(t *testing.T) {
	for _, p := range gfPanels {
		if got, _ := CensusClassify(p.q, "prod"); got != "eligible" {
			t.Errorf("%s: census %q", p.name, got)
		}
	}
	if got, _ := CensusClassifyAt("SELECT time, v FROM cpu WHERE (time) >= now() - INTERVAL '1 hour'", "prod", gfPin); got != "eligible" {
		t.Errorf("now() at the pin: census %q", got)
	}
	for _, c := range []struct{ q, want string }{
		{"SELECT timezone('Europe/Madrid', date_trunc('day', timezone('Europe/Madrid', time))) AS time, avg(usage_idle) AS mean FROM cpu WHERE " + gfWhere + " GROUP BY 1 ORDER BY 1", "tz_setting"},
		{`SELECT time, "disk free" FROM "cpu" WHERE ` + gfWhere + " ORDER BY time ASC", "unlexable"},
		{"SELECT time, v FROM cpu WHERE ((time)) >= '2024-01-01T00:00:00Z'", "fn_other"}, // its bucket before rt-1g
	} {
		if got, _ := CensusClassify(c.q, "prod"); got != c.want {
			t.Errorf("%s: census %q, want %q", c.q, got, c.want)
		}
	}
}

// A non-UTC Grafana host's offset literals route (the router cannot tell)
// and, since rt-1b, the engine serves them, matching the oracle
// (offset_literal_tagged_test.go covers the two readings).
func TestParenColumnOffsetLiteralsServed(t *testing.T) {
	f := newGFFixture(t)
	ctx := context.Background()
	deps := f.deps
	deps.Mode = ModeServe
	deps.Metrics = &outcomeRecorder{}
	q := "SELECT time, usage_idle FROM cpu WHERE (time) >= '2024-01-01T01:00:00+01:00' AND (time) < '2024-01-02T01:00:00+01:00'"
	deps.ConvertedSQL = f.converted(q)
	d := Decide(q, "prod", deps)
	if !d.Eligible {
		t.Fatalf("not routed: %s", q)
	}
	reader, _, served := RunArrow(ctx, d, deps, ModeServe)
	if !served || reader == nil {
		t.Fatal("the engine must serve an offset literal since rt-1b")
	}
	out, err := drainReaderToRecord(reader, ShadowMaxRows)
	reader.Release()
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	if out.NumRows() == 0 {
		t.Fatal("served no rows: the fixture is vacuous")
	}
	if diff, err := deps.compareToOracle(ctx, d, out); err != nil || diff != "" {
		t.Errorf("diff %q err %v", diff, err)
	}
}

// The arithmetic forms served before rt-1g, pinned as the engine SQL itself.
func TestParenColumnArithmeticEngineSQLUnchanged(t *testing.T) {
	const arr = "['/data/prod/cpu/2024/01/01/00/f.parquet']"
	for _, c := range []struct{ where string }{
		{"(v) * 2 > 5"}, {"(v) + 1 > 3"}, {"(v + 1) > 5"}, {"(time + 1) >= 5"},
	} {
		d := Decide("SELECT time, v FROM cpu WHERE "+c.where, "prod", Deps{Mode: ModeShadow})
		want := "SELECT time, v FROM read_parquet(" + arr + ") WHERE " + c.where
		if got, ok := engineSQLFor(d, arr); !d.Eligible || !ok || got != want {
			t.Errorf("%s:\n got  %q\n want %q", c.where, got, want)
		}
	}
}
