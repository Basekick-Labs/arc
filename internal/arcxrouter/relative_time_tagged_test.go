//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
)

// rtPin is the request's pinned instant in the end-to-end tests: a month end
// (Mar 31 - 1 month clamps to Feb 28) with a microsecond fraction.
var rtPin = time.Date(2026, 3, 31, 10, 30, 0, 123456000, time.UTC)

// rtBoundaries are the instants the predicates below cut at; the fixture has a
// row one microsecond before, at, and one microsecond after each.
var rtBoundaries = []time.Time{
	rtPin.Add(-time.Hour),    // now() - INTERVAL '1 hour'
	rtPin.AddDate(0, 0, -30), // now() - INTERVAL 30 DAY
	rtPin,                    // now()
	rtPin.AddDate(0, 0, -2),  // now() - INTERVAL '2 days'
	time.Date(2026, 2, 28, 10, 30, 0, 123456000, time.UTC), // now() - INTERVAL '1 month'
}

type rtFixture struct {
	deps Deps
	glob string
	rows []time.Time
}

// newRTFixture writes one row per boundary ± 1 µs into Arc's hourly layout
// (prod/cpu/YYYY/MM/DD/HH), with DuckDB, as TIMESTAMPTZ (Parquet
// isAdjustedToUTC, the engine's Timestamp(µs, UTC)).
func newRTFixture(t *testing.T) rtFixture {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	// Arc pins its DuckDB to UTC (database/duckdb.go); the oracle's calendar
	// arithmetic must be the router's.
	if _, err := db.Exec("SET GLOBAL TimeZone='UTC'"); err != nil {
		t.Fatal(err)
	}
	base := t.TempDir()
	byHour := map[time.Time][]time.Time{}
	var rows []time.Time
	for _, b := range rtBoundaries {
		for _, d := range []time.Duration{-time.Microsecond, 0, time.Microsecond} {
			r := b.Add(d)
			rows = append(rows, r)
			byHour[r.Truncate(time.Hour)] = append(byHour[r.Truncate(time.Hour)], r)
		}
	}
	n := 0
	for hour, ts := range byHour {
		dir := filepath.Join(base, "prod", "cpu", hour.Format("2006/01/02/15"))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		var vals []string
		for _, r := range ts {
			host := "a"
			if n%2 == 1 {
				host = "b"
			}
			n++
			vals = append(vals, "(TIMESTAMPTZ '"+r.Format("2006-01-02 15:04:05.000000")+"+00', '"+host+"')")
		}
		q := "COPY (SELECT * FROM (VALUES " + strings.Join(vals, ", ") + ") v(time, host)) TO '" +
			filepath.Join(dir, "f.parquet") + "' (FORMAT parquet)"
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	deps := newLocalDeps(t, base)
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	deps.Now = rtPin
	glob, err := storage.GetStoragePath(deps.Storage, "prod", "cpu")
	if err != nil {
		t.Fatal(err)
	}
	return rtFixture{deps: deps, glob: glob, rows: rows}
}

// converted is the rewriter's SQL for q: the user's query over the
// measurement's local glob, now() and all.
func (f rtFixture) converted(q string) string {
	return strings.Replace(q, "FROM cpu", "FROM read_parquet("+quotePath(f.glob)+", hive_partitioning=false)", 1)
}

// rtPredicates: each with the rows it keeps, computed here from the pin, not
// by either engine.
var rtPredicates = []struct {
	pred string
	keep func(time.Time) bool
}{
	{"time > now() - INTERVAL '1 hour'", func(r time.Time) bool { return r.After(rtPin.Add(-time.Hour)) }},
	{"time >= now() - INTERVAL 30 DAY", func(r time.Time) bool { return !r.Before(rtPin.AddDate(0, 0, -30)) }},
	{"time <= now()", func(r time.Time) bool { return !r.After(rtPin) }},
	{"time >= now() - INTERVAL '2 days'", func(r time.Time) bool { return !r.Before(rtPin.AddDate(0, 0, -2)) }},
	{"time >= now() - INTERVAL '1 month'", func(r time.Time) bool {
		return !r.Before(time.Date(2026, 2, 28, 10, 30, 0, 123456000, time.UTC))
	}},
	{"time BETWEEN now() - INTERVAL '2 days' AND now()", func(r time.Time) bool {
		return !r.Before(rtPin.AddDate(0, 0, -2)) && !r.After(rtPin)
	}},
	{"time > now() - INTERVAL 30 DAYS AND time < now() - INTERVAL '1 HOURS'", func(r time.Time) bool {
		return r.After(rtPin.AddDate(0, 0, -30)) && r.Before(rtPin.Add(-time.Hour))
	}},
}

// The routed paths with a time predicate (the footer shape, and an aliased bucket,
// which never tries it), plus the ungrouped aggregate.
var rtPaths = []struct{ name, q, suffix string }{
	{"scan", "SELECT time, host FROM cpu WHERE ", ""},
	{"top-N", "SELECT time, host FROM cpu WHERE ", " ORDER BY time DESC LIMIT 4"},
	{"grouped", "SELECT host, count(*) FROM cpu WHERE ", " GROUP BY host"},
	{"footer", "SELECT date_trunc('hour', time), count(*) FROM cpu WHERE ", " GROUP BY 1 ORDER BY 1"},
	{"bucket", "SELECT date_trunc('hour', time) AS bucket, count(*) FROM cpu WHERE ", " GROUP BY 1 ORDER BY 1"},
	{"count", "SELECT count(*) FROM cpu WHERE ", ""},
}

// Decide → planEngine → the engine → compareToOracle with the pinned oracle, on
// every path × predicate, over rows that straddle each boundary by 1 µs. The
// count is checked against the rows the pin keeps, so a pin that did not reach
// the oracle (DuckDB's own now() is months later) or the engine fails here.
func TestRelativeTimeEndToEnd(t *testing.T) {
	f := newRTFixture(t)
	ctx := context.Background()
	for _, p := range rtPredicates {
		want := 0
		for _, r := range f.rows {
			if p.keep(r) {
				want++
			}
		}
		if want == 0 || want == len(f.rows) {
			t.Fatalf("%s: the fixture must straddle the boundary (keeps %d of %d)", p.pred, want, len(f.rows))
		}
		for _, path := range rtPaths {
			q := path.q + p.pred + path.suffix
			deps := f.deps
			deps.ConvertedSQL = f.converted(q)
			d := Decide(q, "prod", deps)
			if !d.Eligible || len(d.NowLits) == 0 {
				t.Fatalf("%s: not routed (eligible=%v, literals %q)", q, d.Eligible, d.NowLits)
			}
			plan, ok := deps.planEngine(ctx, d)
			if !ok {
				t.Fatalf("%s: planEngine declined", q)
			}
			if strings.Contains(strings.ToLower(plan.sql), "now") || strings.Contains(strings.ToLower(plan.sql), "current_timestamp") {
				t.Fatalf("%s: the engine SQL must carry literals only: %s", q, plan.sql)
			}
			for _, lit := range d.NowLits {
				if !strings.Contains(plan.sql, "'"+lit+"'") {
					t.Fatalf("%s: literal %s not in %s", q, lit, plan.sql)
				}
			}
			reader, err := arcxengine.QueryStream(plan.sql, d.Ctx)
			if err != nil {
				t.Fatalf("%s: engine (%v)\n%s", q, err, plan.sql)
			}
			rec, err := drainReaderToRecord(reader, ShadowMaxRows)
			reader.Release()
			if err != nil {
				t.Fatal(err)
			}
			diff, err := deps.compareToOracle(ctx, d, rec)
			if err != nil || diff != "" {
				t.Errorf("%s [%s]: diff %q err %v\n engine %s", q, path.name, diff, err, plan.sql)
			}
			if path.name == "scan" && int(rec.NumRows()) != want {
				t.Errorf("%s: %d rows, the pin keeps %d", q, rec.NumRows(), want)
			}
			if path.name == "count" {
				got, ok := rec.Column(0).(interface{ Value(int) int64 })
				if !ok || rec.NumRows() != 1 || int(got.Value(0)) != want {
					t.Errorf("%s: count %v, the pin keeps %d", q, rec.Column(0), want)
				}
			}
			rec.Release()
		}
	}
}

// The shadow run itself: a pinned oracle matches; an oracle whose now() count
// differs from the operands the router read is a host-side skip, never a
// compare (the engine is not even run).
func TestRelativeTimeShadowOutcomes(t *testing.T) {
	f := newRTFixture(t)
	ctx := context.Background()
	q := "SELECT host, count(*) FROM cpu WHERE time > now() - INTERVAL '1 hour' GROUP BY host"
	for _, c := range []struct {
		oracle, want string
	}{
		{f.converted(q), metrics.ShadowMatch},
		{strings.Replace(f.converted(q), " GROUP BY", " AND now() > TIMESTAMPTZ '2000-01-01 00:00:00+00' GROUP BY", 1), metrics.ShadowSkippedHost},
	} {
		deps := f.deps
		deps.ConvertedSQL = f.converted(q)
		d := Decide(q, "prod", deps)
		if !d.Eligible {
			t.Fatalf("not routed: %s", q)
		}
		plan, ok := deps.planEngine(ctx, d)
		if !ok {
			t.Fatalf("planEngine declined: %s", q)
		}
		rec := &shadowRecorder{}
		sd := deps
		sd.Metrics = rec
		sd.ConvertedSQL = c.oracle
		sd.runShadow(ctx, d, plan.sql)
		if len(rec.got) != 1 || rec.got[0] != c.want {
			t.Fatalf("oracle %s: shadow outcomes %v, want [%s]", c.oracle, rec.got, c.want)
		}
	}
}

// Without a pin (Deps.Now zero) the router declines a now() bound, and the
// census counts a routed now() query as eligible only at an instant.
func TestRelativeTimeNeedsAPin(t *testing.T) {
	f := newRTFixture(t)
	deps := f.deps
	deps.Now = time.Time{}
	q := "SELECT time, host FROM cpu WHERE time > now() - INTERVAL '1 hour'"
	if d := Decide(q, "prod", deps); d.Eligible {
		t.Fatal("no pin: must decline")
	}
	if got, _ := CensusClassifyAt(q, "prod", rtPin); got != "eligible" {
		t.Fatalf("census at the pin = %q", got)
	}
	// A hand-built decision whose literal is not the engine's is refused at the
	// SQL boundary.
	deps.Now = rtPin
	deps.ConvertedSQL = f.converted(q)
	d := Decide(q, "prod", deps)
	if !d.Eligible {
		t.Fatal("not routed")
	}
	bad := d
	bad.NowLits = []string{"2026-03-31 09:30:00"}
	if _, ok := deps.planEngine(context.Background(), bad); ok {
		t.Fatal("a literal outside the engine's timestamp form must not be emitted")
	}
	bad = d
	bad.Now = time.Time{}
	if _, ok := deps.planEngine(context.Background(), bad); ok {
		t.Fatal("literals without an instant must not be emitted")
	}
	// The literal the engine reads round-trips to the instant the router meant.
	lits := append([]string(nil), d.NowLits...)
	sort.Strings(lits)
	if lits[0] != "2026-03-31T09:30:00.123456Z" {
		t.Fatalf("literal %q", lits)
	}
}

// rtRun takes q through Decide → planEngine → the engine and returns the
// decision (with its membership base), the deps carrying q's ConvertedSQL,
// and arcx's result.
func rtRun(t *testing.T, f rtFixture, q string) (Decision, Deps, enginePlan, arrow.Record) {
	t.Helper()
	deps := f.deps
	deps.ConvertedSQL = f.converted(q)
	d := Decide(q, "prod", deps)
	if !d.Eligible || len(d.NowLits) == 0 {
		t.Fatalf("%s: not routed (literals %q)", q, d.NowLits)
	}
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok {
		t.Fatalf("%s: planEngine declined", q)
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
	return d, deps, plan, rec
}

// The other two ConvertedSQL oracle sites with a now() bound: the scan tie
// re-run (verifyScanTie) and the gl-1 membership check, each on the pinned
// oracle. Unpinned, DuckDB's now() is months after every row and both fail.
func TestRelativeTimeTieAndMembershipOracles(t *testing.T) {
	f := newRTFixture(t)
	ctx := context.Background()
	q := "SELECT host, time FROM cpu WHERE time >= now() - INTERVAL '30 days' ORDER BY host LIMIT 3"
	d, deps, _, rec := rtRun(t, f, q)
	if rec.NumRows() != 3 {
		t.Fatalf("%s: %d rows", q, rec.NumRows())
	}
	if v, err := deps.verifyScanTie(ctx, d, rec); err != nil || !strings.HasPrefix(v, "tiediff:") {
		t.Errorf("%s: tie re-run %q, %v; want a verified tiediff", q, v, err)
	}
	if v, err := deps.compareToOracle(ctx, d, rec); err != nil || (v != "" && !strings.HasPrefix(v, "tiediff:")) {
		t.Errorf("%s: compare %q, %v", q, v, err)
	}
	rec.Release()

	q = "SELECT host, count(*) FROM cpu WHERE time >= now() - INTERVAL '30 days' GROUP BY host LIMIT 1"
	d, deps, _, rec = rtRun(t, f, q)
	if !isUnorderedLimit(d) || d.memberSQL == "" {
		t.Fatalf("%s: not the membership check", q)
	}
	if v, err := deps.compareToOracle(ctx, d, rec); err != nil || v != "" {
		t.Errorf("%s: membership %q, %v", q, v, err)
	}
	rec.Release()
}

// The error-agreement re-run reads the pinned oracle too, and a pin that does
// not cover exactly the router's operands is never agreement: the arcx error
// alarms.
func TestRelativeTimeErrorAgreementNeedsThePin(t *testing.T) {
	f := newRTFixture(t)
	ctx := context.Background()
	q := "SELECT time, host FROM cpu WHERE time > now() - INTERVAL '1 hour'"
	d, deps, plan, rec := rtRun(t, f, q)
	rec.Release()
	// DuckDB raises an Invalid Input Error on the oracle, the class arcx "raised".
	raising := strings.Replace(f.converted(q), "WHERE ", "WHERE error('boom') IS NULL AND ", 1)
	engineErr := errors.New("arcx: Invalid Input Error: boom")
	for _, c := range []struct{ oracle, want string }{
		{raising, metrics.ShadowErrorAgree},
		{raising + " AND now() > TIMESTAMPTZ '2000-01-01 00:00:00+00'", metrics.ShadowError},
	} {
		rec := &shadowRecorder{}
		sd := deps
		sd.Metrics = rec
		sd.ConvertedSQL = c.oracle
		sd.shadowEngineError(ctx, d, plan.sql, engineErr, "arcx shadow: engine ERROR")
		if len(rec.got) != 1 || rec.got[0] != c.want {
			t.Errorf("oracle %s: outcomes %v, want [%s]", c.oracle, rec.got, c.want)
		}
	}
}

// A bare current_timestamp is never routed: DuckDB binds a column of that
// name before the function, so over files that carry a TIMESTAMPTZ
// "current_timestamp" column, `time > current_timestamp` compares with the
// column. Read as now(), arcx would answer at the pin, and an oracle pinned
// the same way could not see it (deep review, rt-1a).
func TestRelativeTimeCurrentTimestampColumnIsNotRouted(t *testing.T) {
	f := newRTFixture(t)
	db := f.deps.DB.(*sql.DB)
	base := strings.TrimSuffix(f.glob, "prod/cpu/**/*.parquet")
	dir := filepath.Join(base, "prod", "shadowed", "2026", "03", "31", "10")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "f.parquet")
	if _, err := db.Exec("COPY (SELECT TIMESTAMPTZ '2026-03-31 10:00:00+00' + to_seconds(r) AS time, " +
		"TIMESTAMPTZ '2026-03-31 10:00:00+00' + to_seconds(r) - INTERVAL '1 hour' AS current_timestamp " +
		"FROM range(2) t(r)) TO '" + file + "' (FORMAT parquet)"); err != nil {
		t.Fatal(err)
	}
	// DuckDB reads the column: both rows are later than it, none later than now().
	var n int
	if err := db.QueryRow("SELECT count(*) FROM read_parquet('" + file + "') WHERE time > current_timestamp").Scan(&n); err != nil || n != 2 {
		t.Fatalf("DuckDB must bind the column: count %d, %v", n, err)
	}
	for _, q := range []string{
		"SELECT time FROM shadowed WHERE time > current_timestamp",
		"SELECT time FROM shadowed WHERE time > current_timestamp - INTERVAL '1 hour'",
		"SELECT count(*) FROM shadowed WHERE time >= current_timestamp",
		"SELECT host, count(*) FROM shadowed WHERE time > current_timestamp GROUP BY host",
		"SELECT date_trunc('month', \"time\"), count(*) FROM shadowed WHERE time > current_timestamp GROUP BY 1",
	} {
		deps := f.deps
		deps.ConvertedSQL = strings.Replace(q, "FROM shadowed", "FROM read_parquet("+quotePath(file)+", hive_partitioning=false)", 1)
		d := Decide(q, "prod", deps)
		if d.Eligible {
			if _, ok := deps.planEngine(context.Background(), d); ok {
				t.Errorf("%s: planned (literals %q); a current_timestamp column would be read as now()", q, d.NowLits)
			}
		}
		if got, _ := CensusClassifyAt(q, "prod", rtPin); got == "eligible" {
			t.Errorf("%s: the census counts it eligible", q)
		}
	}
}
