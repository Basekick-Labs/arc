//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/pruning"
	"github.com/basekick-labs/arc/internal/storage"
)

// rt-1b end to end: offset literals ('…T01:00:00+01:00', what a Grafana server
// outside UTC sends) through the pruner, Decide, planEngine, the engine and the
// oracle. A TIMESTAMPTZ column applies the offset, a naive TIMESTAMP column drops
// it; the pruner, which cannot tell them apart, reads both instants' partitions.

// olInstants are the applied and wall instants the predicates below cut at; the
// fixture has a row 1 µs before, at, and 1 µs after each.
var olInstants = []string{
	"2023-12-31 21:00:00", "2023-12-31 22:30:00",
	"2024-01-01 00:00:00", "2024-01-01 01:00:00", "2024-01-01 01:30:00", "2024-01-01 02:00:00",
	"2024-01-01 05:30:00", "2024-01-01 07:00:00", "2024-01-01 09:00:00", "2024-01-01 10:00:00",
	"2024-01-01 12:00:00", "2024-01-01 14:30:00", "2024-01-02 00:00:00", "2024-01-02 01:00:00",
}

// olSingles: a decoy partition outside every predicate on each side, and a row the LOCALHOST filter keeps only applied (its
// edges alone keep as many rows under either reading).
var olSingles = []string{"2023-12-30 12:00:00", "2024-01-05 12:00:00", "2024-01-01 00:30:00"}

// olPredicates: each with the instants it cuts at under each reading, computed
// here, not by either engine. end is exclusive unless inclusive is set.
var olPredicates = []struct {
	pred                 string
	applied0, applied1   string
	wall0, wall1         string
	inclusive, lowerOpen bool
}{
	// The LOCALHOST $__timeFilter, verbatim.
	{pred: "(time) >= '2024-01-01T01:00:00+01:00' AND (time) < '2024-01-02T01:00:00+01:00'",
		applied0: "2024-01-01 00:00:00", applied1: "2024-01-02 00:00:00", wall0: "2024-01-01 01:00:00", wall1: "2024-01-02 01:00:00"},
	{pred: "time >= '2024-01-01T05:30:00+05:30' AND time < '2024-01-01T07:00:00+05:30'",
		applied0: "2024-01-01 00:00:00", applied1: "2024-01-01 01:30:00", wall0: "2024-01-01 05:30:00", wall1: "2024-01-01 07:00:00"},
	{pred: "time >= '2023-12-31T21:00:00-03:00' AND time < '2023-12-31T22:30:00-03:00'",
		applied0: "2024-01-01 00:00:00", applied1: "2024-01-01 01:30:00", wall0: "2023-12-31 21:00:00", wall1: "2023-12-31 22:30:00"},
	{pred: "time BETWEEN '2024-01-01T01:00:00+01:00' AND '2024-01-01T02:00:00+01'", inclusive: true,
		applied0: "2024-01-01 00:00:00", applied1: "2024-01-01 01:00:00", wall0: "2024-01-01 01:00:00", wall1: "2024-01-01 02:00:00"},
	{pred: "time >= '2024-01-01T00:00:00Z' AND time < '2024-01-01T02:00:00+01:00'",
		applied0: "2024-01-01 00:00:00", applied1: "2024-01-01 01:00:00", wall0: "2024-01-01 00:00:00", wall1: "2024-01-01 02:00:00"},
	{pred: "time < '2024-01-01T12:00:00-0230' AND time >= '2024-01-01T10:00:00+01'",
		applied0: "2024-01-01 09:00:00", applied1: "2024-01-01 14:30:00", wall0: "2024-01-01 10:00:00", wall1: "2024-01-01 12:00:00"},
	{pred: "time > '2024-01-01T10:00:00+01:00' AND time <= '2024-01-01T12:00:00+00:00'", inclusive: true, lowerOpen: true,
		applied0: "2024-01-01 09:00:00", applied1: "2024-01-01 12:00:00", wall0: "2024-01-01 10:00:00", wall1: "2024-01-01 12:00:00"},
}

// olOffset is a timestamp literal with a UTC offset.
var olOffset = regexp.MustCompile(`'(\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?)[+-]\d{2}(?::?\d{2})?'`)

func olTime(t *testing.T, s string) time.Time {
	t.Helper()
	v, err := time.Parse("2006-01-02 15:04:05", s)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

type olFixture struct {
	deps  Deps
	base  string
	rows  []time.Time
	files int
}

// newOLFixture writes the rows into prod/cpu (time TIMESTAMPTZ) and prod/naive
// (time TIMESTAMP), one file per hour of the stored value, with DuckDB.
func newOLFixture(t *testing.T) olFixture {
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
	var rows []time.Time
	for _, s := range olInstants {
		for _, d := range []time.Duration{-time.Microsecond, 0, time.Microsecond} {
			rows = append(rows, olTime(t, s).Add(d))
		}
	}
	for _, s := range olSingles {
		rows = append(rows, olTime(t, s))
	}
	byHour := map[time.Time][]int{}
	for i, r := range rows {
		byHour[r.Truncate(time.Hour)] = append(byHour[r.Truncate(time.Hour)], i)
	}
	base := t.TempDir()
	for _, m := range []struct{ name, lit, suffix string }{{"cpu", "TIMESTAMPTZ", "+00"}, {"naive", "TIMESTAMP", ""}} {
		for hour, idx := range byHour {
			dir := filepath.Join(base, "prod", m.name, hour.Format("2006/01/02/15"))
			if err := os.MkdirAll(dir, 0o755); err != nil {
				t.Fatal(err)
			}
			var vals []string
			for _, i := range idx {
				host := []string{"a", "b", "c"}[i%3]
				vals = append(vals, fmt.Sprintf("(%s '%s%s', '%s', %d::DOUBLE)", m.lit, rows[i].Format("2006-01-02 15:04:05.000000"), m.suffix, host, i))
			}
			q := "COPY (SELECT * FROM (VALUES " + strings.Join(vals, ", ") + ") v(time, host, usage_idle)) TO '" +
				filepath.Join(dir, "f.parquet") + "' (FORMAT parquet)"
			if _, err := db.Exec(q); err != nil {
				t.Fatal(err)
			}
		}
	}
	deps := newLocalDeps(t, base)
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	return olFixture{deps: deps, base: base, rows: rows, files: len(byHour)}
}

// glob is the measurement's unpruned glob.
func (f olFixture) glob(t *testing.T, meas string) string {
	t.Helper()
	g, err := storage.GetStoragePath(f.deps.Storage, "prod", meas)
	if err != nil {
		t.Fatal(err)
	}
	return g
}

// olRead replaces q's FROM with a read of paths, as Arc's rewriter does.
func olRead(q, meas, read string) string {
	for _, from := range []string{`FROM "` + meas + `"`, "FROM " + meas} {
		if strings.Contains(q, from) {
			return strings.Replace(q, from, "FROM "+read, 1)
		}
	}
	return q
}

// pruned is the read the real pruner builds for q over meas: the partitions its
// range reaches, each `<dir>/*.parquet`.
func (f olFixture) pruned(t *testing.T, q, meas string) string {
	t.Helper()
	p := pruning.NewPartitionPruner(zerolog.Nop())
	p.SetStorageBackend(f.deps.Storage)
	ctx, _ := pruning.WithVolatileResult(context.Background())
	path, optimized, empty := p.OptimizeTablePathVerdict(ctx, f.glob(t, meas), q)
	if empty || !optimized {
		t.Fatalf("%s: the pruner did not narrow the read (empty=%v optimized=%v %v)", q, empty, optimized, path)
	}
	var paths []string
	switch v := path.(type) {
	case string:
		paths = []string{v}
	case []string:
		paths = v
	default:
		t.Fatalf("%s: pruner path %T", q, path)
	}
	var quoted []string
	for _, p := range paths {
		quoted = append(quoted, quotePath(p))
	}
	return "read_parquet([" + strings.Join(quoted, ", ") + "], hive_partitioning=false)"
}

// keeps counts the fixture rows the predicate keeps under one reading.
func (f olFixture) keeps(t *testing.T, i int, applied bool) int {
	t.Helper()
	return len(f.kept(t, i, applied))
}

// hourBuckets counts the fixture rows the predicate keeps under one reading by
// the hour of their stored value: date_trunc('hour') over the naive column, whose
// stored value is the wall clock.
func (f olFixture) hourBuckets(t *testing.T, i int, applied bool) map[string]int64 {
	t.Helper()
	b := map[string]int64{}
	for _, r := range f.kept(t, i, applied) {
		b[r.Truncate(time.Hour).UTC().Format(time.RFC3339Nano)]++
	}
	return b
}

// kept is the fixture rows the predicate keeps under one reading.
func (f olFixture) kept(t *testing.T, i int, applied bool) []time.Time {
	t.Helper()
	p := olPredicates[i]
	from, to := olTime(t, p.wall0), olTime(t, p.wall1)
	if applied {
		from, to = olTime(t, p.applied0), olTime(t, p.applied1)
	}
	var out []time.Time
	for _, r := range f.rows {
		lowOK := !r.Before(from)
		if p.lowerOpen {
			lowOK = r.After(from)
		}
		highOK := r.Before(to)
		if p.inclusive {
			highOK = !r.After(to)
		}
		if lowOK && highOK {
			out = append(out, r)
		}
	}
	return out
}

// olRun plans q over the pruner's read of meas, checks the planned file list holds
// every file with a matching row (DuckDB over the unpruned read decides) and, when
// narrow, fewer than all; serves it through RunArrow (it must be served), and
// compares it with the oracle over the UNPRUNED read, so a partition the pruner
// left out shows as a diff. It returns arcx's row count (or count(*) value), or -1
// for a shape the router declines with Z literals too. Without narrow (a predicate
// that is no range, such as IN), the read is the unpruned one.
func (f olFixture) olRun(t *testing.T, q, meas, pred string, narrow bool) int64 {
	t.Helper()
	return f.olServe(t, q, meas, pred, narrow, nil)
}

// olServe is olRun. With check, the query must be routed, and check judges the
// served record in place of the oracle.
func (f olFixture) olServe(t *testing.T, q, meas, pred string, narrow bool, check func(arrow.Record)) int64 {
	t.Helper()
	ctx := context.Background()
	full := "read_parquet(" + quotePath(f.glob(t, meas)) + ", hive_partitioning=false)"
	deps := f.deps
	deps.Mode = ModeServe
	deps.Metrics = &outcomeRecorder{}
	deps.ConvertedSQL = olRead(q, meas, full)
	if narrow {
		deps.ConvertedSQL = olRead(q, meas, f.pruned(t, q, meas))
	}
	d := Decide(q, "prod", deps)
	if !d.Eligible {
		if check != nil {
			t.Fatalf("%s: not routed", q)
		}
		// A shape the router declines with Z literals as well is not this slice's.
		zq := olOffset.ReplaceAllString(q, "'${1}Z'")
		zdeps := deps
		zdeps.ConvertedSQL = olOffset.ReplaceAllString(deps.ConvertedSQL, "'${1}Z'")
		if zq == q || Decide(zq, "prod", zdeps).Eligible {
			t.Fatalf("%s: not routed, and its Z spelling is", q)
		}
		t.Logf("skipped, an existing router gap: the router declines this shape with Z literals too: %s", q)
		return -1
	}
	plan, ok := deps.planEngine(ctx, d)
	if !ok {
		t.Fatalf("%s: planEngine declined", q)
	}
	planned := map[string]bool{}
	for _, e := range plan.entries {
		planned[e] = true
	}
	if narrow && len(plan.entries) >= f.files {
		t.Errorf("%s: %d of %d files planned: the pruner did not narrow", q, len(plan.entries), f.files)
	}
	fr, err := f.deps.DB.(*sql.DB).Query("SELECT DISTINCT filename FROM read_parquet(" + quotePath(f.glob(t, meas)) +
		", filename=true, hive_partitioning=false) WHERE " + pred)
	if err != nil {
		t.Fatal(err)
	}
	var matching []string
	for fr.Next() {
		var fn string
		if err := fr.Scan(&fn); err != nil {
			t.Fatal(err)
		}
		key := strings.TrimPrefix(filepath.ToSlash(fn), filepath.ToSlash(f.base)+"/")
		matching = append(matching, key)
		if !planned[key] {
			t.Errorf("%s: %s holds matching rows and is not planned (%v)", q, key, plan.entries)
		}
	}
	fr.Close()
	if len(matching) == 0 {
		t.Fatalf("%s: no file matches: the case is vacuous", q)
	}
	reader, _, served := RunArrow(ctx, d, deps, ModeServe)
	if !served || reader == nil {
		t.Fatalf("%s: not served by the engine (%v)\n%s", q, deps.Metrics.(*outcomeRecorder).classes, plan.sql)
	}
	rec, err := drainReaderToRecord(reader, ShadowMaxRows)
	reader.Release()
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	if check != nil {
		check(rec)
		return rec.NumRows()
	}
	// This oracle runs the user's date_trunc unrewritten, so it names an unaliased
	// bucket as the engine does; the served record carries Arc's DuckDB-path name
	// (bn-1b's relabel). Check that name, and compare values under the oracle's.
	cmp := rec
	if rl := d.Relabel; rl.To != "" {
		if got := rec.ColumnName(rl.Pos); got != rl.To {
			t.Errorf("%s: served column %d as %q, the relabel names it %q", q, rl.Pos, got, rl.To)
		}
		fields := append([]arrow.Field(nil), rec.Schema().Fields()...)
		fields[rl.Pos].Name = rl.From
		md := rec.Schema().Metadata()
		cmp = array.NewRecordBatch(arrow.NewSchema(fields, &md), rec.Columns(), rec.NumRows())
		defer cmp.Release()
	}
	od := deps
	od.ConvertedSQL = olRead(q, meas, full)
	if diff, err := od.compareToOracle(ctx, d, cmp); err != nil || diff != "" {
		t.Errorf("%s: diff %q err %v\n engine %s", q, diff, err, plan.sql)
	}
	if strings.HasPrefix(q, "SELECT count(*)") {
		if c, ok := rec.Column(0).(interface{ Value(int) int64 }); ok && rec.NumRows() == 1 {
			return c.Value(0)
		}
		t.Fatalf("%s: count result %v", q, rec.Column(0))
	}
	return rec.NumRows()
}

// olPaths are the routed paths with a time predicate. The footer shape runs at
// month and hour (the filtered footer count reconciles the column's zone first).
// This oracle runs the user's date_trunc, which Arc rewrites at second to day (to
// TIMESTAMPTZ epoch arithmetic), so over a naive column the hour bucket's type
// differs from the oracle's: there each bucket's count is checked against the
// wall reading's rows of that hour, counted in Go, instead (bucketsOnNaive).
var olPaths = []struct {
	name, q, suffix string
	bucketsOnNaive  bool
}{
	{name: "scan", q: "SELECT time, host FROM %s WHERE "},
	{name: "top-N", q: "SELECT time, host FROM %s WHERE ", suffix: " ORDER BY time DESC LIMIT 4"},
	{name: "grouped", q: "SELECT host, count(*), avg(usage_idle) FROM %s WHERE ", suffix: " GROUP BY host"},
	{name: "footer-month", q: "SELECT date_trunc('month', time), count(*) FROM %s WHERE ", suffix: " GROUP BY 1 ORDER BY 1"},
	{name: "footer-hour", q: "SELECT date_trunc('hour', time), count(*) FROM %s WHERE ", suffix: " GROUP BY 1 ORDER BY 1", bucketsOnNaive: true},
	{name: "count", q: "SELECT count(*) FROM %s WHERE "},
}

// Every path × predicate over a TIMESTAMPTZ and a naive time column: the rows are
// those of the applied instants on cpu and of the wall instants on naive, and the
// planned files cover every one.
func TestOffsetLiteralEndToEnd(t *testing.T) {
	f := newOLFixture(t)
	for i, p := range olPredicates {
		for _, m := range []struct {
			meas    string
			applied bool
		}{{"cpu", true}, {"naive", false}} {
			want := f.keeps(t, i, m.applied)
			if want == 0 || want == len(f.rows) || want == f.keeps(t, i, !m.applied) {
				t.Fatalf("%s over %s: keeps %d of %d (the other reading %d): the case does not tell the readings apart",
					p.pred, m.meas, want, len(f.rows), f.keeps(t, i, !m.applied))
			}
			for _, path := range olPaths {
				q := fmt.Sprintf(path.q, m.meas) + p.pred + path.suffix
				if path.bucketsOnNaive && !m.applied {
					f.olServe(t, q, m.meas, p.pred, true, func(rec arrow.Record) {
						olCheckHourBuckets(t, q, rec, f.hourBuckets(t, i, false), f.hourBuckets(t, i, true))
					})
					continue
				}
				got := f.olRun(t, q, m.meas, p.pred, true)
				if (path.name == "scan" || path.name == "count") && got != int64(want) {
					t.Errorf("%s: %d rows, the %s reading keeps %d", q, got, map[bool]string{true: "applied", false: "wall"}[m.applied], want)
				}
			}
		}
	}
}

// olCheckHourBuckets checks a served date_trunc('hour'), count(*) record bucket
// for bucket against want (the wall reading's); applied, the other reading's
// buckets, must differ from want, or the case cannot catch an engine that applied
// the offset.
func olCheckHourBuckets(t *testing.T, q string, rec arrow.Record, want, applied map[string]int64) {
	t.Helper()
	if maps.Equal(want, applied) {
		t.Fatalf("%s: both readings give the buckets %v: the case does not tell them apart", q, want)
	}
	if rec.NumCols() != 2 {
		t.Fatalf("%s: %d columns", q, rec.NumCols())
	}
	ts, ok := rec.Column(0).(*array.Timestamp)
	if !ok {
		t.Fatalf("%s: bucket column %T", q, rec.Column(0))
	}
	unit := ts.DataType().(*arrow.TimestampType).Unit
	cnt, ok := rec.Column(1).(*array.Int64)
	if !ok {
		t.Fatalf("%s: count column %T", q, rec.Column(1))
	}
	got := map[string]int64{}
	for r := 0; r < int(rec.NumRows()); r++ {
		if ts.IsNull(r) || cnt.IsNull(r) {
			t.Fatalf("%s: row %d has a NULL", q, r)
		}
		b := ts.Value(r).ToTime(unit).UTC().Format(time.RFC3339Nano)
		if _, dup := got[b]; dup {
			t.Errorf("%s: bucket %v twice", q, b)
		}
		got[b] = cnt.Value(r)
	}
	if !maps.Equal(got, want) {
		t.Errorf("%s: buckets %v, the wall reading's are %v", q, got, want)
	}
}

// The three Grafana panels a non-UTC server sent in the live run (LOCALHOST RAW00,
// RAW12, RAW21), verbatim: double-quoted identifiers, `(time)`, and the builder's
// bucket. Also over the naive measurement.
func TestOffsetLiteralGrafanaLocalhostPanels(t *testing.T) {
	f := newOLFixture(t)
	const tf = "(time) >= '2024-01-01T01:00:00+01:00' AND (time) < '2024-01-02T01:00:00+01:00'"
	panels := []string{
		`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS "time", "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + tf + ` GROUP BY 1, 2 ORDER BY 1`,
		`SELECT time, usage_idle FROM cpu WHERE ` + tf,
		`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 86400) * 86400) AS time, avg(usage_idle) AS mean FROM cpu WHERE ` + tf + ` GROUP BY 1 ORDER BY 1`,
	}
	for _, m := range []struct {
		meas    string
		applied bool
	}{{"cpu", true}, {"naive", false}} {
		for i, q := range panels {
			if m.meas != "cpu" {
				q = strings.Replace(strings.Replace(q, `FROM "cpu"`, `FROM "naive"`, 1), "FROM cpu", "FROM naive", 1)
			}
			got := f.olRun(t, q, m.meas, tf, true)
			if i == 1 {
				if want := f.keeps(t, 0, m.applied); got != int64(want) {
					t.Errorf("%s: %d rows, want %d", q, got, want)
				}
			}
		}
	}
	// The router's emitted now() literals stay the Z form only (rt-1a).
	for _, bad := range []string{"2024-01-01T01:00:00.000000+01:00", "2024-01-01T01:00:00+01:00"} {
		if engineTimestampLit.MatchString(bad) {
			t.Errorf("%s matches engineTimestampLit: nowLitsEmitted would accept an offset now() literal", bad)
		}
	}
	if z := "2024-01-01T00:00:00.000000Z"; !engineTimestampLit.MatchString(z) {
		t.Errorf("%s: the Z form must stay accepted", z)
	}
}

// Predicates that are no range, served on the unpruned read: IN mixing a Z and an
// offset literal (one instant applied, the other the same on both readings) and
// count_if over an offset literal.
func TestOffsetLiteralInAndCountIf(t *testing.T) {
	f := newOLFixture(t)
	const in = "time IN ('2024-01-01T01:00:00+01:00', '2024-01-01T00:00:00Z')"
	for _, m := range []struct {
		meas string
		want int64 // applied: 00:00 twice, one row; wall: 01:00 and 00:00, two
	}{{"cpu", 1}, {"naive", 2}} {
		q := "SELECT host, count(*) FROM " + m.meas + " WHERE " + in + " GROUP BY host"
		f.olRun(t, q, m.meas, in, false)
		if got := f.olRun(t, "SELECT count(*) FROM "+m.meas+" WHERE "+in, m.meas, in, false); got != m.want {
			t.Errorf("%s IN: %d rows, want %d", m.meas, got, m.want)
		}
		pred := "time >= '2024-01-01T01:00:00+01:00'"
		f.olRun(t, "SELECT count_if("+pred+") FROM "+m.meas+" WHERE "+pred, m.meas, pred, true)
	}
}

// An explicit cast reverses the column rule (DuckDB: '…'::timestamp on a
// TIMESTAMPTZ column compares the wall instant), so the engine never serves one:
// the router declines it or the engine reports it unsupported, and DuckDB answers.
func TestOffsetLiteralCastsStayOnDuckDB(t *testing.T) {
	f := newOLFixture(t)
	for _, q := range []string{
		"SELECT time, host FROM cpu WHERE time >= '2024-01-01T01:00:00+01:00'::timestamp",
		"SELECT time, host FROM cpu WHERE time >= TIMESTAMP '2024-01-01T01:00:00+01:00'",
		"SELECT time, host FROM naive WHERE time >= '2024-01-01T01:00:00+01:00'::timestamptz",
		"SELECT count(*) FROM naive WHERE time >= TIMESTAMPTZ '2024-01-01T01:00:00+01:00'",
	} {
		meas := "cpu"
		if strings.Contains(q, "naive") {
			meas = "naive"
		}
		deps := f.deps
		deps.ConvertedSQL = olRead(q, meas, "read_parquet("+quotePath(f.glob(t, meas))+", hive_partitioning=false)")
		d := Decide(q, "prod", deps)
		if !d.Eligible {
			t.Logf("the router declines: %s", q)
			continue
		}
		plan, ok := deps.planEngine(context.Background(), d)
		if !ok {
			t.Logf("the router does not plan: %s", q)
			continue
		}
		reader, err := arcxengine.QueryStream(plan.sql, d.Ctx)
		if err == nil {
			reader.Release()
			t.Errorf("%s: served by the engine", q)
			continue
		}
		if !strings.Contains(err.Error(), "unsupported") {
			t.Errorf("%s: engine error %v, want a decline", q, err)
		}
		t.Logf("the engine declines (%v): %s", err, q)
	}
}
