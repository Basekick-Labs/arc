//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
)

// naiveBucketFixture is one hourly file of cpu whose time column is a NAIVE
// TIMESTAMP (ts-gate serves naive columns as DuckDB does), with a DOUBLE v.
type naiveBucketFixture struct {
	deps Deps
	file string
	glob string
	db   *sql.DB
}

func newNaiveBucketFixture(t *testing.T) naiveBucketFixture {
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
	dir := filepath.Join(base, "prod", "cpu", "2024", "01", "01", "00")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "f.parquet")
	if _, err := db.Exec(`COPY (SELECT TIMESTAMP '2024-01-01 00:00:00' + INTERVAL (g*7) MINUTE AS time,
 (g*1.5)::DOUBLE AS v, CASE WHEN g%2=0 THEN 'a' ELSE 'b' END AS host FROM range(8) r(g)) TO '` + file + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	deps := newLocalDeps(t, base)
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	glob, err := storage.GetStoragePath(deps.Storage, "prod", "cpu")
	if err != nil {
		t.Fatal(err)
	}
	return naiveBucketFixture{deps: deps, file: file, glob: glob, db: db}
}

// read is the user's query over the fixture file, as DuckDB runs it: Arc's rewrite
// leaves a quoted column's date_trunc alone, so this is the DuckDB path's SQL.
func (f naiveBucketFixture) read(q string) string {
	return replaceFrom(q, "FROM read_parquet("+quotePath(f.glob)+", hive_partitioning=false)")
}

func replaceFrom(q, read string) string {
	for _, from := range []string{`FROM "cpu"`, "FROM cpu"} {
		if strings.Contains(q, from) {
			return strings.Replace(q, from, read, 1)
		}
	}
	return q
}

// duckType is DuckDB's type for result column 0 of sql.
func (f naiveBucketFixture) duckType(t *testing.T, q string) string {
	t.Helper()
	rows, err := f.db.QueryContext(context.Background(), q)
	if err != nil {
		t.Fatalf("DuckDB: %v\n%s", err, q)
	}
	defer rows.Close()
	cts, err := rows.ColumnTypes()
	if err != nil {
		t.Fatal(err)
	}
	return cts[0].DatabaseTypeName()
}

// engineType is the engine's Arrow type for result column 0 of its sql.
func (f naiveBucketFixture) engineType(t *testing.T, engineSQL string) arrow.DataType {
	t.Helper()
	r, err := arcxengine.QueryStream(engineSQL, arcxengine.Context{
		Database: "prod", Measurement: "cpu", TimeColumn: timeColumn, AllowedDirs: f.deps.AllowedDirs,
	})
	if err != nil {
		t.Fatalf("engine: %v\n%s", err, engineSQL)
	}
	defer r.Release()
	return r.Schema().Field(0).Type
}

// bn-1b (a): a second-to-day bucket over a double-quoted column was served with a
// different type than Arc's DuckDB path gives it, over a naive time column. The router
// emitted the column bare, so the engine ran exactly the SQL of the bare spelling,
// whose bucket is TIMESTAMPTZ (the rewritten form's type), while DuckDB ran its own
// date_trunc over the quoted column: TIMESTAMP. The router now declines the form.
func TestQuotedFixedUnitBucketTypeMismatchExisted(t *testing.T) {
	f := newNaiveBucketFixture(t)
	arr := "[" + quotePath(f.file) + "]"
	for _, c := range []struct {
		q         string
		engineSQL string // what the router emitted for q before it declined it
	}{
		{`SELECT date_trunc('hour', "time"), count(*) FROM cpu GROUP BY 1`,
			`SELECT date_trunc('hour', time), count(*) FROM read_parquet(` + arr + `) GROUP BY 1`},
		{`SELECT date_trunc('day', "time"), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
			`SELECT date_trunc('day', time), count(*) FROM read_parquet(` + arr + `) GROUP BY 1`},
		{`SELECT date_trunc('hour', "time"), avg(v) FROM cpu GROUP BY 1`,
			`SELECT date_trunc('hour', time), avg(v) FROM read_parquet(` + arr + `) GROUP BY 1`},
		{`SELECT date_trunc('minute', "time") AS "time", "host", avg("v") AS "mean" FROM "cpu" GROUP BY 1, 2`,
			`SELECT date_trunc('minute', time) AS time, host, avg(v) AS mean FROM read_parquet(` + arr + `) GROUP BY 1, 2`},
	} {
		if got := f.duckType(t, f.read(c.q)); got != "TIMESTAMP" {
			t.Errorf("%s: DuckDB's bucket is %s, want TIMESTAMP (the fixture is not naive)", c.q, got)
		}
		ts, ok := f.engineType(t, c.engineSQL).(*arrow.TimestampType)
		if !ok || ts.TimeZone == "" {
			t.Errorf("%s: the engine's bucket is %v, not TIMESTAMPTZ: the mismatch this guards is gone", c.q, f.engineType(t, c.engineSQL))
		}
		deps := f.deps
		deps.ConvertedSQL = f.read(c.q)
		if d := Decide(c.q, "prod", deps); d.Eligible {
			t.Errorf("%s: routed as %s", c.q, d.Shape)
		}
	}
	// A month or year bucket follows the column's type in the engine: still routed,
	// and typed as DuckDB types it.
	q := `SELECT date_trunc('month', "time"), count(*) FROM cpu GROUP BY 1`
	deps := f.deps
	deps.ConvertedSQL = f.read(q)
	d := Decide(q, "prod", deps)
	if !d.Eligible || d.Shape != ShapeDateTruncCent {
		t.Fatalf("%s: not routed as the footer shape (%v, %s)", q, d.Eligible, d.Shape)
	}
	esql, ok := engineSQLFor(d, arr)
	if !ok {
		t.Fatalf("%s: no engine SQL", q)
	}
	if got := f.duckType(t, f.read(q)); got != "TIMESTAMP" {
		t.Errorf("%s: DuckDB's bucket is %s, want TIMESTAMP", q, got)
	}
	if ts, ok := f.engineType(t, esql).(*arrow.TimestampType); !ok || ts.TimeZone != "" {
		t.Errorf("%s: the engine's bucket is %v, want a naive timestamp", q, f.engineType(t, esql))
	}
}

// bn-1b (c): the shadow sees finding 4. Each Decision is the one Decide built for the
// quoted form before (a) declined it: the grouped builder emits the de-quoted column,
// so the bare spelling's Decision is the quoted one's, and the footer Decision differs
// from a routed month one only in its unit. Over the naive fixture the engine's zoned
// bucket meets DuckDB's naive one, which the value comparators read as the same
// instants: before (c) these matched.
func TestShadowAlarmsOnAQuotedBucketTypeDifference(t *testing.T) {
	f := newNaiveBucketFixture(t)
	ctx := context.Background()
	decide := func(q string) Decision {
		t.Helper()
		deps := f.deps
		deps.ConvertedSQL = f.read(q)
		d := Decide(q, "prod", deps)
		if !d.Eligible {
			t.Fatalf("%s: not routed", q)
		}
		return d
	}
	footer := decide(`SELECT date_trunc('month', "time"), count(*) FROM cpu GROUP BY 1`)
	footer.Unit = "hour"
	for _, c := range []struct {
		d      Decision
		quoted string
	}{
		{decide(`SELECT date_trunc('hour', time) AS b, count(*) FROM cpu GROUP BY 1`),
			`SELECT date_trunc('hour', "time") AS b, count(*) FROM cpu GROUP BY 1`},
		{decide(`SELECT date_trunc('minute', time) AS "time", "host", avg("v") AS "mean" FROM "cpu" GROUP BY 1, 2`),
			`SELECT date_trunc('minute', "time") AS "time", "host", avg("v") AS "mean" FROM "cpu" GROUP BY 1, 2`},
		{footer, `SELECT date_trunc('hour', "time"), count(*) FROM cpu GROUP BY 1`},
	} {
		if c.d.Shape == ShapeScanAggGrouped && c.d.BucketCol != "time" {
			t.Fatalf("%s: bucket column %q; the quoted form's is the de-quoted time", c.quoted, c.d.BucketCol)
		}
		deps := f.deps
		deps.ConvertedSQL = f.read(c.quoted)
		rec := &shadowRecorder{}
		deps.Metrics = rec
		plan, ok := deps.planEngine(ctx, c.d)
		if !ok {
			t.Fatalf("%s: planEngine declined", c.quoted)
		}
		deps.runShadow(ctx, c.d, plan.sql)
		if len(rec.got) != 1 || rec.got[0] != metrics.ShadowMismatch {
			t.Errorf("%s: shadow outcome %q, want a mismatch", c.quoted, rec.got)
		}
		reader, err := arcxengine.QueryStream(plan.sql, c.d.Ctx)
		if err != nil {
			t.Fatal(err)
		}
		r, err := drainReaderToRecord(reader, ShadowMaxRows)
		reader.Release()
		if err != nil {
			t.Fatal(err)
		}
		diff, err := deps.compareToOracle(ctx, c.d, r)
		r.Release()
		if err != nil || !strings.Contains(diff, "type differs") {
			t.Errorf("%s: diff %q (%v), want the type difference", c.quoted, diff, err)
		}
	}
}
