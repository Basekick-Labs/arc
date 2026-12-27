//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/metrics"
)

// bn-1a end to end: the aliased buckets, and the unaliased ones whose name Arc's
// rewrite keeps, go Decide → planEngine → the engine and match the oracle; a
// quoted-column bucket at second to day never plans (bn-1b (a)), and the census
// counts it with the grouped declines. The oracle here runs the user's SQL without
// Arc's rewrite, so the names against the rewrite are pinned in
// api.TestArcxBucketColumnNamesMatchArcsDuckDBPath.
func TestBucketNameEndToEnd(t *testing.T) {
	f := newQIFixture(t)
	ctx := context.Background()
	for _, c := range []struct{ q, col0 string }{
		{`SELECT date_trunc('hour', time) AS time, count(*) FROM cpu WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, "time"},
		{`SELECT date_trunc('hour', time) AS "time", avg("v") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, "time"},
		{`SELECT date_trunc('minute', time) AS "Time", max(v) FROM cpu WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, "Time"},
		{`SELECT date_trunc('second', time) AS time, count(*) FROM cpu WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, "time"},
		{`SELECT date_trunc('day', time) AS t, count(*) FROM cpu GROUP BY 1 ORDER BY 1`, "t"},
		{`SELECT date_trunc('hour', time) AS bucket, "host", avg(v) FROM cpu GROUP BY 1, 2 ORDER BY 1, 2`, "bucket"},
		{`SELECT date_trunc('minute', time) AS "time", "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY 1`, "time"},
		{`SELECT ` + gfB + `, "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY 1`, "time"},
		// Unaliased, named alike on both paths. Unfiltered, the fixture's NULL-time
		// row is a NULL bucket, which the footer compare reads since bn-1b.
		{`SELECT date_trunc('month', time), count(*) FROM cpu WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, `date_trunc('month', "time")`},
		{`SELECT date_trunc('month', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1`, `date_trunc('month', "time")`},
		{`SELECT date_trunc('year', time), count(*) FROM cpu GROUP BY 1`, `date_trunc('year', "time")`},
		{`SELECT date_trunc('month', "time"), count(*) FROM cpu WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, `date_trunc('month', "time")`},
	} {
		d, deps, rec := qiRun(t, f, c.q)
		if rec.NumRows() == 0 {
			t.Errorf("%s: no rows; the fixture is vacuous", c.q)
		}
		if got := rec.ColumnName(0); got != c.col0 {
			t.Errorf("%s: column 0 is named %q, want %q", c.q, got, c.col0)
		}
		if diff, err := deps.compareToOracle(ctx, d, rec); err != nil || diff != "" {
			t.Errorf("%s: diff %q err %v", c.q, diff, err)
		}
		rec.Release()
	}
	for _, q := range bnQuotedFixedUnit {
		deps := f.deps
		deps.ConvertedSQL = q
		if d := Decide(q, "prod", deps); d.Eligible {
			t.Errorf("%s: routed as %s", q, d.Shape)
		}
		want := "group_by"
		if strings.Contains(q, "HAVING") {
			want = "having"
		}
		if got, _ := CensusClassify(q, "prod"); got != want {
			t.Errorf("%s: census %q, want %q", q, got, want)
		}
	}
	// bn-1b: the renamed items route, and the serve path's reader (engineStream)
	// carries the relabelled name in its schema and in every batch. The names against
	// Arc's rewrite and DuckDB are pinned in api.TestArcxBucketColumnNamesMatchArcsDuckDBPath
	// (this fixture's oracle runs the user's SQL without that rewrite).
	served := 0
	for _, q := range bnRenamed {
		deps := f.deps
		deps.ConvertedSQL = f.converted(t, q)
		deps.Metrics = &planRecorder{}
		d := Decide(q, "prod", deps)
		if !d.Eligible || d.Relabel.To == "" {
			t.Errorf("%s: not routed relabelled (%v, %+v)", q, d.Eligible, d.Relabel)
			continue
		}
		if got, _ := CensusClassify(q, "prod"); got != "eligible" {
			t.Errorf("%s: census %q, want eligible", q, got)
		}
		plan, ok := deps.planEngine(ctx, d)
		if !ok {
			t.Errorf("%s: planEngine declined", q)
			continue
		}
		r, refused := deps.serveQuery(d, plan, "bn-1b test")
		ok := r != nil && refused == nil
		if !ok {
			continue // a column this fixture lacks (ts): DuckDB answers
		}
		served++
		if got := r.Schema().Field(d.Relabel.Pos).Name; got != d.Relabel.To {
			t.Errorf("%s: served column %d named %q, want %q", q, d.Relabel.Pos, got, d.Relabel.To)
		}
		for r.Next() {
			if b := r.RecordBatch(); b.Schema() != r.Schema() {
				t.Errorf("%s: a batch is not served under the reader's schema", q)
			}
		}
		if err := r.Err(); err != nil {
			t.Errorf("%s: %v", q, err)
		}
		r.Release()
	}
	if served < len(bnRenamed)-2 {
		t.Errorf("only %d of %d renamed items served; the fixture is vacuous", served, len(bnRenamed))
	}
}

// The builders still emit the alias, and an unaliased bucket the router keeps
// reaches the engine as before.
func TestBucketNameEngineSQL(t *testing.T) {
	const arr = "['/p.parquet']"
	for _, c := range []struct{ q, want string }{
		{`SELECT date_trunc('hour', time) AS time, count(*) FROM cpu GROUP BY 1`,
			`SELECT date_trunc('hour', time) AS time, count(*) FROM read_parquet(['/p.parquet']) GROUP BY 1`},
		{`SELECT date_trunc('hour', time) AS "Time", avg(v) FROM cpu GROUP BY 1 ORDER BY 1`,
			`SELECT date_trunc('hour', time) AS Time, avg(v) FROM read_parquet(['/p.parquet']) GROUP BY 1 ORDER BY 1 ASC NULLS LAST`},
		{`SELECT date_trunc('month', time), count(*) FROM cpu GROUP BY 1`,
			`SELECT date_trunc('month', time), count(*) FROM read_parquet(['/p.parquet']) GROUP BY 1`},
		{`SELECT date_trunc('Year', "time"), count(*) FROM cpu GROUP BY 1`,
			`SELECT date_trunc('Year', time), count(*) FROM read_parquet(['/p.parquet']) GROUP BY 1`},
	} {
		d := Decide(c.q, "prod", Deps{Mode: ModeShadow})
		if !d.Eligible {
			t.Errorf("not routed: %s", c.q)
			continue
		}
		if got, ok := engineSQLFor(d, arr); !ok || got != c.want {
			t.Errorf("%s:\n got  %q\n want %q", c.q, got, c.want)
		}
	}
}

// serveRecorder is shadowRecorder plus the serve outcomes.
type serveRecorder struct{ shadowRecorder }

func (r *serveRecorder) ArcxServeOutcome(_, outcome string) { r.got = append(r.got, "serve:"+outcome) }

// A relabel the engine's schema does not fit (here, an engine-side name the engine
// does not give) is an engine error, never a panic: the serve path counts the error
// outcome before writing a byte and DuckDB answers; the shadow files the error alarm.
func TestRelabelMisfitIsAnEngineError(t *testing.T) {
	f := newQIFixture(t)
	ctx := context.Background()
	q := `SELECT date_trunc('hour', time), count(*) FROM cpu WHERE ` + gfQW + ` GROUP BY 1`
	deps := f.deps
	deps.ConvertedSQL = f.converted(t, q)
	d := Decide(q, "prod", deps)
	if !d.Eligible || d.Relabel.To == "" {
		t.Fatalf("not routed relabelled: %+v", d.Relabel)
	}
	d.Relabel.From = `date_trunc('hour', time)`
	plan, ok := deps.planEngine(ctx, d)
	if !ok {
		t.Fatal("planEngine declined")
	}
	rec := &serveRecorder{}
	deps.Metrics = rec
	if r, _ := deps.serveQuery(d, plan, "bn-1b test"); r != nil {
		r.Release()
		t.Fatal("served under a relabel its schema does not fit")
	}
	if len(rec.got) != 1 || rec.got[0] != "serve:"+metrics.ServeError {
		t.Fatalf("serve outcome %q", rec.got)
	}
	rec.got = nil
	deps.runShadow(ctx, d, plan.sql)
	if len(rec.got) != 1 || rec.got[0] != metrics.ShadowError {
		t.Fatalf("shadow outcome %q", rec.got)
	}
}
