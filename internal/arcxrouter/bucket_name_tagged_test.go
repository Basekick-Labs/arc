//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"strings"
	"testing"
)

// bn-1a end to end: the aliased buckets, and the unaliased ones whose name Arc's
// rewrite keeps, go Decide → planEngine → the engine and match the oracle; an
// unaliased bucket the rewrite renames never plans, and the census counts it with
// the grouped declines. The oracle here runs the user's SQL without Arc's rewrite,
// so the names against the rewrite are pinned in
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
		// Unaliased, named alike on both paths.
		// Filtered: the footer shape's oracle compare cannot scan the NULL-time bucket
		// an unfiltered query over this fixture has (pre-existing, not a name matter).
		{`SELECT date_trunc('month', time), count(*) FROM cpu WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, `date_trunc('month', "time")`},
		{`SELECT date_trunc('hour', "time"), count(*) FROM cpu WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, `date_trunc('hour', "time")`},
		{`SELECT date_trunc('hour', "time"), avg("v") FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, `date_trunc('hour', "time")`},
		// The footer shape declines "Time" (its builder writes `time`); the grouped
		// shape takes it and carries the spelling.
		{`SELECT date_trunc('hour', "Time"), count(*) FROM cpu GROUP BY 1 ORDER BY 1`, `date_trunc('hour', "Time")`},
		{`SELECT date_trunc('minute', "TIME"), count(*) FROM cpu WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1`, `date_trunc('minute', "TIME")`},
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
	for _, q := range bnRenamed {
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
		{`SELECT date_trunc('hour', "time"), count(*) FROM cpu GROUP BY 1`,
			`SELECT date_trunc('hour', time), count(*) FROM read_parquet(['/p.parquet']) GROUP BY 1`},
		{`SELECT date_trunc('hour', "Time"), count(*) FROM cpu GROUP BY 1`,
			`SELECT date_trunc('hour', Time), count(*) FROM read_parquet(['/p.parquet']) GROUP BY 1`},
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
