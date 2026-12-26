package arcxrouter

import (
	"strings"
	"testing"
)

// bn-1a: serve mode must not change a column's name. Arc's DuckDB path rewrites
// date_trunc over a fixed-length unit and an unquoted column into epoch arithmetic
// (api.rewriteDateTrunc), so an UNALIASED such item is named after that
// `make_timestamptz(…)` expression there, while the engine names it
// `date_trunc(…)`. The router declines exactly those items; the column names of
// what still routes are pinned against Arc's real DuckDB path in
// api.TestArcxBucketColumnNamesMatchArcsDuckDBPath.

// bnWhere is a time-range filter both bucket shapes accept (the footer shape needs
// one for a sub-hour unit).
const bnWhere = `time >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z'`

// bnRenamed: unaliased items whose DuckDB-path name differs from the engine's, each
// of which routed before bn-1a. The comment is the name each path gives (probed
// through Arc's rewrite and DuckDB 1.5.6).
var bnRenamed = []string{
	// The footer shape (date_trunc_count): DuckDB `make_timestamptz(…)`, arcx
	// `date_trunc('hour', "time")`. Grafana code mode, live panel C-RAW15.
	`SELECT date_trunc('hour', time), count(*) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('day', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
	`SELECT date_trunc('minute', time), count(*) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1`,
	`SELECT date_trunc('second', time), count(*) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1 ORDER BY 1`,
	`SELECT date_trunc('HOUR', time), count(*) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('hour', time), count(*) FROM "cpu" WHERE (time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-02T00:00:00Z' GROUP BY 1 ORDER BY 1`,
	// The footer shape's builder emits `time`, whatever the spelling: DuckDB names the
	// column after the spelling (`date_trunc('month', "TIME")`), arcx after `time`.
	`SELECT date_trunc('month', TIME), count(*) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('year', Time), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
	`SELECT date_trunc('month', "TIME"), count(*) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('Month', "Time"), count(*) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('hour', TIME), count(*) FROM cpu GROUP BY 1`,
	// The grouped shape: every fixed-width unit, any position, beside tags,
	// aliased aggregates, HAVING, ORDER BY.
	`SELECT date_trunc('hour', time), avg(v) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('hour', time), host, avg(v) FROM cpu GROUP BY 1, 2`,
	`SELECT host, date_trunc('minute', time), count(*) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1, 2`,
	`SELECT count(*), date_trunc('hour', Time) FROM cpu GROUP BY 2`,
	`SELECT date_trunc('day', ts), sum(v) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('second', time), max(v) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1`,
	`SELECT date_trunc('Hour', TIME), avg(v) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('hour', time), count(*) AS n FROM cpu GROUP BY 1`,
	`SELECT date_trunc('minute', time), count(*) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('hour', time), avg("v") AS "mean" FROM "cpu" WHERE (time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-02T00:00:00Z' GROUP BY 1 ORDER BY 1`,
	`SELECT date_trunc('hour', time), host, max(v) FROM cpu GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 5`,
	`SELECT date_trunc('day', time), count(*) FROM cpu GROUP BY 1 HAVING count(*) > 1`,
}

// bnAliased: each renamed item's aliased twin, the form Grafana's builder and its
// time-series frame use; the alias names the column on both paths.
var bnAliased = []struct{ q, alias string }{
	{`SELECT date_trunc('hour', time) AS time, count(*) FROM cpu GROUP BY 1`, "time"},
	{`SELECT date_trunc('day', time) AS "time", count(*) FROM cpu GROUP BY 1 ORDER BY 1`, "time"},
	{`SELECT date_trunc('minute', time) AS bucket, count(*) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1`, "bucket"},
	{`SELECT date_trunc('hour', time) AS "Time", avg(v) FROM cpu GROUP BY 1`, "Time"},
	{`SELECT date_trunc('hour', time) AS t, host, avg(v) FROM cpu GROUP BY 1, 2`, "t"},
	{`SELECT host, date_trunc('minute', time) AS time, count(*) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1, 2`, "time"},
	{`SELECT count(*), date_trunc('hour', Time) AS b FROM cpu GROUP BY 2`, "b"},
	{`SELECT date_trunc('second', time) AS time, max(v) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1`, "time"},
	{`SELECT date_trunc('hour', time) AS "time", avg("v") AS "mean" FROM "cpu" WHERE (time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-02T00:00:00Z' GROUP BY 1 ORDER BY 1`, "time"},
	{`SELECT date_trunc('day', time) AS time, count(*) FROM cpu GROUP BY 1 HAVING count(*) > 1`, "time"},
}

// bnSameName: unaliased items that keep their name, so they keep routing. Arc's
// rewrite leaves a month or year unit alone.
var bnSameName = []struct{ q, shape string }{
	{`SELECT date_trunc('month', time), count(*) FROM cpu GROUP BY 1`, ShapeDateTruncCent},
	{`SELECT date_trunc('Year', time), count(*) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1 ORDER BY 1`, ShapeDateTruncCent},
	{`SELECT date_trunc('month', "time"), count(*) FROM cpu GROUP BY 1`, ShapeDateTruncCent},
	{`SELECT date_trunc('Year', "time"), count(*) FROM "cpu" WHERE ` + bnWhere + ` GROUP BY 1`, ShapeDateTruncCent},
}

// bnQuotedFixedUnit: a second-to-day bucket over a double-quoted column, aliased or
// not, in either shape. Arc's rewrite leaves the call alone, so DuckDB's own
// date_trunc answers TIMESTAMP over a naive column, where the engine's bucket is
// TIMESTAMPTZ (quotedFixedUnitBucket). Each of these routed before.
var bnQuotedFixedUnit = []string{
	`SELECT date_trunc('hour', "time"), count(*) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('Minute', "time"), count(*) FROM "cpu" WHERE ` + bnWhere + ` GROUP BY 1`,
	`SELECT date_trunc('second', "time"), count(*) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1 ORDER BY 1`,
	`SELECT date_trunc('Day', "time"), count(*) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('hour', "time"), count(*) FROM cpu WHERE host = 'web1' GROUP BY 1`,
	`SELECT date_trunc('hour', "time"), avg(v) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('hour', "TIME"), host, avg(v) FROM cpu GROUP BY 1, 2`,
	`SELECT date_trunc('hour', "Time"), count(*) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('minute', "TIME"), count(*) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1 ORDER BY 1`,
	`SELECT date_trunc('day', "ts"), sum(v) FROM cpu GROUP BY 1`,
	`SELECT date_trunc('hour', "time") AS "b", avg("v") FROM cpu GROUP BY 1 ORDER BY "b"`,
	`SELECT date_trunc('minute', "time") AS "time", "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + bnWhere + ` GROUP BY 1, 2 ORDER BY 1`,
	`SELECT count(*), date_trunc('hour', "Time") AS b FROM cpu GROUP BY 2`,
}

func TestQuotedFixedUnitBucketDeclines(t *testing.T) {
	for _, q := range bnQuotedFixedUnit {
		if m, ok := eligibleShape(q); ok {
			t.Errorf("routed as %s; over a naive column its type would differ from Arc's DuckDB path: %s", m.shape, q)
		}
		// The same query with the column written bare is not refused for its type: it
		// is the rewritten form, TIMESTAMPTZ on both paths. (Unaliased, it is refused
		// for its name instead, bn-1a.)
		bare := strings.NewReplacer(`"time"`, "time", `"TIME"`, "TIME", `"Time"`, "Time", `"ts"`, "ts").Replace(q)
		if strings.Contains(strings.ToLower(bare), " as ") {
			if _, ok := eligibleShape(bare); !ok {
				t.Errorf("the bare spelling must route (the case is vacuous): %s", bare)
			}
		}
	}
}

func TestUnaliasedRenamedBucketDeclines(t *testing.T) {
	for _, q := range bnRenamed {
		if m, ok := eligibleShape(q); ok {
			t.Errorf("routed as %s; its column would be named differently than on Arc's DuckDB path: %s", m.shape, q)
		}
	}
}

func TestAliasedBucketStillRoutes(t *testing.T) {
	for _, c := range bnAliased {
		m, ok := eligibleShape(c.q)
		if !ok || m.shape != ShapeScanAggGrouped {
			t.Errorf("not routed grouped (%q, %v): %s", m.shape, ok, c.q)
			continue
		}
		if m.bucketAlias != c.alias {
			t.Errorf("bucket alias %q, want %q: %s", m.bucketAlias, c.alias, c.q)
		}
	}
}

func TestUnaliasedSameNameBucketStillRoutes(t *testing.T) {
	for _, c := range bnSameName {
		if m, ok := eligibleShape(c.q); !ok || m.shape != c.shape {
			t.Errorf("shape (%q, %v), want %q: %s", m.shape, ok, c.shape, c.q)
		}
	}
}

// Grafana's builder always aliases its bucket: its default panel and the date_trunc
// spelling of it route.
func TestBuilderBucketFormsRoute(t *testing.T) {
	for _, q := range []string{
		`SELECT ` + gfB + `, "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY 1`,
		`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 3600) * 3600) AS "time", sum("v") AS "sum" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1 ORDER BY 1 DESC`,
		`SELECT date_trunc('minute', time) AS "time", "host", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY 1`,
	} {
		if m, ok := eligibleShape(q); !ok || m.shape != ShapeScanAggGrouped {
			t.Errorf("not routed grouped (%q, %v): %s", m.shape, ok, q)
		}
	}
}

// Bucket forms that never routed and still don't: Arc rewrites time_bucket too, and
// an unaliased epoch-math bucket would need DuckDB's derived name reproduced.
func TestOtherBucketFormsStillDecline(t *testing.T) {
	for _, q := range []string{
		`SELECT time_bucket(INTERVAL '1 hour', time), count(*) FROM cpu GROUP BY 1`,
		`SELECT time_bucket(INTERVAL '1 hour', time) AS time, avg(v) FROM cpu GROUP BY 1`,
		`SELECT time_bucket('1 hour', time), avg(v) FROM cpu GROUP BY 1`,
		`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60), avg(v) FROM cpu GROUP BY 1`,
		`SELECT date_trunc('week', time), count(*) FROM cpu GROUP BY 1`,
		`SELECT date_trunc('week', time) AS time, count(*) FROM cpu GROUP BY 1`,
		`SELECT date_trunc('hour', time) FROM cpu`,
		`SELECT date_trunc('hour', time), v FROM cpu ORDER BY time LIMIT 10`,
		`SELECT max(date_trunc('hour', time)) FROM cpu`,
		`SELECT count(date_trunc('hour', time)) FROM cpu`,
		`SELECT host, max(date_trunc('hour', time)) FROM cpu GROUP BY 1`,
	} {
		if m, ok := eligibleShape(q); ok {
			t.Errorf("routed as %s: %s", m.shape, q)
		}
	}
}
