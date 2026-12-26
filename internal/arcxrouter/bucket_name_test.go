package arcxrouter

import (
	"strings"
	"testing"
)

// bn-1a: serve mode must not change a column's name. Arc's DuckDB path rewrites
// date_trunc over a fixed-length unit and an unquoted column into epoch arithmetic
// (api.rewriteDateTrunc), so an UNALIASED such item is named after that
// `make_timestamptz(…)` expression there, while the engine names it
// `date_trunc(…)`. bn-1a declined those items; bn-1b routes them again and relabels
// the engine's column to Arc's name (columnRelabel). The names are pinned against
// Arc's rewrite and its DuckDB in api.TestBucketNameFormatterMatchesEmbeddedDuckDB
// (untagged) and through the engine in api.TestArcxBucketColumnNamesMatchArcsDuckDBPath.

// bnWhere is a time-range filter both bucket shapes accept (the footer shape needs
// one for a sub-hour unit).
const bnWhere = `time >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z'`

// bnRenamed: unaliased items whose DuckDB-path name differs from the engine's, each
// of which routed before bn-1a, declined under bn-1a and routes relabelled since
// bn-1b. The comment is the name each path gives (probed through Arc's rewrite and
// DuckDB 1.5.6).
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

// bnSameName: unaliased items named alike on both paths, so they need no relabel:
// a month or year unit over the footer builder's own spelling.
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

// t1Hour is DuckDB 1.5.6's name for Arc's rewrite of date_trunc('hour', time),
// written out once by hand from the probe (bn-1b adversarial).
const t1Hour = `make_timestamptz((946857600000000 + ((((epoch_us("time") - 946857600000000) // 3600000000) - CASE  WHEN ((((epoch_us("time") - 946857600000000) % 3600000000) < 0)) THEN (1) ELSE 0 END) * 3600000000)))`

// bn-1b: each renamed item routes again, its bucket column relabelled from the
// engine's name to Arc's DuckDB path's.
func TestUnaliasedRenamedBucketRoutesRelabelled(t *testing.T) {
	for _, q := range bnRenamed {
		m, ok := eligibleShape(q)
		if !ok {
			t.Errorf("not routed: %s", q)
			continue
		}
		rl := m.relabel
		if rl.To == "" || rl.From == rl.To {
			t.Errorf("%s: no relabel (%+v)", q, rl)
			continue
		}
		if !strings.HasPrefix(rl.From, "date_trunc('") {
			t.Errorf("%s: engine-side name %q", q, rl.From)
		}
		if m.shape == ShapeDateTruncCent && (rl.Pos != 0 || !strings.HasSuffix(rl.From, `, "time")`)) {
			t.Errorf("%s: the footer builder emits time at column 0; relabel %+v", q, rl)
		}
	}
	for _, c := range []struct {
		q    string
		pos  int
		from string
		to   string
	}{
		{`SELECT date_trunc('hour', time), count(*) FROM cpu GROUP BY 1`, 0, `date_trunc('hour', "time")`, t1Hour},
		{`SELECT date_trunc('HOUR', time), count(*) FROM cpu GROUP BY 1`, 0, `date_trunc('HOUR', "time")`, t1Hour},
		{`SELECT date_trunc('hour', TIME), count(*) FROM cpu GROUP BY 1`, 0, `date_trunc('hour', "time")`, strings.ReplaceAll(t1Hour, `"time"`, `"TIME"`)},
		{`SELECT date_trunc('hour', time), avg(v) FROM cpu GROUP BY 1`, 0, `date_trunc('hour', "time")`, t1Hour},
		{`SELECT count(*), date_trunc('hour', Time) FROM cpu GROUP BY 2`, 1, `date_trunc('hour', "Time")`, strings.ReplaceAll(t1Hour, `"time"`, `"Time"`)},
		{`SELECT host, date_trunc('hour', ts), count(*) FROM cpu GROUP BY 1, 2`, 1, `date_trunc('hour', ts)`, strings.ReplaceAll(t1Hour, `"time"`, `ts`)},
		{`SELECT date_trunc('day', time), count(*) FROM cpu GROUP BY 1`, 0, `date_trunc('day', "time")`, strings.ReplaceAll(t1Hour, "3600000000", "86400000000")},
		// Not rewritten: the spelling alone differs from the footer builder's `time`.
		{`SELECT date_trunc('month', TIME), count(*) FROM cpu GROUP BY 1`, 0, `date_trunc('month', "time")`, `date_trunc('month', "TIME")`},
		{`SELECT date_trunc('Month', "Time"), count(*) FROM cpu GROUP BY 1`, 0, `date_trunc('Month', "time")`, `date_trunc('Month', "Time")`},
	} {
		m, ok := eligibleShape(c.q)
		if !ok {
			t.Errorf("not routed: %s", c.q)
			continue
		}
		if want := (columnRelabel{Pos: c.pos, From: c.from, To: c.to}); m.relabel != want {
			t.Errorf("%s:\n relabel %+v\n want    %+v", c.q, m.relabel, want)
		}
	}
}

// What needs no relabel carries none: an alias names the column on both paths, and
// a month or year bucket over the footer's own spelling is named alike.
func TestNoRelabelWhereTheNamesAgree(t *testing.T) {
	for _, c := range bnAliased {
		if m, ok := eligibleShape(c.q); !ok || m.relabel != (columnRelabel{}) {
			t.Errorf("%s: relabel %+v (routed %v)", c.q, m.relabel, ok)
		}
	}
	for _, c := range bnSameName {
		if m, ok := eligibleShape(c.q); !ok || m.relabel != (columnRelabel{}) {
			t.Errorf("%s: relabel %+v (routed %v)", c.q, m.relabel, ok)
		}
	}
}

// Arc's rewrite does not replace a call over a parenthesized column (it sees a
// "("), so its name would be date_trunc's; the router's bucket arm takes only a bare
// or quoted name, so such a call never routes, and no T1 name is predicted for it.
func TestParenthesizedBucketColumnDoesNotRoute(t *testing.T) {
	for _, q := range []string{
		`SELECT date_trunc('hour', (time)), count(*) FROM cpu GROUP BY 1`,
		`SELECT date_trunc('hour', (time)), avg(v) FROM cpu GROUP BY 1`,
		`SELECT date_trunc('hour', (time)) AS b, avg(v) FROM cpu GROUP BY 1`,
	} {
		if m, ok := eligibleShape(q); ok {
			t.Errorf("routed as %s: %s", m.shape, q)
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

// bn-1a moved 96 corpus queries (48 at each of two instants) from the footer shape
// to the grouped one: date_trunc(<unit>, "TIME" or "Time"), count(*), with or without
// a time range and ORDER BY 1. Every one is at second to day, so (a) declines it in
// both shapes. The same family at month or year, which bn-1a declined outright,
// routes as the footer shape again, relabelled to the spelling.
func TestQuotedTimeFooterFamily(t *testing.T) {
	for _, unit := range []string{"second", "minute", "hour", "HOUR", "day", "Day", "month", "Month", "year", "Year"} {
		for _, col := range []string{`"TIME"`, `"Time"`} {
			for _, where := range []string{"", ` WHERE time >= '2024-01-01T00:00:00Z' AND time < '2024-01-01T03:00:00Z'`} {
				for _, order := range []string{"", " ORDER BY 1"} {
					q := "SELECT date_trunc('" + unit + "', " + col + "), count(*) FROM cpu" + where + " GROUP BY 1" + order
					m, ok := eligibleShape(q)
					if fixedWidthUnits[strings.ToLower(unit)] {
						if ok {
							t.Errorf("routed as %s: %s", m.shape, q)
						}
						continue
					}
					want := columnRelabel{Pos: 0, From: "date_trunc('" + unit + `', "time")`, To: "date_trunc('" + unit + "', " + col + ")"}
					if !ok || m.shape != ShapeDateTruncCent || m.relabel != want {
						t.Errorf("%s: (%v, %s, %+v), want the footer shape relabelled %+v", q, ok, m.shape, m.relabel, want)
					}
				}
			}
		}
	}
}

// The footer shape carries its ORDER BY 1 to the shadow, which compares in order.
func TestFooterOrderByBucketIsCarried(t *testing.T) {
	for q, want := range map[string]bool{
		`SELECT date_trunc('hour', time), count(*) FROM cpu GROUP BY 1`:                                  false,
		`SELECT date_trunc('hour', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1`:                       true,
		`SELECT date_trunc('month', time), count(*) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1`:           false,
		`SELECT date_trunc('Year', TIME), count(*) FROM cpu WHERE ` + bnWhere + ` GROUP BY 1 ORDER BY 1`: true,
	} {
		m, ok := eligibleShape(q)
		if !ok || m.shape != ShapeDateTruncCent || m.orderByBucket != want {
			t.Errorf("%s: (%v, %s, ordered %v), want ordered %v", q, ok, m.shape, m.orderByBucket, want)
		}
	}
}
