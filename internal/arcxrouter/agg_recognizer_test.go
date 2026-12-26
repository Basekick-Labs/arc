// Recognizer tests for the agg-1 ungrouped-aggregation shape (scan_agg). Pure
// tokenizer tests — no engine, no cgo, run in every build mode.

package arcxrouter

import (
	"reflect"
	"strings"
	"testing"
)

func TestScanAggRecognized(t *testing.T) {
	cases := []struct {
		sql       string
		items     []string
		whereText string
	}{
		// The headline shape: count(*) with a data-column WHERE.
		{
			"SELECT count(*) FROM cpu WHERE host = 'a'",
			[]string{"count(*)"},
			"host = 'a'",
		},
		// Multi-aggregate dashboard shape.
		{
			"SELECT count(*), avg(usage_user) FROM cpu WHERE host = 'a'",
			[]string{"count(*)", "avg(usage_user)"},
			"host = 'a'",
		},
		// sum/avg have no footer shape — recognized with or without WHERE.
		{
			"SELECT sum(value) FROM cpu",
			[]string{"sum(value)"},
			"",
		},
		// min/max with WHERE fall past the footer scalar matcher into scan_agg.
		{
			"SELECT min(time), max(time) FROM cpu WHERE host = 'a'",
			[]string{"min(time)", "max(time)"},
			"host = 'a'",
		},
		// Function name lowercased; ARGUMENT spelling preserved (client-visible
		// derived name `sum(X)` — canonicalizing the arg would change it).
		{
			"SELECT SUM(X) FROM cpu WHERE X > 1",
			[]string{"sum(X)"},
			"X > 1",
		},
		// Boolean-tree WHERE reuses the scan's re-serialization.
		{
			"SELECT count(*), sum(x) FROM cpu WHERE host = 'a' OR x > 3",
			[]string{"count(*)", "sum(x)"},
			"host = 'a' OR x > 3",
		},
	}
	for _, c := range cases {
		m, ok := eligibleShape(c.sql)
		if !ok {
			t.Fatalf("should be eligible: %s", c.sql)
		}
		if m.shape != ShapeScanAgg {
			t.Fatalf("shape = %q, want scan_agg: %s", m.shape, c.sql)
		}
		if !reflect.DeepEqual(m.aggItems, c.items) {
			t.Fatalf("items = %v, want %v: %s", m.aggItems, c.items, c.sql)
		}
		if m.whereText != c.whereText {
			t.Fatalf("whereText = %q, want %q: %s", m.whereText, c.whereText, c.sql)
		}
	}
}

func TestScanAggFooterShapesKeepFirstRefusal(t *testing.T) {
	// No-WHERE single aggregates stay on their proven footer shapes; the engine
	// itself routes footer-first for these.
	for sql, shape := range map[string]string{
		"SELECT count(*) FROM cpu":  ShapeCountStar,
		"SELECT count(x) FROM cpu":  ShapeCountCol,
		"SELECT min(time) FROM cpu": ShapeMinCol,
		"SELECT max(time) FROM cpu": ShapeMaxCol,
	} {
		m, ok := eligibleShape(sql)
		if !ok || m.shape != shape {
			t.Fatalf("eligibleShape(%q) = (%q, %t), want (%q, true)", sql, m.shape, ok, shape)
		}
	}
}

func TestScanAggDeclines(t *testing.T) {
	for _, sql := range []string{
		// Later slices / engine-declined shapes must stay off the arcx path.
		"SELECT count(*) FROM cpu GROUP BY host",
		"SELECT count(*) FROM cpu WHERE x > 1 ORDER BY 1",
		"SELECT count(*) FROM cpu WHERE x > 1 LIMIT 1",
		"SELECT count(DISTINCT x, y) FROM cpu", // cd-1 serves one bare column only
		"SELECT sum(DISTINCT x) FROM cpu",
		"SELECT sum(a * b) FROM cpu",
		"SELECT sum(*) FROM cpu",
		"SELECT host, count(*) FROM cpu",                       // mixed list
		"SELECT count(*) c FROM cpu WHERE x=1",                 // bare alias (no AS) — res-1 serves AS only
		"SELECT approx_count_distinct(x) FROM cpu WHERE x > 1", // unsupported aggregate
		"SELECT sum(x) FROM cpu WHERE",                         // dangling WHERE
	} {
		if m, ok := eligibleShape(sql); ok && m.shape == ShapeScanAgg {
			t.Fatalf("must not match scan_agg: %s", sql)
		}
	}
}

func TestGroupedAggRecognized(t *testing.T) {
	cases := []struct {
		sql       string
		items     []string
		key       string
		whereText string
	}{
		{"SELECT host, count(*) FROM cpu GROUP BY host", []string{"host", "count(*)"}, "host", ""},
		{"SELECT count(*), host FROM cpu GROUP BY host", []string{"count(*)", "host"}, "host", ""},
		{"SELECT host, count(*) FROM cpu GROUP BY 1", []string{"host", "count(*)"}, "host", ""},
		{"SELECT count(*), host FROM cpu GROUP BY 2", []string{"count(*)", "host"}, "host", ""},
		{"SELECT host, count(*), count(*) FROM cpu GROUP BY host", []string{"host", "count(*)", "count(*)"}, "host", ""},
		// agg-2c widened the class to agg-1's full aggregate set (no WHERE).
		{"SELECT host, sum(x), avg(x) FROM cpu GROUP BY host", []string{"host", "sum(x)", "avg(x)"}, "host", ""},
		{"SELECT host, count(*), avg(Usage), max(Usage) FROM cpu GROUP BY host", []string{"host", "count(*)", "avg(Usage)", "max(Usage)"}, "host", ""},
		{"SELECT min(time), host FROM cpu GROUP BY 2", []string{"min(time)", "host"}, "host", ""},
		// mimalloc slice: the WHERE-bearing shapes cleared the perf gate (both the
		// selective and broad arms + the masked dashboard pair win vs v1.5.5).
		{
			"SELECT host, count(*), avg(cpu_user) FROM cpu WHERE cpu_user > 90 GROUP BY host",
			[]string{"host", "count(*)", "avg(cpu_user)"}, "host", "cpu_user > 90",
		},
		{
			"SELECT host, sum(x) FROM cpu WHERE host = 'a' GROUP BY host",
			[]string{"host", "sum(x)"}, "host", "host = 'a'",
		},
		{
			"SELECT host, sum(f), min(f) FROM cpu WHERE f > 1.5 OR host = 'b' GROUP BY 1",
			[]string{"host", "sum(f)", "min(f)"}, "host", "f > 1.5 OR host = 'b'",
		},
		// agg-3: the time-bucket key + ORDER BY on the key. Since agg-3c the
		// key column carries only TAG keys — "" for bucket-only queries (the
		// bucket travels as validated parts).
		{
			"SELECT date_trunc('minute', time) AS bucket, count(*), avg(cpu_user) FROM cpu WHERE time >= '2026-01-01T00:00:00Z' GROUP BY 1 ORDER BY 1",
			[]string{"date_trunc('minute', time) AS bucket", "count(*)", "avg(cpu_user)"},
			"", "time >= '2026-01-01T00:00:00Z'",
		},
		{
			"SELECT count(*), date_trunc('hour', Time) AS bucket FROM cpu GROUP BY 2",
			[]string{"count(*)", "date_trunc('hour', Time) AS bucket"},
			"", "",
		},
		// agg-3c: the per-host panel — bucket + tag composite key.
		{
			"SELECT date_trunc('hour', time) AS bucket, host, count(*), avg(cpu_user) FROM cpu GROUP BY 1, 2",
			[]string{"date_trunc('hour', time) AS bucket", "host", "count(*)", "avg(cpu_user)"},
			"host", "",
		},
		{
			"SELECT host, date_trunc('hour', time) AS bucket, avg(cpu_user) FROM cpu GROUP BY 1, 2 ORDER BY 2",
			[]string{"host", "date_trunc('hour', time) AS bucket", "avg(cpu_user)"},
			"host", "",
		},
		{
			"SELECT date_trunc('hour', time) AS bucket, host, count(*) FROM cpu GROUP BY 1, host",
			[]string{"date_trunc('hour', time) AS bucket", "host", "count(*)"},
			"host", "",
		},
		{
			"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY host ASC",
			[]string{"host", "count(*)"}, "host", "",
		},
	}
	for _, c := range cases {
		m, ok := eligibleShape(c.sql)
		if !ok || m.shape != ShapeScanAggGrouped {
			t.Fatalf("should be scan_agg_grouped: %s (got %q, %t)", c.sql, m.shape, ok)
		}
		if !reflect.DeepEqual(m.aggItems, c.items) || strings.Join(m.tagKeys, ",") != c.key || m.whereText != c.whereText {
			t.Fatalf("items/keys/where = %v/%q/%q, want %v/%q/%q: %s",
				m.aggItems, m.tagKeys, m.whereText, c.items, c.key, c.whereText, c.sql)
		}
	}
}

func TestGroupedAggDeclines(t *testing.T) {
	for _, sql := range []string{
		// Outside the routed subclass: forms the router does not admit.
		"SELECT host, sum(a * b) FROM cpu GROUP BY host",      // expression arg
		"SELECT host, sum(DISTINCT x) FROM cpu GROUP BY host", // DISTINCT (cd-1 is count only)
		"SELECT time FROM cpu GROUP BY time + 1",              // key not projected (dt-1 keys-only otherwise routes)
		"SELECT count(*) FROM cpu GROUP BY host",              // key not projected
		"SELECT host, count(*) FROM cpu GROUP BY region",      // wrong key
		"SELECT host, count(*) FROM cpu GROUP BY 2",           // position at count
		// ORDER BY keys / aggregates and DESC are served since res-2 (see
		// topn_test.go); LIMIT without ORDER BY since gl-1 (member_test.go).
		// WHERE joined the class (mimalloc slice) — but ONLY through the shared
		// reserializeWhere vocabulary; anything it declines stays declined here.
		"SELECT host, count(*) FROM cpu WHERE GROUP BY host",                   // empty WHERE
		"SELECT host, count(*) FROM cpu WHERE x > GROUP BY host",               // dangling atom
		"SELECT host, count(*) FROM cpu WHERE lower(host) = 'a' GROUP BY host", // fn call in WHERE
	} {
		if m, ok := eligibleShape(sql); ok && m.shape == ShapeScanAggGrouped {
			t.Fatalf("must not match scan_agg_grouped: %s", sql)
		}
	}
}

func TestEpochMathBucketRecognized(t *testing.T) {
	// agg-3b: the exact Grafana $__timeGroup emission (mandatory alias; the
	// time-series frame needs a column named `time`).
	em := "to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS time"
	cases := []struct {
		sql         string
		orderByItem int
	}{
		{"SELECT " + em + ", avg(cpu_user) FROM cpu WHERE time >= '2026-08-13T00:00:00Z' AND time < '2026-08-14T00:00:00Z' GROUP BY 1 ORDER BY time", 1},
		{"SELECT " + em + ", count(*), avg(cpu_user) FROM cpu GROUP BY 1 ORDER BY 1", 1},
		{"SELECT " + em + ", avg(cpu_user) FROM cpu GROUP BY 1 ORDER BY time ASC", 1},
		{"SELECT " + em + ", avg(cpu_user) FROM cpu GROUP BY 1", 0},
	}
	for _, c := range cases {
		m, ok := eligibleShape(c.sql)
		if !ok || m.shape != ShapeScanAggGrouped {
			t.Fatalf("should be scan_agg_grouped: %s (got %q, %t)", c.sql, m.shape, ok)
		}
		if m.epochWidthSecs != 300 || m.bucketCol != "time" || m.bucketAlias != "time" {
			t.Fatalf("parts = %d/%q/%q: %s", m.epochWidthSecs, m.bucketCol, m.bucketAlias, c.sql)
		}
		got := 0
		if len(m.orderKeys) == 1 && !m.orderKeys[0].Desc && !m.orderKeys[0].NullsFirst {
			got = m.orderKeys[0].Pos
		} else if len(m.orderKeys) > 1 {
			got = -1
		}
		if got != c.orderByItem {
			t.Fatalf("order key = %d, want %d: %s", got, c.orderByItem, c.sql)
		}
	}
}

func TestEpochMathBucketDeclines(t *testing.T) {
	for _, sql := range []string{
		// A SPACED `/ /` is a DuckDB Parser Error — must never lex as `//` (the
		// 2e `--` comment adjacency class; greedy lexer pin).
		"SELECT to_timestamp((epoch_ns(time) / / 1000000000 // 300) * 300) AS time, avg(x) FROM cpu GROUP BY 1",
		"SELECT to_timestamp((epoch_ns(time) // 1000000000 / / 300) * 300) AS time, avg(x) FROM cpu GROUP BY 1",
		// Width literals must match (a different, legal expression otherwise).
		"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 600) AS time, avg(x) FROM cpu GROUP BY 1",
		// Unaliased form declines (derived-name reproduction not worth it).
		"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300), avg(x) FROM cpu GROUP BY 1",
		// GROUP BY <alias>: DuckDB binds the RAW column there (oracle-probed) —
		// only positional GROUP BY is safe.
		"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS b, avg(x) FROM cpu GROUP BY b",
		// Width out of range / zero.
		"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 0) * 0) AS time, avg(x) FROM cpu GROUP BY 1",
		"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 99999999) * 99999999) AS time, avg(x) FROM cpu GROUP BY 1",
		// Wrong ns divisor.
		"SELECT to_timestamp((epoch_ns(time) // 1000000 // 300) * 300) AS time, avg(x) FROM cpu GROUP BY 1",
		// Two bucket items.
		"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS a, date_trunc('minute', time) AS bucket, avg(x) FROM cpu GROUP BY 1, 2",
		// ORDER BY DESC still declines.
	} {
		if m, ok := eligibleShape(sql); ok && m.shape == ShapeScanAggGrouped {
			t.Fatalf("must not match scan_agg_grouped: %s", sql)
		}
	}
}

func TestCompositeKeyDeclines(t *testing.T) {
	for _, sql := range []string{
		// A bucket composes with up to maxTagKeys tags since mt-1
		// (bucket_multitag_test.go): a fifth tag, or a bucket beside an ex-1
		// expression key, still declines.
		"SELECT date_trunc('hour', time) AS bucket, host, region, zone, note, core, count(*) FROM cpu GROUP BY 1, 2, 3, 4, 5, 6",
		"SELECT date_trunc('hour', time) AS bucket, host AS h, count(*) FROM cpu GROUP BY 1, 2",
		// Two buckets.
		"SELECT date_trunc('hour', time) AS bucket, date_trunc('minute', time) AS bucket2, count(*) FROM cpu GROUP BY 1, 2",
		// A projected key missing from GROUP BY (closure both ways).
		"SELECT date_trunc('hour', time) AS bucket, host, count(*) FROM cpu GROUP BY 1",
		"SELECT date_trunc('hour', time) AS bucket, host, count(*) FROM cpu GROUP BY 2",
		// Duplicate refs.
		"SELECT date_trunc('hour', time) AS bucket, host, count(*) FROM cpu GROUP BY 1, 1",
		// GROUP BY naming the bucket ALIAS (binds the raw column in DuckDB).
		"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS b, host, count(*) FROM cpu GROUP BY b, host",
		// ORDER BY an aggregate position.
	} {
		if m, ok := eligibleShape(sql); ok && m.shape == ShapeScanAggGrouped {
			t.Fatalf("must not match scan_agg_grouped: %s", sql)
		}
	}
}

func TestArgMinMaxRecognized(t *testing.T) {
	// agg-4: the two-arg by-time aggregates, ungrouped and grouped.
	cases := []struct {
		sql   string
		shape string
		items []string
	}{
		{
			"SELECT arg_max(cpu_user, time) FROM cpu WHERE host = 'a'",
			ShapeScanAgg, []string{"arg_max(cpu_user, time)"},
		},
		{
			"SELECT count(*), max_by(Value, Time) FROM cpu",
			ShapeScanAgg, []string{"count(*)", "max_by(Value, Time)"},
		},
		{
			"SELECT host, arg_max(cpu_user, time) FROM cpu GROUP BY host",
			ShapeScanAggGrouped, []string{"host", "arg_max(cpu_user, time)"},
		},
		{
			"SELECT date_trunc('hour', time) AS bucket, host, arg_min(cpu_user, time) FROM cpu GROUP BY 1, 2",
			ShapeScanAggGrouped,
			[]string{"date_trunc('hour', time) AS bucket", "host", "arg_min(cpu_user, time)"},
		},
	}
	for _, c := range cases {
		m, ok := eligibleShape(c.sql)
		if !ok || m.shape != c.shape {
			t.Fatalf("shape = (%q, %t), want %q: %s", m.shape, ok, c.shape, c.sql)
		}
		if !reflect.DeepEqual(m.aggItems, c.items) {
			t.Fatalf("items = %v, want %v: %s", m.aggItems, c.items, c.sql)
		}
	}
}

func TestArgMinMaxDeclines(t *testing.T) {
	for _, sql := range []string{
		// The 3-arg top-N form EXISTS on DuckDB (returns LIST) — must not match.
		"SELECT arg_max(cpu_user, time, 2) FROM cpu",
		// NULL-keeping variant and no-underscore spellings exist too.
		"SELECT arg_max_null(cpu_user, time) FROM cpu",
		"SELECT argmax(cpu_user, time) FROM cpu",
		"SELECT argmin(cpu_user, time) FROM cpu",
		// One arg / expression args decline.
		"SELECT arg_max(cpu_user) FROM cpu",
		"SELECT arg_max(cpu_user * 2, time) FROM cpu",
		"SELECT host, arg_max(cpu_user, time, 3) FROM cpu GROUP BY host",
	} {
		if m, ok := eligibleShape(sql); ok && (m.shape == ShapeScanAgg || m.shape == ShapeScanAggGrouped) {
			t.Fatalf("must not match: %s", sql)
		}
	}
}
