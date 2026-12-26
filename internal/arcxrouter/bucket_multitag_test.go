// mt-1 companion (arcX docs/2026-12-26-bucket-multitag.md): a time bucket beside two
// to maxTagKeys bare tags, Grafana's multi-series panel. One tag takes the engine's
// agg-3c composite path; two to four take its generic row-encoded one. The engine
// gate is arcX tests/bucket_multitag_differential.rs on both oracle pins.

package arcxrouter

import (
	"reflect"
	"strings"
	"testing"
)

// mtRAW01 is the visual builder's multi-series default, verbatim: $__timeGroup at
// five minutes, two GROUP BY tags, max.
const mtRAW01 = `SELECT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS "time", "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE (time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-02T00:00:00Z' GROUP BY 1, 2, 3 ORDER BY 1`

// mtB is the builder's five-minute bucket item.
const mtB = `to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS "time"`

// mtRouted: bucket + 2..4 tags across the three bucket forms (epoch math, aliased
// date_trunc, bn-1b's unaliased date_trunc) and every clause the grouped recognizer
// admits. The tagged end to end runs each one through the engine and the shadow.
var mtRouted = []string{
	mtRAW01,
	// Three and four tags.
	`SELECT ` + mtB + `, "host", "region", "zone", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3, 4 ORDER BY 1`,
	`SELECT ` + mtB + `, "host", "region", "zone", "note", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3, 4, 5 ORDER BY 1`,
	// The builder's other aggregates.
	`SELECT ` + mtB + `, "host", "region", avg("usage_idle") AS "mean", sum("v") AS "sum", count("v") AS "count", min("v") AS "min" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 1`,
	`SELECT ` + mtB + `, "host", "region", median("v") AS "median" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 1`,
	`SELECT ` + mtB + `, "host", "region", arg_min("v", time) AS "first", arg_max("v", time) AS "last" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 1`,
	`SELECT ` + mtB + `, "host", "region", stddev_samp("v") AS "stddev", count(DISTINCT "note") AS "count_distinct" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 1`,
	// Direction, LIMIT (the cut falls inside a bucket's tie class), OFFSET.
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 1 DESC`,
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 1 LIMIT 7`,
	`SELECT ` + mtB + `, "host", "region", "zone", count(*) AS "n" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3, 4 ORDER BY 1 DESC LIMIT 7 OFFSET 3`,
	// ORDER BY an aggregate + LIMIT; a tag first; four ORDER BY keys.
	`SELECT ` + mtB + `, "host", "region", count(*) AS "n" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY "n" DESC LIMIT 5`,
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY "max" DESC LIMIT 4`,
	`SELECT ` + mtB + `, "host", "region", "zone", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3, 4 ORDER BY "mean" DESC LIMIT 6`,
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 2, 1`,
	`SELECT ` + mtB + `, "host", "region", count(*) AS "n" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY "region" DESC NULLS FIRST, 1 LIMIT 6`,
	`SELECT ` + mtB + `, "host", "region", "zone", count(*) AS "n" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3, 4 ORDER BY 1, 2, 3, 4`,
	`SELECT ` + mtB + `, "host", "region", "zone", "note", count(*) AS "n" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3, 4, 5 ORDER BY 4 DESC, 1, 2, 3 LIMIT 9`,
	// HAVING: on a projected aggregate, hidden, on a tag, over a float average, and
	// unstable (arg_max: key-only order and no cut).
	`SELECT ` + mtB + `, "host", "region", count(*) AS "n" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 HAVING "n" > 1 ORDER BY 1`,
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 HAVING count(*) > 1 ORDER BY 1`,
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 HAVING "region" = 'eu' ORDER BY 1 LIMIT 5`,
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 HAVING avg("usage_idle") > 2 ORDER BY 1`,
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 HAVING arg_max("v", time) > 2 ORDER BY 1, 3`,
	// Unordered, and an unordered LIMIT (gl-1 membership).
	`SELECT ` + mtB + `, "host", "region", count(*) AS "n" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3`,
	`SELECT ` + mtB + `, "host", "region", count(*) AS "n" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 LIMIT 5`,
	`SELECT ` + mtB + `, "host", "region", "zone", count(*) AS "n" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3, 4 LIMIT 5 OFFSET 2`,
	// Keys by name, GROUP BY order differing from the select order, tag filters.
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY "region", 1, "host" ORDER BY 1`,
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` AND "host" IN ('a', 'b') GROUP BY 1, 2, 3 ORDER BY 1`,
	`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` AND "region" IS NULL GROUP BY 1, 2, 3 ORDER BY 1`,
	// The bare spelling and the plain time filter.
	`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS time, host, region, max(usage_idle) AS max FROM cpu WHERE time >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' GROUP BY 1, 2, 3 ORDER BY 1`,
	// A bucket that is not the first item.
	`SELECT "host", "region", ` + mtB + `, max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 3, 1`,
	// Aliased date_trunc; a day bucket spans every hourly file.
	`SELECT date_trunc('minute', time) AS "time", "host", "region", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 1`,
	`SELECT date_trunc('day', time) AS "time", "host", "region", "zone", count(*) AS "n", sum("v") AS "sum" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3, 4 ORDER BY 1`,
	// bn-1b: unaliased date_trunc, relabelled to Arc's DuckDB-path name.
	`SELECT date_trunc('hour', time), host, region, count(*) FROM cpu WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY 1`,
	`SELECT host, region, zone, date_trunc('minute', time), max(usage_idle) FROM cpu WHERE ` + gfQW + ` GROUP BY 1, 2, 3, 4`,
	// Unfiltered: the NULL-time row is a NULL bucket, sorted last.
	`SELECT date_trunc('hour', time) AS t, host, region, count(*) AS n FROM cpu GROUP BY 1, 2, 3 ORDER BY 1`,
}

// The recognizer takes every mtRouted query as scan_agg_grouped with one bucket
// and the tags in select order.
func TestBucketMultiTagRecognized(t *testing.T) {
	for _, q := range mtRouted {
		m, ok := eligibleShape(q)
		if !ok || m.shape != ShapeScanAggGrouped {
			t.Errorf("should be scan_agg_grouped: %s (got %q, %t)", q, m.shape, ok)
			continue
		}
		if m.bucketText == "" || len(m.tagKeys) < 2 || len(m.tagKeys) > maxTagKeys {
			t.Errorf("%s: bucket %q tags %v", q, m.bucketText, m.tagKeys)
		}
	}
	m, ok := eligibleShape(mtRAW01)
	if !ok || !reflect.DeepEqual(m.tagKeys, []string{"host", "region"}) || m.epochWidthSecs != 300 ||
		m.bucketAlias != "time" || !reflect.DeepEqual(m.orderKeys, []OrderKey{{Pos: 1}}) || m.hasLimit {
		t.Fatalf("RAW01: %+v", m)
	}
}

// Each bucket form beside 2, 3 and 4 tags, under each clause, matches exactly what
// it matched with one tag but for the extra keys: the lift adds tags, nothing else.
func TestBucketMultiTagGrid(t *testing.T) {
	buckets := []struct{ item, alias string }{
		{"to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS time", "time"},
		{"date_trunc('minute', time) AS b", "b"},
		{"date_trunc('hour', time)", ""},
	}
	tags := []string{"host", "region", "zone", "note"}
	clauses := []string{
		"",
		" ORDER BY 1",
		" ORDER BY 1 DESC NULLS FIRST",
		" ORDER BY 1 LIMIT 3",
		" ORDER BY 1 LIMIT 3 OFFSET 2",
		" ORDER BY n DESC LIMIT 4",
		" ORDER BY 2, 1",
		" HAVING n > 1",
		" HAVING count(*) > 1 ORDER BY 1",
		" HAVING avg(v) > 1 ORDER BY 1",
		" HAVING arg_max(v, time) > 1 ORDER BY 1",
		" HAVING host = 'a' ORDER BY 1 LIMIT 2",
		" LIMIT 5",
		" LIMIT 5 OFFSET 1",
	}
	for _, b := range buckets {
		for nt := 1; nt <= maxTagKeys; nt++ {
			ts := tags[:nt]
			pos := make([]string, nt+1)
			for i := range pos {
				pos[i] = string(rune('1' + i))
			}
			base := "SELECT " + b.item + ", " + strings.Join(ts, ", ") + ", count(*) AS n FROM cpu WHERE time >= '2024-01-01T00:00:00Z' GROUP BY " + strings.Join(pos, ", ")
			for _, c := range clauses {
				q := base + c
				m, ok := eligibleShape(q)
				if !ok || m.shape != ShapeScanAggGrouped {
					t.Errorf("should route: %s", q)
					continue
				}
				if !reflect.DeepEqual(m.tagKeys, ts) || m.aggItems[0] != m.bucketText || m.bucketAlias != b.alias {
					t.Errorf("%s: tags %v items %v alias %q", q, m.tagKeys, m.aggItems, m.bucketAlias)
				}
				// The ORDER BY, LIMIT, OFFSET and HAVING read the same as with one tag:
				// only the item list and the key count change.
				one := strings.Replace(strings.Replace(q, strings.Join(ts, ", "), "host", 1), "GROUP BY "+strings.Join(pos, ", "), "GROUP BY 1, 2", 1)
				om, ook := eligibleShape(one)
				if !ook {
					t.Errorf("one-tag twin does not route: %s", one)
					continue
				}
				// An aggregate's position moves with the extra tags.
				var shifted []OrderKey
				for _, k := range om.orderKeys {
					if k.Pos > 2 {
						k.Pos += nt - 1
					}
					shifted = append(shifted, k)
				}
				if !reflect.DeepEqual(m.orderKeys, shifted) || m.limit != om.limit || m.hasLimit != om.hasLimit ||
					m.offset != om.offset || m.havingText != om.havingText || m.havingUnstable != om.havingUnstable ||
					m.bucketText != om.bucketText || m.whereText != om.whereText || m.relabel != om.relabel {
					t.Errorf("%s: clauses differ from the one-tag twin\n got %+v\nwant %+v", q, m, om)
				}
			}
		}
	}
}

// Still declined: a bucket beside an ex-1 expression key, a fifth tag, a fifth
// ORDER BY key, and the unstable-HAVING cuts the one-tag shape refuses too.
func TestBucketMultiTagDeclines(t *testing.T) {
	for _, q := range []string{
		// Expression keys beside a bucket (no evidence): an aliased bare key, a computed one.
		`SELECT ` + mtB + `, "host", "region" AS "r", max("usage_idle") AS "max" FROM "cpu" GROUP BY 1, 2, 3`,
		`SELECT ` + mtB + `, host, region, CASE WHEN v > 1 THEN 'hi' ELSE 'lo' END AS c, count(*) FROM cpu GROUP BY 1, 2, 3, 4`,
		`SELECT date_trunc('hour', time) AS b, host AS h, region, count(*) FROM cpu GROUP BY 1, 2, 3`,
		// A fifth tag (maxTagKeys).
		`SELECT ` + mtB + `, "host", "region", "zone", "note", "core", count(*) FROM "cpu" GROUP BY 1, 2, 3, 4, 5, 6`,
		`SELECT date_trunc('hour', time), host, region, zone, note, core, count(*) FROM cpu GROUP BY 1, 2, 3, 4, 5, 6`,
		// A fifth ORDER BY key (maxOrderKeys).
		`SELECT ` + mtB + `, "host", "region", "zone", "note", count(*) AS "n" FROM "cpu" GROUP BY 1, 2, 3, 4, 5 ORDER BY 1, 2, 3, 4, 5`,
		// A repeated tag; a tag left out of GROUP BY; a GROUP BY naming the bucket alias.
		`SELECT ` + mtB + `, "host", "HOST", count(*) FROM "cpu" GROUP BY 1, 2, 3`,
		`SELECT ` + mtB + `, "host", "region", count(*) FROM "cpu" GROUP BY 1, 2`,
		`SELECT ` + mtB + `, "host", "region", count(*) FROM "cpu" GROUP BY "time", 2, 3`,
		// Two buckets.
		`SELECT ` + mtB + `, date_trunc('minute', time) AS m, "host", "region", count(*) FROM "cpu" GROUP BY 1, 2, 3, 4`,
		// An unstable HAVING under a cut or an aggregate order.
		`SELECT ` + mtB + `, "host", "region", count(*) AS "n" FROM "cpu" GROUP BY 1, 2, 3 HAVING arg_max("v", time) > 1 ORDER BY 1 LIMIT 5`,
		`SELECT ` + mtB + `, "host", "region", count(*) AS "n" FROM "cpu" GROUP BY 1, 2, 3 HAVING arg_max("v", time) > 1 ORDER BY "n"`,
		// A computed aggregate argument beside a bucket: the builder refuses it, so the
		// recognizer does too (the census and the planner agree).
		`SELECT ` + mtB + `, "host", "region", sum("v" + 1) AS "s" FROM "cpu" GROUP BY 1, 2, 3 ORDER BY 1`,
		`SELECT ` + mtB + `, "host", "region", "zone", sum(strlen("host")) AS "s" FROM "cpu" GROUP BY 1, 2, 3, 4`,
		`SELECT date_trunc('hour', time), host, region, avg(strlen(host)), count(*) FROM cpu GROUP BY 1, 2, 3 HAVING count(*) > 1`,
		// A map subscript in the WHERE of a grouped shape.
		`SELECT ` + mtB + `, "host", "region", count(*) FROM "cpu" WHERE tags['k'] = 'v' GROUP BY 1, 2, 3`,
	} {
		if m, ok := eligibleShape(q); ok && m.shape == ShapeScanAggGrouped {
			t.Errorf("must not match scan_agg_grouped: %s (tags %v)", q, m.tagKeys)
		}
	}
}

// mtComputedArg: a bucket (each form) with zero to four tags beside an aggregate over
// a computed argument. buildGroupedSQL refuses every one (no evidence for an
// expression beside a bucket), so the recognizer must too; without the bucket the
// same aggregates route (ex-1).
// mtComputedAggs: the ex-1 computed arguments that route without a bucket.
var mtComputedAggs = []string{"sum(v + 1)", "sum(v - 2)", "sum(2 + v)", "sum(strlen(host))", "max(strlen(host))", "avg(strlen(host))"}

func mtComputedArg() (withBucket, withoutBucket []string) {
	aggs := mtComputedAggs
	tags := []string{"host", "region", "zone", "note"}
	for _, b := range []string{"to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS time", "date_trunc('minute', time) AS b", "date_trunc('hour', time)"} {
		for nt := 0; nt <= maxTagKeys; nt++ {
			for _, a := range aggs {
				items := append([]string{b}, tags[:nt]...)
				pos := make([]string, nt+1)
				for i := range pos {
					pos[i] = string(rune('1' + i))
				}
				withBucket = append(withBucket, "SELECT "+strings.Join(items, ", ")+", "+a+", count(*) FROM cpu GROUP BY "+strings.Join(pos, ", "))
				if nt > 0 && b == "date_trunc('hour', time)" {
					withoutBucket = append(withoutBucket, "SELECT "+strings.Join(tags[:nt], ", ")+", "+a+", count(*) FROM cpu GROUP BY "+strings.Join(pos[:nt], ", "))
				}
			}
		}
	}
	return withBucket, withoutBucket
}

func TestBucketComputedAggArgDeclines(t *testing.T) {
	withBucket, withoutBucket := mtComputedArg()
	for _, q := range withBucket {
		if m, ok := eligibleShape(q); ok && m.shape == ShapeScanAggGrouped {
			t.Errorf("must not match scan_agg_grouped: %s", q)
		}
		// The same select list with a bare argument still routes: only the
		// computed argument declines.
		bare := q
		for _, a := range mtComputedAggs {
			bare = strings.Replace(bare, a, "sum(v)", 1)
		}
		if _, ok := eligibleShape(bare); !ok {
			t.Errorf("the bare twin does not route: %s", bare)
		}
	}
	for _, q := range withoutBucket {
		if m, ok := eligibleShape(q); !ok || m.shape != ShapeScanAggGrouped {
			t.Errorf("should still route (ex-1): %s", q)
		}
	}
}
