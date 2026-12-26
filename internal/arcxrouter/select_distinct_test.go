// dt-1 companion (arcX docs/2026-12-27-select-distinct.md): SELECT DISTINCT over tag
// keys, Grafana's template-variable query (RAW08), and a user-written GROUP BY
// without an aggregate, both lowered to the keys-only grouped query: the builder's
// positional GROUP BY over every key, no aggregate. The engine gate is arcX
// tests/select_distinct_differential.rs on both oracle pins.

package arcxrouter

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

// dtPin: the instant a now() bound in dtRouted is read at (gfPin, untagged).
var dtPin = time.Date(2024, 1, 1, 12, 30, 0, 0, time.UTC)

// dtRAW08 is the visual builder's template-variable query, verbatim: the tag-value
// dropdown, aliased to the frame's "value" column.
const dtRAW08 = `SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE (time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-02T00:00:00Z' AND "region" = 'eu' ORDER BY 1 LIMIT 101`

// dtRouted: DISTINCT and the aggregate-free GROUP BY across the key forms (bare,
// quoted, aliased, an alias that is also a column of the fixture, an integer key) and
// every clause the keys-only form admits. The tagged end to end runs each one through
// the engine and the shadow over a measurement that has a `value` column.
var dtRouted = []string{
	dtRAW08,
	// The dropdown cut short, ordered by the alias, DESC, NULLS FIRST.
	`SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE ` + gfQW + ` ORDER BY 1 LIMIT 3`,
	`SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE ` + gfQW + ` ORDER BY "value" DESC LIMIT 4`,
	`SELECT DISTINCT host AS value FROM cpu WHERE ` + gfQW + ` ORDER BY value NULLS FIRST LIMIT 5`,
	// WHERE binds the shadowed column, ORDER BY the alias.
	`SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE ` + gfQW + ` AND "value" > 2 ORDER BY 1 LIMIT 101`,
	`SELECT DISTINCT host AS value FROM cpu WHERE value BETWEEN 1 AND 6 ORDER BY value DESC`,
	// ORDER BY the aliased key's column.
	`SELECT DISTINCT host AS value FROM cpu WHERE ` + gfQW + ` ORDER BY host LIMIT 4`,
	// The other filters the builder writes, rt-1b offset literals.
	`SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE (time) >= '2024-01-01T01:00:00+01:00' AND (time) < '2024-01-02T01:00:00+01:00' AND ("region" != 'eu' OR "region" IS NULL) ORDER BY 1`,
	`SELECT DISTINCT "zone" AS "value" FROM "cpu" WHERE ` + gfQW + ` AND "host" IN ('a', 'b', '') ORDER BY 1 LIMIT 101`,
	// Several keys: ORDER BY covering only some keys cuts inside a tie class (the tie
	// oracle), covering them all, and unordered (strict multiset).
	`SELECT DISTINCT host, region FROM cpu WHERE ` + gfQW + ` ORDER BY 1 LIMIT 3`,
	`SELECT DISTINCT "region", "host" FROM "cpu" WHERE ` + gfQW + ` ORDER BY 1 DESC LIMIT 4 OFFSET 1`,
	`SELECT DISTINCT note, host, zone FROM cpu WHERE ` + gfQW + ` ORDER BY 2, 1 LIMIT 6`,
	`SELECT DISTINCT host, region, zone, note FROM cpu WHERE ` + gfQW + ` ORDER BY 1, 2, 3, 4 LIMIT 7`,
	`SELECT DISTINCT host, region, zone, note FROM cpu WHERE ` + gfQW,
	`SELECT DISTINCT region AS r, host AS value FROM cpu WHERE ` + gfQW + ` ORDER BY value, r`,
	// An unordered LIMIT / OFFSET: the membership check.
	`SELECT DISTINCT "host", "region", "zone" FROM "cpu" WHERE ` + gfQW + ` LIMIT 5`,
	`SELECT DISTINCT host FROM cpu WHERE ` + gfQW + ` LIMIT 4`,
	`SELECT DISTINCT host, note FROM cpu WHERE ` + gfQW + ` OFFSET 2`,
	// An integer key.
	`SELECT DISTINCT core FROM cpu WHERE ` + gfQW + ` ORDER BY 1 DESC LIMIT 3`,
	`SELECT DISTINCT core, host FROM cpu WHERE ` + gfQW + ` ORDER BY 1, 2`,
	// No WHERE, now().
	`SELECT DISTINCT host FROM cpu ORDER BY 1`,
	`SELECT DISTINCT host FROM cpu WHERE time >= now() - INTERVAL '24 hours' ORDER BY 1 LIMIT 101`,
	// The aggregate-free GROUP BY: positional, named, by the aliased key's column.
	`SELECT host, region FROM cpu WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY 1, 2`,
	`SELECT host, region FROM cpu WHERE ` + gfQW + ` GROUP BY host, region ORDER BY 2 DESC LIMIT 3`,
	`SELECT "host" AS "value" FROM "cpu" WHERE ` + gfQW + ` AND "value" > 2 GROUP BY "host" ORDER BY "value" LIMIT 3`,
	`SELECT host, zone FROM cpu WHERE ` + gfQW + ` GROUP BY host, zone LIMIT 4`,
	`SELECT region FROM cpu WHERE ` + gfQW + ` GROUP BY 1`,
}

// dtPairs: each DISTINCT and its GROUP BY spelling are one query to the router: the
// same recognized parts, so the same Decision and the same engine SQL.
var dtPairs = [][2]string{
	{dtRAW08, `SELECT "host" AS "value" FROM "cpu" WHERE (time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-02T00:00:00Z' AND "region" = 'eu' GROUP BY 1 ORDER BY 1 LIMIT 101`},
	{dtRAW08, `SELECT "host" AS "value" FROM "cpu" WHERE (time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-02T00:00:00Z' AND "region" = 'eu' GROUP BY "host" ORDER BY 1 LIMIT 101`},
	{`SELECT DISTINCT host, region FROM cpu WHERE v > 1 ORDER BY 2 DESC LIMIT 3 OFFSET 1`, `SELECT host, region FROM cpu WHERE v > 1 GROUP BY region, host ORDER BY 2 DESC LIMIT 3 OFFSET 1`},
	{`SELECT DISTINCT host FROM cpu LIMIT 5`, `SELECT host FROM cpu GROUP BY host LIMIT 5`},
	{`SELECT DISTINCT region AS r, host FROM cpu ORDER BY r`, `SELECT region AS r, host FROM cpu GROUP BY 1, host ORDER BY r`},
}

func TestSelectDistinctRoutes(t *testing.T) {
	for _, q := range dtRouted {
		m, ok := eligibleShapeAt(q, dtPin)
		if !ok || m.shape != ShapeScanAggGrouped {
			t.Errorf("not routed as the grouped shape: %s", q)
			continue
		}
		for _, it := range m.aggItems {
			if !isBareIdent(it) {
				t.Errorf("%s: item %q is not a bare column key", q, it)
			}
		}
		if m.havingText != "" || m.havingHidden != 0 || m.bucketText != "" {
			t.Errorf("%s: having %q hidden %d bucket %q", q, m.havingText, m.havingHidden, m.bucketText)
		}
	}
}

func TestSelectDistinctIsItsGroupBy(t *testing.T) {
	for _, p := range dtPairs {
		a, aok := eligibleShape(p[0])
		b, bok := eligibleShape(p[1])
		if !aok || !bok || !reflect.DeepEqual(a, b) {
			t.Errorf("DISTINCT and GROUP BY differ (%v, %v):\n %s\n %#v\n %s\n %#v", aok, bok, p[0], a, p[1], b)
		}
	}
}

// RAW08's parts: one key with its alias, the alias kept for the output name, the
// quoted spelling identical to the bare one.
func TestSelectDistinctRAW08Parts(t *testing.T) {
	m, ok := eligibleShape(dtRAW08)
	if !ok {
		t.Fatal("RAW08 does not route")
	}
	if !reflect.DeepEqual(m.aggItems, []string{"host"}) || !reflect.DeepEqual(m.aggAliases, []string{"value"}) ||
		m.tagKeys != nil || !reflect.DeepEqual(m.orderKeys, []OrderKey{{Pos: 1}}) || !m.hasLimit || m.limit != 101 ||
		m.measurement != "cpu" || !strings.Contains(m.whereText, "region = 'eu'") {
		t.Fatalf("RAW08 parts: %#v", m)
	}
	if bm, ok := eligibleShape(dequote(dtRAW08)); !ok || !reflect.DeepEqual(m, bm) {
		t.Fatalf("RAW08 quoted and bare differ:\n %#v\n %#v", m, bm)
	}
	// Bare keys are tag keys, as in any grouped query.
	m, ok = eligibleShape(`SELECT DISTINCT "host", region FROM cpu`)
	if !ok || !reflect.DeepEqual(m.tagKeys, []string{"host", "region"}) || len(m.orderKeys) != 0 || m.hasLimit {
		t.Fatalf("two bare keys: %#v", m)
	}
}

// What stays on DuckDB: the plan's closed grammar (resolution 3) and v1 scope
// (resolution 5).
func TestSelectDistinctDeclines(t *testing.T) {
	for _, q := range []string{
		// DISTINCT ON, a star, an aggregate (a Binder Error, or a different query
		// beside GROUP BY), a DISTINCT count under DISTINCT.
		`SELECT DISTINCT ON (host) host FROM cpu`,
		`SELECT DISTINCT ON (host) host, v FROM cpu ORDER BY host`,
		`SELECT DISTINCT * FROM cpu`,
		`SELECT DISTINCT count(*) FROM cpu`,
		`SELECT DISTINCT host, count(*) FROM cpu GROUP BY host`,
		`SELECT DISTINCT count(DISTINCT host) FROM cpu`,
		`SELECT DISTINCT host, max(v) AS m FROM cpu`,
		// GROUP BY or HAVING beside DISTINCT.
		`SELECT DISTINCT host FROM cpu GROUP BY host`,
		`SELECT DISTINCT host FROM cpu GROUP BY 1`,
		`SELECT DISTINCT host FROM cpu HAVING count(*) > 1`,
		`SELECT DISTINCT host AS value FROM cpu HAVING value > 1`,
		// ORDER BY a non-selected column, an expression, an aggregate.
		`SELECT DISTINCT host FROM cpu ORDER BY region`,
		`SELECT DISTINCT host FROM cpu ORDER BY count(*)`,
		`SELECT DISTINCT host FROM cpu ORDER BY host + 1`,
		`SELECT DISTINCT host AS value FROM cpu ORDER BY max(v)`,
		// A bucket, a computed or constant key, a map subscript.
		`SELECT DISTINCT date_trunc('hour', time) AS t, host FROM cpu`,
		`SELECT DISTINCT date_trunc('hour', time) FROM cpu`,
		`SELECT DISTINCT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS "time", "host" FROM "cpu"`,
		`SELECT DISTINCT v + 1 AS w FROM cpu`,
		`SELECT DISTINCT 1 AS one, host FROM cpu`,
		`SELECT DISTINCT tags['k'] FROM cpu`,
		`SELECT DISTINCT host FROM cpu WHERE tags['k'] = 'a'`,
		// A repeated key, an alias that is another key, more than maxTagKeys keys.
		`SELECT DISTINCT host, host FROM cpu`,
		`SELECT DISTINCT host, HOST FROM cpu`,
		`SELECT DISTINCT host AS region, region FROM cpu`,
		`SELECT DISTINCT host AS h, region AS h FROM cpu`,
		`SELECT DISTINCT host, region, zone, note, v FROM cpu`,
		// The plain scan without DISTINCT stays a scan; DISTINCT is the token after
		// SELECT only.
		`SELECT host FROM cpu WHERE host IS DISTINCT FROM 'a' GROUP BY host`,
		`SELECT DISTINCT`,
		`SELECT DISTINCT FROM cpu`,
	} {
		if m, ok := eligibleShape(q); ok {
			t.Errorf("should decline: %s (%s %v)", q, m.shape, m.aggItems)
		}
	}
	if m, ok := eligibleShape(`SELECT host FROM cpu`); !ok || m.shape != ShapeScan {
		t.Fatalf("a bare column list is still a scan: %#v", m)
	}
}

// The aggregate-free GROUP BY: v1 is bare or aliased column keys, no HAVING, and no
// key named by its alias in GROUP BY. DuckDB binds a bare name there to the column
// when one exists (a Binder Error, `host AS value … GROUP BY value` over a `value`
// column); the builder emits positions, so the engine would never see the name. With
// an aggregate the alias still resolves (the engine declines a shadowing key alias in
// that form).
func TestKeysOnlyGroupByScope(t *testing.T) {
	for _, c := range []struct {
		q     string
		route bool
	}{
		{`SELECT host AS h FROM cpu GROUP BY 1`, true},
		{`SELECT host AS h FROM cpu GROUP BY host`, true},
		{`SELECT host AS h FROM cpu GROUP BY "HOST"`, true},
		{`SELECT host AS h FROM cpu GROUP BY h`, false},
		{`SELECT host AS value FROM cpu GROUP BY value`, false},
		{`SELECT region, host AS value FROM cpu GROUP BY region, value ORDER BY 1`, false},
		{`SELECT host AS value, count(*) FROM cpu GROUP BY value`, true},
		{`SELECT host FROM cpu GROUP BY host HAVING host = 'a'`, false},
		{`SELECT host FROM cpu GROUP BY host HAVING count(*) > 1`, true}, // res-3b, unchanged
		{`SELECT date_trunc('hour', time) AS t FROM cpu GROUP BY 1`, false},
		{`SELECT to_timestamp((epoch_ns(time) // 1000000000 // 60) * 60) AS t FROM cpu GROUP BY 1`, false},
		{`SELECT date_trunc('hour', time) AS t, host FROM cpu GROUP BY 1, 2`, false},
		{`SELECT v + 1 AS w FROM cpu GROUP BY 1`, false},
		{`SELECT (v // 60) % 60 AS w, host FROM cpu GROUP BY 1, 2`, false},
		{`SELECT host FROM cpu GROUP BY host, region`, false},
		{`SELECT host, region FROM cpu GROUP BY host`, false},
		{`SELECT host FROM cpu GROUP BY host ORDER BY region`, false},
	} {
		if _, ok := eligibleShape(c.q); ok != c.route {
			t.Errorf("routed=%v, want %v: %s", ok, c.route, c.q)
		}
	}
}

// DISTINCT anywhere but right after SELECT is untouched: a DISTINCT count keeps its
// aggregate, IS DISTINCT FROM in a HAVING keeps its predicate.
func TestDistinctKeywordElsewhereUnchanged(t *testing.T) {
	m, ok := eligibleShape(`SELECT host, count(DISTINCT region) FROM cpu GROUP BY host`)
	if !ok || !reflect.DeepEqual(m.aggItems, []string{"host", "count(DISTINCT region)"}) {
		t.Fatalf("cd-1 grouped: %#v", m)
	}
	m, ok = eligibleShape(`SELECT host, count(*) FROM cpu GROUP BY host HAVING max(i) IS DISTINCT FROM 5`)
	if !ok || !strings.Contains(m.havingText, "IS DISTINCT FROM") {
		t.Fatalf("IS DISTINCT FROM in HAVING: %#v", m)
	}
	if _, ok := eligibleShape(`SELECT count(DISTINCT host) FROM cpu`); !ok {
		t.Fatal("cd-1 ungrouped no longer routes")
	}
}
