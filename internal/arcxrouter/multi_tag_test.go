// mk-1 companion (arcX docs/2026-12-24-multikey-topn-router.md): up to maxTagKeys
// bare tag keys in a grouped select, ordered or not. The engine gate is arcX
// tests/multikey_topn_differential.rs.

package arcxrouter

import (
	"reflect"
	"strings"
	"testing"
)

// clickBenchMultiKey: the six ClickBench queries the one-tag cap used to decline,
// verbatim (arc-benchmarks/clickbench/main.go).
var clickBenchMultiKey = []struct {
	q     int
	sql   string
	keys  []string
	order []OrderKey
}{
	{12, "SELECT MobilePhone, MobilePhoneModel, COUNT(DISTINCT UserID) AS u FROM hits WHERE MobilePhoneModel <> '' GROUP BY MobilePhone, MobilePhoneModel ORDER BY u DESC LIMIT 10",
		[]string{"MobilePhone", "MobilePhoneModel"}, []OrderKey{{Pos: 3, Desc: true}}},
	{15, "SELECT SearchEngineID, SearchPhrase, COUNT(*) AS c FROM hits WHERE SearchPhrase <> '' GROUP BY SearchEngineID, SearchPhrase ORDER BY c DESC LIMIT 10",
		[]string{"SearchEngineID", "SearchPhrase"}, []OrderKey{{Pos: 3, Desc: true}}},
	{17, "SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase ORDER BY COUNT(*) DESC LIMIT 10",
		[]string{"UserID", "SearchPhrase"}, []OrderKey{{Pos: 3, Desc: true}}},
	{31, "SELECT SearchEngineID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits WHERE SearchPhrase <> '' GROUP BY SearchEngineID, ClientIP ORDER BY c DESC LIMIT 10",
		[]string{"SearchEngineID", "ClientIP"}, []OrderKey{{Pos: 3, Desc: true}}},
	{32, "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits WHERE SearchPhrase <> '' GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10",
		[]string{"WatchID", "ClientIP"}, []OrderKey{{Pos: 3, Desc: true}}},
	{33, "SELECT WatchID, ClientIP, COUNT(*) AS c, SUM(IsRefresh), AVG(ResolutionWidth) FROM hits GROUP BY WatchID, ClientIP ORDER BY c DESC LIMIT 10",
		[]string{"WatchID", "ClientIP"}, []OrderKey{{Pos: 3, Desc: true}}},
}

func TestClickBenchMultiKeyRouted(t *testing.T) {
	for _, c := range clickBenchMultiKey {
		m, ok := eligibleShape(c.sql)
		if !ok || m.shape != ShapeScanAggGrouped {
			t.Fatalf("Q%d should be scan_agg_grouped (got %q, %t)", c.q, m.shape, ok)
		}
		if !reflect.DeepEqual(m.tagKeys, c.keys) || !reflect.DeepEqual(m.orderKeys, c.order) ||
			!m.hasLimit || m.limit != 10 || m.bucketText != "" {
			t.Fatalf("Q%d: keys=%v order=%v limit=%d/%t", c.q, m.tagKeys, m.orderKeys, m.limit, m.hasLimit)
		}
	}
}

func TestMultiTagRecognized(t *testing.T) {
	cases := []struct {
		sql   string
		keys  []string
		items []string
	}{
		// Unordered (the grouping work does not depend on ORDER BY).
		{"SELECT host, region, count(*) FROM cpu GROUP BY host, region",
			[]string{"host", "region"}, []string{"host", "region", "count(*)"}},
		// GROUP BY order differs from select order; positions; mixed refs.
		{"SELECT host, region, avg(x) FROM cpu GROUP BY region, host",
			[]string{"host", "region"}, []string{"host", "region", "avg(x)"}},
		{"SELECT count(*) AS n, region, host FROM cpu GROUP BY 3, 2",
			[]string{"region", "host"}, []string{"count(*)", "region", "host"}},
		{"SELECT host, region, count(*) FROM cpu GROUP BY 1, region",
			[]string{"host", "region"}, []string{"host", "region", "count(*)"}},
		// Three and four keys, with WHERE, HAVING and top-N.
		{"SELECT a, b, c, count(*), sum(x) FROM m WHERE x > 1 GROUP BY a, b, c ORDER BY 4 DESC, 1 LIMIT 5",
			[]string{"a", "b", "c"}, []string{"a", "b", "c", "count(*)", "sum(x)"}},
		{"SELECT a, b, c, d, count(*) AS n FROM m GROUP BY 1, 2, 3, 4 HAVING n > 2",
			[]string{"a", "b", "c", "d"}, []string{"a", "b", "c", "d", "count(*)"}},
		// HAVING on the SECOND key, and mixing a key with an aggregate.
		{"SELECT host, region, count(*) FROM cpu GROUP BY host, region HAVING region LIKE 'eu%'",
			[]string{"host", "region"}, []string{"host", "region", "count(*)"}},
		{"SELECT host, region, count(*) AS n FROM cpu GROUP BY host, region HAVING region = 'w' AND n > 1 ORDER BY n DESC LIMIT 3",
			[]string{"host", "region"}, []string{"host", "region", "count(*)"}},
		// ORDER BY the second key by name.
		{"SELECT host, region, count(*) FROM cpu GROUP BY host, region ORDER BY region DESC NULLS FIRST, host",
			[]string{"host", "region"}, []string{"host", "region", "count(*)"}},
	}
	for _, c := range cases {
		m, ok := eligibleShape(c.sql)
		if !ok || m.shape != ShapeScanAggGrouped {
			t.Fatalf("should be scan_agg_grouped: %s (got %q, %t)", c.sql, m.shape, ok)
		}
		if !reflect.DeepEqual(m.tagKeys, c.keys) || !reflect.DeepEqual(m.aggItems, c.items) {
			t.Fatalf("%s\n got keys=%v items=%v\nwant keys=%v items=%v", c.sql, m.tagKeys, m.aggItems, c.keys, c.items)
		}
	}
	// HAVING resolves the second key as a key (LIKE allowed, emitted by name).
	m, _ := eligibleShape("SELECT host, region, count(*) FROM cpu GROUP BY host, region HAVING region LIKE 'eu%'")
	if m.havingText != "region LIKE 'eu%'" {
		t.Fatalf("havingText = %q", m.havingText)
	}
}

func TestMultiTagDeclines(t *testing.T) {
	for _, sql := range []string{
		"SELECT a, b, c, d, e, count(*) FROM m GROUP BY a, b, c, d, e", // fifth key (maxTagKeys)
		"SELECT host, host, count(*) FROM cpu GROUP BY host",           // repeated key
		"SELECT host, HOST, count(*) FROM cpu GROUP BY host, HOST",     // repeated, other case
		// Positional GROUP BY covers both items, so only the select-list repeat
		// check stands between these and the engine (lens 3 M1: mutation-proven).
		"SELECT host, host, count(*) FROM cpu GROUP BY 1, 2",
		"SELECT host, HOST, count(*) FROM cpu GROUP BY 1, 2",
		"SELECT host, count(*) FROM cpu GROUP BY host, region",                                                // unprojected GROUP BY key
		"SELECT host, region, count(*) FROM cpu GROUP BY host",                                                // projected key not grouped
		"SELECT host, region, count(*) FROM cpu GROUP BY host, region, host",                                  // duplicate GROUP BY ref
		"SELECT host, region, count(*) AS region FROM cpu GROUP BY host, region",                              // alias = key 2
		"SELECT host, region, count(*) AS REGION FROM cpu GROUP BY host, region",                              // alias = key 2, other case
		"SELECT host, region AS host, count(*) FROM cpu GROUP BY 1, 2",                                        // key alias = key 1 (an aliased key routes since ex-1)
		"SELECT date_trunc('hour', time) AS bucket, a, b, c, d, e, count(*) FROM m GROUP BY 1, 2, 3, 4, 5, 6", // bucket + a fifth tag
		"SELECT a, date_trunc('hour', time) AS bucket, b, c, d, e, count(*) FROM m GROUP BY 1, 2, 3, 4, 5, 6", // same, bucket in the middle
		"SELECT host, region, avg(x) FROM cpu GROUP BY host, region ORDER BY avg(x), host",                    // tolerant key not last
		"SELECT host, region, count(*) FROM cpu GROUP BY 1, 3",                                                // position at an aggregate
		"SELECT host, region, mode(x) FROM cpu GROUP BY host, region",                                         // grouped mode stays refused
		"SELECT date_trunc('hour', time) AS host, host, count(*) FROM cpu GROUP BY 1, 2",                      // bucket alias = tag key (engine declines)
		"SELECT host, date_trunc('hour', time) AS HOST, count(*) FROM cpu GROUP BY 1, 2",                      // same, other case
	} {
		if m, ok := eligibleShape(sql); ok && m.shape == ShapeScanAggGrouped {
			t.Fatalf("must not match scan_agg_grouped: %s (keys %v)", sql, m.tagKeys)
		}
	}
}

// maxTagKeys keys route. The cap is the count arcX's multikey differential proves;
// this pins the value so raising it is a deliberate, reviewed change.
func TestMaxTagKeysRoutes(t *testing.T) {
	keys := []string{"a", "b", "c", "d"}
	sql := "SELECT " + strings.Join(keys, ", ") + ", count(*) FROM m GROUP BY " + strings.Join(keys, ", ")
	if len(keys) != maxTagKeys {
		t.Fatalf("maxTagKeys = %d: extend arcX tests/multikey_topn_differential.rs before changing it", maxTagKeys)
	}
	if m, ok := eligibleShape(sql); !ok || len(m.tagKeys) != maxTagKeys {
		t.Fatalf("%d keys must route: %s", maxTagKeys, sql)
	}
}

// The no-GROUP-BY early exit (before the WHERE is re-serialized) must not change
// what a plain scan matches, including a WHERE literal that spells `group by`.
func TestMultiColumnScanUnaffectedByGroupByProbe(t *testing.T) {
	for _, sql := range []string{
		"SELECT time, host, usage_idle FROM cpu WHERE host = 'a' AND usage_idle > 1 ORDER BY time LIMIT 10",
		"SELECT host, region FROM cpu WHERE region = 'group by'",
		"SELECT a, b, c, d FROM m WHERE a > 1 OR b = 'x'",
	} {
		if m, ok := eligibleShape(sql); !ok || m.shape != ShapeScan {
			t.Fatalf("should still be a scan: %s (got %q, %t)", sql, m.shape, ok)
		}
	}
	if hasGroupBy([]token{{kind: tokStr, str: "group by"}}) {
		t.Fatal("a string literal must not count as GROUP BY")
	}
}
