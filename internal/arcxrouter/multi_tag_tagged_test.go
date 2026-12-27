// mk-1 end-to-end: multi-tag-key grouped shapes are built into engine SQL,
// EXECUTED by the real engine and shadow-compared against DuckDB on the same
// parquet, with the official ClickBench column types (INT16 / INT32 / INT64 / UTF8).

//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/rs/zerolog"
)

func TestClickBenchMultiKeyCensusEligible(t *testing.T) {
	for _, c := range clickBenchMultiKey {
		if got, _ := CensusClassify(c.sql, "clickbench"); got != "eligible" {
			t.Fatalf("Q%d census = %q, want eligible", c.q, got)
		}
	}
}

// The engine SQL: GROUP BY by select position, and the shadow tie oracle's
// suffix from the SAME key list (the engine tie-breaks in its GROUP BY order).
func TestBuildMultiTagEngineSQL(t *testing.T) {
	paths := "['/p.parquet']"
	cases := []struct{ sql, want, tie string }{
		{clickBenchMultiKey[0].sql,
			"SELECT MobilePhone, MobilePhoneModel, count(DISTINCT UserID) AS u FROM read_parquet(['/p.parquet']) WHERE MobilePhoneModel != '' GROUP BY 1, 2 ORDER BY 3 DESC NULLS LAST LIMIT 10",
			"SELECT MobilePhone, MobilePhoneModel, count(DISTINCT UserID) AS u FROM read_parquet(['/p.parquet'], union_by_name=true) WHERE MobilePhoneModel != '' GROUP BY 1, 2 ORDER BY 3 DESC NULLS LAST, 1 ASC NULLS LAST, 2 ASC NULLS LAST LIMIT 10"},
		{clickBenchMultiKey[2].sql,
			"SELECT UserID, SearchPhrase, count(*) FROM read_parquet(['/p.parquet']) GROUP BY 1, 2 ORDER BY 3 DESC NULLS LAST LIMIT 10", ""},
		// User GROUP BY order differs from the select order: the engine gets
		// select order, and the tie suffix follows it.
		{"SELECT count(*) AS n, region, host FROM cpu GROUP BY host, region ORDER BY n DESC LIMIT 2",
			"SELECT count(*) AS n, region, host FROM read_parquet(['/p.parquet']) GROUP BY 2, 3 ORDER BY 1 DESC NULLS LAST LIMIT 2",
			"SELECT count(*) AS n, region, host FROM read_parquet(['/p.parquet'], union_by_name=true) GROUP BY 2, 3 ORDER BY 1 DESC NULLS LAST, 2 ASC NULLS LAST, 3 ASC NULLS LAST LIMIT 2"},
		{"SELECT a, b, c, d, count(*) FROM m GROUP BY 1, 2, 3, 4 HAVING d LIKE 'x%'",
			"SELECT a, b, c, d, count(*) FROM read_parquet(['/p.parquet']) GROUP BY 1, 2, 3, 4 HAVING d LIKE 'x%'", ""},
	}
	for _, c := range cases {
		d := decisionFor(t, c.sql)
		got, ok := buildGroupedSQL(d, paths)
		if !ok || got != c.want {
			t.Errorf("%s\n got (%q, %t)\nwant %q", c.sql, got, ok, c.want)
		}
		if c.tie == "" {
			continue
		}
		d.tieBreakOracle = true
		if got, ok := buildGroupedSQL(d, paths); !ok || got != c.tie {
			t.Errorf("tie oracle %s\n got (%q, %t)\nwant %q", c.sql, got, ok, c.tie)
		}
	}
}

// Defense in depth: the builder re-validates the key set itself.
func TestBuildMultiTagRejects(t *testing.T) {
	paths := "['/p.parquet']"
	for _, d := range []Decision{
		{AggItems: []string{"a", "A", "count(*)"}, TagKeys: []string{"a", "A"}},                                                                                                       // repeated key
		{AggItems: []string{"a", "a", "count(*)"}, TagKeys: []string{"a", "a"}},                                                                                                       // repeated key and item
		{AggItems: []string{"a", "b", "count(*)"}, TagKeys: []string{"a", "b; DROP"}},                                                                                                 // unsafe key
		{AggItems: []string{"a", "count(*)"}, TagKeys: []string{"a", "b"}},                                                                                                            // key not projected
		{AggItems: []string{"a", "b", "count(*)"}, TagKeys: []string{"a"}},                                                                                                            // projected item not a key
		{AggItems: []string{"a", "b", "c", "d", "e", "count(*)"}, TagKeys: []string{"a", "b", "c", "d", "e"}},                                                                         // over maxTagKeys
		{AggItems: []string{"date_trunc('hour', time)", "a", "b", "c", "d", "e", "count(*)"}, TagKeys: []string{"a", "b", "c", "d", "e"}, BucketUnit: "hour", BucketCol: "time"},      // bucket + a fifth tag
		{AggItems: []string{"date_trunc('hour', time)", "a", "b", "count(*)"}, AggAliases: []string{"", "", "bb", ""}, TagKeys: []string{"a"}, BucketUnit: "hour", BucketCol: "time"}, // bucket beside an expression key (mt-1 keeps it gated)
	} {
		if got, ok := buildGroupedSQL(d, paths); ok {
			t.Errorf("must reject %+v, built %q", d, got)
		}
	}
}

func TestMultiTagEndToEnd(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	base := t.TempDir()
	dir := filepath.Join(base, "clickbench", "hits", "2026", "02", "03", "10")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "a.parquet")
	// Small key domains so groups repeat and counts tie at the LIMIT cut; NULLs in
	// every key; extreme values in each integer width; '' and NULL phrases.
	if _, err := db.Exec(`COPY (
		SELECT TIMESTAMPTZ '2026-02-03 10:00:00+00' + to_seconds(r) AS time,
		       CASE WHEN r % 31 = 0 THEN NULL ELSE [0, 2, 3, -1, 32767][1 + (r * 7) % 5] END::SMALLINT AS SearchEngineID,
		       CASE WHEN r % 29 = 1 THEN NULL ELSE ['', 'a', 'b', 'B', 'ab', 'é', 'zz'][1 + (r * 3) % 7] END AS SearchPhrase,
		       CASE WHEN r % 37 = 2 THEN NULL ELSE [1, -7, 4611686018427387904, -9223372036854775807, 42][1 + (r * 11) % 5] END::BIGINT AS UserID,
		       CASE WHEN r % 41 = 3 THEN NULL ELSE [5, -5, -2147483648, 2147483647, 0, 77][1 + (r * 13) % 6] END::INTEGER AS ClientIP,
		       CASE WHEN r % 43 = 4 THEN NULL ELSE ((r * 17) % 40) * 1000000007 - 9 END::BIGINT AS WatchID,
		       CASE WHEN r % 47 = 5 THEN NULL ELSE (r * 19) % 4 END::SMALLINT AS MobilePhone,
		       CASE WHEN r % 53 = 6 THEN NULL ELSE ['', 'iPad', 'iPhone', 'A500'][1 + (r * 23 + r // 7) % 4] END AS MobilePhoneModel,
		       (r % 2)::SMALLINT AS IsRefresh,
		       CASE WHEN r % 59 = 7 THEN NULL ELSE (r * 29) % 2000 END::SMALLINT AS ResolutionWidth
		FROM range(6000) t(r)
		) TO '` + file + `' (FORMAT parquet, ROW_GROUP_SIZE 700)`); err != nil {
		t.Fatal(err)
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "clickbench", "hits")
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	ctx := context.Background()
	queries := []string{}
	six := map[string]bool{}
	for _, c := range clickBenchMultiKey {
		queries = append(queries, c.sql)
		six[c.sql] = true
	}
	queries = append(queries,
		// Unordered, 2–4 keys.
		"SELECT SearchEngineID, SearchPhrase, count(*), avg(ResolutionWidth) FROM hits GROUP BY SearchEngineID, SearchPhrase",
		"SELECT ClientIP, UserID, MobilePhoneModel, count(*) AS c, sum(IsRefresh) FROM hits GROUP BY 1, 2, 3",
		"SELECT SearchEngineID, SearchPhrase, MobilePhone, ClientIP, count(*) AS c FROM hits GROUP BY 1, 2, 3, 4",
		// GROUP BY order ≠ select order, under a LIMIT cut.
		"SELECT SearchEngineID, SearchPhrase, count(*) AS c FROM hits GROUP BY SearchPhrase, SearchEngineID ORDER BY c DESC LIMIT 7",
		// Key-only ordering across two keys, and a mixed one.
		"SELECT MobilePhone, MobilePhoneModel, count(*) AS c FROM hits GROUP BY 1, 2 ORDER BY 1 DESC, 2",
		"SELECT MobilePhone, MobilePhoneModel, count(*) AS c FROM hits GROUP BY 1, 2 ORDER BY c DESC, 2 ASC NULLS FIRST LIMIT 9",
		// HAVING on key 2 and mixing a key with an aggregate.
		"SELECT SearchEngineID, SearchPhrase, count(*) AS c FROM hits GROUP BY 1, 2 HAVING SearchPhrase LIKE 'a%'",
		"SELECT SearchEngineID, SearchPhrase, count(*) AS c FROM hits GROUP BY 1, 2 HAVING SearchPhrase = 'b' AND c > 10 ORDER BY c DESC LIMIT 3",
	)
	for _, q := range queries {
		d := Decide(q, "clickbench", deps)
		if !d.Eligible {
			t.Fatalf("not routed: %s", q)
		}
		esql, ok := deps.buildEngineSQL(ctx, d)
		if !ok {
			t.Fatalf("buildEngineSQL declined: %s", q)
		}
		rec, err := arcxengine.Query(esql, d.Ctx)
		if err != nil {
			t.Fatalf("engine did not serve a routed multi-tag shape (%v):\n user %s\n engine %s", err, q, esql)
		}
		// The fixture must make each ClickBench LIMIT 10 actually cut.
		if six[q] && rec.NumRows() != 10 {
			t.Fatalf("%d rows, want a full LIMIT 10: %s", rec.NumRows(), q)
		}
		deps.ConvertedSQL = strings.Replace(q, "FROM hits", "FROM read_parquet('"+file+"')", 1)
		diff, err := deps.compareToOracle(ctx, d, rec)
		rec.Release()
		if err != nil {
			t.Fatalf("oracle: %v\n%s", err, q)
		}
		// A tie at the LIMIT cut is a VERIFIED tiediff (verifyTopNTie re-ran
		// DuckDB with the engine's tie-break and matched row for row).
		if diff != "" && !strings.HasPrefix(diff, "tiediff:") {
			t.Fatalf("shadow mismatch %q\n user %s\n engine %s", diff, q, esql)
		}
	}
}

// A serve-mode engine decline must leave exactly one debug line naming the shape
// and the key count, and no error line: the fallback is the router contract
// (gotcha #4), and before mk-1 a serve decline left no trace at all. A raw
// timestamp key routes (the router cannot see types) and the engine declines it.
func TestServeDeclineIsLogged(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	base := t.TempDir()
	dir := filepath.Join(base, "clickbench", "hits", "2026", "02", "03", "10")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "a.parquet")
	if _, err := db.Exec(`COPY (SELECT TIMESTAMPTZ '2026-02-03 10:00:00+00' + to_seconds(r) AS time,
		['a', 'b'][1 + r % 2] AS SearchPhrase FROM range(100) t(r)) TO '` + file + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	var buf strings.Builder
	deps := withLocalRead(t, newLocalDeps(t, base), "clickbench", "hits")
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	deps.Mode = ModeServe
	deps.Logger = zerolog.New(&buf).Level(zerolog.DebugLevel)
	deps.Metrics = &outcomeRecorder{}
	d := Decide("SELECT time, SearchPhrase, count(*) FROM hits GROUP BY 1, 2", "clickbench", deps)
	if !d.Eligible || len(d.TagKeys) != 2 {
		t.Fatalf("should route with two tag keys: %+v", d)
	}
	reader, _, served := RunArrow(context.Background(), d, deps, ModeServe)
	if served || reader != nil {
		t.Fatal("the engine must decline a raw timestamp key")
	}
	out := buf.String()
	lines := strings.Split(strings.TrimSpace(out), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], `"level":"debug"`) ||
		!strings.Contains(lines[0], "arcx serve (arrow): engine declined an eligible shape") ||
		!strings.Contains(lines[0], `"tag_keys":2`) || !strings.Contains(lines[0], `"arcx_elapsed"`) {
		t.Fatalf("want exactly one debug decline line with tag_keys=2, got:\n%s", out)
	}
}
