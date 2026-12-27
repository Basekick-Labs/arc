//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
)

// newDTFixture is prod/cpu in Arc's hourly layout for dt-1: it HAS a `value` column
// (a DOUBLE field, as Grafana measurements often do), so RAW08's `AS "value"` shadows
// a column (the plan's HIGH finding); two files per hour share keys; host is NULL,
// ” and the byte-order trap `B` (B < a) among others; region and zone carry NULLs
// and ”; one file lacks region, one zone, one value (union_by_name null-fills); core
// is an INTEGER key with NULLs; a NULL-time row and a row on the filter's upper bound
// sit outside the builder's window.
func newDTFixture(t *testing.T) mtFixture {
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
	all := []string{"time", "host", "region", "zone", "note", "core", "value", "v"}
	write := func(day, hour int, file string, parity, rows int, drop string, extra string) {
		dir := filepath.Join(base, "prod", "cpu", "2024", "01", fmt.Sprintf("%02d", day), fmt.Sprintf("%02d", hour))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		var cols []string
		for _, c := range all {
			if c != drop {
				cols = append(cols, c)
			}
		}
		q := fmt.Sprintf(`COPY (SELECT %s FROM (
			SELECT TIMESTAMPTZ '2024-01-%02d %02d:00:00+00' + to_seconds(((r * 47) %% 1800) * 2 + %d) AS time,
			       CASE WHEN r %% 11 = 3 THEN NULL WHEN r %% 13 = 4 THEN '' ELSE ['a', 'b', 'c', 'B', 'd'][1 + (r + %d) %% 5] END AS host,
			       CASE WHEN r %% 13 = 5 THEN NULL WHEN r %% 7 = 1 THEN '' ELSE ['eu', 'us'][1 + (r // 3) %% 2] END AS region,
			       CASE WHEN r %% 17 = 7 THEN NULL ELSE ['z1', 'z2', 'Z0'][1 + (r // 2) %% 3] END AS zone,
			       CASE WHEN r %% 19 = 2 THEN NULL WHEN r %% 23 = 4 THEN '' ELSE ['n1', 'n2', 'n3'][1 + (r // 5) %% 3] END AS note,
			       CASE WHEN r %% 19 = 1 THEN NULL ELSE (r %% 4)::INTEGER END AS core,
			       CASE WHEN r %% 23 = 9 THEN NULL ELSE ((r * 7) %% 9) * 1.5 END::DOUBLE AS value,
			       (((r * 5) %% 11) + 0.25)::DOUBLE AS v
			FROM range(%d) t(r)%s)) TO '%s' (FORMAT parquet, ROW_GROUP_SIZE 64)`,
			strings.Join(cols, ", "), day, hour, parity, hour, rows, extra, filepath.Join(dir, file))
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	nullTime := ` UNION ALL SELECT NULL::TIMESTAMPTZ, 'zz-null-time', 'eu', 'z1', 'n1', 9, 4.5, 1.25`
	write(1, 0, "a.parquet", 0, 180, "", nullTime)
	write(1, 0, "b.parquet", 1, 150, "", "")
	write(1, 1, "a.parquet", 0, 160, "", "")
	write(1, 1, "b.parquet", 1, 140, "region", "")
	write(1, 2, "a.parquet", 0, 120, "zone", "")
	write(1, 2, "b.parquet", 1, 170, "value", "")
	write(1, 23, "a.parquet", 0, 130, "", "")
	write(1, 23, "b.parquet", 1, 90, "", "")
	// On the filter's upper bound: outside the window, inside the unfiltered reads.
	write(2, 0, "a.parquet", 0, 1, "", ` UNION ALL SELECT TIMESTAMPTZ '2024-01-02 00:00:00+00', 'zz-bound', 'eu', 'z1', 'n1', 9, 4.5, 1.25`)
	deps := newLocalDeps(t, base)
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	deps.Now = gfPin
	glob, err := storage.GetStoragePath(deps.Storage, "prod", "cpu")
	if err != nil {
		t.Fatal(err)
	}
	return mtFixture{deps: deps, glob: glob}
}

// orderCoversKeys: does the ORDER BY name every column of the result? Then no two
// rows tie (every row of a keys-only result is distinct).
func orderCoversKeys(d Decision) bool {
	covered := map[int]bool{}
	for _, k := range d.OrderKeys {
		covered[k.Pos] = true
	}
	return len(covered) == len(d.AggItems)
}

// keyCells reports whether any key cell of rec is NULL, and whether any is ”.
func keyCells(rec arrow.Record) (hasNull, hasEmpty bool) {
	for _, col := range rec.Columns() {
		s, isStr := col.(*array.String)
		for i := 0; i < col.Len(); i++ {
			if col.IsNull(i) {
				hasNull = true
			} else if isStr && s.Value(i) == "" {
				hasEmpty = true
			}
		}
	}
	return hasNull, hasEmpty
}

// Every dtRouted shape goes Decide → planEngine → the engine → compareToOracle over a
// measurement with a `value` column, and the shadow passes: unordered results compare
// as a multiset, ordered ones in order, a cut inside a tie class is a verified
// tiediff, and an unordered LIMIT / OFFSET passes the membership check. Every cut
// LIMIT bites; the membership windows include a NULL and a ” key, so both bind arms
// of the key-targeted query run.
func TestSelectDistinctEndToEnd(t *testing.T) {
	f := newDTFixture(t)
	ctx := context.Background()
	members, memberNull, memberEmpty, verifiedTies := 0, false, false, 0
	for _, q := range dtRouted {
		d, deps, rec := f.run(t, q)
		if rec.NumRows() == 0 {
			t.Errorf("%s: no rows; the fixture is vacuous", q)
		}
		if d.HasLimit && d.Limit <= 10 && int(rec.NumRows()) != d.Limit {
			t.Errorf("%s: %d rows, want a full LIMIT %d (the cut must bite)", q, rec.NumRows(), d.Limit)
		}
		if isUnorderedLimit(d) {
			members++
			n, e := keyCells(rec)
			memberNull, memberEmpty = memberNull || n, memberEmpty || e
		}
		diff, err := deps.compareToOracle(ctx, d, rec)
		rec.Release()
		if err != nil {
			t.Errorf("%s: oracle %v", q, err)
			continue
		}
		if diff != "" && !strings.HasPrefix(diff, "tiediff:") {
			t.Errorf("%s: shadow %q", q, diff)
		}
		if strings.HasPrefix(diff, "tiediff:") {
			verifiedTies++
			if orderCoversKeys(d) {
				t.Errorf("%s: a tie under an ORDER BY over every key: %q", q, diff)
			}
		}
	}
	if verifiedTies == 0 {
		t.Error("no cut fell inside a tie class on the shadow's own path: its tie verification is untested")
	}
	if members < 3 {
		t.Errorf("%d unordered LIMIT / OFFSET shapes reached the membership check", members)
	}
	if !memberNull || !memberEmpty {
		t.Errorf("membership windows: NULL key %v, '' key %v (both must bind)", memberNull, memberEmpty)
	}
}

// The tie oracle with zero aggregates. ORDER BY covering only some keys leaves a tie
// class at the cut, so arcx's window is checked against DuckDB re-run with the
// engine's tie-break (every key appended in select order) whether or not DuckDB's own
// pick happened to differ: each such shape verifies. A window that keeps another
// member of the cut's tie class (the engine's row past the cut in place of its last
// row: a valid SQL answer, but not the engine's deterministic one) does not.
func TestSelectDistinctTieOracle(t *testing.T) {
	f := newDTFixture(t)
	ctx := context.Background()
	n, swapped := 0, 0
	for _, q := range dtRouted {
		d, deps, rec := f.run(t, q)
		if !d.HasLimit || len(d.OrderKeys) == 0 || orderCoversKeys(d) {
			rec.Release()
			continue
		}
		n++
		keyCols := make([]int, len(d.AggItems))
		for i := range keyCols {
			keyCols[i] = i
		}
		if got, err := deps.verifyTopNTie(ctx, d, rec, keyCols, "tiediff:x"); err != nil || got != "tiediff:x" {
			t.Errorf("%s: the engine's window does not verify: (%q, %v)", q, got, err)
		}
		// The engine's answer one row longer: row `last+1` is the next group in its
		// order.
		long := d
		long.Limit = d.Limit + 1
		plan, ok := deps.planEngine(ctx, long)
		if !ok {
			t.Fatalf("%s: planEngine declined the longer window", q)
		}
		reader, err := arcxengine.QueryStream(plan.sql, long.Ctx)
		if err != nil {
			t.Fatal(err)
		}
		ext, err := drainReaderToRecord(reader, ShadowMaxRows)
		reader.Release()
		if err != nil {
			t.Fatal(err)
		}
		last := int(rec.NumRows()) - 1
		if int(ext.NumRows()) != last+2 {
			t.Fatalf("%s: the longer window has %d rows, want %d", q, ext.NumRows(), last+2)
		}
		ord, ok := ordCols(d.AggItems, keyCols, d.OrderKeys)
		g, gerr := groupedFromArcx(ext, keyCols)
		if !ok || gerr != nil {
			t.Fatalf("%s: %v %v", q, ok, gerr)
		}
		normalizeNullParts(g)
		if !tupleClearlyDiffers(ord, &g[last], &g[last+1]) {
			// The cut falls inside a tie class: swap in its next member.
			swapped++
			rows := make([]int, 0, last+1)
			for i := 0; i < last; i++ {
				rows = append(rows, i)
			}
			bad, err := takeRows(ext, append(rows, last+1))
			if err != nil {
				t.Fatal(err)
			}
			got, err := deps.verifyTopNTie(ctx, d, bad, keyCols, "tiediff:x")
			if err != nil || got == "tiediff:x" || got == "" || strings.HasPrefix(got, skipPrefix) {
				t.Errorf("%s: another member of the cut's tie class verifies: (%q, %v)", q, got, err)
			}
			bad.Release()
		}
		ext.Release()
		rec.Release()
	}
	if n < 3 || swapped < 2 {
		t.Errorf("%d shapes with a partial ORDER BY and a LIMIT, %d cut inside a tie class", n, swapped)
	}
}

// The census counts every dt-1 shape eligible; DISTINCT forms outside v1 keep the
// distinct bucket.
func TestSelectDistinctCensus(t *testing.T) {
	for _, q := range dtRouted {
		if got, _ := CensusClassifyAt(q, "prod", gfPin); got != "eligible" {
			t.Errorf("%s: census %q", q, got)
		}
	}
	for _, q := range []string{
		`SELECT DISTINCT ON (host) host, v FROM cpu`,
		`SELECT DISTINCT date_trunc('hour', time) AS t, host FROM cpu`,
		`SELECT DISTINCT host FROM cpu ORDER BY region`,
		`SELECT DISTINCT v + 1 AS w FROM cpu`,
	} {
		if got, _ := CensusClassifyAt(q, "prod", gfPin); got != "distinct" {
			t.Errorf("%s: census %q, want distinct", q, got)
		}
	}
}

// The engine SQL: DISTINCT lowered to the positional GROUP BY, names bare, the alias
// kept (so the output name is DuckDB's); the tie oracle appends every key; the
// membership base is the same query without LIMIT, read with union_by_name.
func TestSelectDistinctEngineSQL(t *testing.T) {
	const arr = "['/p.parquet']"
	cases := []struct{ q, want, tie, member string }{
		{dtRAW08,
			"SELECT host AS value FROM read_parquet(['/p.parquet']) WHERE time >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' AND region = 'eu' GROUP BY 1 ORDER BY 1 ASC NULLS LAST LIMIT 101",
			"SELECT host AS value FROM read_parquet(['/p.parquet'], union_by_name=true) WHERE time >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' AND region = 'eu' GROUP BY 1 ORDER BY 1 ASC NULLS LAST, 1 ASC NULLS LAST LIMIT 101", ""},
		{`SELECT DISTINCT "region", "host" FROM "cpu" ORDER BY 1 DESC LIMIT 4 OFFSET 1`,
			"SELECT region, host FROM read_parquet(['/p.parquet']) GROUP BY 1, 2 ORDER BY 1 DESC NULLS LAST LIMIT 4 OFFSET 1",
			"SELECT region, host FROM read_parquet(['/p.parquet'], union_by_name=true) GROUP BY 1, 2 ORDER BY 1 DESC NULLS LAST, 1 ASC NULLS LAST, 2 ASC NULLS LAST LIMIT 4 OFFSET 1", ""},
		{`SELECT DISTINCT region AS r, host AS value FROM cpu WHERE value > 1 ORDER BY value, r`,
			"SELECT region AS r, host AS value FROM read_parquet(['/p.parquet']) WHERE value > 1 GROUP BY 1, 2 ORDER BY 2 ASC NULLS LAST, 1 ASC NULLS LAST", "", ""},
		{`SELECT DISTINCT "host", "region", "zone" FROM "cpu" LIMIT 5`,
			"SELECT host, region, zone FROM read_parquet(['/p.parquet']) GROUP BY 1, 2, 3 LIMIT 5", "",
			"SELECT host, region, zone FROM read_parquet(['/p.parquet'], union_by_name=true) GROUP BY 1, 2, 3"},
		{`SELECT host AS value FROM cpu GROUP BY host ORDER BY value DESC`,
			"SELECT host AS value FROM read_parquet(['/p.parquet']) GROUP BY 1 ORDER BY 1 DESC NULLS LAST", "", ""},
	}
	for _, c := range cases {
		d := Decide(c.q, "prod", Deps{Mode: ModeShadow, Now: gfPin})
		if !d.Eligible {
			t.Errorf("not routed: %s", c.q)
			continue
		}
		if got, ok := engineSQLFor(d, arr); !ok || got != c.want {
			t.Errorf("%s:\n got  %q\n want %q", c.q, got, c.want)
		}
		if c.tie != "" {
			td := d
			td.tieBreakOracle = true
			if got, ok := buildGroupedSQL(td, arr); !ok || got != c.tie {
				t.Errorf("tie oracle %s:\n got  %q\n want %q", c.q, got, c.tie)
			}
		}
		if c.member != "" {
			if got := memberSQLFor(d, enginePlan{pathArray: arr}); got != c.member {
				t.Errorf("membership base %s:\n got  %q\n want %q", c.q, got, c.member)
			}
		}
	}
	// Defense in depth: a hand-made keys-only Decision with a bucket, a computed key
	// or a HAVING does not build.
	for _, d := range []Decision{
		{AggItems: []string{"date_trunc('hour', time)"}, BucketUnit: "hour", BucketCol: "time"},
		{AggItems: []string{"v + 1"}, AggAliases: []string{"w"}},
		{AggItems: []string{"host"}, TagKeys: []string{"host"}, HavingText: "host = 'a'"},
	} {
		if got, ok := buildGroupedSQL(d, arr); ok {
			t.Errorf("built %q from %#v", got, d)
		}
	}
}

// Grafana's protocol: RAW08 verbatim served in serve mode through the Arrow entry
// over a measurement with a `value` column, under the column name `value` and the
// tag's type, matching the oracle.
func TestSelectDistinctRAW08ArrowServe(t *testing.T) {
	f := newDTFixture(t)
	ctx := context.Background()
	deps := f.deps
	deps.Mode = ModeServe
	rec := &outcomeRecorder{}
	deps.Metrics = rec
	deps.ConvertedSQL = f.converted(t, dtRAW08)
	d := Decide(dtRAW08, "prod", deps)
	if !d.Eligible {
		t.Fatal("RAW08 not routed")
	}
	reader, _, served := RunArrow(ctx, d, deps, ModeServe)
	if !served || reader == nil {
		t.Fatalf("RAW08 not served (outcomes %v)", rec.outcomes)
	}
	out, err := drainReaderToRecord(reader, ShadowMaxRows)
	reader.Release()
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	if out.NumRows() < 3 {
		t.Fatalf("RAW08 served %d rows: the fixture is vacuous", out.NumRows())
	}
	if s := out.Schema(); s.NumFields() != 1 || s.Field(0).Name != "value" || s.Field(0).Type.ID() != arrow.STRING {
		t.Errorf("served schema %v (the tag's type under the alias, not the shadowed DOUBLE)", s)
	}
	if len(rec.outcomes) != 0 {
		t.Errorf("serve outcomes %v", rec.outcomes)
	}
	if diff, err := deps.compareToOracle(ctx, d, out); err != nil || diff != "" {
		t.Errorf("diff %q err %v", diff, err)
	}
}

// A key of a type the engine does not group on (the timestamp time column, a DOUBLE
// field) routes — the router cannot see types — and the engine declines it at bind:
// in serve mode a counted decline and DuckDB answers, never an error. The same as
// the aggregate form.
func TestSelectDistinctTypedKeyDeclines(t *testing.T) {
	f := newDTFixture(t)
	for _, q := range []string{
		`SELECT DISTINCT time FROM cpu WHERE ` + gfQW + ` ORDER BY 1 LIMIT 5`,
		`SELECT DISTINCT "value" FROM "cpu" WHERE ` + gfQW + ` ORDER BY 1`,
		`SELECT DISTINCT host, v FROM cpu`,
		`SELECT value FROM cpu GROUP BY value`,
	} {
		deps := f.deps
		deps.Mode = ModeServe
		rec := &outcomeRecorder{}
		deps.Metrics = rec
		deps.ConvertedSQL = f.converted(t, q)
		d := Decide(q, "prod", deps)
		if !d.Eligible {
			t.Fatalf("not routed: %s", q)
		}
		reader, _, served := RunArrow(context.Background(), d, deps, ModeServe)
		if served || reader != nil {
			t.Fatalf("served: %s", q)
		}
		if len(rec.outcomes) != 1 || rec.outcomes[0] != metrics.ServeDeclined {
			t.Errorf("%s: outcomes %v, want one decline", q, rec.outcomes)
		}
	}
}

// An empty result (a filter no row passes) is an empty answer on both sides.
func TestSelectDistinctEmpty(t *testing.T) {
	f := newDTFixture(t)
	ctx := context.Background()
	for _, q := range []string{
		`SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE ` + gfQW + ` AND "region" = 'nowhere' ORDER BY 1 LIMIT 101`,
		`SELECT DISTINCT host, region FROM cpu WHERE region = 'nowhere' LIMIT 5`,
		`SELECT host FROM cpu WHERE region = 'nowhere' GROUP BY 1`,
	} {
		d, deps, rec := f.run(t, q)
		if rec.NumRows() != 0 {
			t.Errorf("%s: %d rows", q, rec.NumRows())
		}
		diff, err := deps.compareToOracle(ctx, d, rec)
		rec.Release()
		if err != nil || diff != "" {
			t.Errorf("%s: diff %q err %v", q, diff, err)
		}
	}
}

// The key types the release note names: arcx serves text, SMALLINT, INTEGER, BIGINT
// and USMALLINT keys (matching the oracle) and declines every other type, as a
// counted serve decline, keys-only and with an aggregate alike. One measurement per
// type: a file holding an unsupported type anywhere declines on its schema.
func TestKeysOnlyKeyTypes(t *testing.T) {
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
	types := []struct {
		ty, expr string
		serves   bool
	}{
		{"VARCHAR", "(r % 3)::VARCHAR", true},
		{"SMALLINT", "(r % 3)::SMALLINT", true},
		{"INTEGER", "(r % 3)::INTEGER", true},
		{"BIGINT", "(r % 3)::BIGINT", true},
		{"USMALLINT", "(r % 3)::USMALLINT", true},
		{"TINYINT", "(r % 3)::TINYINT", false},
		{"UTINYINT", "(r % 3)::UTINYINT", false},
		{"UINTEGER", "(r % 3)::UINTEGER", false},
		{"UBIGINT", "(r % 3)::UBIGINT", false},
		{"HUGEINT", "(r % 3)::HUGEINT", false},
		{"DOUBLE", "(r % 3)::DOUBLE", false},
		{"FLOAT", "(r % 3)::FLOAT", false},
		{"BOOLEAN", "r % 2 = 0", false},
		{"DATE", "DATE '2024-01-01' + (r % 3)::INTEGER", false},
		{"TIMESTAMP", "TIMESTAMP '2024-01-01' + to_seconds(r % 3)", false},
		{"DECIMAL", "(r % 3)::DECIMAL(10,2)", false},
		{"BLOB", "(r % 3)::VARCHAR::BLOB", false},
	}
	for i, c := range types {
		dir := filepath.Join(base, "prod", fmt.Sprintf("m%d", i), "2024", "01", "01", "00")
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		q := fmt.Sprintf(`COPY (SELECT TIMESTAMPTZ '2024-01-01 00:00:00+00' + to_seconds(r) AS time,
			CASE WHEN r %% 5 = 0 THEN NULL ELSE %s END AS c FROM range(50) t(r)) TO '%s' (FORMAT parquet)`,
			c.expr, filepath.Join(dir, "a.parquet"))
		if _, err := db.Exec(q); err != nil {
			t.Fatalf("%s: %v", c.ty, err)
		}
	}
	deps := newLocalDeps(t, base)
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	deps.Mode = ModeServe
	ctx := context.Background()
	for i, c := range types {
		meas := fmt.Sprintf("m%d", i)
		glob, err := storage.GetStoragePath(deps.Storage, "prod", meas)
		if err != nil {
			t.Fatal(err)
		}
		for _, q := range []string{
			"SELECT DISTINCT c FROM " + meas + " ORDER BY 1",
			"SELECT c FROM " + meas + " GROUP BY 1 ORDER BY 1",
			"SELECT c, count(*) FROM " + meas + " GROUP BY 1 ORDER BY 1",
		} {
			dd := deps
			rec := &outcomeRecorder{}
			dd.Metrics = rec
			dd.ConvertedSQL = strings.Replace(q, "FROM "+meas, "FROM read_parquet("+quotePath(glob)+", hive_partitioning=false, union_by_name=true)", 1)
			d := Decide(q, "prod", dd)
			if !d.Eligible {
				t.Fatalf("%s: not routed", q)
			}
			reader, _, served := RunArrow(ctx, d, dd, ModeServe)
			if served != c.serves {
				t.Errorf("%s (%s): served=%v, want %v (outcomes %v)", q, c.ty, served, c.serves, rec.outcomes)
			}
			if !served {
				if len(rec.outcomes) != 1 || rec.outcomes[0] != metrics.ServeDeclined {
					t.Errorf("%s (%s): outcomes %v, want one decline", q, c.ty, rec.outcomes)
				}
				continue
			}
			out, err := drainReaderToRecord(reader, ShadowMaxRows)
			reader.Release()
			if err != nil {
				t.Fatal(err)
			}
			if diff, err := dd.compareToOracle(ctx, d, out); err != nil || diff != "" {
				t.Errorf("%s (%s): diff %q err %v", q, c.ty, diff, err)
			}
			out.Release()
		}
	}
}
