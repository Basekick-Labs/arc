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
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
)

// mtFixture is prod/cpu in Arc's hourly layout with two files per hour whose rows
// share (bucket, tags) groups, so every group of a five-minute or wider bucket spans
// files. Tags are NULL in every position; one file lacks region and another lacks
// zone (union_by_name null-fills them); a NULL-time row and a row on the filter's
// upper bound sit outside the builder's window.
type mtFixture struct {
	deps Deps
	glob string
}

func newMTFixture(t *testing.T) mtFixture {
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
	// cols: every column a file stores (a drifted file drops one).
	all := []string{"time", "host", "region", "zone", "note", "usage_idle", "v"}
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
		// Even seconds in one file, odd in the other: no two rows of a group share
		// a time, so arg_min / arg_max by time have one answer.
		q := fmt.Sprintf(`COPY (SELECT %s FROM (
			SELECT TIMESTAMPTZ '2024-01-%02d %02d:00:00+00' + to_seconds(((r * 47) %% 1800) * 2 + %d) AS time,
			       CASE WHEN r %% 11 = 3 THEN NULL ELSE ['a', 'b', 'c'][1 + r %% 3] END AS host,
			       CASE WHEN r %% 13 = 5 THEN NULL ELSE ['eu', 'us'][1 + (r // 3) %% 2] END AS region,
			       CASE WHEN r %% 17 = 7 THEN NULL ELSE ['z1', 'z2'][1 + (r // 2) %% 2] END AS zone,
			       CASE WHEN r %% 19 = 2 THEN NULL ELSE ['n1', 'n2', 'n3'][1 + (r // 5) %% 3] END AS note,
			       CASE WHEN r %% 23 = 9 THEN NULL ELSE ((r * 7) %% 9) * 1.5 END::DOUBLE AS usage_idle,
			       (((r * 5) %% 11) + 0.25)::DOUBLE AS v
			FROM range(%d) t(r)%s)) TO '%s' (FORMAT parquet, ROW_GROUP_SIZE 64)`,
			strings.Join(cols, ", "), day, hour, parity, rows, extra, filepath.Join(dir, file))
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	nullTime := ` UNION ALL SELECT NULL::TIMESTAMPTZ, 'a', 'eu', 'z1', 'n1', 4.5, 1.25`
	write(1, 0, "a.parquet", 0, 180, "", nullTime)
	write(1, 0, "b.parquet", 1, 150, "", "")
	write(1, 1, "a.parquet", 0, 160, "", "")
	write(1, 1, "b.parquet", 1, 140, "region", "")
	write(1, 2, "a.parquet", 0, 120, "zone", "")
	write(1, 2, "b.parquet", 1, 170, "", "")
	write(1, 23, "a.parquet", 0, 130, "", "")
	write(1, 23, "b.parquet", 1, 90, "", "")
	// On the filter's upper bound: outside the window, inside the unfiltered reads.
	write(2, 0, "a.parquet", 0, 1, "", "")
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

// converted is the read Arc's rewrite puts in place of the FROM name: its glob
// with union_by_name (buildReadParquetOptions), so the oracle null-fills the
// drifted files as Arc's DuckDB path does.
func (f mtFixture) converted(t *testing.T, q string) string {
	t.Helper()
	read := "FROM read_parquet(" + quotePath(f.glob) + ", hive_partitioning=false, union_by_name=true)"
	for _, from := range []string{`FROM "cpu"`, "FROM cpu"} {
		if strings.Contains(q, from) {
			return strings.Replace(q, from, read, 1)
		}
	}
	t.Fatalf("no measurement in %s", q)
	return ""
}

// run takes q through Decide → planEngine → the engine.
func (f mtFixture) run(t *testing.T, q string) (Decision, Deps, arrow.Record) {
	t.Helper()
	deps := f.deps
	deps.ConvertedSQL = f.converted(t, q)
	d := Decide(q, "prod", deps)
	if !d.Eligible {
		t.Fatalf("%s: not routed", q)
	}
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok {
		t.Fatalf("%s: planEngine declined", q)
	}
	d.memberSQL = memberSQLFor(d, plan)
	reader, err := arcxengine.QueryStream(plan.sql, d.Ctx)
	if err != nil {
		t.Fatalf("%s: engine (%v)\n%s", q, err, plan.sql)
	}
	rec, err := drainReaderToRecord(reader, ShadowMaxRows)
	reader.Release()
	if err != nil {
		t.Fatal(err)
	}
	return d, deps, rec
}

// Every mtRouted shape goes Decide → planEngine → the engine → compareToOracle and
// the shadow passes: under ORDER BY 1 a bucket's groups compare as a multiset (its
// tie class), a LIMIT cut inside a tie class is a VERIFIED tiediff (DuckDB re-run
// with the engine's tie-break, every key appended in select order), and an
// unordered LIMIT passes the membership check.
func TestBucketMultiTagEndToEnd(t *testing.T) {
	f := newMTFixture(t)
	ctx := context.Background()
	verifiedTies, members := 0, 0
	for _, q := range mtRouted {
		d, deps, rec := f.run(t, q)
		if rec.NumRows() == 0 {
			t.Errorf("%s: no rows; the fixture is vacuous", q)
		}
		if d.HasLimit && int(rec.NumRows()) != d.Limit {
			t.Errorf("%s: %d rows, want a full LIMIT %d (the cut must bite)", q, rec.NumRows(), d.Limit)
		}
		diff, err := deps.compareToOracle(ctx, d, rec)
		rec.Release()
		if err != nil {
			t.Errorf("%s: oracle %v", q, err)
			continue
		}
		switch {
		case diff == "":
		case strings.HasPrefix(diff, "tiediff:"):
			verifiedTies++
		default:
			t.Errorf("%s: shadow %q", q, diff)
		}
		if isUnorderedLimit(d) {
			members++
		}
	}
	if verifiedTies == 0 {
		t.Error("no LIMIT cut fell inside a tie class: the tie verification is untested")
	}
	if members < 2 {
		t.Errorf("%d unordered LIMIT shapes reached the membership check", members)
	}
}

// verifyTopNTieFull with a bucket and three tags: a float last ORDER BY key whose
// near-tie the strict pass cannot settle is checked against DuckDB's whole ordered
// result, every key in its rows. A healthy run seldom reaches it (the engines must
// round a near-tie apart), so it is driven directly: the engine's own window is
// consistent, and the same window with the second tag's values reversed (rows
// naming other groups) is not.
func TestBucketMultiTagFullTieVerification(t *testing.T) {
	f := newMTFixture(t)
	ctx := context.Background()
	q := `SELECT ` + mtB + `, "host", "region", "zone", avg("usage_idle") AS "mean" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3, 4 ORDER BY "mean" DESC LIMIT 6`
	d, deps, rec := f.run(t, q)
	defer rec.Release()
	keyCols := []int{0, 1, 2, 3}
	got, err := deps.verifyTopNTieFull(ctx, d, rec, keyCols, "tiediff:x")
	if err != nil || got != "tiediff:x (consistent with DuckDB's full result)" {
		t.Fatalf("the engine's window: got (%q, %v)", got, err)
	}
	region, ok := rec.Column(2).(*array.String)
	if !ok {
		t.Fatalf("region is %T", rec.Column(2))
	}
	sb := array.NewStringBuilder(memory.DefaultAllocator)
	n := region.Len()
	for i := range n {
		if j := n - 1 - i; region.IsNull(j) {
			sb.AppendNull()
		} else {
			sb.Append(region.Value(j))
		}
	}
	cols := append([]arrow.Array{}, rec.Columns()...)
	cols[2] = sb.NewArray()
	defer cols[2].Release()
	bad := array.NewRecord(rec.Schema(), cols, rec.NumRows())
	defer bad.Release()
	got, err = deps.verifyTopNTieFull(ctx, d, bad, keyCols, "tiediff:x")
	if err != nil || got == "" || strings.HasPrefix(got, "tiediff:") || strings.HasPrefix(got, skipPrefix) {
		t.Fatalf("a window naming other groups must not verify: got (%q, %v)", got, err)
	}
}

// The census counts every mt-1 shape eligible (RAW01 was the group_by
// representative's own shape before mt-1).
func TestBucketMultiTagCensusEligible(t *testing.T) {
	for _, q := range mtRouted {
		if got, _ := CensusClassifyAt(q, "prod", gfPin); got != "eligible" {
			t.Errorf("%s: census %q", q, got)
		}
	}
}

// A float aggregate as a NON-final ORDER BY key routes (the router cannot see
// types) and the engine declines it: in serve mode a counted decline and DuckDB
// answers, never an error. Pre-existing: a tag-only and a one-tag bucket query
// decline alike.
func TestBucketMultiTagNonFinalFloatOrderDeclines(t *testing.T) {
	f := newMTFixture(t)
	for _, q := range []string{
		`SELECT ` + mtB + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2, 3 ORDER BY "max" DESC, 1 LIMIT 4`,
		`SELECT ` + mtB + `, "host", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY "max" DESC, 1 LIMIT 4`,
		`SELECT "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + gfQW + ` GROUP BY 1, 2 ORDER BY "max" DESC, 1 LIMIT 4`,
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

// The tie oracle appends every key in select order (bucket first wherever it
// sits), after the user's ORDER BY: the engine tie-breaks in its GROUP BY order,
// which is the select order.
func TestBucketMultiTagEngineSQL(t *testing.T) {
	const arr = "['/p.parquet']"
	cases := []struct{ q, want, tie string }{
		{mtRAW01,
			"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS time, host, region, max(usage_idle) AS max FROM read_parquet(['/p.parquet']) WHERE time >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' GROUP BY 1, 2, 3 ORDER BY 1 ASC NULLS LAST",
			"SELECT to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS time, host, region, max(usage_idle) AS max FROM read_parquet(['/p.parquet'], union_by_name=true) WHERE time >= '2024-01-01T00:00:00Z' AND time < '2024-01-02T00:00:00Z' GROUP BY 1, 2, 3 ORDER BY 1 ASC NULLS LAST, 1 ASC NULLS LAST, 2 ASC NULLS LAST, 3 ASC NULLS LAST"},
		{`SELECT host, region, zone, date_trunc('minute', time) AS b, count(*) AS n FROM cpu GROUP BY 4, 1, 2, 3 ORDER BY n DESC LIMIT 3`,
			"SELECT host, region, zone, date_trunc('minute', time) AS b, count(*) AS n FROM read_parquet(['/p.parquet']) GROUP BY 1, 2, 3, 4 ORDER BY 5 DESC NULLS LAST LIMIT 3",
			"SELECT host, region, zone, date_trunc('minute', time) AS b, count(*) AS n FROM read_parquet(['/p.parquet'], union_by_name=true) GROUP BY 1, 2, 3, 4 ORDER BY 5 DESC NULLS LAST, 1 ASC NULLS LAST, 2 ASC NULLS LAST, 3 ASC NULLS LAST, 4 ASC NULLS LAST LIMIT 3"},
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
		d.tieBreakOracle = true
		if got, ok := buildGroupedSQL(d, arr); !ok || got != c.tie {
			t.Errorf("tie oracle %s:\n got  %q\n want %q", c.q, got, c.tie)
		}
	}
}

// Grafana's protocol: RAW01 served in serve mode through the Arrow entry, under the
// builder's column names, matching the oracle.
func TestBucketMultiTagRAW01ArrowServe(t *testing.T) {
	f := newMTFixture(t)
	ctx := context.Background()
	deps := f.deps
	deps.Mode = ModeServe
	rec := &outcomeRecorder{}
	deps.Metrics = rec
	deps.ConvertedSQL = f.converted(t, mtRAW01)
	d := Decide(mtRAW01, "prod", deps)
	if !d.Eligible {
		t.Fatal("RAW01 not routed")
	}
	reader, _, served := RunArrow(ctx, d, deps, ModeServe)
	if !served || reader == nil {
		t.Fatalf("RAW01 not served (outcomes %v)", rec.outcomes)
	}
	out, err := drainReaderToRecord(reader, ShadowMaxRows)
	reader.Release()
	if err != nil {
		t.Fatal(err)
	}
	defer out.Release()
	if out.NumRows() == 0 {
		t.Fatal("RAW01 served no rows: the fixture is vacuous")
	}
	var names []string
	for _, fl := range out.Schema().Fields() {
		names = append(names, fl.Name)
	}
	if strings.Join(names, ",") != "time,host,region,max" {
		t.Errorf("served columns %v", names)
	}
	// RunArrow's caller counts a served stream; anything here is a decline or error.
	if len(rec.outcomes) != 0 {
		t.Errorf("serve outcomes %v", rec.outcomes)
	}
	if diff, err := deps.compareToOracle(ctx, d, out); err != nil || diff != "" {
		t.Errorf("diff %q err %v", diff, err)
	}
}

// The census and the planner agree: a bucket beside a computed aggregate argument
// is counted where it declines (group_by, or having with a HAVING), and every
// eligible bucket shape here builds engine SQL (before, the recognizer took it and
// buildGroupedSQL refused it, counted as arcx_plan engine_sql).
func TestBucketComputedAggArgCensusMatchesThePlanner(t *testing.T) {
	withBucket, withoutBucket := mtComputedArg()
	for _, q := range append(withBucket, `SELECT date_trunc('hour', time), host, region, avg(strlen(host)), count(*) FROM cpu GROUP BY 1, 2, 3 HAVING count(*) > 1`) {
		want := "group_by"
		if strings.Contains(q, "HAVING") {
			want = "having"
		}
		if got, _ := CensusClassifyAt(q, "prod", gfPin); got != want {
			t.Errorf("%s: census %q, want %q", q, got, want)
		}
		if d := Decide(q, "prod", Deps{Mode: ModeShadow, Now: gfPin}); d.Eligible {
			t.Errorf("%s: routed", q)
		}
	}
	const arr = "['/p.parquet']"
	for _, q := range append(append([]string{}, mtRouted...), withoutBucket...) {
		d := Decide(q, "prod", Deps{Mode: ModeShadow, Now: gfPin})
		if !d.Eligible {
			t.Errorf("not routed: %s", q)
			continue
		}
		if _, ok := engineSQLFor(d, arr); !ok {
			t.Errorf("eligible but the builder refuses it: %s", q)
		}
	}
}
