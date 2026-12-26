//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/basekick-labs/arc/internal/storage"
)

// tier-guard: for every routed shape family, planEngine plans only when DuckDB's read
// (ConvertedSQL) is files the engine's local list answers for.
func TestTierGuardEveryShape(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	base := t.TempDir()
	dir := filepath.Join(base, "prod", "cpu", "2026", "02", "03", "10")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "a.parquet")
	if _, err := db.Exec(`COPY (SELECT TIMESTAMPTZ '2026-02-03 10:00:00+00' + to_seconds(r) AS time,
		'h' || (r % 3) AS host, r::DOUBLE AS v FROM range(30) t(r)) TO '` + file + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	anchor := filepath.Join(t.TempDir(), "schema", "cpu.parquet")
	deps := newLocalDeps(t, base)
	deps.IsAnchorFor = func(p, d, m string) bool { return p == anchor && d == "prod" && m == "cpu" }
	hotGlob, err := storage.GetStoragePath(deps.Storage, "prod", "cpu")
	if err != nil {
		t.Fatal(err)
	}
	read := func(paths ...string) string {
		var q []string
		for _, p := range paths {
			q = append(q, quotePath(p))
		}
		return "SELECT * FROM read_parquet([" + strings.Join(q, ", ") + "], hive_partitioning=false, union_by_name=true)"
	}
	hourGlob := filepath.ToSlash(dir) + "/*.parquet"
	variants := []struct {
		name, sql string
		plans     bool
	}{
		{"local glob", read(anchor, hotGlob), true},
		{"local pruned hour (a tiered measurement's hot range)", read(anchor, hourGlob), true},
		{"hot + cold", read(anchor, hotGlob, "s3://cold/prod/cpu/**/*.parquet"), false},
		{"cold only", read(anchor, "gs://cold/prod/cpu/**/*.parquet"), false},
		{"anchor only (cold-only, stale local files)", read(anchor), false},
		// Built by the same helper the open-compaction path uses.
		{"open-compaction exclusion", "SELECT * FROM " + sqlutil.ExcludeFiles(
			strings.TrimPrefix(read(anchor, hotGlob), "SELECT * FROM "), "__arc_file",
			[]string{quotePath(filepath.ToSlash(file))}), false},
	}
	for _, q := range []string{
		"SELECT count(*) FROM cpu",
		"SELECT max(time) FROM cpu",
		"SELECT sum(v) FROM cpu",
		"SELECT host, count(*) FROM cpu GROUP BY host",
		"SELECT host, count(*) FROM cpu GROUP BY host ORDER BY 2 DESC LIMIT 2",
		"SELECT date_trunc('month', \"time\"), count(*) FROM cpu GROUP BY 1",
		"SELECT date_trunc('hour', time) AS time, count(*) FROM cpu GROUP BY 1",
		"SELECT host, v FROM cpu WHERE v > 1",
		"SELECT * FROM cpu ORDER BY time LIMIT 5",
	} {
		d := Decide(q, "prod", deps)
		if !d.Eligible {
			t.Fatalf("should route: %s", q)
		}
		for _, v := range variants {
			vd := deps
			vd.ConvertedSQL = v.sql
			plan, ok := vd.planEngine(context.Background(), d)
			if ok != v.plans {
				t.Errorf("%s / %s: planned=%v, want %v (%s)", q, v.name, ok, v.plans, plan.sql)
			}
			if ok && !isStarProjection(d.Cols) && strings.Contains(plan.sql, anchor) {
				t.Errorf("%s: only `*` lists the anchor: %s", q, plan.sql)
			}
		}
	}
}
