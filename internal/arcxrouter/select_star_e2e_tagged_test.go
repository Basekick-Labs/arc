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

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/fieldschema"
)

// starFixture is a measurement in Arc's shape: data files whose columns arrive in
// different orders (Arc's ingest writes Go-map order), one older file without
// `usage`, and a schema anchor written by the registry's own encoder in alphabetical
// order that lacks `zone` (an incomplete anchor, like the hits bootstrap's missing
// EventDate). The router lists the files sorted; DuckDB's read lists them in another
// order. Only the anchor, first on both sides, fixes `*`.
type starFixture struct {
	deps   Deps
	anchor string
	files  []string // in the order DuckDB's read lists them
}

func newStarFixture(t *testing.T, anchorUsage arrow.DataType) starFixture {
	t.Helper()
	// Time FALLS with row order, so DuckDB's leftover order among rows tied on a sort
	// key (its read order) is not the engine's tie-break order (time ascending after
	// host): a re-check that breaks ties on too few columns shows.
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	base := t.TempDir()
	up := t.TempDir()
	write := func(hour, cols string) string {
		dir := filepath.Join(base, "prod", "cpu", "2026", "02", "03", hour)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		f := filepath.Join(dir, "f.parquet")
		q := `COPY (SELECT ` + cols + ` FROM (SELECT
			TIMESTAMPTZ '2026-02-03 ` + hour + `:00:00+00' + to_seconds(40 - r) AS time,
			'h' || (r % 3) AS host, ((r % 7) * 0.5)::DOUBLE AS usage, 'z' || (r % 2) AS zone
			FROM range(40) t(r))) TO '` + f + `' (FORMAT parquet)`
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
		return f
	}
	a := write("10", "time, host, usage, zone")
	b := write("11", "zone, usage, time, host")
	c := write("12", "host, zone, time") // older: no usage
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "host", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "time", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true},
		{Name: "usage", Type: anchorUsage, Nullable: true},
	}, nil)
	raw, err := fieldschema.EncodeAnchor(schema)
	if err != nil {
		t.Fatal(err)
	}
	anchorDir := filepath.Join(up, "schema")
	if err := os.MkdirAll(anchorDir, 0o755); err != nil {
		t.Fatal(err)
	}
	anchor := filepath.Join(anchorDir, "cpu.parquet")
	if err := os.WriteFile(anchor, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	deps := newLocalDeps(t, base)
	deps.DB = db
	deps.AllowedDirs = []string{base + "/", up + "/"}
	deps.IsAnchorFor = func(p, db, m string) bool { return p == anchor && db == "prod" && m == "cpu" }
	return starFixture{deps: deps, anchor: anchor, files: []string{c, a, b}}
}

// converted is DuckDB's side: the rewriter's read, anchor first, data files in its
// own order. withAnchor false is a rewrite made without an anchor.
func (f starFixture) converted(suffix string, withAnchor bool) string {
	var paths []string
	if withAnchor {
		paths = append(paths, quotePath(f.anchor))
	}
	for _, p := range f.files {
		paths = append(paths, quotePath(p))
	}
	return "SELECT * FROM read_parquet([" + strings.Join(paths, ", ") +
		"], hive_partitioning=false, union_by_name=true)" + suffix
}

func (f starFixture) run(t *testing.T, q, suffix string) (arrow.Record, Decision, Deps) {
	t.Helper()
	deps := f.deps
	deps.ConvertedSQL = f.converted(suffix, true)
	d := Decide(q, "prod", deps)
	if !d.Eligible {
		t.Fatalf("should route: %s", q)
	}
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok {
		t.Fatalf("planEngine declined: %s", q)
	}
	if !strings.HasPrefix(plan.sql, "SELECT * FROM read_parquet(["+quotePath(f.anchor)+", ") {
		t.Fatalf("the anchor must lead the engine's list: %s", plan.sql)
	}
	reader, err := arcxengine.QueryStream(plan.sql, d.Ctx)
	if err != nil {
		t.Fatalf("engine: %v\n%s", err, plan.sql)
	}
	rec, err := drainReaderToRecord(reader, ShadowMaxRows)
	reader.Release()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rec.Release)
	return rec, d, deps
}

func TestSelectStarBehindTheAnchor(t *testing.T) {
	f := newStarFixture(t, arrow.PrimitiveTypes.Float64)
	for _, c := range []struct{ q, suffix string }{
		{"SELECT * FROM cpu", ""},
		{"SELECT * FROM cpu WHERE host = 'h1'", " WHERE host = 'h1'"},
		{"SELECT * FROM cpu WHERE usage IS NULL", " WHERE usage IS NULL"},
		{"SELECT * FROM cpu ORDER BY time DESC LIMIT 3", " ORDER BY time DESC LIMIT 3"},
		{"SELECT * FROM cpu WHERE zone = 'z1' ORDER BY host, time LIMIT 7", " WHERE zone = 'z1' ORDER BY host, time LIMIT 7"},
	} {
		rec, d, deps := f.run(t, c.q, c.suffix)
		var names []string
		for _, fl := range rec.Schema().Fields() {
			names = append(names, fl.Name)
		}
		if got := strings.Join(names, ","); got != "host,time,usage,zone" {
			t.Fatalf("%s: columns %s, want the anchor's then zone", c.q, got)
		}
		diff, err := deps.compareToOracle(context.Background(), d, rec)
		if err != nil {
			t.Fatalf("%s: oracle: %v", c.q, err)
		}
		if diff != "" {
			t.Fatalf("%s: %s", c.q, diff)
		}
	}
}

// No anchor in DuckDB's read: the first file is whichever data file each side lists
// first, and those differ here, so `*` is not served.
func TestSelectStarWithoutAnchorNotPlanned(t *testing.T) {
	f := newStarFixture(t, arrow.PrimitiveTypes.Float64)
	deps := f.deps
	deps.ConvertedSQL = f.converted("", false)
	d := Decide("SELECT * FROM cpu", "prod", deps)
	if !d.Eligible {
		t.Fatal("the shape routes")
	}
	if _, ok := deps.planEngine(context.Background(), d); ok {
		t.Fatal("no anchor in the rewritten read: SELECT * must not plan")
	}
	deps.IsAnchorFor = nil
	deps.ConvertedSQL = f.converted("", true)
	if _, ok := deps.planEngine(context.Background(), d); ok {
		t.Fatal("no registry predicate: SELECT * must not plan")
	}
	// A column list is unaffected and lists no anchor.
	deps.IsAnchorFor = f.deps.IsAnchorFor
	d = Decide("SELECT host FROM cpu", "prod", deps)
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok || strings.Contains(plan.sql, f.anchor) {
		t.Fatalf("column list: ok=%v sql=%s", ok, plan.sql)
	}
}

// The anchor keeps the narrower type after a field's type changed (the registry's
// merge rule): the engine's union declines with its typed reason, never a coerced
// serve.
func TestSelectStarAnchorTypeHistoryDeclines(t *testing.T) {
	f := newStarFixture(t, arrow.PrimitiveTypes.Int64)
	deps := f.deps
	deps.ConvertedSQL = f.converted("", true)
	d := Decide("SELECT * FROM cpu", "prod", deps)
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok {
		t.Fatal("planEngine declined")
	}
	// The FFI carries the decline class, not its text; the engine pins the reason
	// ("differing types") in select_star_differential.
	_, err := arcxengine.QueryStream(plan.sql, d.Ctx)
	if _, unsupported := err.(arcxengine.ErrUnsupported); !unsupported {
		t.Fatalf("want the engine's typed decline, got %v", err)
	}
}

// A LIMIT cutting inside a tie on the ORDER BY key: DuckDB's own pick among the tied
// rows is arbitrary, so the shadow compare re-asks it with the engine's tie-break
// over EVERY output column. For `*` that is the result's width, not the one Cols
// entry (found on the real hits file: a one-column tie-break alarmed falsely).
func TestSelectStarTieAtTheCut(t *testing.T) {
	f := newStarFixture(t, arrow.PrimitiveTypes.Float64)
	// zone has two values over 120 rows: the cut at 5 sits inside the 'z1' tie.
	q, suffix := "SELECT * FROM cpu ORDER BY zone DESC LIMIT 5", " ORDER BY zone DESC LIMIT 5"
	rec, d, deps := f.run(t, q, suffix)
	got, err := deps.verifyScanTie(context.Background(), d, rec)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(got, "tiediff:") {
		t.Fatalf("the engine's tie-broken answer must verify: %s", got)
	}
	diff, err := deps.compareToOracle(context.Background(), d, rec)
	if err != nil {
		t.Fatal(err)
	}
	if diff != "" && !strings.HasPrefix(diff, "tiediff:") {
		t.Fatalf("%s: %s", q, diff)
	}
}

// An open compaction excludes files from the engine's list that DuckDB's read still
// opens (its exclusion filters rows; their columns join the union). Since tier-guard no
// shape is planned in that window: the two sides snapshot it separately.
func TestSelectStarNotPlannedDuringOpenCompaction(t *testing.T) {
	f := newStarFixture(t, arrow.PrimitiveTypes.Float64)
	deps := f.deps
	deps.ConvertedSQL = f.converted("", true)
	base := deps.Storage.(interface{ GetBasePath() string }).GetBasePath()
	rel, err := filepath.Rel(base, f.files[1])
	if err != nil {
		t.Fatal(err)
	}
	deps.Exclude = func(context.Context, string) []string { return []string{filepath.ToSlash(rel)} }
	if _, ok := deps.planEngine(context.Background(), Decide("SELECT * FROM cpu", "prod", deps)); ok {
		t.Fatal("SELECT * must not plan while files are excluded")
	}
	if _, ok := deps.planEngine(context.Background(), Decide("SELECT host FROM cpu", "prod", deps)); ok {
		t.Fatal("a column list is not planned during an open compaction either")
	}
}

// Another measurement's anchor is not this one's: the exact-path check refuses it.
func TestSelectStarRefusesAnotherMeasurementsAnchor(t *testing.T) {
	f := newStarFixture(t, arrow.PrimitiveTypes.Float64)
	deps := f.deps
	deps.ConvertedSQL = f.converted("", true)
	deps.IsAnchorFor = func(p, db, m string) bool { return p == f.anchor && m == "mem" }
	if _, ok := deps.planEngine(context.Background(), Decide("SELECT * FROM cpu", "prod", deps)); ok {
		t.Fatal("an anchor that is not this measurement's must not plan")
	}
}

// A `*` result can differ in WIDTH from DuckDB's. On zero rows the cell comparators
// see nothing, so the width is compared first (deep review HIGH-1).
func TestSelectStarWidthDifferenceAlarms(t *testing.T) {
	f := newStarFixture(t, arrow.PrimitiveTypes.Float64)
	rec, d, deps := f.run(t, "SELECT * FROM cpu WHERE host = 'nope'", " WHERE host = 'nope'")
	deps.ConvertedSQL = "SELECT host, time, usage FROM read_parquet([" + quotePath(f.files[1]) + "]) WHERE host = 'nope'"
	diff, err := deps.compareToOracle(context.Background(), d, rec)
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(diff, "column count:") {
		t.Fatalf("a zero-row width difference must alarm, got %q", diff)
	}
}

// The DuckDB side is read only one row past arcx's count (deep review HIGH-2): more
// already decides the row count, and a wide `*` would hold it all in memory.
func TestSelectStarOracleReadBounded(t *testing.T) {
	f := newStarFixture(t, arrow.PrimitiveTypes.Float64)
	rec, d, deps := f.run(t, "SELECT * FROM cpu WHERE host = 'h1'", " WHERE host = 'h1'")
	deps.ConvertedSQL = f.converted("", true) // every row
	diff, err := deps.compareToOracle(context.Background(), d, rec)
	if err != nil {
		t.Fatal(err)
	}
	if want := fmt.Sprintf("row count: arcx=%d duckdb>%d", rec.NumRows(), rec.NumRows()); diff != want {
		t.Fatalf("got %q, want %q", diff, want)
	}
}
