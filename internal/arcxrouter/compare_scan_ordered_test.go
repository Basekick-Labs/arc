//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	_ "github.com/duckdb/duckdb-go/v2"

	"github.com/basekick-labs/arc/internal/arcxengine"
)

// arcX st-1: an ordered scan is compared IN ORDER; a difference is re-checked against
// DuckDB with the engine's tie-break appended and must then match exactly (tiediff),
// else it alarms.

func pRec(ps []string) arrow.Record {
	b := array.NewStringBuilder(memory.DefaultAllocator)
	for _, p := range ps {
		b.Append(p)
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "p", Type: arrow.BinaryTypes.String}}, nil)
	return array.NewRecord(schema, []arrow.Array{b.NewArray()}, int64(len(ps)))
}

func pRows(ps []string) []scanRow {
	out := make([]scanRow, len(ps))
	for i, p := range ps {
		out[i] = scanRow{"p=" + p}
	}
	return out
}

func TestCompareScanOrdered(t *testing.T) {
	for _, c := range []struct {
		name  string
		arcx  []string
		duck  []string
		match bool
	}{
		{"identical", []string{"a", "b"}, []string{"a", "b"}, true},
		{"same rows, other order", []string{"b", "a"}, []string{"a", "b"}, false},
		{"row count", []string{"a"}, []string{"a", "b"}, false},
		{"different row", []string{"a", "c"}, []string{"a", "b"}, false},
	} {
		rec := pRec(c.arcx)
		diff := compareScanOrdered(rec, pRows(c.duck))
		rec.Release()
		if c.match != (diff == "") {
			t.Errorf("%s: match=%t, got %q", c.name, c.match, diff)
		}
		if strings.Contains(diff, "p=") {
			t.Errorf("%s: the diff must withhold values, got %q", c.name, diff)
		}
	}
	// ±0 compare equal on a FLOAT column, in both directions (DuckDB ties them).
	for _, c := range []struct {
		arcx float64
		duck string
	}{{0, "x=-0"}, {math.Copysign(0, -1), "x=0"}} {
		fb := array.NewFloat64Builder(memory.DefaultAllocator)
		fb.Append(c.arcx)
		rec := array.NewRecord(arrow.NewSchema([]arrow.Field{{Name: "x", Type: arrow.PrimitiveTypes.Float64}}, nil),
			[]arrow.Array{fb.NewArray()}, 1)
		if d := compareScanOrdered(rec, []scanRow{{c.duck}}); d != "" {
			t.Errorf("float %v vs %s must match, got %q", c.arcx, c.duck, d)
		}
		rec.Release()
	}
	// …but a TEXT "-0" is a different value from "0" (review: signlessZero is float-only).
	txt := pRec([]string{"-0"})
	defer txt.Release()
	if d := compareScanOrdered(txt, pRows([]string{"0"})); d == "" {
		t.Error(`text "-0" vs "0" must alarm`)
	}
}

func TestWithScanTieBreak(t *testing.T) {
	got, ok := withScanTieBreak("SELECT p, length(p) FROM read_parquet(['/x']) WHERE k > 0 ORDER BY k ASC, t DESC LIMIT 10", 2)
	want := "SELECT p, length(p) FROM read_parquet(['/x']) WHERE k > 0 ORDER BY k ASC, t DESC, 1 ASC NULLS LAST, 2 ASC NULLS LAST LIMIT 10"
	if !ok || got != want {
		t.Fatalf("got (%q, %t), want %q", got, ok, want)
	}
	if got, ok := withScanTieBreak("select p from t order by k limit 3;", 1); !ok || got != "select p from t order by k, 1 ASC NULLS LAST limit 3;" {
		t.Fatalf("lower-case / semicolon: got (%q, %t)", got, ok)
	}
	if _, ok := withScanTieBreak("SELECT p FROM t ORDER BY k", 1); ok {
		t.Fatal("no trailing LIMIT: nothing to splice")
	}
	if m, ok := eligibleShape("SELECT p FROM cpu WHERE k > 0 ORDER BY k LIMIT 2147483648"); ok && m.shape == ShapeScan {
		t.Fatal("a scan LIMIT above the cap must not be eligible")
	}
	if m, ok := eligibleShape("SELECT p FROM cpu WHERE k > 0 ORDER BY k LIMIT 2147483647"); !ok || m.shape != ShapeScan {
		t.Fatal("a scan LIMIT at the cap must stay eligible")
	}
}

// End to end against DuckDB: k has ties, p (the only selected column) is distinct, so a
// LIMIT cut inside k's tie class has many valid answers — Q25's shape (the ORDER key is
// not selected).
func TestVerifyScanTie(t *testing.T) {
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
	// k: 1 for a,b; 2 for c,d,e,f (the cut class); 3 for g.
	if _, err := db.Exec(`COPY (SELECT * FROM (VALUES (1, 'b'), (1, 'a'), (2, 'f'), (2, 'd'),
		(2, 'e'), (2, 'c'), (3, 'g')) v(k, p), (SELECT TIMESTAMPTZ '2026-02-03 10:00:00+00' AS time))
		TO '` + filepath.Join(dir, "a.parquet") + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "prod", "cpu")
	deps.DB = db
	d := Decision{
		Eligible: true,
		Shape:    ShapeScan,
		Ctx:      arcxengine.Context{Database: "prod", Measurement: "cpu", TimeColumn: "time"},
		Cols:     []string{"p"},
		OrderBy:  []scanOrderKey{{col: "k"}},
		Limit:    4,
	}
	file := filepath.Join(dir, "a.parquet")
	deps.ConvertedSQL = "SELECT p FROM read_parquet('" + file + "') ORDER BY k LIMIT 4"
	ctx := context.Background()
	for _, c := range []struct {
		name     string
		rows     []string
		verified bool
	}{
		// The engine's answer: k=1 → a, b; then the tie-break picks c, d from k=2.
		{"the engine's tie-break answer", []string{"a", "b", "c", "d"}, true},
		// Another valid SQL answer, but not the tie-break's: a wrong row tied with the
		// boundary must still alarm (the re-run is exact).
		{"a tie member the tie-break would not pick", []string{"a", "b", "c", "f"}, false},
		{"window shifted by one", []string{"b", "c", "d", "e"}, false},
		{"a row from past the cut", []string{"a", "b", "c", "g"}, false},
		{"tied rows out of tie-break order", []string{"a", "b", "d", "c"}, false},
	} {
		rec := pRec(c.rows)
		got, err := deps.verifyScanTie(ctx, d, rec)
		rec.Release()
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if c.verified && !strings.HasPrefix(got, "tiediff:") {
			t.Errorf("%s: want a verified tiediff, got %q", c.name, got)
		}
		if !c.verified && !strings.HasPrefix(got, "scan tie verification: ") {
			t.Errorf("%s: want the mismatch alarm, got %q", c.name, got)
		}
	}
	// Wired through compareToOracle with the user's own query as the oracle: the engine's
	// answer is a match or a verified tie; the shifted window alarms.
	for _, c := range []struct {
		rows []string
		ok   bool
	}{
		{[]string{"a", "b", "c", "d"}, true},
		{[]string{"b", "c", "d", "e"}, false},
	} {
		rec := pRec(c.rows)
		got, err := deps.compareToOracle(ctx, d, rec)
		rec.Release()
		if err != nil {
			t.Fatal(err)
		}
		if c.ok && !(got == "" || strings.HasPrefix(got, "tiediff:")) {
			t.Errorf("%v: want match or verified tie, got %q", c.rows, got)
		}
		if !c.ok && (got == "" || strings.Contains(got, "diff:")) {
			t.Errorf("%v: want the alarm, got %q", c.rows, got)
		}
	}
	// Deep review H1: the re-run is built from the USER's SQL, so a router translation bug
	// that made the Decision diverge (a lost DESC, a dropped predicate) alarms instead of
	// passing as a tie: arcx's answer to the wrong question never equals DuckDB's answer
	// to the right one with the tie-break.
	for _, c := range []struct {
		name string
		user string
		rows []string
	}{
		{"DESC lost by the recognizer", "SELECT p FROM read_parquet('" + file + "') ORDER BY k DESC LIMIT 4",
			[]string{"a", "b", "c", "d"}},
		{"WHERE dropped by the recognizer", "SELECT p FROM read_parquet('" + file + "') WHERE p <> 'a' ORDER BY k LIMIT 4",
			[]string{"a", "b", "c", "d"}},
	} {
		div := deps
		div.ConvertedSQL = c.user
		rec := pRec(c.rows)
		got, err := div.compareToOracle(ctx, d, rec)
		rec.Release()
		if err != nil {
			t.Fatal(err)
		}
		if got == "" || strings.Contains(got, "diff:") || strings.HasPrefix(got, skipPrefix) {
			t.Errorf("%s: a translation bug must alarm, got %q", c.name, got)
		}
	}
	// A failing re-run is the oracle-error path (as for the grouped verifier), never a
	// match or a tie.
	dead, _ := sql.Open("duckdb", "")
	dead.Close()
	broken := deps
	broken.DB = dead
	rec := pRec([]string{"a", "b", "c", "d"})
	defer rec.Release()
	if got, err := broken.verifyScanTie(ctx, d, rec); err == nil {
		t.Fatalf("a failed tie re-run must be an oracle error, got %q", got)
	}
	// A row-count difference never reaches the tie re-run (review M3a).
	short := pRec([]string{"a", "b", "c"})
	defer short.Release()
	if got, err := deps.compareToOracle(ctx, d, short); err != nil || !strings.HasPrefix(got, "row count:") {
		t.Fatalf("a row-count difference must alarm directly, got (%q, %v)", got, err)
	}
}
