// res-2 companion: the ordered, tie-aware grouped comparison.

//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"math"
	"math/big"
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

type topRow struct {
	host string
	n    int64
	avg  float64
}

func topRec(rows ...topRow) arrow.Record {
	hb := array.NewStringBuilder(memory.DefaultAllocator)
	ib := array.NewInt64Builder(memory.DefaultAllocator)
	fb := array.NewFloat64Builder(memory.DefaultAllocator)
	for _, r := range rows {
		hb.Append(r.host)
		ib.Append(r.n)
		fb.Append(r.avg)
	}
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "host", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "count_star()", Type: arrow.PrimitiveTypes.Int64},
		{Name: "avg(x)", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)
	return array.NewRecord(schema, []arrow.Array{hb.NewArray(), ib.NewArray(), fb.NewArray()}, int64(len(rows)))
}

func topOracle(rows ...topRow) []groupedRow {
	out := make([]groupedRow, len(rows))
	for i, r := range rows {
		out[i] = groupedRow{keys: []keyPart{{s: r.host}},
			cells: []aggCell{{isInt: true, i: big.NewInt(r.n)}, {f: r.avg}}}
	}
	return out
}

func TestCompareGroupedOrdered(t *testing.T) {
	items := []string{"host", "count(*)", "avg(x)"}
	byCountDesc := []OrderKey{{Pos: 2, Desc: true}}
	byAvg := []OrderKey{{Pos: 3}}
	byAvgDesc := []OrderKey{{Pos: 3, Desc: true}}
	nan := math.NaN()
	for _, c := range []struct {
		name     string
		arcx     []topRow
		duck     []topRow
		keys     []OrderKey
		hasLimit bool
		limit    int
		want     string // "" match, "tiediff:", or "alarm"
	}{
		{"identical", []topRow{{"a", 5, 1}, {"b", 3, 2}}, []topRow{{"a", 5, 1}, {"b", 3, 2}}, byCountDesc, true, 2, ""},
		{"tied rows in another order", []topRow{{"a", 5, 1}, {"b", 5, 2}, {"c", 3, 3}},
			[]topRow{{"b", 5, 2}, {"a", 5, 1}, {"c", 3, 3}}, byCountDesc, false, 0, ""},
		{"arcx out of order", []topRow{{"a", 3, 1}, {"b", 5, 2}}, []topRow{{"b", 5, 2}, {"a", 3, 1}}, byCountDesc, false, 0, "alarm"},
		{"different group tied at the cut", []topRow{{"a", 6, 1}, {"b", 5, 2}}, []topRow{{"a", 6, 1}, {"c", 5, 3}},
			byCountDesc, true, 2, "tiediff:"},
		{"cut rows not tied with each other", []topRow{{"a", 6, 1}, {"b", 5, 2}}, []topRow{{"a", 6, 1}, {"c", 4, 3}},
			byCountDesc, true, 2, "alarm"},
		{"one-sided tie, no LIMIT", []topRow{{"a", 6, 1}, {"b", 5, 2}}, []topRow{{"a", 6, 1}, {"c", 5, 3}},
			byCountDesc, false, 0, "alarm"},
		{"one-sided tie, result shorter than LIMIT", []topRow{{"a", 6, 1}, {"b", 5, 2}}, []topRow{{"a", 6, 1}, {"c", 5, 3}},
			byCountDesc, true, 3, "alarm"},
		{"one-sided row before the cut class", []topRow{{"a", 6, 1}, {"b", 5, 2}}, []topRow{{"z", 6, 1}, {"b", 5, 2}},
			byCountDesc, true, 2, "alarm"},
		{"cell differs inside a class", []topRow{{"a", 5, 1}, {"b", 5, 2}}, []topRow{{"b", 5, 2}, {"a", 5, 7}},
			byCountDesc, false, 0, "alarm"},
		{"tolerant last key: near-tie in another order", []topRow{{"a", 1, 1.0}, {"b", 1, 1.0 + 1e-12}},
			[]topRow{{"b", 1, 1.0}, {"a", 1, 1.0 + 5e-13}}, byAvg, false, 0, ""},
		{"tolerant key: clear swap alarms", []topRow{{"a", 1, 1.0}, {"b", 1, 2.0}},
			[]topRow{{"b", 1, 1.0}, {"a", 1, 2.0}}, byAvg, false, 0, "alarm"},
		{"NaN sorts largest", []topRow{{"a", 1, nan}, {"b", 1, 2}, {"c", 1, 1}},
			[]topRow{{"a", 1, nan}, {"b", 1, 2}, {"c", 1, 1}}, byAvgDesc, false, 0, ""},
		{"NaN misplaced on arcx", []topRow{{"b", 1, 2}, {"a", 1, nan}, {"c", 1, 1}},
			[]topRow{{"a", 1, nan}, {"b", 1, 2}, {"c", 1, 1}}, byAvgDesc, false, 0, "alarm"},
		{"-0 ties +0", []topRow{{"a", 1, math.Copysign(0, -1)}, {"b", 1, 0}},
			[]topRow{{"b", 1, 0}, {"a", 1, math.Copysign(0, -1)}}, byAvg, false, 0, ""},
		{"row count", []topRow{{"a", 1, 1}}, []topRow{{"a", 1, 1}, {"b", 1, 1}}, byAvg, false, 0, "alarm"},
		// Review M1: the ORACLE's rows tie at the boundary, arcx's do not; arcx's
		// one-sided row is not tied with its own last row, so it alarms.
		{"one-sided row not tied with its side's cut", []topRow{{"A", 6, 1}, {"B", 5, 2}},
			[]topRow{{"Z", 5, 1}, {"C", 5, 2}}, byCountDesc, true, 2, "alarm"},
	} {
		diff := compareGroupedOrdered(topRec(c.arcx...), topOracle(c.duck...), items, []int{0}, c.keys, c.hasLimit, c.limit, 0)
		switch c.want {
		case "":
			if diff != "" {
				t.Errorf("%s: want match, got %q", c.name, diff)
			}
		case "tiediff:":
			if !strings.HasPrefix(diff, "tiediff:") {
				t.Errorf("%s: want tiediff, got %q", c.name, diff)
			}
		default:
			if diff == "" || strings.Contains(diff, "diff:") {
				t.Errorf("%s: want an alarm, got %q", c.name, diff)
			}
		}
	}
}

// ORDER BY a key column: the order is read from the key part, and the cell
// index of a later aggregate skips the key correctly.
func TestCompareGroupedOrderedByKey(t *testing.T) {
	items := []string{"host", "count(*)", "avg(x)"}
	keys := []OrderKey{{Pos: 1, Desc: true}}
	rows := []topRow{{"c", 1, 1}, {"b", 2, 2}, {"a", 3, 3}}
	if diff := compareGroupedOrdered(topRec(rows...), topOracle(rows...), items, []int{0}, keys, false, 0, 0); diff != "" {
		t.Fatalf("want match, got %q", diff)
	}
	asc := []topRow{{"a", 3, 3}, {"b", 2, 2}, {"c", 1, 1}}
	if diff := compareGroupedOrdered(topRec(asc...), topOracle(rows...), items, []int{0}, keys, false, 0, 0); diff == "" {
		t.Fatal("ascending arcx rows under ORDER BY host DESC must alarm")
	}
}

func nullableAvgRec(hosts []string, avgs []*float64) arrow.Record {
	hb := array.NewStringBuilder(memory.DefaultAllocator)
	ib := array.NewInt64Builder(memory.DefaultAllocator)
	fb := array.NewFloat64Builder(memory.DefaultAllocator)
	for i, h := range hosts {
		hb.Append(h)
		ib.Append(1)
		if avgs[i] == nil {
			fb.AppendNull()
		} else {
			fb.Append(*avgs[i])
		}
	}
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "host", Type: arrow.BinaryTypes.String, Nullable: true},
		{Name: "count_star()", Type: arrow.PrimitiveTypes.Int64},
		{Name: "avg(x)", Type: arrow.PrimitiveTypes.Float64, Nullable: true},
	}, nil)
	return array.NewRecord(schema, []arrow.Array{hb.NewArray(), ib.NewArray(), fb.NewArray()}, int64(len(hosts)))
}

// Review M1: NULL sort values, both null orders, in both directions.
func TestCompareGroupedOrderedNullSortValues(t *testing.T) {
	items := []string{"host", "count(*)", "avg(x)"}
	one, two := 1.0, 2.0
	oracleRows := func(hosts []string, avgs []*float64) []groupedRow {
		out := make([]groupedRow, len(hosts))
		for i, h := range hosts {
			c := aggCell{isNull: true}
			if avgs[i] != nil {
				c = aggCell{f: *avgs[i]}
			}
			out[i] = groupedRow{keys: []keyPart{{s: h}}, cells: []aggCell{{isInt: true, i: big.NewInt(1)}, c}}
		}
		return out
	}
	last := []*float64{&one, &two, nil}
	first := []*float64{nil, &one, &two}
	for _, c := range []struct {
		name       string
		keys       []OrderKey
		arcx, duck []*float64
		arcxH      []string
		duckH      []string
		alarm      bool
	}{
		{"ASC NULLS LAST", []OrderKey{{Pos: 3}}, last, last, []string{"a", "b", "c"}, []string{"a", "b", "c"}, false},
		{"ASC NULLS FIRST", []OrderKey{{Pos: 3, NullsFirst: true}}, first, first, []string{"c", "a", "b"}, []string{"c", "a", "b"}, false},
		{"DESC NULLS LAST", []OrderKey{{Pos: 3, Desc: true}}, []*float64{&two, &one, nil}, []*float64{&two, &one, nil},
			[]string{"b", "a", "c"}, []string{"b", "a", "c"}, false},
		{"NULL first on arcx under NULLS LAST", []OrderKey{{Pos: 3}}, first, last,
			[]string{"c", "a", "b"}, []string{"a", "b", "c"}, true},
	} {
		diff := compareGroupedOrdered(nullableAvgRec(c.arcxH, c.arcx), oracleRows(c.duckH, c.duck), items, []int{0}, c.keys, false, 0, 0)
		if c.alarm != (diff != "" && !strings.Contains(diff, "diff:") && !strings.HasPrefix(diff, skipPrefix)) {
			t.Errorf("%s: alarm=%t, got %q", c.name, c.alarm, diff)
		}
	}
}

// Review H2: an arcx record with the wrong column count alarms, never panics.
func TestCompareGroupedOrderedArity(t *testing.T) {
	items := []string{"host", "count(*)", "avg(x)", "max(x)"}
	rows := []topRow{{"a", 1, 1}}
	oracle := []groupedRow{{keys: []keyPart{{s: "a"}}, cells: []aggCell{{isInt: true, i: big.NewInt(1)}, {f: 1}, {f: 1}}}}
	diff := compareGroupedOrdered(topRec(rows...), oracle, items, []int{0}, []OrderKey{{Pos: 4}}, false, 0, 0)
	if diff == "" || strings.Contains(diff, "diff:") || strings.HasPrefix(diff, skipPrefix) {
		t.Fatalf("arity difference must alarm, got %q", diff)
	}
}

// Review H3: one tie class of 20k rows (every row tied) compares in well under a
// second — the per-class match is sort+merge, not O(k^2).
func TestCompareGroupedOrderedLargeTieClass(t *testing.T) {
	items := []string{"host", "count(*)", "avg(x)"}
	const n = 20000
	rows := make([]topRow, n)
	rev := make([]topRow, n)
	for i := range rows {
		rows[i] = topRow{host: strings.Repeat("h", 1) + string(rune('a'+i%26)) + itoa(i), n: 7, avg: 1}
	}
	for i := range rows {
		rev[i] = rows[n-1-i]
	}
	if diff := compareGroupedOrdered(topRec(rows...), topOracle(rev...), items, []int{0}, []OrderKey{{Pos: 2}}, false, 0, 0); diff != "" {
		t.Fatalf("want match, got %q", diff)
	}
}

func itoa(i int) string { return big.NewInt(int64(i)).String() }

// Review H1: a tie at the LIMIT cut is filed as tiediff only after a
// deterministic DuckDB query (engine SQL + the engine's tie-break) agrees with
// arcx row for row. A wrong arcx row at the cut — the top-N heap that keeps the
// evicted value — is a mismatch.
func TestVerifyTopNTie(t *testing.T) {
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
	// A×10, B×9, C×9, D×5.
	if _, err := db.Exec(`COPY (SELECT h AS host, 1.0 AS x, TIMESTAMPTZ '2026-02-03 10:00:00+00' AS time
		FROM (SELECT unnest(['A','A','A','A','A','A','A','A','A','A','B','B','B','B','B','B','B','B','B',
		'C','C','C','C','C','C','C','C','C','D','D','D','D','D']) AS h)) TO '` + filepath.Join(dir, "a.parquet") + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "prod", "cpu")
	deps.DB = db
	d := Decision{
		Eligible:  true,
		Shape:     ShapeScanAggGrouped,
		Ctx:       arcxengine.Context{Database: "prod", Measurement: "cpu", TimeColumn: "time"},
		AggItems:  []string{"host", "count(*)"},
		TagKeys:   []string{"host"},
		OrderKeys: []OrderKey{{Pos: 2, Desc: true}},
		HasLimit:  true,
		Limit:     2,
	}
	items := d.AggItems
	rec := func(hosts []string, counts []int64) arrow.Record {
		hb := array.NewStringBuilder(memory.DefaultAllocator)
		ib := array.NewInt64Builder(memory.DefaultAllocator)
		for i := range hosts {
			hb.Append(hosts[i])
			ib.Append(counts[i])
		}
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "host", Type: arrow.BinaryTypes.String},
			{Name: "count_star()", Type: arrow.PrimitiveTypes.Int64},
		}, nil)
		return array.NewRecord(schema, []arrow.Array{hb.NewArray(), ib.NewArray()}, int64(len(hosts)))
	}
	ctx := context.Background()
	// The engine's answer (B wins the B/C tie by key) — DuckDB's user query kept C.
	got, err := deps.verifyTopNTie(ctx, d, rec([]string{"A", "B"}, []int64{10, 9}), []int{0}, "tiediff:x")
	if err != nil || got != "tiediff:x" {
		t.Fatalf("legitimate tie: got (%q, %v)", got, err)
	}
	// Wrong row at the cut: D carrying the evicted value 9.
	got, err = deps.verifyTopNTie(ctx, d, rec([]string{"A", "D"}, []int64{10, 9}), []int{0}, "tiediff:x")
	if err != nil || got == "" || strings.Contains(got, "diff:") {
		t.Fatalf("wrong row at the cut must be a mismatch: got (%q, %v)", got, err)
	}
	// The other tie member: not what the engine's tie-break picks — a mismatch.
	got, err = deps.verifyTopNTie(ctx, d, rec([]string{"A", "C"}, []int64{10, 9}), []int{0}, "tiediff:x")
	if err != nil || got == "" || strings.Contains(got, "diff:") {
		t.Fatalf("a tie member the engine would not pick must be a mismatch: got (%q, %v)", got, err)
	}
	_ = items

	// Wired through compareToOracle with the user's own query as the oracle:
	// whichever B/C member DuckDB keeps, D-with-9 at the cut must alarm, and the
	// engine's answer is a match or a verified tiediff.
	deps.ConvertedSQL = "SELECT host, count(*) FROM read_parquet('" + filepath.Join(dir, "a.parquet") +
		"') GROUP BY host ORDER BY 2 DESC LIMIT 2"
	got, err = deps.compareToOracle(ctx, d, rec([]string{"A", "D"}, []int64{10, 9}))
	if err != nil || got == "" || strings.Contains(got, "diff:") {
		t.Fatalf("compareToOracle: wrong row at the cut must be a mismatch: got (%q, %v)", got, err)
	}
	got, err = deps.compareToOracle(ctx, d, rec([]string{"A", "B"}, []int64{10, 9}))
	if err != nil || !(got == "" || strings.HasPrefix(got, "tiediff:")) {
		t.Fatalf("compareToOracle: engine answer must match or be a verified tie: got (%q, %v)", got, err)
	}
}

// arcX go-1: the head cut. Rows are (host, count, avg); ORDER BY count DESC unless noted.
func TestCompareGroupedOrderedOffset(t *testing.T) {
	items := []string{"host", "count(*)", "avg(x)"}
	byCountDesc := []OrderKey{{Pos: 2, Desc: true}}
	r := func(h string, n int64) topRow { return topRow{h, n, 1} }
	for _, c := range []struct {
		name     string
		arcx     []topRow
		duck     []topRow
		hasLimit bool
		limit    int
		offset   int64
		strict   bool
		want     string // "" match, "tiediff:", or "alarm"
	}{
		// Groups a5 b5 c4, OFFSET 1: the head class straddles the offset cut.
		{"head tie, no LIMIT", []topRow{r("b", 5), r("c", 4)}, []topRow{r("a", 5), r("c", 4)}, false, 0, 1, false, "tiediff:"},
		{"same rows without an offset alarm", []topRow{r("b", 5), r("c", 4)}, []topRow{r("a", 5), r("c", 4)}, false, 0, 0, false, "alarm"},
		{"head tie, result shorter than LIMIT", []topRow{r("b", 5), r("c", 4)}, []topRow{r("a", 5), r("c", 4)}, true, 5, 1, false, "tiediff:"},
		// a7 b6 c6 d5 e4 f4 g3, LIMIT 3 OFFSET 2: head and tail cuts in different classes.
		{"head and tail ties in different classes", []topRow{r("c", 6), r("d", 5), r("e", 4)},
			[]topRow{r("b", 6), r("d", 5), r("f", 4)}, true, 3, 2, false, "tiediff:"},
		{"exact window, no ties", []topRow{r("c", 6), r("d", 5), r("e", 4)},
			[]topRow{r("c", 6), r("d", 5), r("e", 4)}, true, 3, 2, false, ""},
		// Off by one across distinct values: a6 b5 c5 d5 e4, LIMIT 3 OFFSET 1; arcx used 2.
		{"window shifted across a value change", []topRow{r("c", 5), r("d", 5), r("e", 4)},
			[]topRow{r("b", 5), r("c", 5), r("d", 5)}, true, 3, 1, false, "alarm"},
		// Off by one INSIDE one tie run: a legitimate-looking pick to the raw compare,
		// caught by the strict pass against the tie-break oracle (exact key).
		{"shift inside a tie run (raw)", []topRow{r("c", 5), r("d", 5), r("e", 5)},
			[]topRow{r("b", 5), r("c", 5), r("d", 5)}, true, 3, 1, false, "tiediff:"},
		{"shift inside a tie run (strict)", []topRow{r("c", 5), r("d", 5), r("e", 5)},
			[]topRow{r("b", 5), r("c", 5), r("d", 5)}, true, 3, 1, true, "alarm"},
		// The two sides' row 0 are not tied, so there is no head cut at all.
		{"row 0 not tied across sides: no head cut", []topRow{r("x", 6), r("d", 5)},
			[]topRow{r("b", 5), r("d", 5)}, true, 2, 1, false, "alarm"},
	} {
		diff := compareGroupedOrderedMode(topRec(c.arcx...), topOracle(c.duck...), items, []int{0}, byCountDesc, c.hasLimit, c.limit, c.offset, c.strict)
		switch c.want {
		case "":
			if diff != "" {
				t.Errorf("%s: want match, got %q", c.name, diff)
			}
		case "tiediff:":
			if !strings.HasPrefix(diff, "tiediff:") {
				t.Errorf("%s: want tiediff, got %q", c.name, diff)
			}
		default:
			if diff == "" || strings.Contains(diff, "diff:") {
				t.Errorf("%s: want an alarm, got %q", c.name, diff)
			}
		}
	}
}

// arcX go-1 M-B: a tolerant (float) last key — the strict pass lets a one-sided row
// through, so every arcx row is checked against DuckDB's FULL ordered result.
func TestVerifyWindowFull(t *testing.T) {
	items := []string{"host", "count(*)", "avg(x)"}
	byAvgDesc := []OrderKey{{Pos: 3, Desc: true}}
	f := func(h string, v float64) topRow { return topRow{h, 1, v} }
	// DuckDB's full result under the tie-break: c is a hair above b (a near-tie the
	// engine may round the other way).
	full := topOracle(f("a", 5), f("c", 4+1e-12), f("b", 4), f("d", 3), f("e", 2))
	for _, c := range []struct {
		name   string
		arcx   []topRow
		offset int64
		want   string
	}{
		{"legitimate near-tie straddling the head cut", []topRow{f("b", 4), f("c", 4)}, 1, ""},
		{"exact window", []topRow{f("c", 4+1e-12), f("b", 4)}, 1, ""},
		{"DuckDB's own window at offset 2", []topRow{f("b", 4), f("d", 3)}, 2, ""},
		{"window shifted across distinct values", []topRow{f("d", 3), f("e", 2)}, 2, "alarm"},
		{"shifted: arcx used offset+1", []topRow{f("b", 4), f("d", 3)}, 1, "alarm"},
		{"wrong value tied with the boundary", []topRow{f("d", 4), f("b", 4)}, 1, "alarm"},
		{"group DuckDB does not have", []topRow{f("z", 4), f("b", 4)}, 1, "alarm"},
		{"repeated group", []topRow{f("b", 4), f("b", 4)}, 1, "alarm"},
		{"longer than DuckDB's window", []topRow{f("e", 2), f("a", 5)}, 4, "alarm"},
		{"shorter than DuckDB's window", []topRow{f("b", 4)}, 1, "alarm"},
	} {
		got := verifyWindowFull(topRec(c.arcx...), full, items, []int{0}, byAvgDesc, true, 2, c.offset)
		if c.want == "" && got != "" {
			t.Errorf("%s: want verified, got %q", c.name, got)
		}
		if c.want == "alarm" && (got == "" || strings.Contains(got, "diff:")) {
			t.Errorf("%s: want an alarm, got %q", c.name, got)
		}
	}
}

// arcX go-1 M-B end to end: OFFSET + a float last key through verifyTopNTie, whose
// strict pass hands a near-tie to the FULL-result check (a real DuckDB query).
func TestVerifyTopNTieOffsetFloatKey(t *testing.T) {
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
	// avg(x): A 3, B 2, C 2, D 1.
	if _, err := db.Exec(`COPY (SELECT h AS host, x, TIMESTAMPTZ '2026-02-03 10:00:00+00' AS time
		FROM (VALUES ('A', 3.0), ('B', 2.0), ('C', 1.0), ('C', 3.0), ('D', 1.0)) v(h, x))
		TO '` + filepath.Join(dir, "a.parquet") + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "prod", "cpu")
	deps.DB = db
	d := Decision{
		Eligible:  true,
		Shape:     ShapeScanAggGrouped,
		Ctx:       arcxengine.Context{Database: "prod", Measurement: "cpu", TimeColumn: "time"},
		AggItems:  []string{"host", "avg(x)"},
		TagKeys:   []string{"host"},
		OrderKeys: []OrderKey{{Pos: 2, Desc: true}},
		HasLimit:  true,
		Limit:     1,
		Offset:    1,
	}
	rec := func(host string, avg float64) arrow.Record {
		hb := array.NewStringBuilder(memory.DefaultAllocator)
		fb := array.NewFloat64Builder(memory.DefaultAllocator)
		hb.Append(host)
		fb.Append(avg)
		schema := arrow.NewSchema([]arrow.Field{
			{Name: "host", Type: arrow.BinaryTypes.String},
			{Name: "avg(x)", Type: arrow.PrimitiveTypes.Float64},
		}, nil)
		return array.NewRecord(schema, []arrow.Array{hb.NewArray(), fb.NewArray()}, 1)
	}
	ctx := context.Background()
	for _, c := range []struct {
		name, host string
		avg        float64
		verified   bool
	}{
		{"the tie-break's pick", "B", 2, true},
		{"the other exact tie member (float key: a valid pick)", "C", 2, true},
		{"wrong value equal to the boundary", "D", 2, false},
		{"window shifted across a value change", "D", 1, false},
	} {
		got, err := deps.verifyTopNTie(ctx, d, rec(c.host, c.avg), []int{0}, "tiediff:x")
		if err != nil {
			t.Fatalf("%s: %v", c.name, err)
		}
		if c.verified && !strings.HasPrefix(got, "tiediff:x") {
			t.Errorf("%s: want a verified tie, got %q", c.name, got)
		}
		if !c.verified && (got == "" || strings.Contains(got, "diff:")) {
			t.Errorf("%s: want a mismatch, got %q", c.name, got)
		}
	}
	// A failing full query is the oracle-error path, never a match or a verified tie.
	dead, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	dead.Close()
	broken := deps
	broken.DB = dead
	if got, err := broken.verifyTopNTieFull(ctx, d, rec("C", 2), []int{0}, "tiediff:x"); err == nil {
		t.Fatalf("a failed full verification query must return an error, got %q", got)
	}
}

// arcX go-1 review: the head-cut `side[0]` clause in isolation (no LIMIT, so no tail
// cut). A tolerant near-tie CHAIN keeps one joint class whose far end is not tied with
// row 0: a one-sided row there alarms; one tied with row 0 is a candidate. And DuckDB
// rows outside the modelled order make the full check skip, never alarm (res-2 M4).
func TestHeadCutSideZeroClause(t *testing.T) {
	items := []string{"host", "count(*)", "avg(x)"}
	byAvgDesc := []OrderKey{{Pos: 3, Desc: true}}
	f := func(h string, v float64) topRow { return topRow{h, 1, v} }
	chain := compareGroupedOrderedMode(topRec(f("a", 1+3e-9), f("b", 1+1.5e-9), f("c", 1)),
		topOracle(f("a", 1+3e-9), f("b", 1+1.5e-9), f("d", 1)), items, []int{0}, byAvgDesc, false, 0, 1, false)
	if chain == "" || strings.Contains(chain, "diff:") {
		t.Fatalf("one-sided row at the far end of a near-tie chain must alarm, got %q", chain)
	}
	near := compareGroupedOrderedMode(topRec(f("a", 1+1.5e-9), f("c", 1+1e-9), f("b", 1)),
		topOracle(f("a", 1+1.5e-9), f("d", 1+1e-9), f("b", 1)), items, []int{0}, byAvgDesc, false, 0, 1, false)
	if !strings.HasPrefix(near, "tiediff:") {
		t.Fatalf("one-sided row tied with row 0 must be a tie candidate, got %q", near)
	}
	unordered := topOracle(f("a", 5), f("b", 4), f("c", 4.5))
	if got := verifyWindowFull(topRec(f("b", 4)), unordered, items, []int{0}, byAvgDesc, true, 1, 1); !strings.HasPrefix(got, skipPrefix) {
		t.Fatalf("DuckDB rows outside the modelled order must skip, got %q", got)
	}
}

// arcX go-1 review M2/M3: a full verification read past fullVerifyMaxRows is a size
// skip (skipped_cap), never a verdict and never a host-failure skip.
func TestVerifyTopNTieFullRowCap(t *testing.T) {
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
	if _, err := db.Exec(`COPY (SELECT 'h' || i::VARCHAR AS host, 1.0 AS x, TIMESTAMPTZ '2026-02-03 10:00:00+00' AS time
		FROM range(` + itoa(fullVerifyMaxRows+1) + `) r(i)) TO '` + filepath.Join(dir, "a.parquet") + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "prod", "cpu")
	deps.DB = db
	d := Decision{
		Eligible:  true,
		Shape:     ShapeScanAggGrouped,
		Ctx:       arcxengine.Context{Database: "prod", Measurement: "cpu", TimeColumn: "time"},
		AggItems:  []string{"host", "avg(x)"},
		TagKeys:   []string{"host"},
		OrderKeys: []OrderKey{{Pos: 2, Desc: true}},
		HasLimit:  true,
		Limit:     1,
		Offset:    1,
	}
	hb := array.NewStringBuilder(memory.DefaultAllocator)
	fb := array.NewFloat64Builder(memory.DefaultAllocator)
	hb.Append("h1")
	fb.Append(1)
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "host", Type: arrow.BinaryTypes.String},
		{Name: "avg(x)", Type: arrow.PrimitiveTypes.Float64},
	}, nil)
	rec := array.NewRecord(schema, []arrow.Array{hb.NewArray(), fb.NewArray()}, 1)
	got, err := deps.verifyTopNTieFull(context.Background(), d, rec, []int{0}, "tiediff:x")
	if err != nil || !strings.HasPrefix(got, skipCapPrefix) {
		t.Fatalf("a full read past the cap must be a size skip: got (%q, %v)", got, err)
	}
}
