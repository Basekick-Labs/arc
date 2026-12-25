//go:build cgo && arcx_engine

package arcxrouter

import (
	"database/sql"
	"reflect"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	_ "github.com/duckdb/duckdb-go/v2"
)

// arcx ni-1: group keys, min/max and projections over SMALLINT / INTEGER / USMALLINT
// keep the column type on both sides (DuckDB's driver scans int16 / int32 / uint16;
// arcx emits Int16 / Int32 / Uint16 arrays). Every comparator form must read them,
// or shadow mode reports each such query as a comparison error.

// The type extremes, zero and NULL, as (SMALLINT, INTEGER, USMALLINT).
const narrowValuesSQL = `SELECT * FROM (VALUES
	((-32768)::SMALLINT, (-2147483648)::INTEGER, 0::USMALLINT),
	(32767::SMALLINT, 2147483647::INTEGER, 65535::USMALLINT),
	(0::SMALLINT, 0::INTEGER, 1::USMALLINT),
	(NULL::SMALLINT, NULL::INTEGER, NULL::USMALLINT)) t(si, i, us)`

type narrowRow struct {
	si    int16
	i     int32
	us    uint16
	valid bool
}

var narrowRows = []narrowRow{
	{-32768, -2147483648, 0, true},
	{32767, 2147483647, 65535, true},
	{0, 0, 1, true},
	{valid: false},
}

func narrowDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	return db
}

// narrowRecord builds the arcx side: one Int16, Int32 and Uint16 column per row set.
func narrowRecord(t *testing.T, rows []narrowRow) arrow.Record {
	t.Helper()
	pool := memory.NewGoAllocator()
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "si", Type: arrow.PrimitiveTypes.Int16, Nullable: true},
		{Name: "i", Type: arrow.PrimitiveTypes.Int32, Nullable: true},
		{Name: "us", Type: arrow.PrimitiveTypes.Uint16, Nullable: true},
	}, nil)
	b := array.NewRecordBuilder(pool, schema)
	defer b.Release()
	for _, r := range rows {
		if !r.valid {
			for f := 0; f < 3; f++ {
				b.Field(f).AppendNull()
			}
			continue
		}
		b.Field(0).(*array.Int16Builder).Append(r.si)
		b.Field(1).(*array.Int32Builder).Append(r.i)
		b.Field(2).(*array.Uint16Builder).Append(r.us)
	}
	rec := b.NewRecord()
	t.Cleanup(rec.Release)
	return rec
}

func TestNarrowIntGroupedKeysAndCellsMatchDuckDB(t *testing.T) {
	db := narrowDB(t)
	// Key = si; cells = i and us (min/max over narrow columns keep their type).
	rows, err := db.Query("SELECT si, i, us FROM (" + narrowValuesSQL + ")")
	if err != nil {
		t.Fatal(err)
	}
	duck, err := groupedFromRows(rows, []int{0})
	rows.Close()
	if err != nil {
		t.Fatalf("duckdb side: %v", err)
	}
	arcx, err := groupedFromArcx(narrowRecord(t, narrowRows), []int{0})
	if err != nil {
		t.Fatalf("arcx side: %v", err)
	}
	if msg := compareGroupedRows(arcx, duck, []string{"si", "min(i)", "max(us)"}, []int{0}, ""); msg != "" {
		t.Errorf("grouped: %s", msg)
	}
	// All three columns as keys (multi-key over narrow types).
	rows, err = db.Query("SELECT si, i, us FROM (" + narrowValuesSQL + ")")
	if err != nil {
		t.Fatal(err)
	}
	duck, err = groupedFromRows(rows, []int{0, 1, 2})
	rows.Close()
	if err != nil {
		t.Fatalf("duckdb multi-key side: %v", err)
	}
	arcx, err = groupedFromArcx(narrowRecord(t, narrowRows), []int{0, 1, 2})
	if err != nil {
		t.Fatalf("arcx multi-key side: %v", err)
	}
	if msg := compareGroupedRows(arcx, duck, []string{"si", "i", "us"}, []int{0, 1, 2}, ""); msg != "" {
		t.Errorf("multi-key: %s", msg)
	}
}

func TestNarrowIntAggCellsMatchDuckDB(t *testing.T) {
	db := narrowDB(t)
	for n, r := range narrowRows {
		rows, err := db.Query("SELECT si, i, us FROM ("+narrowValuesSQL+") LIMIT 1 OFFSET ?", n)
		if err != nil {
			t.Fatal(err)
		}
		duck, err := aggFromRows(rows)
		rows.Close()
		if err != nil {
			t.Fatalf("row %d duckdb side: %v", n, err)
		}
		arcx, err := aggFromArcx(narrowRecord(t, []narrowRow{r}))
		if err != nil {
			t.Fatalf("row %d arcx side: %v", n, err)
		}
		if !reflect.DeepEqual(duck, arcx) {
			t.Errorf("row %d: duckdb %+v, arcx %+v", n, duck, arcx)
		}
	}
}

func TestNarrowIntScanCellsMatchDuckDB(t *testing.T) {
	db := narrowDB(t)
	rows, err := db.Query("SELECT si, i, us FROM (" + narrowValuesSQL + ")")
	if err != nil {
		t.Fatal(err)
	}
	duck, err := scanRowsFromRows(rows, 0)
	rows.Close()
	if err != nil {
		t.Fatal(err)
	}
	rec := narrowRecord(t, narrowRows)
	if len(duck) != len(narrowRows) {
		t.Fatalf("duckdb returned %d rows", len(duck))
	}
	names := []string{"si", "i", "us"}
	for r := range narrowRows {
		for c, name := range names {
			cell, err := arcxCell(rec.Column(c), r)
			if err != nil {
				t.Fatalf("row %d col %s: %v", r, name, err)
			}
			if want := name + "=" + cell; duck[r][c] != want {
				t.Errorf("row %d col %s: duckdb %q, arcx %q", r, name, duck[r][c], want)
			}
		}
	}
}

func TestNarrowIntScalarMatchesDuckDB(t *testing.T) {
	db := narrowDB(t)
	for c, col := range []string{"si", "i", "us"} {
		for n, r := range narrowRows {
			rows, err := db.Query("SELECT "+col+" FROM ("+narrowValuesSQL+") LIMIT 1 OFFSET ?", n)
			if err != nil {
				t.Fatal(err)
			}
			duck, err := scalarFromRows(rows)
			rows.Close()
			if err != nil {
				t.Fatalf("%s row %d duckdb side: %v", col, n, err)
			}
			full := narrowRecord(t, []narrowRow{r})
			one := array.NewRecord(
				arrow.NewSchema([]arrow.Field{full.Schema().Field(c)}, nil),
				[]arrow.Array{full.Column(c)}, 1)
			arcx, err := scalarFromArcx(one)
			one.Release()
			if err != nil {
				t.Fatalf("%s row %d arcx side: %v", col, n, err)
			}
			if duck != arcx {
				t.Errorf("%s row %d: duckdb %+v, arcx %+v", col, n, duck, arcx)
			}
		}
	}
}

// A non-narrow array reaching the helper is an error, never a panic: the shadow
// comparator runs on Arc's request path.
func TestNarrowIntValueRejectsOtherTypes(t *testing.T) {
	b := array.NewInt64Builder(memory.NewGoAllocator())
	defer b.Release()
	b.Append(1)
	a := b.NewArray()
	defer a.Release()
	if _, err := narrowIntValue(a, 0); err == nil {
		t.Fatal("expected an error for an Int64 array")
	}
}
