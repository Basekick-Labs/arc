//go:build cgo && arcx_engine

package arcxrouter

import (
	"database/sql"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	_ "github.com/duckdb/duckdb-go/v2"
)

// A scan over DATE and DECIMAL columns renders both sides alike (#2013): the
// arcx side's Date32 and Decimal128 cells used to fail the comparison with
// "unhandled arcx column type", and DuckDB's DECIMAL cell must match ours
// with trailing zeros, negatives and zero.
func TestScanCellsDateAndDecimalMatchDuckDB2013(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("SET TimeZone='UTC'"); err != nil {
		t.Fatal(err)
	}
	pool := memory.NewGoAllocator()
	dates := array.NewDate32Builder(pool)
	decs := array.NewDecimal128Builder(pool, &arrow.Decimal128Type{Precision: 15, Scale: 2})
	cases := []struct {
		date  string
		days  int32
		dec   string
		cents int64
	}{
		{"1998-09-02", 10471, "12.30", 1230},
		{"1969-12-31", -1, "-0.05", -5},
		{"1970-01-01", 0, "0.00", 0},
		{"2026-01-01", 20454, "22225.35", 2222535},
	}
	for _, c := range cases {
		dates.Append(arrow.Date32(c.days))
		decs.Append(decimal128.FromI64(c.cents))
	}
	da, ea := dates.NewArray(), decs.NewArray()
	defer da.Release()
	defer ea.Release()
	for i, c := range cases {
		rows, err := db.Query("SELECT DATE '" + c.date + "' AS d, " + c.dec + "::DECIMAL(15,2) AS v")
		if err != nil {
			t.Fatal(err)
		}
		got, err := scanRowsFromRows(rows)
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		dc, err := arcxCell(da, i)
		if err != nil {
			t.Fatalf("date: %v", err)
		}
		vc, err := arcxCell(ea, i)
		if err != nil {
			t.Fatalf("decimal: %v", err)
		}
		if want := (scanRow{"d=" + dc, "v=" + vc}); len(got) != 1 || got[0][0] != want[0] || got[0][1] != want[1] {
			t.Errorf("%s / %s: duckdb %v, arcx %v", c.date, c.dec, got, want)
		}
	}
}
