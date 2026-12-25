//go:build cgo && arcx_engine

package arcxrouter

import (
	"database/sql"
	"math"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	_ "github.com/duckdb/duckdb-go/v2"
)

// arcx tm-1: a bare `min(col)` / `max(col)` over a VARCHAR column, and over a DOUBLE
// (served since tm-1's footer fall-through), is a scalar shape. Both sides must read
// into the scalar comparator, or shadow mode skips every such query (arcx side) or
// records an oracle error (DuckDB side).

func strScalarRec(v *string) arrow.Record {
	b := array.NewStringBuilder(memory.DefaultAllocator)
	if v == nil {
		b.AppendNull()
	} else {
		b.Append(*v)
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "min(s)", Type: arrow.BinaryTypes.String, Nullable: true}}, nil)
	return array.NewRecord(schema, []arrow.Array{b.NewArray()}, 1)
}

func floatScalarRec(v *float64) arrow.Record {
	b := array.NewFloat64Builder(memory.DefaultAllocator)
	if v == nil {
		b.AppendNull()
	} else {
		b.Append(*v)
	}
	schema := arrow.NewSchema([]arrow.Field{{Name: "min(x)", Type: arrow.PrimitiveTypes.Float64, Nullable: true}}, nil)
	return array.NewRecord(schema, []arrow.Array{b.NewArray()}, 1)
}

func ptr[T any](v T) *T { return &v }

func TestCompareScalarTextAndFloat(t *testing.T) {
	nan := math.NaN()
	for _, c := range []struct {
		name   string
		rec    arrow.Record
		oracle scalarValue
		match  bool
	}{
		{"same text", strScalarRec(ptr("http://a")), scalarValue{isStr: true, s: "http://a"}, true},
		{"different text, values withheld", strScalarRec(ptr("http://a")), scalarValue{isStr: true, s: "http://b"}, false},
		{"text differs by case", strScalarRec(ptr("B")), scalarValue{isStr: true, s: "b"}, false},
		{"empty string is a value", strScalarRec(ptr("")), scalarValue{isStr: true, s: ""}, true},
		{"empty string vs NULL", strScalarRec(ptr("")), scalarValue{isNull: true}, false},
		{"both NULL", strScalarRec(nil), scalarValue{isNull: true}, true},
		{"text vs int kind", strScalarRec(ptr("1")), scalarValue{v: 1}, false},
		{"same float", floatScalarRec(ptr(1.5)), scalarValue{isFloat: true, f: 1.5}, true},
		{"float differs", floatScalarRec(ptr(1.5)), scalarValue{isFloat: true, f: 2.5}, false},
		{"NaN agrees with NaN", floatScalarRec(ptr(nan)), scalarValue{isFloat: true, f: nan}, true},
		{"finite arcx vs NaN DuckDB", floatScalarRec(ptr(1.0)), scalarValue{isFloat: true, f: nan}, false},
		{"-0 equals +0", floatScalarRec(ptr(math.Copysign(0, -1))), scalarValue{isFloat: true, f: 0}, true},
		{"+inf", floatScalarRec(ptr(math.Inf(1))), scalarValue{isFloat: true, f: math.Inf(1)}, true},
		{"-inf vs +inf", floatScalarRec(ptr(math.Inf(-1))), scalarValue{isFloat: true, f: math.Inf(1)}, false},
		{"float vs text kind", floatScalarRec(ptr(1.0)), scalarValue{isStr: true, s: "1"}, false},
	} {
		diff := compareScalar(c.rec, c.oracle, ShapeMinCol)
		c.rec.Release()
		if c.match && diff != "" {
			t.Errorf("%s: want match, got %q", c.name, diff)
		}
		if !c.match && (diff == "" || strings.HasPrefix(diff, skipPrefix)) {
			t.Errorf("%s: want a mismatch, got %q", c.name, diff)
		}
		if strings.Contains(diff, "http") {
			t.Errorf("%s: the diff must withhold values, got %q", c.name, diff)
		}
	}
}

// DuckDB's driver scans VARCHAR as string and DOUBLE as float64; both must reach the
// comparator and agree with arcx's arrays for the same values.
func TestScalarTextAndFloatMatchDuckDB(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, c := range []struct {
		sql string
		rec arrow.Record
	}{
		{"SELECT min(s) FROM (VALUES ('b'), ('B'), ('é'), (NULL)) t(s)", strScalarRec(ptr("B"))},
		{"SELECT max(s) FROM (VALUES ('~'), ('ÿ'), ('€')) t(s)", strScalarRec(ptr("€"))},
		{"SELECT min(s) FROM (VALUES (NULL::VARCHAR)) t(s)", strScalarRec(nil)},
		{"SELECT max(x) FROM (VALUES (1.5::DOUBLE), ('nan'::DOUBLE)) t(x)", floatScalarRec(ptr(math.NaN()))},
		{"SELECT min(x) FROM (VALUES (1.5::DOUBLE), ('-inf'::DOUBLE)) t(x)", floatScalarRec(ptr(math.Inf(-1)))},
		{"SELECT min(x) FROM (VALUES (0.0::DOUBLE), ('-0.0'::DOUBLE)) t(x)", floatScalarRec(ptr(math.Copysign(0, -1)))},
	} {
		rows, err := db.Query(c.sql)
		if err != nil {
			t.Fatal(err)
		}
		duck, err := scalarFromRows(rows)
		rows.Close()
		if err != nil {
			t.Fatalf("%s: duckdb side: %v", c.sql, err)
		}
		if diff := compareScalar(c.rec, duck, ShapeMaxCol); diff != "" {
			t.Errorf("%s: %q", c.sql, diff)
		}
		c.rec.Release()
	}
}

// arcx tm-1 (correctness review): DuckDB answers a bare float max on a single
// stats-bearing file from NaN-free footer stats; arcx (and DuckDB's own scan) say NaN.
// That is a recorded oracle difference — a WARN-class oraclediff, never the alarm.
func TestCompareScalarFloatNaNVsStatsIsOracleDiff(t *testing.T) {
	rec := floatScalarRec(ptr(math.NaN()))
	defer rec.Release()
	diff := compareScalar(rec, scalarValue{isFloat: true, f: 2.0}, ShapeMaxCol)
	if !strings.HasPrefix(diff, "oraclediff:") {
		t.Fatalf("want oraclediff, got %q", diff)
	}
	// Review H1: everything else NaN-vs-number stays the ALARM — a min (never
	// legitimately NaN-vs-finite) and a max against ±Inf (proof DuckDB scanned).
	for _, c := range []struct {
		name   string
		oracle float64
		shape  string
	}{
		{"min NaN vs finite", 2.0, ShapeMinCol},
		{"max NaN vs +Inf", math.Inf(1), ShapeMaxCol},
		{"max NaN vs -Inf", math.Inf(-1), ShapeMaxCol},
	} {
		d := compareScalar(rec, scalarValue{isFloat: true, f: c.oracle}, c.shape)
		if d == "" || strings.Contains(d, "diff:") || strings.HasPrefix(d, skipPrefix) {
			t.Errorf("%s: want the mismatch alarm, got %q", c.name, d)
		}
	}
	if strings.Contains(diff, "2") {
		t.Fatalf("the diff must withhold values, got %q", diff)
	}
	if got := (scalarValue{isStr: true, s: "secret"}).String(); strings.Contains(got, "secret") {
		t.Fatalf("String must not print a value, got %q", got)
	}
}
