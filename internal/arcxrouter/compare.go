// Value comparison between arcx's Arrow result and DuckDB's rows, normalized to a
// common canonical form and compared as a multiset (GROUP BY order isn't
// guaranteed), or in order when the footer query ends ORDER BY 1 (bn-1b). Tagged:
// it reads the arcx arrow.Record.
//
// arcx result shapes (from arcx/src/lib.rs):
//   - count(*): one Int64 column "count_star()", one row.
//   - agg:      Timestamp(µs, "UTC") bucket + Int64 "count_star()".
// DuckDB via *sql.Rows scans the bucket as sql.NullTime and the count as int64. The
// canonical form reduces both to (bucket µs or NULL, count); count(*) uses a
// sentinel bucket so the two shapes share one comparator.

//go:build cgo && arcx_engine

package arcxrouter

import (
	"database/sql"
	"fmt"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// noBucket is the sentinel bucket key for the scalar count(*) shape (which has no
// time bucket). A real bucket is a µs epoch; math.MinInt64 never collides.
const noBucket int64 = -1 << 62

// canonicalRow is one comparable (bucket, count) pair. bucketNull marks the NULL
// bucket an unfiltered footer query has for NULL-time rows (date_trunc(NULL) is
// NULL), explicitly: no bucketMicros value can stand for it, since DuckDB keeps
// infinite timestamps as the extreme int64 values.
type canonicalRow struct {
	bucketMicros int64
	bucketNull   bool
	count        int64
}

// canonicalResult is the multiset of rows plus a flag for which shape produced it
// (so a shape/column-count mismatch is caught before value comparison).
type canonicalResult struct {
	rows     []canonicalRow
	isScalar bool // true for count(*): exactly one row, noBucket key
	numCols  int
}

// canonicalFromArcx reduces the arcx arrow.Record to canonical form.
func canonicalFromArcx(rec arrow.Record) (canonicalResult, error) {
	nCols := int(rec.NumCols())
	switch nCols {
	case 1:
		// count(*): single Int64 column, single row.
		col, ok := rec.Column(0).(*array.Int64)
		if !ok {
			return canonicalResult{}, fmt.Errorf("arcx count col not Int64: %T", rec.Column(0))
		}
		if col.Len() != 1 {
			return canonicalResult{}, fmt.Errorf("arcx count expected 1 row, got %d", col.Len())
		}
		return canonicalResult{
			rows:     []canonicalRow{{bucketMicros: noBucket, count: col.Value(0)}},
			isScalar: true,
			numCols:  1,
		}, nil
	case 2:
		// agg: Timestamp(µs) bucket + Int64 count.
		ts, ok := rec.Column(0).(*array.Timestamp)
		if !ok {
			return canonicalResult{}, fmt.Errorf("arcx bucket col not Timestamp: %T", rec.Column(0))
		}
		cnt, ok := rec.Column(1).(*array.Int64)
		if !ok {
			return canonicalResult{}, fmt.Errorf("arcx count col not Int64: %T", rec.Column(1))
		}
		unit := ts.DataType().(*arrow.TimestampType).Unit
		n := ts.Len()
		rows := make([]canonicalRow, 0, n)
		for i := 0; i < n; i++ {
			if ts.IsNull(i) {
				rows = append(rows, canonicalRow{bucketNull: true, count: cnt.Value(i)})
				continue
			}
			rows = append(rows, canonicalRow{
				bucketMicros: toMicros(int64(ts.Value(i)), unit),
				count:        cnt.Value(i),
			})
		}
		return canonicalResult{rows: rows, numCols: 2}, nil
	default:
		return canonicalResult{}, fmt.Errorf("arcx result has %d cols, expected 1 or 2", nCols)
	}
}

// canonicalFromRows reduces DuckDB *sql.Rows to canonical form. It reads the
// column count to pick the shape, mirroring canonicalFromArcx.
func canonicalFromRows(rows *sql.Rows) (canonicalResult, error) {
	cols, err := rows.Columns()
	if err != nil {
		return canonicalResult{}, err
	}
	switch len(cols) {
	case 1:
		var out canonicalResult
		out.isScalar = true
		out.numCols = 1
		seen := 0
		for rows.Next() {
			var c int64
			if err := rows.Scan(&c); err != nil {
				return canonicalResult{}, err
			}
			out.rows = append(out.rows, canonicalRow{bucketMicros: noBucket, count: c})
			seen++
		}
		if err := rows.Err(); err != nil {
			return canonicalResult{}, err
		}
		if seen != 1 {
			return canonicalResult{}, fmt.Errorf("duckdb count expected 1 row, got %d", seen)
		}
		return out, nil
	case 2:
		var out canonicalResult
		out.numCols = 2
		for rows.Next() {
			var bucket sql.NullTime
			var c int64
			if err := rows.Scan(&bucket, &c); err != nil {
				return canonicalResult{}, err
			}
			if !bucket.Valid {
				out.rows = append(out.rows, canonicalRow{bucketNull: true, count: c})
				continue
			}
			out.rows = append(out.rows, canonicalRow{
				bucketMicros: bucket.Time.UnixMicro(),
				count:        c,
			})
		}
		if err := rows.Err(); err != nil {
			return canonicalResult{}, err
		}
		return out, nil
	default:
		return canonicalResult{}, fmt.Errorf("duckdb result has %d cols, expected 1 or 2", len(cols))
	}
}

// compareResults returns "" if arcx (rec) and the DuckDB oracle match as a
// multiset, else a short human-readable diff for the alarm log. A shape mismatch
// (column count) or any scan error is itself a mismatch worth alarming. ordered:
// the query asked for ORDER BY 1, so the order is part of the answer and the rows
// are compared as they came, DuckDB's NULL bucket last.
func compareResults(rec arrow.Record, oracle canonicalResult, ordered bool) string {
	got, err := canonicalFromArcx(rec)
	if err != nil {
		return skipPrefix + "arcx result decode error: " + err.Error()
	}
	if got.numCols != oracle.numCols {
		return fmt.Sprintf("column-count mismatch: arcx=%d duckdb=%d", got.numCols, oracle.numCols)
	}
	if len(got.rows) != len(oracle.rows) {
		return fmt.Sprintf("row-count mismatch: arcx=%d duckdb=%d", len(got.rows), len(oracle.rows))
	}
	a := append([]canonicalRow(nil), got.rows...)
	b := append([]canonicalRow(nil), oracle.rows...)
	if !ordered {
		sortRows(a)
		sortRows(b)
	}
	for i := range a {
		if a[i] != b[i] {
			// NO VALUES in the diff: bucket timestamps and counts are result
			// DATA, and this string lands in an ERROR log. What a responder
			// actually needs is WHICH KIND of divergence — a missing bucket
			// (pruning/path bug) vs a differing count (aggregation bug) — plus
			// where; the values themselves come from re-running the comparison
			// locally, a deliberate act.
			kind := "count_differs"
			if a[i].bucketMicros != b[i].bucketMicros || a[i].bucketNull != b[i].bucketNull {
				kind = "bucket_differs"
			}
			if ordered && sameRows(a, b) {
				kind = "order_differs"
			}
			return fmt.Sprintf("canonical row %d of %d differs (%s)", i, len(a), kind)
		}
	}
	return ""
}

// sortRows orders rows by bucket, the NULL bucket last, then count.
func sortRows(r []canonicalRow) {
	sort.Slice(r, func(i, j int) bool {
		if r[i].bucketNull != r[j].bucketNull {
			return r[j].bucketNull
		}
		if r[i].bucketMicros != r[j].bucketMicros {
			return r[i].bucketMicros < r[j].bucketMicros
		}
		return r[i].count < r[j].count
	})
}

// sameRows: a and b hold the same rows in some order.
func sameRows(a, b []canonicalRow) bool {
	x := append([]canonicalRow(nil), a...)
	y := append([]canonicalRow(nil), b...)
	sortRows(x)
	sortRows(y)
	return slices.Equal(x, y)
}

// toMicros normalizes an Arrow timestamp value to microseconds. arcx emits µs
// (L3), but normalize defensively so a future unit change can't read as a value
// mismatch.
func toMicros(v int64, unit arrow.TimeUnit) int64 {
	switch unit {
	case arrow.Second:
		return v * 1_000_000
	case arrow.Millisecond:
		return v * 1_000
	case arrow.Microsecond:
		return v
	case arrow.Nanosecond:
		return v / 1_000
	default:
		return v
	}
}

// --- Phase 1b scalar comparison (min/max/count(col)) ---------------------------
//
// These shapes are a SINGLE row, SINGLE column. Unlike count(*)/agg they can be a
// Timestamp scalar (min/max(time)) or NULL (all-null min/max), so they get their
// own comparison rather than the (bucket, count) canonical form. The value is
// reduced to a nullable int64 (count and int-min/max are already int64;
// timestamps become µs epoch; NULL is represented explicitly).

// scalarValue is one comparable cell: an int64 (or µs epoch for a timestamp), a
// string (arcX tm-1 text min/max), a float (the bare min/max over a DOUBLE that tm-1's
// footer fall-through now serves), or NULL.
type scalarValue struct {
	isNull  bool
	v       int64
	isStr   bool
	s       string
	isFloat bool
	f       float64
}

// String names the KIND only: a scalar may be tenant text, and shadow diagnostics never
// carry values (a stray %v on a scalarValue must not leak one).
func (s scalarValue) String() string {
	switch {
	case s.isNull:
		return "NULL"
	case s.isStr:
		return "text"
	case s.isFloat:
		return "float"
	}
	return "int"
}

// scalarFromArcx extracts the single cell from arcx's 1x1 result: Int64 (count(col),
// int min/max), a narrow int (ni-1), Timestamp (min/max(time)), Utf8 (tm-1 text
// min/max) or Float64 (tm-1's bare float min/max); NULL is honored.
func scalarFromArcx(rec arrow.Record) (scalarValue, error) {
	if rec.NumCols() != 1 {
		return scalarValue{}, fmt.Errorf("arcx scalar expected 1 col, got %d", rec.NumCols())
	}
	if rec.NumRows() != 1 {
		return scalarValue{}, fmt.Errorf("arcx scalar expected 1 row, got %d", rec.NumRows())
	}
	switch col := rec.Column(0).(type) {
	case *array.Int64:
		if col.IsNull(0) {
			return scalarValue{isNull: true}, nil
		}
		return scalarValue{v: col.Value(0)}, nil
	case *array.Int16, *array.Int32, *array.Uint16: // arcx ni-1 narrow min/max
		if col.IsNull(0) {
			return scalarValue{isNull: true}, nil
		}
		v, err := narrowIntValue(col, 0)
		if err != nil {
			return scalarValue{}, err
		}
		return scalarValue{v: v}, nil
	case *array.Timestamp:
		if col.IsNull(0) {
			return scalarValue{isNull: true}, nil
		}
		unit := col.DataType().(*arrow.TimestampType).Unit
		return scalarValue{v: toMicros(int64(col.Value(0)), unit)}, nil
	case *array.String: // arcX tm-1 text min/max
		if col.IsNull(0) {
			return scalarValue{isNull: true}, nil
		}
		return scalarValue{isStr: true, s: col.Value(0)}, nil
	case *array.Float64: // arcX tm-1 / ni-fall: bare float min/max
		if col.IsNull(0) {
			return scalarValue{isNull: true}, nil
		}
		return scalarValue{isFloat: true, f: col.Value(0)}, nil
	default:
		return scalarValue{}, fmt.Errorf("arcx scalar unexpected col type %T", rec.Column(0))
	}
}

// scalarFromRows extracts the single cell from DuckDB's 1x1 result. DuckDB scans a
// count/int as int64 and a timestamp as time.Time; NULL scans as a nil pointer.
// We scan into *int64 and *time.Time via a sql.Null-style two-attempt: the column
// type tells us which. Simplest robust path: scan into an interface{} and type-switch.
func scalarFromRows(rows *sql.Rows) (scalarValue, error) {
	cols, err := rows.Columns()
	if err != nil {
		return scalarValue{}, err
	}
	if len(cols) != 1 {
		return scalarValue{}, fmt.Errorf("duckdb scalar expected 1 col, got %d", len(cols))
	}
	if !rows.Next() {
		if err := rows.Err(); err != nil {
			return scalarValue{}, err
		}
		return scalarValue{}, fmt.Errorf("duckdb scalar returned no rows")
	}
	var raw interface{}
	if err := rows.Scan(&raw); err != nil {
		return scalarValue{}, err
	}
	// Guard against >1 row (a real scalar aggregate never returns more).
	if rows.Next() {
		return scalarValue{}, fmt.Errorf("duckdb scalar returned more than one row")
	}
	if err := rows.Err(); err != nil {
		return scalarValue{}, err
	}
	switch x := raw.(type) {
	case nil:
		return scalarValue{isNull: true}, nil
	case int64:
		return scalarValue{v: x}, nil
	case int16: // arcx ni-1: narrow min/max keep the column type
		return scalarValue{v: int64(x)}, nil
	case int32:
		return scalarValue{v: int64(x)}, nil
	case uint16:
		return scalarValue{v: int64(x)}, nil
	case time.Time:
		return scalarValue{v: x.UnixMicro()}, nil
	case string: // arcX tm-1 text min/max
		return scalarValue{isStr: true, s: x}, nil
	case float64:
		return scalarValue{isFloat: true, f: x}, nil
	default:
		return scalarValue{}, fmt.Errorf("duckdb scalar unexpected type %T", raw)
	}
}

// compareScalar returns "" if arcx's scalar matches DuckDB's, else a short diff.
func compareScalar(rec arrow.Record, oracle scalarValue, shape string) string {
	got, err := scalarFromArcx(rec)
	if err != nil {
		return skipPrefix + "arcx scalar decode error: " + err.Error()
	}
	// A float MAX where arcx says NaN and DuckDB a FINITE number: DuckDB answered a
	// single stats-bearing file from Parquet stats, which EXCLUDE NaN, while its own
	// scan (and arcx) order NaN largest — a recorded oracle difference (arcX tm-1).
	// Narrow on purpose (review H1): a `min` is never legitimately NaN-vs-finite (an
	// all-NaN file carries no stats, so DuckDB scans), and a ±Inf DuckDB answer proves
	// it scanned; both stay the alarm. Accepted residual risk, as with the agg-8 shape
	// statistics: an arcx max that INVENTS a NaN over NaN-free data is filed here too —
	// the comparator sees neither the file count nor the stats, so it cannot confirm
	// DuckDB's stats shortcut; the engine's differential fixtures are the guard.
	if shape == ShapeMaxCol && got.isFloat && oracle.isFloat && math.IsNaN(got.f) &&
		!math.IsNaN(oracle.f) && !math.IsInf(oracle.f, 0) {
		return "oraclediff:float max: arcx NaN vs a finite DuckDB answer (DuckDB's NaN-free footer statistics; values withheld)"
	}
	if got.isNull != oracle.isNull || (!got.isNull && !scalarEqual(got, oracle)) {
		// NO VALUES (see compareCanonical): report the divergence CLASS only.
		if got.isNull != oracle.isNull {
			return fmt.Sprintf("scalar differs (null-ness: arcx_null=%t duckdb_null=%t)", got.isNull, oracle.isNull)
		}
		if got.String() != oracle.String() {
			// Kinds only (String never prints a value).
			return fmt.Sprintf("scalar differs (kind: arcx=%s duckdb=%s)", got, oracle)
		}
		return "scalar differs (both non-null, values withheld from log)"
	}
	return ""
}

// scalarEqual compares two non-NULL scalars of the same kind. Text compares exactly
// (min/max return one stored value). A float min/max is also a stored value, so it is
// exact too, with the multi-agg comparator's equality rules: two NaNs agree (NaN is a
// real shared answer: DuckDB orders it largest), and -0 == +0 (DuckDB's ±0 pick is
// encounter-order dependent — first on 1.5.6, last on 2.0.0 — so the sign is not part
// of the answer; agg-1 plan F2).
func scalarEqual(a, d scalarValue) bool {
	switch {
	case a.isStr || d.isStr:
		return a.isStr && d.isStr && a.s == d.s
	case a.isFloat || d.isFloat:
		if !(a.isFloat && d.isFloat) {
			return false
		}
		if math.IsNaN(a.f) || math.IsNaN(d.f) {
			return math.IsNaN(a.f) && math.IsNaN(d.f)
		}
		return a.f == d.f
	}
	return a.v == d.v
}

// isScalarShape reports whether a shape produces a single-cell result compared via
// compareScalar rather than the (bucket, count) canonical form.
func isScalarShape(shape string) bool {
	switch shape {
	case ShapeMinCol, ShapeMaxCol, ShapeCountCol:
		return true
	default:
		return false
	}
}

// narrowIntValue widens one non-null cell of an arcx SMALLINT / INTEGER / USMALLINT
// column (arcx ni-1: group keys, min/max and projections over those columns keep the
// column type, as DuckDB's do) to int64, which every comparator form already holds.
// Callers type-switch to exactly these three array types first; any other type is an
// error (a comparison failure), never a panic on the shadow path.
func narrowIntValue(col arrow.Array, row int) (int64, error) {
	switch a := col.(type) {
	case *array.Int16:
		return int64(a.Value(row)), nil
	case *array.Int32:
		return int64(a.Value(row)), nil
	case *array.Uint16:
		return int64(a.Value(row)), nil
	}
	return 0, fmt.Errorf("narrowIntValue: unexpected column type %T", col)
}
