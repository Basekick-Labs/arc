package arcxrouter

// No build tag: plain Go, so the type map is compiled and tested by the default
// build, which never links the arcx engine.

import (
	"fmt"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
)

// clientArrowType is the Arrow type Arc's DuckDB path sends a client for a result
// column DuckDB types as duck (database/sql's DatabaseTypeName, the only type the
// shadow oracle sees). ok is false for a type this map does not know: nested types,
// ENUM, INTERVAL, UUID, TIMETZ and the rest are not checked.
//
// It is DuckDB 1.5.6's Arrow export, with two things Arc does to it:
//   - TIMESTAMPTZ carries the session time zone, which Arc pins to UTC
//     (database.New: SET GLOBAL TimeZone='UTC').
//   - A decimal is sent as int64 (scale 0) or float64 (api.normalizeDecimalSchema),
//     and HUGEINT, which DuckDB exports as decimal(38,0), is one of them: an integer
//     sum is int64 on both paths. Under `x-arc-decimals: exact` the DuckDB Arrow path
//     keeps a decimal wider than 18 digits, and arcx still sends int64. The oracle
//     cannot see the request's decimal mode, so that difference is accepted here.
func clientArrowType(duck string) (arrow.DataType, bool) {
	switch duck {
	case "BOOLEAN":
		return arrow.FixedWidthTypes.Boolean, true
	case "TINYINT":
		return arrow.PrimitiveTypes.Int8, true
	case "SMALLINT":
		return arrow.PrimitiveTypes.Int16, true
	case "INTEGER":
		return arrow.PrimitiveTypes.Int32, true
	case "BIGINT", "HUGEINT":
		return arrow.PrimitiveTypes.Int64, true
	case "UTINYINT":
		return arrow.PrimitiveTypes.Uint8, true
	case "USMALLINT":
		return arrow.PrimitiveTypes.Uint16, true
	case "UINTEGER":
		return arrow.PrimitiveTypes.Uint32, true
	case "UBIGINT":
		return arrow.PrimitiveTypes.Uint64, true
	case "FLOAT":
		return arrow.PrimitiveTypes.Float32, true
	case "DOUBLE":
		return arrow.PrimitiveTypes.Float64, true
	case "VARCHAR":
		return arrow.BinaryTypes.String, true
	case "BLOB":
		return arrow.BinaryTypes.Binary, true
	case "DATE":
		return arrow.FixedWidthTypes.Date32, true
	case "TIME":
		return arrow.FixedWidthTypes.Time64us, true
	case "TIMESTAMP_S":
		return &arrow.TimestampType{Unit: arrow.Second}, true
	case "TIMESTAMP_MS":
		return &arrow.TimestampType{Unit: arrow.Millisecond}, true
	case "TIMESTAMP":
		return &arrow.TimestampType{Unit: arrow.Microsecond}, true
	case "TIMESTAMP_NS":
		return &arrow.TimestampType{Unit: arrow.Nanosecond}, true
	case "TIMESTAMPTZ":
		return &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, true
	}
	if scale, ok := decimalScale(duck); ok {
		if scale == 0 {
			return arrow.PrimitiveTypes.Int64, true
		}
		return arrow.PrimitiveTypes.Float64, true
	}
	return nil, false
}

// decimalScale reads the scale of DuckDB's `DECIMAL(w,s)` type name.
func decimalScale(duck string) (int, bool) {
	inner, ok := strings.CutPrefix(duck, "DECIMAL(")
	if !ok {
		return 0, false
	}
	inner, ok = strings.CutSuffix(inner, ")")
	if !ok {
		return 0, false
	}
	w, s, ok := strings.Cut(inner, ",")
	if !ok {
		return 0, false
	}
	if _, err := strconv.Atoi(w); err != nil {
		return 0, false
	}
	scale, err := strconv.Atoi(s)
	if err != nil || scale < 0 {
		return 0, false
	}
	return scale, true
}

// resultTypeDiff compares each result column's DELIVERED type, the Arrow type the
// client receives, on both sides ("" = same): arcx's result as served (engineStream)
// against the type Arc's DuckDB path sends for DuckDB's result type, after Arc's own
// normalization (clientArrowType). The engine's raw type is not compared: a decimal
// precision or scale Arc's decimal rule turns into int64 or float64 on both paths is
// no difference a client sees. The values comparators cannot see
// a type: a TIMESTAMPTZ and a naive TIMESTAMP bucket scan to the same time.Time, an
// INTEGER and a BIGINT to the same int64 (bn-1b, finding 4: a zoned bucket served
// where DuckDB answers a naive one went unseen). Column nullability is not compared:
// the served schema marks every column nullable, as DuckDB's Arrow export does
// (columnRelabel.delivered). A column whose DuckDB type the map does not know is not checked; a
// gap in this map is never the mismatch alarm.
//
// The message names the position and the two types, never a column name (an alias
// is user text) or a nested type's field names.
func resultTypeDiff(duckTypes []string, schema *arrow.Schema) string {
	if len(duckTypes) != schema.NumFields() {
		return "" // the cell comparators report the arity difference
	}
	for i, duck := range duckTypes {
		want, ok := clientArrowType(duck)
		if !ok {
			continue
		}
		got := schema.Field(i).Type
		if !arrow.TypeEqual(got, want) {
			return fmt.Sprintf("result column %d type differs (arcx %s, DuckDB %s)", i, arrowTypeLabel(got), duck)
		}
	}
	return ""
}

// arrowTypeLabel names an arcx column type for a shadow log: the full type for a
// flat one (a timestamp with its unit and zone, a decimal with its precision), the
// type's kind for a nested one, whose rendering carries field names.
func arrowTypeLabel(dt arrow.DataType) string {
	if _, nested := dt.(arrow.NestedType); nested {
		return dt.Name()
	}
	return dt.String()
}
