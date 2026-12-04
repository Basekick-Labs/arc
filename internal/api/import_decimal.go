package api

import (
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/gofiber/fiber/v2"
)

// Parquet import of the columns ingest.decimal_columns declares (#2013).
//
// A measurement whose column is configured as DECIMAL(p,s) gets DECIMAL(p,s)
// from line protocol and MessagePack. Before this, a Parquet import of the
// same column wrote DOUBLE, and DuckDB reads a column that is DECIMAL in some
// files and DOUBLE in others as DOUBLE: every row of the column, the ones line
// protocol wrote included, read as DOUBLE from then on, and compaction made
// it permanent. The import now converts such a column to the configured spec,
// as line protocol does, before arrowColumnToTyped is reached; the columns
// without a spec take arrowColumnToTyped unchanged.
//
// Every value is checked in the import's validation pass, so a value that
// does not fit the spec refuses the import with 400 before anything is
// written.

// importDecimalSpecs is the configured decimal spec of each column of the
// file that has one, the time column excepted (it is always a timestamp).
// nil when no column of the file is configured.
func importDecimalSpecs(sc *arrow.Schema, timeColumn string, specs map[string]config.DecimalSpec) map[string]config.DecimalSpec {
	if len(specs) == 0 {
		return nil
	}
	var out map[string]config.DecimalSpec
	for _, f := range sc.Fields() {
		if f.Name == timeColumn {
			continue
		}
		if spec, ok := specs[f.Name]; ok {
			if out == nil {
				out = make(map[string]config.DecimalSpec)
			}
			out[f.Name] = spec
		}
	}
	return out
}

// decimalImportError is the refusal of a configured decimal column: a 400,
// raised by the validation pass before anything is written.
func decimalImportError(name string, spec config.DecimalSpec, err error) *importError {
	return &importError{
		StatusCode: fiber.StatusBadRequest,
		Message: fmt.Sprintf("column %q is configured as DECIMAL(%d,%d) (ingest.decimal_columns or ingest.default_decimal_columns) and cannot hold the file's values",
			name, spec.Precision, spec.Scale),
		Err: err,
	}
}

// decimalColumnToTyped converts a column configured as DECIMAL(p,s) to
// decimal128 values at that spec. A DECIMAL column is rescaled without loss
// or refused; integers, floats and decimal strings convert as line protocol
// converts them (convertToDecimal128Slice), rounding to the scale as it
// does; NaN, infinities and values over the precision are refused. Any other
// type is refused: it
// would put a second, unrelated type in the column.
func decimalColumnToTyped(col *arrow.Column, spec config.DecimalSpec) ([]decimal128.Num, []bool, error) {
	if col == nil || col.Data() == nil {
		return nil, nil, fmt.Errorf("column or column data is nil")
	}
	length := col.Len()
	res := make([]decimal128.Num, length)
	var validity []bool
	if col.Data().NullN() > 0 {
		validity = make([]bool, length)
	}
	p, s := spec.Precision, spec.Scale
	idx := 0
	for _, chunk := range col.Data().Chunks() {
		for i := 0; i < chunk.Len(); i, idx = i+1, idx+1 {
			if chunk.IsNull(i) {
				continue
			}
			if validity != nil {
				validity[idx] = true
			}
			var (
				num decimal128.Num
				err error
			)
			switch a := chunk.(type) {
			case *array.Decimal128:
				from := a.DataType().(*arrow.Decimal128Type).Scale
				// Raising the scale must fit before Rescale is called: Rescale
				// panics, rather than erroring, when the scaled value needs more
				// than 127 bits.
				if s > from && (p-(s-from) < 1 || !a.Value(i).FitsInPrecision(p-(s-from))) && a.Value(i) != (decimal128.Num{}) {
					err = fmt.Errorf("%s has more than %d digits", a.Value(i).ToString(from), p)
					break
				}
				num, err = a.Value(i).Rescale(from, s)
				if err != nil {
					err = fmt.Errorf("%s has more than %d decimal places", a.Value(i).ToString(from), s)
				} else if !num.FitsInPrecision(p) {
					err = fmt.Errorf("%s has more than %d digits", a.Value(i).ToString(from), p)
				}
			case *array.Int64:
				num, err = decimal128.FromString(strconv.FormatInt(a.Value(i), 10), p, s)
			case *array.Int32:
				num, err = decimal128.FromString(strconv.FormatInt(int64(a.Value(i)), 10), p, s)
			case *array.Int16:
				num, err = decimal128.FromString(strconv.FormatInt(int64(a.Value(i)), 10), p, s)
			case *array.Int8:
				num, err = decimal128.FromString(strconv.FormatInt(int64(a.Value(i)), 10), p, s)
			case *array.Uint64:
				num, err = decimal128.FromString(strconv.FormatUint(a.Value(i), 10), p, s)
			case *array.Uint32:
				num, err = decimal128.FromString(strconv.FormatUint(uint64(a.Value(i)), 10), p, s)
			case *array.Uint16:
				num, err = decimal128.FromString(strconv.FormatUint(uint64(a.Value(i)), 10), p, s)
			case *array.Uint8:
				num, err = decimal128.FromString(strconv.FormatUint(uint64(a.Value(i)), 10), p, s)
			case *array.Float64:
				num, err = decimalFromFloat(a.Value(i), p, s)
			case *array.Float32:
				num, err = decimalFromFloat(float64(a.Value(i)), p, s)
			case *array.String:
				num, err = decimalFromString(a.Value(i), p, s)
			case *array.LargeString:
				num, err = decimalFromString(a.Value(i), p, s)
			default:
				return nil, nil, fmt.Errorf("a %s column cannot be stored as DECIMAL(%d,%d)", chunk.DataType(), p, s)
			}
			if err == nil && !num.FitsInPrecision(p) {
				err = fmt.Errorf("%s has more than %d digits", num.ToString(s), p)
			}
			if err != nil {
				return nil, nil, fmt.Errorf("row %d: %w", idx+1, err)
			}
			res[idx] = num
		}
	}
	return res, validity, nil
}

// decimalFromFloat is decimal128.FromFloat64, which returns a garbage value
// and no error for NaN; NaN is refused like a value that does not fit.
func decimalFromFloat(f float64, p, s int32) (decimal128.Num, error) {
	if math.IsNaN(f) {
		return decimal128.Num{}, fmt.Errorf("NaN cannot be stored as a decimal")
	}
	return decimal128.FromFloat64(f, p, s)
}

// decimalFromString is decimal128.FromString, which panics on "inf" and
// "Infinity" (it parses them with big.Float and takes the nil Int); those and
// "NaN" are refused like a value that does not fit. The recover is a
// backstop: a library panic on a value is that value's 400, not a 500.
func decimalFromString(v string, p, s int32) (num decimal128.Num, err error) {
	if f, perr := strconv.ParseFloat(strings.TrimSpace(v), 64); perr == nil && (math.IsInf(f, 0) || math.IsNaN(f)) {
		return decimal128.Num{}, fmt.Errorf("%q cannot be stored as a decimal", v)
	}
	defer func() {
		if r := recover(); r != nil {
			num, err = decimal128.Num{}, fmt.Errorf("%q cannot be stored as a decimal", v)
		}
	}()
	return decimal128.FromString(v, p, s)
}

// dateValueColumnError refuses a DATE value column (#2012). Only a DATE time
// column can be imported for now: storing DATE values needs the guards that
// keep a column from holding a date in one file and a number in another,
// which DuckDB cannot read together.
func dateValueColumnError(sc *arrow.Schema, timeColumn string) *importError {
	for _, f := range sc.Fields() {
		if f.Name == timeColumn {
			continue
		}
		switch f.Type.ID() {
		case arrow.DATE32, arrow.DATE64:
			return &importError{
				StatusCode: fiber.StatusUnprocessableEntity,
				Message:    fmt.Sprintf("unsupported parquet column %q: DATE columns cannot be imported yet, except as the time column", f.Name),
			}
		}
	}
	return nil
}
