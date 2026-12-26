package arcxrouter

import (
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
)

func typesSchema(types ...arrow.DataType) *arrow.Schema {
	fields := make([]arrow.Field, len(types))
	for i, dt := range types {
		fields[i] = arrow.Field{Name: "c", Type: dt, Nullable: true}
	}
	return arrow.NewSchema(fields, nil)
}

// bn-1b (c): the shadow compares each column's Arrow type with the one Arc's DuckDB
// path sends, which the value comparators cannot see.
func TestResultTypeDiff(t *testing.T) {
	utc := &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}
	naive := &arrow.TimestampType{Unit: arrow.Microsecond}
	for _, c := range []struct {
		name   string
		duck   []string
		arcx   []arrow.DataType
		differ bool
	}{
		{"bucket and count", []string{"TIMESTAMPTZ", "BIGINT"}, []arrow.DataType{utc, arrow.PrimitiveTypes.Int64}, false},
		// Finding 4: a zoned bucket where DuckDB's native date_trunc keeps a naive
		// column naive.
		{"zoned bucket, naive DuckDB", []string{"TIMESTAMP", "BIGINT"}, []arrow.DataType{utc, arrow.PrimitiveTypes.Int64}, true},
		{"naive bucket, zoned DuckDB", []string{"TIMESTAMPTZ"}, []arrow.DataType{naive}, true},
		{"naive both", []string{"TIMESTAMP"}, []arrow.DataType{naive}, false},
		// Arc pins DuckDB's session zone to UTC, so its export names UTC.
		{"another zone", []string{"TIMESTAMPTZ"}, []arrow.DataType{&arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "America/Chicago"}}, true},
		{"timestamp unit", []string{"TIMESTAMP_NS"}, []arrow.DataType{naive}, true},
		{"timestamp ns", []string{"TIMESTAMP_NS"}, []arrow.DataType{&arrow.TimestampType{Unit: arrow.Nanosecond}}, false},
		{"timestamp ms", []string{"TIMESTAMP_MS"}, []arrow.DataType{&arrow.TimestampType{Unit: arrow.Millisecond}}, false},
		{"timestamp s", []string{"TIMESTAMP_S"}, []arrow.DataType{&arrow.TimestampType{Unit: arrow.Second}}, false},
		// Width.
		{"int width", []string{"INTEGER"}, []arrow.DataType{arrow.PrimitiveTypes.Int64}, true},
		{"narrow ints", []string{"SMALLINT", "INTEGER", "USMALLINT", "UINTEGER"}, []arrow.DataType{
			arrow.PrimitiveTypes.Int16, arrow.PrimitiveTypes.Int32, arrow.PrimitiveTypes.Uint16, arrow.PrimitiveTypes.Uint32}, false},
		{"signedness", []string{"UINTEGER"}, []arrow.DataType{arrow.PrimitiveTypes.Int32}, true},
		{"float width", []string{"FLOAT"}, []arrow.DataType{arrow.PrimitiveTypes.Float64}, true},
		{"double", []string{"DOUBLE"}, []arrow.DataType{arrow.PrimitiveTypes.Float64}, false},
		{"text", []string{"VARCHAR"}, []arrow.DataType{arrow.BinaryTypes.String}, false},
		{"large text", []string{"VARCHAR"}, []arrow.DataType{arrow.BinaryTypes.LargeString}, true},
		{"boolean", []string{"BOOLEAN"}, []arrow.DataType{arrow.FixedWidthTypes.Boolean}, false},
		{"date", []string{"DATE"}, []arrow.DataType{arrow.FixedWidthTypes.Date32}, false},
		{"text for a number", []string{"BIGINT"}, []arrow.DataType{arrow.BinaryTypes.String}, true},
		// Arc's decimal contract: an integer sum (HUGEINT, exported as decimal(38,0))
		// and a scale-0 decimal go out as int64, any other decimal as float64.
		{"integer sum", []string{"HUGEINT"}, []arrow.DataType{arrow.PrimitiveTypes.Int64}, false},
		{"scale-0 decimal", []string{"DECIMAL(18,0)"}, []arrow.DataType{arrow.PrimitiveTypes.Int64}, false},
		{"scaled decimal", []string{"DECIMAL(18,3)"}, []arrow.DataType{arrow.PrimitiveTypes.Float64}, false},
		{"scaled decimal as int", []string{"DECIMAL(18,3)"}, []arrow.DataType{arrow.PrimitiveTypes.Int64}, true},
		{"raw decimal", []string{"DECIMAL(18,3)"}, []arrow.DataType{&arrow.Decimal128Type{Precision: 18, Scale: 3}}, true},
		// Not checked: types the map does not know, and a different arity (the cell
		// comparators report that).
		{"nested", []string{"VARCHAR[]"}, []arrow.DataType{arrow.BinaryTypes.String}, false},
		{"interval", []string{"INTERVAL"}, []arrow.DataType{arrow.PrimitiveTypes.Int64}, false},
		{"malformed decimal", []string{"DECIMAL(18)"}, []arrow.DataType{arrow.BinaryTypes.String}, false},
		{"arity", []string{"BIGINT", "BIGINT"}, []arrow.DataType{arrow.BinaryTypes.String}, false},
	} {
		diff := resultTypeDiff(c.duck, typesSchema(c.arcx...))
		if (diff != "") != c.differ {
			t.Errorf("%s: diff %q, want differ=%v", c.name, diff, c.differ)
		}
	}
}

// Nullability is not part of the comparison: DuckDB's Arrow export marks every
// column nullable, the engine a count non-nullable.
func TestResultTypeDiffIgnoresNullability(t *testing.T) {
	s := arrow.NewSchema([]arrow.Field{{Name: "count_star()", Type: arrow.PrimitiveTypes.Int64, Nullable: false}}, nil)
	if diff := resultTypeDiff([]string{"BIGINT"}, s); diff != "" {
		t.Fatalf("diff %q", diff)
	}
}

// The message names positions and types, never a column name or a nested type's
// field names (an alias or a field name is user text).
func TestResultTypeDiffWithholdsNames(t *testing.T) {
	s := arrow.NewSchema([]arrow.Field{
		{Name: "secret_alias", Type: arrow.StructOf(arrow.Field{Name: "secret_field", Type: arrow.PrimitiveTypes.Int64})},
	}, nil)
	diff := resultTypeDiff([]string{"BIGINT"}, s)
	if diff == "" || strings.Contains(diff, "secret") {
		t.Fatalf("diff %q", diff)
	}
}
