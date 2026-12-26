package fieldschema

import (
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
)

// TIME and the unsigned integers are named as DuckDB names them, not by
// their Arrow names.
func TestDuckDBTypeNameTimeAndUnsigned(t *testing.T) {
	for typ, want := range map[arrow.DataType]string{
		arrow.FixedWidthTypes.Time64us: "TIME", arrow.FixedWidthTypes.Time32ms: "TIME", arrow.FixedWidthTypes.Time64ns: "TIME_NS",
		arrow.PrimitiveTypes.Uint8: "UTINYINT", arrow.PrimitiveTypes.Uint16: "USMALLINT",
		arrow.PrimitiveTypes.Uint32: "UINTEGER", arrow.PrimitiveTypes.Uint64: "UBIGINT",
	} {
		if got := DuckDBTypeName(typ); got != want {
			t.Errorf("%v = %q, want %q", typ, got, want)
		}
	}
}
