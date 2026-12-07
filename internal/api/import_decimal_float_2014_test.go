package api

import (
	"bytes"
	"encoding/binary"
	"net/http"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/stretchr/testify/require"
)

// A DECIMAL column without an ingest.decimal_columns spec is stored as the
// DOUBLE nearest to each value (#2014). It used to be stored one ulp off:
// 22225.35 read back as 22225.350000000002.
func TestParquetImportDecimalAsNearestDouble2014(t *testing.T) {
	ci := newChunkedImport(t, 1000)
	data := duckdbParquet(t, `SELECT TIMESTAMP '2026-01-01 00:00:00' + INTERVAL (i) MINUTE AS time,
		[22225.35, 20326.35, 11540.05, -11540.05][i + 1]::DECIMAL(18,2) AS price
		FROM range(4) t(i)`, "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", data)
	require.Equal(t, http.StatusOK, status, body)
	typ, vals := ci.storedValues(t, "price")
	require.Equal(t, "DOUBLE", typ)
	require.Equal(t, []string{"22225.35", "20326.35", "11540.05", "-11540.05"}, vals)
}

// A Parquet file can declare a DECIMAL scale decimal128 cannot handle
// (pqarrow checks a decimal's precision, not its scale); converting its
// values panicked. The import is refused with a 422 before anything is
// written, also when the first batch holds only NULLs, so no rows are
// stored ahead of the failure. A column ingest.decimal_columns declares is
// refused the same way: its rescale panicked on such a scale too.
func TestParquetImportDecimalScaleOutOfRangeRefused2014(t *testing.T) {
	t.Run("no decimal spec", func(t *testing.T) {
		testDecimalScaleOutOfRangeRefused(t, newChunkedImport(t, 1000))
	})
	t.Run("ingest.decimal_columns", func(t *testing.T) {
		testDecimalScaleOutOfRangeRefused(t, newDecimalImport(t, "m:price=15,2"))
	})
}

func testDecimalScaleOutOfRangeRefused(t *testing.T, ci *chunkedImport) {
	mem := memory.NewGoAllocator()
	// The writers refuse a scale past the precision, so the file is written
	// at scale 2 and its footer patched to 50.
	dt := &arrow.Decimal128Type{Precision: 9, Scale: 2}
	schema := arrow.NewSchema([]arrow.Field{
		{Name: "time", Type: arrow.FixedWidthTypes.Timestamp_us},
		{Name: "price", Type: dt, Nullable: true},
	}, nil)
	const rows = 5000
	tb := array.NewTimestampBuilder(mem, arrow.FixedWidthTypes.Timestamp_us.(*arrow.TimestampType))
	db := array.NewDecimal128Builder(mem, dt)
	for i := 0; i < rows; i++ {
		tb.Append(arrow.Timestamp(1767225600000000 + int64(i)*1000000))
		if i == rows-1 {
			db.Append(decimal128.FromI64(12345))
		} else {
			db.AppendNull()
		}
	}
	tcol, dcol := tb.NewArray(), db.NewArray()
	tb.Release()
	db.Release()
	rec := array.NewRecordBatch(schema, []arrow.Array{tcol, dcol}, rows)
	tcol.Release()
	dcol.Release()
	defer rec.Release()

	data := withDecimalScaleInFooter(t, arrowParquet(t, rec), 2, 50)

	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", data)
	require.Equal(t, http.StatusUnprocessableEntity, status, body)
	require.Contains(t, body["error"], `unsupported parquet column "price": decimal scale 50 is outside the supported range`)
	require.Empty(t, ci.storedFiles(t))
}

// withDecimalScaleInFooter rewrites a DECIMAL(9, from) column's scale to the
// given one in a Parquet footer. Thrift compact encodes the schema element's
// scale and precision (fields 7 and 8) and the DecimalType logical type's
// (fields 1 and 2) as consecutive i32 fields, each a 0x15 header and a
// one-byte zigzag varint for these values, so the rewrite keeps the length.
// It checks that pqarrow now reads the patched scale.
func withDecimalScaleInFooter(t *testing.T, data []byte, from, to int32) []byte {
	t.Helper()
	require.Less(t, to, int32(64))
	n := len(data)
	footerLen := int(binary.LittleEndian.Uint32(data[n-8 : n-4]))
	start := n - 8 - footerLen
	old := []byte{0x15, byte(from << 1), 0x15, byte(9 << 1)}
	repl := []byte{0x15, byte(to << 1), 0x15, byte(9 << 1)}
	out := append([]byte(nil), data...)
	footer := out[start : n-8]
	require.Positive(t, bytes.Count(footer, old), "decimal scale pattern not found in the footer")
	copy(footer, bytes.ReplaceAll(footer, old, repl))

	rdr, err := file.NewParquetReader(bytes.NewReader(out))
	require.NoError(t, err)
	defer rdr.Close()
	fr, err := pqarrow.NewFileReader(rdr, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)
	sc, err := fr.Schema()
	require.NoError(t, err)
	idx := sc.FieldIndices("price")
	require.Len(t, idx, 1)
	got, ok := sc.Field(idx[0]).Type.(*arrow.Decimal128Type)
	require.True(t, ok, "price read back as %s", sc.Field(idx[0]).Type)
	require.Equal(t, to, got.Scale)
	return out
}
