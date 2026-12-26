package api

import (
	"bytes"
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	_ "github.com/duckdb/duckdb-go/v2"
	"github.com/stretchr/testify/require"
)

// The adversarial review's continuous-query source: fields "time\x00x" and
// "a\x00b", and a tag "host\x00x" beside "host". DuckDB returns the result
// names cut at the NUL, so a CQ over it saw a second "time" and a second
// "host" and kept the later of each: the run "completed" with the real host
// values replaced. It now fails, naming the duplicate.
func TestCQRunFailsOnDuplicateResultColumns(t *testing.T) {
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "time", Type: arrow.FixedWidthTypes.Timestamp_us},
		{Name: "host", Type: arrow.BinaryTypes.String},
		{Name: "host\x00x", Type: arrow.BinaryTypes.String},
		{Name: "time\x00x", Type: arrow.PrimitiveTypes.Int64},
		{Name: "a\x00b", Type: arrow.PrimitiveTypes.Int64},
		{Name: "v", Type: arrow.PrimitiveTypes.Int64},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	for i := 0; i < 3; i++ {
		b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(1761386400000000 + int64(i)))
		b.Field(1).(*array.StringBuilder).Append([]string{"h0", "h1", "h2"}[i])
		b.Field(2).(*array.StringBuilder).Append("z")
		b.Field(3).(*array.Int64Builder).Append(int64(1000 + i))
		b.Field(4).(*array.Int64Builder).Append(int64(10 + i))
		b.Field(5).(*array.Int64Builder).Append(int64(i))
	}
	rec := b.NewRecord()
	defer rec.Release()
	path := filepath.Join(t.TempDir(), "cqsrc.parquet")
	var buf bytes.Buffer
	w, err := pqarrow.NewFileWriter(sc, &buf, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	require.NoError(t, os.WriteFile(path, buf.Bytes(), 0o600))

	db, err := sql.Open("duckdb", "")
	require.NoError(t, err)
	defer db.Close()
	src := "read_parquet('" + strings.ReplaceAll(path, "'", "''") + "', union_by_name=true)"

	rows, err := db.Query("SELECT * FROM " + src)
	require.NoError(t, err)
	cols, err := rows.Columns()
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"time", "host", "host", "time", "a", "v"}, cols, "DuckDB cuts names at the NUL")
	_, err = scanCQRecords(rows)
	rows.Close()
	require.Error(t, err)
	require.Regexp(t, `more than one column named "(time|host)"`, err.Error())

	// Aliasing the columns explicitly, as the error says, runs.
	rows, err = db.Query("SELECT time, host, v FROM " + src)
	require.NoError(t, err)
	defer rows.Close()
	records, err := scanCQRecords(rows)
	require.NoError(t, err)
	require.Len(t, records, 3)
	require.Equal(t, "h0", records[0]["host"])

	// A literal duplicate alias is refused the same way, instead of the
	// later column silently replacing the earlier one.
	dup, err := db.QueryContext(context.Background(), "SELECT 1 AS x, 2 AS x")
	require.NoError(t, err)
	defer dup.Close()
	_, err = scanCQRecords(dup)
	require.ErrorContains(t, err, `more than one column named "x"`)
}
