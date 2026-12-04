package api

import (
	"context"
	"database/sql"
	"io/fs"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// newDecimalImport is newChunkedImport with ingest.decimal_columns set.
func newDecimalImport(t *testing.T, decimalColumns ...string) *chunkedImport {
	t.Helper()
	setVar(t, &importGroupBudgetOverride, 0)
	dir := t.TempDir()
	backend, err := storage.NewLocalBackend(dir, zerolog.Nop())
	require.NoError(t, err)
	buf := ingest.NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 2, FlushQueueSize: 8, ShardCount: 2, DataPageVersion: "2.0",
		DecimalColumns: decimalColumns,
	}, backend, zerolog.Nop())
	t.Cleanup(func() { buf.Close() })
	h := NewImportHandler(zerolog.Nop())
	h.SetArrowBuffer(buf)
	return &chunkedImport{app: importApp(t, h), buf: buf, dir: dir}
}

// storedFiles flushes and returns every stored Parquet file of the import,
// relative to its storage root.
func (ci *chunkedImport) storedFiles(t *testing.T) []string {
	t.Helper()
	require.NoError(t, ci.buf.FlushAllAndWait(context.Background()))
	var out []string
	require.NoError(t, filepath.WalkDir(ci.dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".parquet") || strings.Contains(p, "_schema") {
			return err
		}
		rel, _ := filepath.Rel(ci.dir, p)
		out = append(out, rel)
		return nil
	}))
	return out
}

// storedValues reads column name of every stored file with DuckDB, as the
// query engine reads them, and returns its type and values as text, in
// time order.
func (ci *chunkedImport) storedValues(t *testing.T, name string) (string, []string) {
	t.Helper()
	files := ci.storedFiles(t)
	require.NotEmpty(t, files)
	db, err := sql.Open("duckdb", "")
	require.NoError(t, err)
	defer db.Close()
	db.SetMaxOpenConns(1)
	_, err = db.Exec("SET TimeZone='UTC'") // as every Arc DuckDB is pinned
	require.NoError(t, err)
	var paths []string
	for _, f := range files {
		paths = append(paths, "'"+filepath.Join(ci.dir, f)+"'")
	}
	src := "read_parquet([" + strings.Join(paths, ",") + "], union_by_name=true)"
	var typ string
	require.NoError(t, db.QueryRow("SELECT typeof("+name+") FROM "+src+" LIMIT 1").Scan(&typ))
	rows, err := db.Query("SELECT CAST(" + name + " AS VARCHAR) FROM " + src + " ORDER BY time")
	require.NoError(t, err)
	defer rows.Close()
	var vals []string
	for rows.Next() {
		var v sql.NullString
		require.NoError(t, rows.Scan(&v))
		if v.Valid {
			vals = append(vals, v.String)
		} else {
			vals = append(vals, "NULL")
		}
	}
	return typ, vals
}

// A Parquet DATE column can be the time column (#2012): it imports as
// midnight UTC of each day, into that day's partition. It used to refuse the
// file with "unsupported time column arrow type date32".
func TestParquetImportDateTimeColumn2012(t *testing.T) {
	ci := newChunkedImport(t, 1000)
	data := duckdbParquet(t, "SELECT DATE '1998-09-02' + i::INT AS day, i AS k FROM range(3) t(i)", "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&time_column=day", data)
	require.Equal(t, http.StatusOK, status, body)
	files := ci.storedFiles(t)
	require.Len(t, files, 3, "one partition per day")
	for _, day := range []string{"1998/09/02/00", "1998/09/03/00", "1998/09/04/00"} {
		found := false
		for _, f := range files {
			found = found || strings.Contains(filepath.ToSlash(f), "d/m/"+day+"/")
		}
		require.True(t, found, "no file in %s: %v", day, files)
	}
	typ, vals := ci.storedValues(t, "time")
	require.Equal(t, "TIMESTAMP WITH TIME ZONE", typ)
	require.Equal(t, []string{"1998-09-02 00:00:00+00", "1998-09-03 00:00:00+00", "1998-09-04 00:00:00+00"}, vals)
}

// A DATE64 time column (milliseconds of a whole day) imports the same way.
func TestParquetImportDate64TimeColumn2012(t *testing.T) {
	ci := newChunkedImport(t, 1000)
	pool := memory.NewGoAllocator()
	db := array.NewDate64Builder(pool)
	db.Append(arrow.Date64(904_694_400_000)) // 1998-09-02
	kb := array.NewInt64Builder(pool)
	kb.Append(1)
	schema := arrow.NewSchema([]arrow.Field{{Name: "time", Type: arrow.FixedWidthTypes.Date64}, {Name: "k", Type: arrow.PrimitiveTypes.Int64}}, nil)
	rec := array.NewRecord(schema, []arrow.Array{db.NewArray(), kb.NewArray()}, 1)
	defer rec.Release()
	data := arrowParquet(t, rec)
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", data)
	require.Equal(t, http.StatusOK, status, body)
	_, vals := ci.storedValues(t, "time")
	require.Equal(t, []string{"1998-09-02 00:00:00+00"}, vals)
}

// A DATE value column is still refused (storing DATE values waits for the
// guards of #2013), with an error that says so, before anything is written.
func TestParquetImportDateValueColumnRefused2012(t *testing.T) {
	ci := newChunkedImport(t, 1000)
	data := duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, DATE '1998-09-02' AS shipdate, 1 AS k", "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", data)
	require.Equal(t, http.StatusUnprocessableEntity, status, body)
	require.Contains(t, body["error"], `unsupported parquet column "shipdate": DATE columns cannot be imported yet, except as the time column`)
	require.Empty(t, ci.storedFiles(t))
}

// A column ingest.decimal_columns declares is imported at its spec (#2013),
// as line protocol writes it, whatever numeric type the file holds it in.
// It used to be imported as DOUBLE, and DuckDB then read the whole column as
// DOUBLE, line-protocol rows included.
func TestParquetImportHonoursDecimalColumns2013(t *testing.T) {
	ci := newDecimalImport(t, "m:price=15,2")
	data := duckdbParquet(t, `SELECT TIMESTAMP '2026-01-01 00:00:00' + INTERVAL (i) MINUTE AS time,
		CASE i WHEN 0 THEN 22225.35::DECIMAL(15,2) WHEN 1 THEN 20326.35::DECIMAL(15,2) ELSE NULL END AS price,
		12.3400::DECIMAL(10,4) AS narrower, 7 AS whole, 0.5::DOUBLE AS dbl, 1.25::DECIMAL(15,2) AS plain
		FROM range(3) t(i)`, "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", data)
	require.Equal(t, http.StatusOK, status, body)
	typ, vals := ci.storedValues(t, "price")
	require.Equal(t, "DECIMAL(15,2)", typ)
	require.Equal(t, []string{"22225.35", "20326.35", "NULL"}, vals)
	// A column without a spec keeps today's import type.
	typ, _ = ci.storedValues(t, "plain")
	require.Equal(t, "DOUBLE", typ)
}

// Every source type a configured column can come in converts to the spec:
// a DECIMAL of another scale (rescaled without loss), integers and floats.
func TestParquetImportDecimalColumnsFromOtherTypes2013(t *testing.T) {
	ci := newDecimalImport(t, "m:a=15,2;b=15,2;c=15,2")
	data := duckdbParquet(t, `SELECT TIMESTAMP '2026-01-01' AS time, 12.3400::DECIMAL(10,4) AS a, 7 AS b, 0.5::DOUBLE AS c`, "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", data)
	require.Equal(t, http.StatusOK, status, body)
	for col, want := range map[string]string{"a": "12.34", "b": "7.00", "c": "0.50"} {
		typ, vals := ci.storedValues(t, col)
		require.Equal(t, "DECIMAL(15,2)", typ, col)
		require.Equal(t, []string{want}, vals, col)
	}
}

// A value the spec cannot hold refuses the import with 400 before anything
// is written, even when it is in a later batch than rows that fit.
func TestParquetImportDecimalColumnsRefusesValuesThatDoNotFit2013(t *testing.T) {
	setVar(t, &parquetBatchRows, 2)
	for name, sel := range map[string]string{
		"lost decimal places":        "CASE WHEN i = 4 THEN 1.2345 ELSE 1.25 END::DECIMAL(10,4)",
		"too many digits":            "CASE WHEN i = 4 THEN 12345678901234.00 ELSE 1.00 END::DECIMAL(18,2)",
		"not a number":               "CASE WHEN i = 4 THEN 'x' ELSE '1.5' END",
		"a timestamp":                "TIMESTAMP '2020-01-01'",
		"NaN":                        "CASE WHEN i = 4 THEN 'NaN'::DOUBLE ELSE 1.5 END",
		"infinity":                   "CASE WHEN i = 4 THEN 'inf'::DOUBLE ELSE 1.5 END",
		"string inf":                 "CASE WHEN i = 4 THEN 'inf' ELSE '1.5' END",
		"string -Infinity":           "CASE WHEN i = 4 THEN '-Infinity' ELSE '1.5' END",
		"string NaN":                 "CASE WHEN i = 4 THEN 'NaN' ELSE '1.5' END",
		"scale raised past 127 bits": "CASE WHEN i = 4 THEN 90000000000000000000000000000000000000 ELSE 1 END::DECIMAL(38,0)",
	} {
		t.Run(name, func(t *testing.T) {
			ci := newDecimalImport(t, "m:price=15,2")
			data := duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01 00:00:00' + INTERVAL (i) HOUR AS time, "+sel+" AS price FROM range(5) t(i)", "")
			status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", data)
			require.Equal(t, http.StatusBadRequest, status, body)
			require.Contains(t, body["error"], `column "price" is configured as DECIMAL(15,2) (ingest.decimal_columns or ingest.default_decimal_columns)`)
			require.Empty(t, ci.storedFiles(t))
		})
	}
}

// ingest.default_decimal_columns applies to the import of a measurement
// without its own ingest.decimal_columns entry, as it does to line protocol.
func TestParquetImportHonoursDefaultDecimalColumns2013(t *testing.T) {
	setVar(t, &importGroupBudgetOverride, 0)
	dir := t.TempDir()
	backend, err := storage.NewLocalBackend(dir, zerolog.Nop())
	require.NoError(t, err)
	buf := ingest.NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 2, FlushQueueSize: 8, ShardCount: 2, DataPageVersion: "2.0",
		DecimalColumns: []string{"other:price=10,1"}, DefaultDecimalColumns: "price=15,2",
	}, backend, zerolog.Nop())
	t.Cleanup(func() { buf.Close() })
	h := NewImportHandler(zerolog.Nop())
	h.SetArrowBuffer(buf)
	ci := &chunkedImport{app: importApp(t, h), buf: buf, dir: dir}
	data := duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, 12.5::DOUBLE AS price", "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", data)
	require.Equal(t, http.StatusOK, status, body)
	typ, vals := ci.storedValues(t, "price")
	require.Equal(t, "DECIMAL(15,2)", typ)
	require.Equal(t, []string{"12.50"}, vals)
}

// A spec naming the time column does not apply to it: the time column is
// always stored as the timestamp.
func TestParquetImportDecimalSpecSkipsTimeColumn2013(t *testing.T) {
	ci := newDecimalImport(t, "m:ts=15,2;price=15,2")
	data := duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS ts, 1.5::DOUBLE AS price", "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&time_column=ts", data)
	require.Equal(t, http.StatusOK, status, body)
	typ, _ := ci.storedValues(t, "time")
	require.Equal(t, "TIMESTAMP WITH TIME ZONE", typ)
	typ, _ = ci.storedValues(t, "price")
	require.Equal(t, "DECIMAL(15,2)", typ)
}

// arrowParquet writes rec with pqarrow (with its ARROW:schema).
func arrowParquet(t *testing.T, rec arrow.RecordBatch) []byte {
	t.Helper()
	p := filepath.Join(t.TempDir(), "a.parquet")
	f, err := os.Create(p)
	require.NoError(t, err)
	w, err := pqarrow.NewFileWriter(rec.Schema(), f, nil, pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	data, err := os.ReadFile(p)
	require.NoError(t, err)
	return data
}
