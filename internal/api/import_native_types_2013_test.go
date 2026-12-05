package api

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// newNativeImport is newChunkedImport with the field schema registry that
// types=native needs (#2013), over storage root dir ("" for a new one): a
// second call on the same dir is a restart, with nothing in memory.
func newNativeImport(t *testing.T, dir string, opts ...func(*ImportHandler)) *chunkedImport {
	t.Helper()
	setVar(t, &importGroupBudgetOverride, 0)
	if dir == "" {
		dir = t.TempDir()
	}
	backend, err := storage.NewLocalBackend(dir, zerolog.Nop())
	require.NoError(t, err)
	buf := ingest.NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 2, FlushQueueSize: 8, ShardCount: 2, DataPageVersion: "2.0",
	}, backend, zerolog.Nop())
	reg := fieldschema.New(backend, nil, fieldschema.Options{Enabled: true}, zerolog.Nop())
	buf.SetFieldSchema(reg)
	t.Cleanup(func() { buf.Close() })
	h := NewImportHandler(zerolog.Nop())
	h.SetArrowBuffer(buf)
	for _, o := range opts {
		o(h)
	}
	return &chunkedImport{app: importApp(t, h), buf: buf, dir: dir}
}

const nativeFileSQL = "SELECT TIMESTAMP '2026-01-01' + INTERVAL (i) HOUR AS time, DATE '1998-09-02' + i::INT AS shipdate, " +
	"TIMESTAMP '1998-09-02 10:30:00' + INTERVAL (i) DAY AS ts, TIMESTAMPTZ '1998-09-02 10:30:00+00' AS tz, i AS k FROM range(2) t(i)"

// The issue's question 1: with types=native, DATE and TIMESTAMP columns are
// stored as DATE and TIMESTAMP, so a date filter binds.
func TestParquetImportNativeTypes2013(t *testing.T) {
	ci := newNativeImport(t, "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, nativeFileSQL, ""))
	require.Equal(t, http.StatusOK, status, body)
	typ, vals := ci.storedValues(t, "shipdate")
	require.Equal(t, "DATE", typ)
	require.Equal(t, []string{"1998-09-02", "1998-09-03"}, vals)
	typ, vals = ci.storedValues(t, "ts")
	require.Equal(t, "TIMESTAMP", typ)
	require.Equal(t, []string{"1998-09-02 10:30:00", "1998-09-03 10:30:00"}, vals)
	typ, _ = ci.storedValues(t, "tz")
	require.Equal(t, "TIMESTAMP WITH TIME ZONE", typ)

	// The stored type wins afterwards: an import without types=native, and
	// one after a restart (nothing in memory), keep DATE and TIMESTAMP.
	status, body = ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", duckdbParquet(t,
		"SELECT TIMESTAMP '2026-01-01 05:00:00' AS time, DATE '1998-09-05' AS shipdate, TIMESTAMP '1998-09-05 00:00:00' AS ts, TIMESTAMPTZ '1998-09-05 00:00:00+00' AS tz, 9 AS k", ""))
	require.Equal(t, http.StatusOK, status, body)
	require.NoError(t, ci.buf.FlushAllAndWait(context.Background()))
	ci.buf.Close()
	ci2 := newNativeImport(t, ci.dir)
	status, body = ci2.post(t, "/api/v1/import/parquet?db=d&measurement=m", duckdbParquet(t,
		"SELECT TIMESTAMP '2026-01-01 06:00:00' AS time, DATE '1998-09-06' AS shipdate, TIMESTAMP '1998-09-06 00:00:00' AS ts, TIMESTAMPTZ '1998-09-06 00:00:00+00' AS tz, 10 AS k", ""))
	require.Equal(t, http.StatusOK, status, body)
	typ, vals = ci2.storedValues(t, "shipdate")
	require.Equal(t, "DATE", typ)
	require.Equal(t, []string{"1998-09-02", "1998-09-03", "1998-09-05", "1998-09-06"}, vals)
	typ, _ = ci2.storedValues(t, "ts")
	require.Equal(t, "TIMESTAMP", typ)
	for _, f := range ci2.storedFiles(t) {
		ft := parquetFieldTypes(t, ci2.dir, f)
		require.Equal(t, "date32", ft["shipdate"], f)
		require.Equal(t, "timestamp[us]", ft["ts"], f)
	}
}

// Without types=native nothing changes for a new measurement: TIMESTAMP and
// DATE are BIGINT epoch microseconds.
func TestParquetImportLegacyTypesStayDefault2013(t *testing.T) {
	ci := newNativeImport(t, "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", duckdbParquet(t, nativeFileSQL, ""))
	require.Equal(t, http.StatusOK, status, body)
	for _, c := range []string{"shipdate", "ts", "tz"} {
		typ, _ := ci.storedValues(t, c)
		require.Equal(t, "BIGINT", typ, c)
	}
	// A later types=native import cannot change a stored BIGINT column.
	status, body = ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, nativeFileSQL, ""))
	require.Equal(t, http.StatusConflict, status, body)
	require.Contains(t, body["error"], `column "shipdate" is stored as BIGINT`)
}

// A types=native import records its column types before it writes a row:
// a restart before any of its rows is flushed (a crash, then WAL replay or
// another import) still writes the column as DATE, never as BIGINT beside it.
func TestNativeDeclarationIsDurable2013(t *testing.T) {
	ci := newNativeImport(t, "")
	require.NoError(t, ci.buf.DeclareNativeColumns(context.Background(), "d", "m", parquetTemporalColumns(
		mustParquetSchema(t, duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, DATE '1998-09-02' AS shipdate", "")), "time")))
	ci.buf.Close()
	ci2 := newNativeImport(t, ci.dir)
	status, body := ci2.post(t, "/api/v1/import/parquet?db=d&measurement=m", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, DATE '1998-09-02' AS shipdate", ""))
	require.Equal(t, http.StatusOK, status, body)
	for _, f := range ci2.storedFiles(t) {
		require.Equal(t, "date32", parquetFieldTypes(t, ci2.dir, f)["shipdate"], f)
	}
}

func TestParquetImportNativeTypesRefusals2013(t *testing.T) {
	t.Run("invalid value", func(t *testing.T) {
		ci := newNativeImport(t, "")
		status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=nativ", duckdbParquet(t, nativeFileSQL, ""))
		require.Equal(t, http.StatusBadRequest, status, body)
	})
	t.Run("cluster mode", func(t *testing.T) {
		ci := newNativeImport(t, "", func(h *ImportHandler) { h.SetClusterMode(true) })
		status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, nativeFileSQL, ""))
		require.Equal(t, http.StatusBadRequest, status, body)
		require.Contains(t, body["error"], "not available on a cluster")
	})
	t.Run("no field schema registry", func(t *testing.T) {
		ci := newChunkedImport(t, 1000)
		status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, nativeFileSQL, ""))
		require.Equal(t, http.StatusConflict, status, body)
		require.Contains(t, body["error"], "query.stable_schema")
		require.Empty(t, ci.storedFiles(t))
	})
	t.Run("files the anchor does not vouch for", func(t *testing.T) {
		ci := newChunkedImport(t, 1000) // no registry: files, no anchor
		status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, 1 AS k", ""))
		require.Equal(t, http.StatusOK, status, body)
		require.NoError(t, ci.buf.FlushAllAndWait(context.Background()))
		ci.buf.Close()
		ci2 := newNativeImport(t, ci.dir)
		status, body = ci2.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, nativeFileSQL, ""))
		require.Equal(t, http.StatusConflict, status, body)
		require.Contains(t, body["error"], "rebuild its field schema")
	})
	t.Run("timestamp into a DATE column must be midnight", func(t *testing.T) {
		ci := newNativeImport(t, "")
		status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, DATE '1998-09-02' AS shipdate", ""))
		require.Equal(t, http.StatusOK, status, body)
		n := len(ci.storedFiles(t))
		status, body = ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, TIMESTAMP '1998-09-03 10:00:00' AS shipdate", ""))
		require.Equal(t, http.StatusBadRequest, status, body)
		require.Len(t, ci.storedFiles(t), n, "nothing written")
		status, body = ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01 01:00:00' AS time, TIMESTAMP '1998-09-03 00:00:00' AS shipdate", ""))
		require.Equal(t, http.StatusOK, status, body)
		typ, vals := ci.storedValues(t, "shipdate")
		require.Equal(t, "DATE", typ)
		require.Equal(t, []string{"1998-09-02", "1998-09-03"}, vals)
	})
	t.Run("a number into a DATE column", func(t *testing.T) {
		ci := newNativeImport(t, "")
		status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, DATE '1998-09-02' AS shipdate", ""))
		require.Equal(t, http.StatusOK, status, body)
		require.NotEmpty(t, ci.storedFiles(t))
		status, body = ci.post(t, "/api/v1/import/parquet?db=d&measurement=m", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, 1.5::DOUBLE AS shipdate", ""))
		require.Equal(t, http.StatusBadRequest, status, body)
		require.Contains(t, body["error"], `column "shipdate" is stored as DATE`)
	})
}

// Streaming writes into a column stored as DATE or TIMESTAMP: an integer is
// epoch microseconds; anything else is refused before the WAL when the
// stored type is in memory, and written as NULL by the flush when it is not
// (after a restart), never as a second type in the column.
func TestStreamingIntoNativeColumns2013(t *testing.T) {
	ci := newNativeImport(t, "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, DATE '1998-09-02' AS shipdate, TIMESTAMP '1998-09-02 10:30:00' AS ts", ""))
	require.Equal(t, http.StatusOK, status, body)
	require.NotEmpty(t, ci.storedFiles(t))
	ctx := context.Background()

	err := ci.buf.WriteColumnarDirect(ctx, "d", "m", map[string][]interface{}{"time": {int64(1767225600000000 + 1)}, "shipdate": {1.5}})
	require.True(t, errors.Is(err, ingest.ErrColumnTypeChange), "%v", err)
	err = ci.buf.WriteTypedColumnarDirect(ctx, "d", "m", &ingest.TypedColumnBatch{Data: map[string]interface{}{"time": []int64{1767225600000000 + 2}, "ts": []string{"x"}}}, 1)
	require.True(t, errors.Is(err, ingest.ErrColumnTypeChange), "%v", err)
	require.NoError(t, ci.buf.WriteColumnarDirect(ctx, "d", "m", map[string][]interface{}{"time": {int64(1767225600000000 + 3)}, "ts": {int64(904819800000000)}}))
	typ, vals := ci.storedValues(t, "ts")
	require.Equal(t, "TIMESTAMP", typ)
	require.Equal(t, []string{"1998-09-02 10:30:00", "1998-09-03 10:50:00"}, vals)

	// Restart: the stored types are not in memory for the write-time check,
	// so the flush writes the float as NULL rather than a DOUBLE file.
	require.NoError(t, ci.buf.FlushAllAndWait(ctx))
	ci.buf.Close()
	ci2 := newNativeImport(t, ci.dir)
	require.NoError(t, ci2.buf.WriteTypedColumnarDirect(ctx, "d", "m", &ingest.TypedColumnBatch{Data: map[string]interface{}{"time": []int64{1767225600000000 + 4}, "shipdate": []float64{2.5}}}, 1))
	typ, vals = ci2.storedValues(t, "shipdate")
	require.Equal(t, "DATE", typ)
	require.Equal(t, []string{"1998-09-02", "NULL", "NULL"}, vals)
	for _, f := range ci2.storedFiles(t) {
		if ft := parquetFieldTypes(t, ci2.dir, f); ft["shipdate"] != "" {
			require.Equal(t, "date32", ft["shipdate"], f)
		}
	}
}

// parquetFieldTypes is the Arrow type of each field of the stored file rel
// (relative to dir), as Arrow names it.
func parquetFieldTypes(t *testing.T, dir, rel string) map[string]string {
	t.Helper()
	f, err := os.Open(filepath.Join(dir, rel))
	require.NoError(t, err)
	defer f.Close()
	pf, err := file.NewParquetReader(f)
	require.NoError(t, err)
	defer pf.Close()
	fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
	require.NoError(t, err)
	sc, err := fr.Schema()
	require.NoError(t, err)
	out := map[string]string{}
	for _, fld := range sc.Fields() {
		out[fld.Name] = fld.Type.String()
	}
	return out
}

// mustParquetSchema is the Arrow schema of Parquet bytes.
func mustParquetSchema(t *testing.T, data []byte) *arrow.Schema {
	t.Helper()
	fr, ierr := openImportParquet(data)
	require.Nil(t, ierr)
	defer fr.ParquetReader().Close()
	sc, err := fr.Schema()
	require.NoError(t, err)
	return sc
}

// After a restart, a CSV import reads the stored column types before it
// writes: a date string into a DATE column is refused (400), not written as
// NULL by the flush.
func TestCSVImportIntoNativeColumnAfterRestart2013(t *testing.T) {
	ci := newNativeImport(t, "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, DATE '1998-09-02' AS shipdate", ""))
	require.Equal(t, http.StatusOK, status, body)
	require.NoError(t, ci.buf.FlushAllAndWait(context.Background()))
	ci.buf.Close()
	ci2 := newNativeImport(t, ci.dir)
	n := len(ci2.storedFiles(t))
	status, body = ci2.post(t, "/api/v1/import/csv?db=d&measurement=m", []byte("time,shipdate\n2026-01-01T01:00:00Z,1998-09-03\n"))
	require.Equal(t, http.StatusBadRequest, status, body)
	require.Contains(t, body["error"], "stored as DATE")
	require.Len(t, ci2.storedFiles(t), n, "nothing written")
}

// A database deleted and recreated in the same process: a BOOLEAN column
// with the name of a column the old database held as DATE stays BOOLEAN
// (deep review B1: the remembered DATE type was applied to it, nulling the
// booleans and making the partition unreadable).
func TestDeletedDatabaseForgetsTemporalColumns2013(t *testing.T) {
	setVar(t, &importGroupBudgetOverride, 0)
	dir := t.TempDir()
	backend, err := storage.NewLocalBackend(dir, zerolog.Nop())
	require.NoError(t, err)
	buf := ingest.NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 2, FlushQueueSize: 8, ShardCount: 2, DataPageVersion: "2.0",
	}, backend, zerolog.Nop())
	reg := fieldschema.New(backend, nil, fieldschema.Options{Enabled: true}, zerolog.Nop())
	buf.SetFieldSchema(reg)
	t.Cleanup(func() { buf.Close() })
	h := NewImportHandler(zerolog.Nop())
	h.SetArrowBuffer(buf)
	ci := &chunkedImport{app: importApp(t, h), buf: buf, dir: dir}

	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, DATE '1998-09-02' AS flag", ""))
	require.Equal(t, http.StatusOK, status, body)
	require.NotEmpty(t, ci.storedFiles(t))

	require.NoError(t, os.RemoveAll(filepath.Join(dir, "d")))
	require.NoError(t, reg.DeleteDatabase(context.Background(), "d"))

	ctx := context.Background()
	require.NoError(t, buf.WriteColumnarDirect(ctx, "d", "m", map[string][]interface{}{"time": {int64(1767225600000000)}, "flag": {true}}))
	require.NoError(t, buf.FlushAllAndWait(ctx))
	require.NoError(t, buf.WriteColumnarDirect(ctx, "d", "m", map[string][]interface{}{"time": {int64(1767225600000001)}, "flag": {true}}))
	typ, vals := ci.storedValues(t, "flag")
	require.Equal(t, "BOOLEAN", typ)
	require.Equal(t, []string{"true", "true"}, vals)
}

// A '_'-prefixed DATE/TIMESTAMP file column (ingest never writes those) is
// not declared into the anchor (deep review M2: a phantom always-NULL
// column in SELECT *).
func TestUnderscoreColumnNotDeclared2013(t *testing.T) {
	ci := newNativeImport(t, "")
	status, body := ci.post(t, "/api/v1/import/parquet?db=d&measurement=m&types=native", duckdbParquet(t, "SELECT TIMESTAMP '2026-01-01' AS time, TIMESTAMPTZ '2026-01-01 00:00:00+00' AS _loaded_at, DATE '1998-09-02' AS shipdate", ""))
	require.Equal(t, http.StatusOK, status, body)
	ci.storedFiles(t)
	anchor := ci.anchorFieldNames(t)
	require.NotContains(t, anchor, "_loaded_at")
	require.Contains(t, anchor, "shipdate")
}

// anchorFieldNames reads the measurement d/m's stored field schema anchor.
func (ci *chunkedImport) anchorFieldNames(t *testing.T) []string {
	t.Helper()
	data, err := os.ReadFile(filepath.Join(ci.dir, fieldschema.AnchorKey("d", "m")))
	require.NoError(t, err)
	sc, err := fieldschema.DecodeAnchor(data)
	require.NoError(t, err)
	var names []string
	for _, f := range sc.Fields() {
		names = append(names, f.Name)
	}
	return names
}
