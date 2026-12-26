package api

import (
	"bytes"
	"context"
	"encoding/json"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/database"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// A continuous query whose result has two columns of one name writes the
// later one, as it always has: SELECT *, date_trunc('hour', time) AS time
// means the bucketed time. The run logs a warning naming the duplicates,
// because a source column whose name holds a NUL byte reaches the result cut
// at the NUL and can shadow a real column the same way.

func TestCQDuplicateColumns(t *testing.T) {
	require.Empty(t, cqDuplicateColumns([]string{"time", "host", "v"}))
	require.Equal(t, []string{"host", "time"}, cqDuplicateColumns([]string{"time", "host", "host", "time", "time", "v"}))
}

type cqRunRig struct {
	h    *ContinuousQueryHandler
	buf  *ingest.ArrowBuffer
	dir  string
	logs *bytes.Buffer
}

func newCQRunRig(t *testing.T) *cqRunRig {
	t.Helper()
	dir := t.TempDir()
	backend, err := storage.NewLocalBackend(dir, zerolog.Nop())
	require.NoError(t, err)
	duck, err := database.New(&database.Config{MemoryLimit: "256MB", ThreadCount: 1, MaxConnections: 2, LocalStorageRoot: dir, TempDirectory: t.TempDir()}, zerolog.Nop())
	require.NoError(t, err)
	t.Cleanup(func() { duck.Close() })
	buf := ingest.NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 1, FlushQueueSize: 4, ShardCount: 1, DataPageVersion: "2.0",
	}, backend, zerolog.Nop())
	t.Cleanup(func() { buf.Close() })
	logs := &bytes.Buffer{}
	h := &ContinuousQueryHandler{db: duck, storage: backend, arrowBuffer: buf, logger: zerolog.New(logs)}
	return &cqRunRig{h: h, buf: buf, dir: dir, logs: logs}
}

// writeSource writes rows of the given columns as one Parquet file of
// measurement d/src, as an older Arc would have stored it.
func (r *cqRunRig) writeSource(t *testing.T, fields []arrow.Field, fill func(b *array.RecordBuilder)) {
	t.Helper()
	sc := arrow.NewSchema(fields, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	fill(b)
	rec := b.NewRecord()
	defer rec.Release()
	var out bytes.Buffer
	w, err := pqarrow.NewFileWriter(sc, &out, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	p := filepath.Join(r.dir, "d", "src", "2025", "10", "25", "10", "src_20251025_100000_000000000.parquet")
	require.NoError(t, os.MkdirAll(filepath.Dir(p), 0o700))
	require.NoError(t, os.WriteFile(p, out.Bytes(), 0o600))
}

func (r *cqRunRig) run(t *testing.T, query string) int64 {
	t.Helper()
	cq := &ContinuousQuery{ID: 7, Name: "dupcq", Database: "d", SourceMeasurement: "src", DestinationMeasurement: "dst"}
	start := time.Date(2025, 10, 25, 10, 0, 0, 0, time.UTC)
	n, err := r.h.executeAggregation(context.Background(), cq, query, start, start.Add(time.Hour))
	require.NoError(t, err)
	require.NoError(t, r.buf.FlushAllAndWait(context.Background()))
	return n
}

// warning returns the duplicate-column warning the run logged, or nil.
func (r *cqRunRig) warning(t *testing.T) map[string]interface{} {
	t.Helper()
	for _, line := range bytes.Split(r.logs.Bytes(), []byte("\n")) {
		var m map[string]interface{}
		if json.Unmarshal(line, &m) == nil && m["level"] == "warn" && m["query_name"] == "dupcq" {
			return m
		}
	}
	return nil
}

// dstTimes reads the time column of every file the run wrote, in µs.
func (r *cqRunRig) dstTimes(t *testing.T) []int64 {
	t.Helper()
	var out []int64
	require.NoError(t, filepath.WalkDir(filepath.Join(r.dir, "d", "dst"), func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".parquet") {
			return err
		}
		f, err := os.Open(p)
		require.NoError(t, err)
		defer f.Close()
		pf, err := file.NewParquetReader(f)
		require.NoError(t, err)
		defer pf.Close()
		fr, err := pqarrow.NewFileReader(pf, pqarrow.ArrowReadProperties{}, memory.DefaultAllocator)
		require.NoError(t, err)
		tbl, err := fr.ReadTable(context.Background())
		require.NoError(t, err)
		defer tbl.Release()
		idx := tbl.Schema().FieldIndices("time")
		require.Len(t, idx, 1)
		for _, chunk := range tbl.Column(idx[0]).Data().Chunks() {
			ts := chunk.(*array.Timestamp)
			for i := 0; i < ts.Len(); i++ {
				out = append(out, int64(ts.Value(i)))
			}
		}
		return nil
	}))
	return out
}

func TestCQDuplicateResultColumnLaterWinsAndWarns(t *testing.T) {
	r := newCQRunRig(t)
	base := time.Date(2025, 10, 25, 10, 17, 0, 0, time.UTC).UnixMicro()
	r.writeSource(t, []arrow.Field{
		{Name: "time", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
		{Name: "v", Type: arrow.PrimitiveTypes.Int64},
	}, func(b *array.RecordBuilder) {
		for i := 0; i < 2; i++ {
			b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(base + int64(i)))
			b.Field(1).(*array.Int64Builder).Append(int64(i))
		}
	})
	n := r.run(t, "SELECT *, date_trunc('hour', time) AS time FROM d.src")
	require.EqualValues(t, 2, n)
	times := r.dstTimes(t)
	require.Len(t, times, 2)
	for _, v := range times {
		require.Equal(t, time.Date(2025, 10, 25, 10, 0, 0, 0, time.UTC).UnixMicro(), v, "the later (bucketed) time is written")
	}
	w := r.warning(t)
	require.NotNil(t, w, "logs: %s", r.logs.String())
	require.Equal(t, []interface{}{"time"}, w["columns"])
	require.EqualValues(t, 7, w["query_id"])
}

// The adversarial review's source: fields "time\x00x" and "a\x00b", and a tag
// "host\x00x" beside "host". DuckDB cuts the names at the NUL, so the result
// has a second "time" and a second "host". The run is not refused; it warns,
// naming them, and points the operator at the finder.
func TestCQOverNULNamedSourceWarns(t *testing.T) {
	r := newCQRunRig(t)
	base := time.Date(2025, 10, 25, 10, 17, 0, 0, time.UTC).UnixMicro()
	r.writeSource(t, []arrow.Field{
		{Name: "time", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}},
		{Name: "host", Type: arrow.BinaryTypes.String},
		{Name: "host\x00x", Type: arrow.BinaryTypes.String},
		{Name: "time\x00x", Type: arrow.PrimitiveTypes.Int64},
		{Name: "a\x00b", Type: arrow.PrimitiveTypes.Int64},
		{Name: "v", Type: arrow.PrimitiveTypes.Int64},
	}, func(b *array.RecordBuilder) {
		for i := 0; i < 3; i++ {
			b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(base + int64(i)))
			b.Field(1).(*array.StringBuilder).Append([]string{"h0", "h1", "h2"}[i])
			b.Field(2).(*array.StringBuilder).Append("z")
			b.Field(3).(*array.Int64Builder).Append(int64(1000 + i))
			b.Field(4).(*array.Int64Builder).Append(int64(10 + i))
			b.Field(5).(*array.Int64Builder).Append(int64(i))
		}
	})
	r.run(t, "SELECT host, v FROM d.src")
	require.Nil(t, r.warning(t), "explicit columns: no duplicates, no warning")

	r.run(t, "SELECT * FROM d.src")
	w := r.warning(t)
	require.NotNil(t, w, "logs: %s", r.logs.String())
	require.Equal(t, []interface{}{"host", "time"}, w["columns"])
	require.Contains(t, w["message"], "find-nul-column-names.sh")
	require.Contains(t, w["message"], "COLUMNS(lambda c: NOT contains(c, chr(0)))")
}
