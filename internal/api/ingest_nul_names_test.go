package api

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/stretchr/testify/require"
)

// A tag or field name with a NUL byte is refused on every live write path:
// DuckDB returns result names cut at the NUL ("time\x00x" reads back as a
// second "time"), and SQL cannot name such a column. Other control bytes
// read back intact and stay accepted.

func lpRoutePost(t *testing.T, r *lpWriteRig, path, body string) (int, string) {
	t.Helper()
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader(body))
	req.Header.Set("x-arc-database", "d")
	resp, err := r.app.Test(req, -1)
	require.NoError(t, err)
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, string(out)
}

func TestLPRoutesRefuseNULNames(t *testing.T) {
	for _, path := range []string{"/api/v1/write/line-protocol", "/write?db=d", "/api/v2/write?bucket=d"} {
		t.Run(path, func(t *testing.T) {
			r := newLPWriteRig(t, nil)
			status, out := lpRoutePost(t, r, path,
				"cpu,host=a v=1 1700000000000000000\n"+
					"cpu,host=a,t\x00g=x v=2 1700000001000000000\n"+
					"cpu,host=a time\x00x=3 1700000002000000000\n"+
					"cpu,host=a a\tb=4 1700000003000000000\n")
			require.Equal(t, http.StatusBadRequest, status, out)
			require.True(t, strings.HasPrefix(out, `{"error":"partial write: 2 points dropped`), out)
			require.Contains(t, out, `column \"t\\x00g\"`) // escaped, never a raw NUL
			require.Contains(t, out, `column \"time\\x00x\"`)
			require.Contains(t, out, ingest.ColumnNameNUL)
			require.Contains(t, out, "the other points were written")
			rows, types := r.stored(t)
			require.Equal(t, map[string]int64{"cpu": 2}, rows, "the clean point and the tab-named one")
			require.Contains(t, types["cpu"], "a\tb")
			for name := range types["cpu"] {
				require.NotContains(t, name, "\x00")
			}
		})
	}
}

func TestMsgPackRefusesNULNames(t *testing.T) {
	r, post := newMsgPackRowsRig(t)
	status, out := post([]interface{}{
		row("cpu", 1700000000, map[string]interface{}{"v": 1.5}, nil),
		row("cpu", 1700000001, map[string]interface{}{"a\x00b": 2.5}, nil),
		row("cpu", 1700000002, map[string]interface{}{"v": 3.5}, map[string]interface{}{"host\x00x": "z"}),
	})
	require.Equal(t, http.StatusBadRequest, status, out)
	require.Contains(t, out, "partial write: 2 points dropped")
	require.Contains(t, out, ingest.ColumnNameNUL)
	rows, _ := r.stored(t)
	require.Equal(t, map[string]int64{"cpu": 1}, rows)

	// Columnar: the item is dropped whole, the other items are written.
	r2, post2 := newMsgPackRowsRig(t)
	status, out = post2(map[string]interface{}{"batch": []interface{}{
		map[string]interface{}{"m": "a", "columns": map[string]interface{}{"time": []interface{}{int64(1700000000000)}, "v": []interface{}{1.0}}},
		map[string]interface{}{"m": "b", "columns": map[string]interface{}{"time": []interface{}{int64(1700000000000), int64(1700000000001)}, "a\x00b": []interface{}{1.0, 2.0}}},
	}})
	require.Equal(t, http.StatusBadRequest, status, out)
	require.Contains(t, out, "partial write: 2 points dropped")
	require.Contains(t, out, ingest.ColumnNameNUL)
	rows, _ = r2.stored(t)
	require.Equal(t, map[string]int64{"a": 1}, rows)
}

func TestPrometheusRemoteWriteRefusesNULLabelName(t *testing.T) {
	const ts = int64(1_763_037_600_000)
	request := remoteWriteTestRequest(
		remoteWriteTestSeries([]remoteWriteTestLabel{{"__name__", "up"}, {"job", "node"}},
			[]remoteWriteTestSample{{1, ts}}, false, false),
		remoteWriteTestSeries([]remoteWriteTestLabel{{"__name__", "up"}, {"job\x00x", "node"}},
			[]remoteWriteTestSample{{1, ts}}, false, false),
	)
	r := newLPWriteRig(t, nil)
	status, out := remoteWriteTestPost(t, r, remoteWriteTestBody(request), remoteWriteTestHeaders())
	require.Equal(t, http.StatusBadRequest, status, out)
	require.Contains(t, out, "partial write: 1 points dropped")
	require.Contains(t, out, `column \"job\\x00x\"`)
	require.Contains(t, out, ingest.ColumnNameNUL)
	rows, _ := r.stored(t)
	require.Equal(t, map[string]int64{"up": 1}, rows)
}

// nulParquet is a Parquet file with a column named "a\x00b", as arrow-go
// (pyarrow, Spark) writes it without complaint.
func nulParquet(t *testing.T) []byte {
	t.Helper()
	sc := arrow.NewSchema([]arrow.Field{
		{Name: "time", Type: arrow.FixedWidthTypes.Timestamp_us},
		{Name: "a\x00b", Type: arrow.PrimitiveTypes.Float64},
	}, nil)
	b := array.NewRecordBuilder(memory.DefaultAllocator, sc)
	defer b.Release()
	b.Field(0).(*array.TimestampBuilder).Append(arrow.Timestamp(1761386400000000))
	b.Field(1).(*array.Float64Builder).Append(1)
	rec := b.NewRecord()
	defer rec.Release()
	var out bytes.Buffer
	w, err := pqarrow.NewFileWriter(sc, &out, parquet.NewWriterProperties(), pqarrow.DefaultWriterProps())
	require.NoError(t, err)
	require.NoError(t, w.Write(rec))
	require.NoError(t, w.Close())
	return out.Bytes()
}

func TestImportsRefuseNULNames(t *testing.T) {
	for _, tc := range []struct {
		name, path string
		body       []byte
	}{
		{"csv", "/api/v1/import/csv?db=d&measurement=m&time_format=epoch_s", []byte("time,\"a\x00b\"\n1700000000,1\n")},
		{"parquet", "/api/v1/import/parquet?db=d&measurement=m", nulParquet(t)},
		{"lp tag", "/api/v1/import/lp?db=d", []byte("cpu,t\x00g=x v=1 1700000000000000000\n")},
		{"lp field", "/api/v1/import/lp?db=d", []byte("cpu a\x00b=1 1700000000000000000\n")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ci := newChunkedImport(t, 10)
			status, body := ci.post(t, tc.path, tc.body)
			require.Equal(t, http.StatusBadRequest, status, body)
			require.Contains(t, body["error"], ingest.ColumnNameNUL)
			require.Contains(t, body["error"], `\x00`, "the name is shown escaped")
			require.Empty(t, ci.writes)
		})
	}
	// A tab in a CSV header is still imported.
	ci := newChunkedImport(t, 10)
	status, body := ci.post(t, "/api/v1/import/csv?db=d&measurement=m&time_format=epoch_s", []byte("time,\"a\tb\"\n1700000000,1\n"))
	require.Equal(t, http.StatusOK, status, body)
}

// A deployment with ingest.decimal_columns takes line protocol through the
// record path (NewRecordNameFilter), not the typed builder: it refuses NUL too.
func TestLPDecimalDeploymentRefusesNULNames(t *testing.T) {
	r := newLPWriteRig(t, &config.IngestConfig{DecimalColumns: []string{"trades:price=18,8"}})
	status, out := r.post(t, "trades price=1.25 1700000000000000000\n"+
		"trades,t\x00g=x price=2.5 1700000001000000000\n"+
		"trades price=3.5,a\x00b=1 1700000002000000000\n")
	require.Equal(t, http.StatusBadRequest, status, out)
	require.True(t, strings.HasPrefix(out, `{"error":"partial write: 2 points dropped`), out)
	require.Contains(t, out, `column \"t\\x00g\"`)
	require.Contains(t, out, `column \"a\\x00b\"`)
	require.Contains(t, out, ingest.ColumnNameNUL)
	rows, types := r.stored(t)
	require.Equal(t, map[string]int64{"trades": 1}, rows)
	for name := range types["trades"] {
		require.NotContains(t, name, "\x00")
	}
}
