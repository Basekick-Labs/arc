//go:build cgo && arcx_engine

package api

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/Basekick-Labs/msgpack/v6"
	"github.com/basekick-labs/arc/internal/arcxrouter"
	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/metrics"
)

// cf-1 end to end through the real handlers, serve mode, the engine linked in. The
// DuckDB-never-ran assertion is the engine execution counter: every DuckDB query
// path records query_engine_executions{duckdb}, so a fallback would move it.
//
// The fixtures are the engine's crafted files. Only the footer, page and schema
// files are used here: a fallback bug would hand them to DuckDB (256 MB limit),
// which errors on them; the 2^45 delta file would abort the test process, so it is
// covered at the router (corrupt_tagged_test.go), where a fallback only returns.

func cf1Counters() (duckdb, arcxFail int64, serve map[string]int64) {
	snap := metrics.Get().Snapshot()
	ex := snap["query_engine_executions"].(map[string]map[string]int64)
	duckdb = ex[metrics.QueryEngineDuckDB]["success"] + ex[metrics.QueryEngineDuckDB]["error"]
	return duckdb, ex[metrics.QueryEngineArcx]["error"], snap["arcx_serve"].(map[string]int64)
}

func (e *fieldSchemaEnv) placeCF1(t *testing.T, hour, name string) string {
	t.Helper()
	dir := filepath.Join(e.dataDir, "mydb", "cpu", "2026", "02", "03", hour)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, name+".parquet")
	if name == "good" {
		// 64 row groups, so the bomb in a later partition is decoded only after
		// dozens of good items: rows reach the client before the refusal (see the
		// router's goodCF1SQL).
		if _, err := e.duck.DB().Exec(`COPY (SELECT r::BIGINT AS a, (r % 7)::BIGINT AS b, (r % 11)::BIGINT AS c,
			r::BIGINT AS id, 'g' || (r % 3) AS g FROM range(131072) t(r)) TO '` + p + `' (FORMAT parquet, ROW_GROUP_SIZE 2048)`); err != nil {
			t.Fatal(err)
		}
		return p
	}
	b, err := os.ReadFile(filepath.Join("..", "arcxrouter", "testdata", "cf1", name+".parquet"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return p
}

func (e *fieldSchemaEnv) post(path, sql string) *http.Response {
	e.t.Helper()
	body, _ := json.Marshal(QueryRequest{SQL: sql})
	req := httptest.NewRequest("POST", path, strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-arc-database", "mydb")
	resp, err := e.app.Test(req, 60000)
	if err != nil {
		e.t.Fatal(err)
	}
	return resp
}

func readAll(t *testing.T, resp *http.Response) []byte {
	t.Helper()
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// An eager refusal (and the first-batch case) on every wire format: 500, the typed
// client line, no path or detail in the body, counted corrupt/limit, an arcx
// failure, and DuckDB never ran.
func TestArcxCF1EagerRefusalOnEveryWireFormat(t *testing.T) {
	for _, c := range []struct {
		fixture, q, outcome, want string
	}{
		{"footer_overlap", "SELECT sum(a) FROM cpu", metrics.ServeCorrupt,
			"arcx: corrupt or over-limit Parquet file (footer): column chunks overlap"},
		{"footer_overlap", "SELECT count(*) FROM cpu", metrics.ServeCorrupt,
			"arcx: corrupt or over-limit Parquet file (footer): column chunks overlap"},
		{"page_snappy_1g", "SELECT sum(c) FROM cpu", metrics.ServeCorrupt,
			"arcx: corrupt or over-limit Parquet file (page): a page contradicts its header or the Parquet format"},
		{"page_snappy_1g", "SELECT id, c FROM cpu ORDER BY id DESC LIMIT 3", metrics.ServeCorrupt,
			"arcx: corrupt or over-limit Parquet file (page): a page contradicts its header or the Parquet format"},
		// The first batch of an unordered scan: refused before any byte is written.
		{"page_snappy_1g", "SELECT c FROM cpu", metrics.ServeCorrupt,
			"arcx: corrupt or over-limit Parquet file (page): a page contradicts its header or the Parquet format"},
		{"schema_depth_129", "SELECT count(*) FROM cpu", metrics.ServeLimit,
			"arcx: corrupt or over-limit Parquet file (limit): the file's schema is nested or sized beyond arcx's limits"},
	} {
		t.Run(c.fixture+"/"+c.q, func(t *testing.T) {
			e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
			path := e.placeCF1(t, "10", c.fixture)
			setArcxModeForTest(t, arcxrouter.ModeServe)
			duck0, fail0, serve0 := cf1Counters()
			for _, ep := range []string{"/api/v1/query", "/api/v1/query/msgpack", "/api/v1/query/arrow"} {
				resp := e.post(ep, c.q)
				body := readAll(t, resp)
				if resp.StatusCode != http.StatusInternalServerError {
					t.Fatalf("%s: status %d, want 500: %s", ep, resp.StatusCode, body)
				}
				var m map[string]interface{}
				if ep == "/api/v1/query/msgpack" {
					if err := msgpack.Unmarshal(body, &m); err != nil {
						t.Fatalf("%s: %v", ep, err)
					}
				} else if err := json.Unmarshal(body, &m); err != nil {
					t.Fatalf("%s: %v: %s", ep, err, body)
				}
				if m["error"] != c.want {
					t.Fatalf("%s: error %q, want %q", ep, m["error"], c.want)
				}
				for _, leak := range []string{e.dataDir, filepath.Base(path), "row group", "MAX_"} {
					if bytes.Contains(body, []byte(leak)) {
						t.Fatalf("%s: the detail reached the client (%q): %s", ep, leak, body)
					}
				}
			}
			duck1, fail1, serve1 := cf1Counters()
			if duck1 != duck0 {
				t.Fatalf("DuckDB ran %d queries on a refused file", duck1-duck0)
			}
			if serve1[c.outcome]-serve0[c.outcome] != 3 || fail1-fail0 != 3 {
				t.Fatalf("%s %d→%d, arcx failures %d→%d; want +3 each", c.outcome, serve0[c.outcome], serve1[c.outcome], fail0, fail1)
			}
			if serve1[metrics.ServeError] != serve0[metrics.ServeError] || serve1[metrics.ServeServed] != serve0[metrics.ServeServed] {
				t.Fatal("a refusal also moved error or served")
			}
		})
	}
}

// A refusal after rows were sent keeps each wire format's mid-stream shape, with
// the refusal's client line as the reason: JSON 200 truncated, msgpack 500, the
// Arrow IPC truncation trailer. Counted stream_refused; DuckDB never ran.
func TestArcxCF1MidStreamRefusalKeepsTheStreamShapes(t *testing.T) {
	const want = "arcx: corrupt or over-limit Parquet file (page): a page contradicts its header or the Parquet format"
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	e.placeCF1(t, "10", "good")
	bomb := e.placeCF1(t, "11", "page_snappy_1g")
	setArcxModeForTest(t, arcxrouter.ModeServe)
	duck0, _, serve0 := cf1Counters()
	const q = "SELECT c FROM cpu"

	resp := e.post("/api/v1/query", q)
	body := readAll(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("json: status %d: %.300s", resp.StatusCode, body)
	}
	var j struct {
		RowCount         int    `json:"row_count"`
		Truncated        bool   `json:"truncated"`
		TruncationReason string `json:"truncation_reason"`
	}
	if err := json.Unmarshal(body, &j); err != nil {
		t.Fatalf("json: %v", err)
	}
	if !j.Truncated || j.RowCount == 0 || !strings.HasSuffix(j.TruncationReason, want) {
		t.Fatalf("json: truncated %v rows %d reason %q", j.Truncated, j.RowCount, j.TruncationReason)
	}

	resp = e.post("/api/v1/query/msgpack", q)
	body = readAll(t, resp)
	var m map[string]interface{}
	if resp.StatusCode != http.StatusInternalServerError || msgpack.Unmarshal(body, &m) != nil || m["error"] != want {
		t.Fatalf("msgpack: status %d error %v", resp.StatusCode, m["error"])
	}

	resp = e.post("/api/v1/query/arrow", q)
	body = readAll(t, resp)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("arrow: status %d", resp.StatusCode)
	}
	if got := resp.Trailer.Get(arrowStreamTruncatedTrailer); !strings.HasSuffix(got, want) {
		t.Fatalf("arrow: truncation trailer %q", got)
	}
	for _, b := range [][]byte{body} {
		if bytes.Contains(b, []byte(e.dataDir)) {
			t.Fatal("the arrow body names the storage path")
		}
	}
	if strings.Contains(j.TruncationReason, filepath.Base(bomb)) {
		t.Fatalf("the base name reached the client: %q", j.TruncationReason)
	}

	duck1, _, serve1 := cf1Counters()
	if duck1 != duck0 {
		t.Fatalf("DuckDB ran %d queries", duck1-duck0)
	}
	if d := serve1[metrics.ServeStreamRefused] - serve0[metrics.ServeStreamRefused]; d != 3 {
		t.Fatalf("stream_refused +%d, want +3", d)
	}
	if d := serve1[metrics.ServeCorrupt] - serve0[metrics.ServeCorrupt]; d != 0 {
		t.Fatalf("a mid-stream refusal also counted corrupt +%d", d)
	}
}

// A plain engine error (a junk file) still falls back: DuckDB answers (here with
// its own error), arcx_serve.error moves, and no refusal counter does.
func TestArcxCF1PlainErrorFallsBackToDuckDB(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	dir := filepath.Join(e.dataDir, "mydb", "cpu", "2026", "02", "03", "10")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "junk.parquet"), []byte("PAR1this is not a parquet footerPAR1"), 0o644); err != nil {
		t.Fatal(err)
	}
	setArcxModeForTest(t, arcxrouter.ModeServe)
	duck0, _, serve0 := cf1Counters()
	resp := e.post("/api/v1/query", "SELECT sum(a) FROM cpu")
	body := readAll(t, resp)
	duck1, _, serve1 := cf1Counters()
	if duck1-duck0 != 1 {
		t.Fatalf("DuckDB ran %d queries, want 1 (the fallback): %s", duck1-duck0, body)
	}
	if serve1[metrics.ServeError]-serve0[metrics.ServeError] != 1 ||
		serve1[metrics.ServeCorrupt] != serve0[metrics.ServeCorrupt] || serve1[metrics.ServeLimit] != serve0[metrics.ServeLimit] {
		t.Fatalf("serve counters %v → %v", serve0, serve1)
	}
	if bytes.Contains(body, []byte("corrupt or over-limit")) {
		t.Fatalf("a plain error answered as a refusal: %s", body)
	}
}
