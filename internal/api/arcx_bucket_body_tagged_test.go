//go:build cgo && arcx_engine

package api

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/basekick-labs/arc/internal/arcxrouter"
	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/rs/zerolog"
)

// setArcxModeForTest pins the router mode handleQuery reads (arcxMode, parsed once
// from ARC_ROUTER) for the rest of the test. Not for parallel tests.
func setArcxModeForTest(t *testing.T, m arcxrouter.Mode) {
	t.Helper()
	old := arcxMode()
	arcxModeVal = m
	t.Cleanup(func() { arcxModeVal = old })
}

func arcxServedCount() int64 {
	snap, _ := metrics.Get().Snapshot()["arcx_serve"].(map[string]int64)
	return snap[metrics.ServeServed]
}

// postBody posts sql to path with the x-arc-database header and returns the status
// and the raw body.
func (e *fieldSchemaEnv) postBody(path, sql, headerDB string) (int, []byte) {
	e.t.Helper()
	body, _ := json.Marshal(QueryRequest{SQL: sql})
	req := httptest.NewRequest("POST", path, strings.NewReader(string(body)))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-arc-database", headerDB)
	resp, err := e.app.Test(req, 30000)
	if err != nil {
		e.t.Fatal(err)
	}
	defer resp.Body.Close()
	raw, err := io.ReadAll(resp.Body)
	if err != nil {
		e.t.Fatal(err)
	}
	return resp.StatusCode, raw
}

// volatileJSON is what differs between two answers to one query on any path: the
// elapsed time and the response's own timestamp.
var volatileJSON = regexp.MustCompile(`"(execution_time_ms|timestamp)":("[^"]*"|[0-9.e+-]+)`)

// bn-1b: an unaliased bucket Arc's rewrite renames is served relabelled, and the
// response body is the router-off body: JSON byte for byte (but the elapsed time
// and the response timestamp), Arrow IPC byte for byte. Live panel C-RAW15 first.
//
// One pre-existing difference, not a name: the engine marks count_star() non-nullable
// where DuckDB's Arrow export marks every column nullable, so an IPC body with a
// count differs in that flag (16 bytes of the schema message) and nothing else. Such
// a body is compared decoded, every other schema detail and every batch exactly, and
// the flag must be the only difference; a body without a count is compared as bytes.
func TestArcxRelabelledBucketBodiesEqualTheDuckDBPath(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	day := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for h := 0; h < 3; h++ {
		e.write("mydb", "cpu", day.Add(time.Duration(h)*time.Hour), map[string]interface{}{
			"host": []string{"a", "b", "c"}, "v": []float64{2, float64(h), 0.5},
		})
	}
	const w = `(time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-01T03:00:00Z'`
	for _, q := range []string{
		`SELECT date_trunc('hour', time), count(*) FROM cpu WHERE ` + w + ` GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('hour', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('minute', time), count(*) FROM "cpu" WHERE ` + w + ` GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('hour', time), avg(v) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT host, date_trunc('Hour', TIME), max(v) FROM cpu GROUP BY 1, 2 ORDER BY 1, 2`,
		`SELECT date_trunc('day', time), min(v), max(v) FROM cpu WHERE ` + w + ` GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('month', TIME), count(*) FROM cpu GROUP BY 1`,
	} {
		if d := arcxrouter.Decide(q, "mydb", arcxrouter.Deps{Mode: arcxrouter.ModeServe}); !d.Eligible {
			t.Fatalf("%s: not routed", q)
		}
		bodies := map[arcxrouter.Mode][2][]byte{}
		for _, mode := range []arcxrouter.Mode{arcxrouter.ModeOff, arcxrouter.ModeServe} {
			setArcxModeForTest(t, mode)
			before := arcxServedCount()
			js, jb := e.postBody("/api/v1/query", q, "mydb")
			as, ab := e.postBody("/api/v1/query/arrow", q, "mydb")
			if js != 200 || as != 200 {
				t.Fatalf("%s (%v): status json %d arrow %d: %s", q, mode, js, as, jb)
			}
			served := arcxServedCount() - before
			if want := map[arcxrouter.Mode]int64{arcxrouter.ModeOff: 0, arcxrouter.ModeServe: 2}[mode]; served != want {
				t.Fatalf("%s (%v): arcx served %d of the two requests, want %d", q, mode, served, want)
			}
			bodies[mode] = [2][]byte{volatileJSON.ReplaceAll(jb, nil), ab}
		}
		off, on := bodies[arcxrouter.ModeOff], bodies[arcxrouter.ModeServe]
		if !bytes.Equal(off[0], on[0]) {
			t.Errorf("%s: JSON bodies differ\n off   %s\n serve %s", q, off[0], on[0])
		}
		if bytes.Equal(off[1], on[1]) {
			continue
		}
		if !strings.Contains(q, "count(*)") || !ipcEqualButCountNullability(t, off[1], on[1]) {
			t.Errorf("%s: Arrow IPC bodies differ (%d and %d bytes)\n off   %s\n serve %s", q, len(off[1]), len(on[1]), ipcSummary(t, off[1]), ipcSummary(t, on[1]))
		}
	}
}

// ipcEqualButCountNullability: the two IPC bodies carry the same schema but for
// count_star()'s nullable flag (and at least that differs), the same batch
// boundaries and equal arrays.
func ipcEqualButCountNullability(t *testing.T, off, on []byte) bool {
	t.Helper()
	ro, err := ipc.NewReader(bytes.NewReader(off))
	if err != nil {
		return false
	}
	defer ro.Release()
	rs, err := ipc.NewReader(bytes.NewReader(on))
	if err != nil {
		return false
	}
	defer rs.Release()
	so, ss := ro.Schema(), rs.Schema()
	if so.NumFields() != ss.NumFields() || !so.Metadata().Equal(ss.Metadata()) {
		return false
	}
	flagDiffers := false
	for i := 0; i < so.NumFields(); i++ {
		fo, fs := so.Field(i), ss.Field(i)
		if fo.Name != fs.Name || !arrow.TypeEqual(fo.Type, fs.Type) || !fo.Metadata.Equal(fs.Metadata) {
			return false
		}
		if fo.Nullable != fs.Nullable {
			if fo.Name != "count_star()" || !fo.Nullable {
				return false
			}
			flagDiffers = true
		}
	}
	for ro.Next() {
		if !rs.Next() {
			return false
		}
		bo, bs := ro.RecordBatch(), rs.RecordBatch()
		if bo.NumRows() != bs.NumRows() {
			return false
		}
		for i := 0; i < int(bo.NumCols()); i++ {
			if !array.Equal(bo.Column(i), bs.Column(i)) {
				return false
			}
		}
	}
	return flagDiffers && !rs.Next() && ro.Err() == nil && rs.Err() == nil
}

// ipcSummary renders an IPC body's schema and batches for a failure message.
func ipcSummary(t *testing.T, b []byte) string {
	t.Helper()
	r, err := ipc.NewReader(bytes.NewReader(b))
	if err != nil {
		return "unreadable: " + err.Error()
	}
	defer r.Release()
	var sb strings.Builder
	sb.WriteString(r.Schema().String())
	for r.Next() {
		sb.WriteString("\n  batch ")
		b := r.RecordBatch()
		for i := 0; i < int(b.NumCols()); i++ {
			sb.WriteString(b.Column(i).String())
			sb.WriteString(" ")
		}
	}
	return sb.String()
}

// shadowOutcomes records the router's shadow outcome buckets for one test.
type shadowOutcomes struct {
	mu  sync.Mutex
	got []string
}

func (s *shadowOutcomes) add(o string) { s.mu.Lock(); s.got = append(s.got, o); s.mu.Unlock() }
func (s *shadowOutcomes) take() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := s.got
	s.got = nil
	return out
}
func (s *shadowOutcomes) ArcxShadowMatch(string)            { s.add(metrics.ShadowMatch) }
func (s *shadowOutcomes) ArcxShadowMismatch(string)         { s.add(metrics.ShadowMismatch) }
func (s *shadowOutcomes) ArcxShadowArgDivergence(string)    { s.add(metrics.ShadowArgDiff) }
func (s *shadowOutcomes) ArcxShadowOracleDivergence(string) { s.add(metrics.ShadowOracleDiff) }
func (s *shadowOutcomes) ArcxShadowTieDivergence(string)    { s.add(metrics.ShadowTieDiff) }
func (s *shadowOutcomes) ArcxShadowError(string)            { s.add(metrics.ShadowError) }
func (s *shadowOutcomes) ArcxServeOutcome(_, o string)      { s.add("serve:" + o) }
func (s *shadowOutcomes) ArcxPlanOutcome(string, string)    {}
func (s *shadowOutcomes) ArcxShadowOracleError(string)      { s.add(metrics.ShadowOracleError) }
func (s *shadowOutcomes) ArcxShadowErrorAgree(string)       { s.add(metrics.ShadowErrorAgree) }
func (s *shadowOutcomes) ArcxShadowPanic(string)            { s.add(metrics.ShadowPanic) }
func (s *shadowOutcomes) ArcxShadowSkipped(_, r string)     { s.add(r) }
func (s *shadowOutcomes) ArcxShadowDeclined(string)         { s.add(metrics.ShadowDeclined) }
func (s *shadowOutcomes) ArcxLatency(string, string, int64) {}

// bn-1b: shadow mode compares a relabelled bucket's result, names and types
// included, with DuckDB running Arc's rewritten SQL, and they match: the shadow reads
// the engine through the same relabel as the serve path (engineStream).
func TestArcxShadowMatchesRelabelledBuckets(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	day := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for h := 0; h < 3; h++ {
		e.write("mydb", "cpu", day.Add(time.Duration(h)*time.Hour), map[string]interface{}{
			"host": []string{"a", "b"}, "v": []float64{2, float64(h)},
		})
	}
	ctx := context.Background()
	const w = `(time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-01T03:00:00Z'`
	for _, q := range []string{
		`SELECT date_trunc('hour', time), count(*) FROM cpu WHERE ` + w + ` GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('day', time), count(*) FROM cpu GROUP BY 1`,
		`SELECT date_trunc('hour', time), avg(v) FROM cpu GROUP BY 1`,
		`SELECT host, date_trunc('minute', TIME), count(*) FROM cpu WHERE ` + w + ` GROUP BY 1, 2`,
		`SELECT date_trunc('Year', Time), count(*) FROM cpu GROUP BY 1`,
	} {
		tr := e.h.convertSQLToStoragePathsWithHeaderDB(ctx, q, "mydb")
		rec := &shadowOutcomes{}
		deps := arcxrouter.Deps{
			Storage: e.backend, Pruner: e.h.pruner, DB: e.duck, Logger: zerolog.Nop(), Metrics: rec,
			Mode: arcxrouter.ModeShadow, ConvertedSQL: tr, IsAnchorFor: e.reg.IsLocalAnchorFor,
			AllowedDirs: e.duck.AllowedDirectories(),
		}
		d := arcxrouter.Decide(q, "mydb", deps)
		if !d.Eligible {
			t.Fatalf("%s: not routed", q)
		}
		if _, served := arcxrouter.RunArrow(ctx, d, deps, arcxrouter.ModeShadow); served {
			t.Fatalf("%s: shadow mode served", q)
		}
		var got []string
		for deadline := time.Now().Add(20 * time.Second); len(got) == 0 && time.Now().Before(deadline); {
			time.Sleep(5 * time.Millisecond)
			got = rec.take()
		}
		if len(got) != 1 || got[0] != metrics.ShadowMatch {
			t.Errorf("%s: shadow outcome %q, want a match", q, got)
		}
	}
}

// bn-1b: an unfiltered footer query over data with NULL-time rows has a NULL bucket
// (date_trunc(NULL) is NULL), which the shadow compared on neither side: arcx's was a
// decode skip, DuckDB's a scan error filed as an oracle error. It now compares, with
// the order checked under ORDER BY 1 (DuckDB's NULL bucket last), across files.
func TestArcxShadowComparesTheNullTimeBucket(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for h := 0; h < 3; h++ {
		dir := filepath.Join(e.dataDir, "mydb", "cpu", "2024", "01", "01", fmt.Sprintf("%02d", h))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		// Each file: rows across the hour and two NULL-time rows.
		q := fmt.Sprintf(`COPY (SELECT CASE WHEN g %% 4 = 3 THEN NULL ELSE TIMESTAMPTZ '2024-01-01 %02d:00:00+00' + INTERVAL (g*7) MINUTE END AS time,
 (g*1.0)::DOUBLE AS v FROM range(8) r(g)) TO '%s' (FORMAT parquet)`, h, filepath.Join(dir, "f.parquet"))
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	e.h.InvalidateCaches()
	ctx := context.Background()
	for _, q := range []string{
		`SELECT date_trunc('hour', time), count(*) FROM cpu GROUP BY 1`,
		`SELECT date_trunc('hour', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('day', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('month', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('Year', TIME), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
	} {
		tr := e.h.convertSQLToStoragePathsWithHeaderDB(ctx, q, "mydb")
		nulls := 0
		rows, err := e.duck.QueryContext(ctx, tr)
		if err != nil {
			t.Fatal(err)
		}
		for rows.Next() {
			var b sql.NullTime
			var n int64
			if err := rows.Scan(&b, &n); err != nil {
				t.Fatal(err)
			}
			if !b.Valid {
				nulls++
			}
		}
		rows.Close()
		if nulls != 1 {
			t.Fatalf("%s: DuckDB returned %d NULL buckets; the fixture is vacuous", q, nulls)
		}
		rec := &shadowOutcomes{}
		deps := arcxrouter.Deps{
			Storage: e.backend, Pruner: e.h.pruner, DB: e.duck, Logger: zerolog.Nop(), Metrics: rec,
			Mode: arcxrouter.ModeShadow, ConvertedSQL: tr, IsAnchorFor: e.reg.IsLocalAnchorFor,
			AllowedDirs: e.duck.AllowedDirectories(),
		}
		d := arcxrouter.Decide(q, "mydb", deps)
		if !d.Eligible || d.Shape != arcxrouter.ShapeDateTruncCent {
			t.Fatalf("%s: not routed as the footer shape (%v, %s)", q, d.Eligible, d.Shape)
		}
		arcxrouter.RunArrow(ctx, d, deps, arcxrouter.ModeShadow)
		var got []string
		for deadline := time.Now().Add(20 * time.Second); len(got) == 0 && time.Now().Before(deadline); {
			time.Sleep(5 * time.Millisecond)
			got = rec.take()
		}
		if len(got) != 1 || got[0] != metrics.ShadowMatch {
			t.Errorf("%s: shadow outcome %q, want a match", q, got)
		}
	}
}
