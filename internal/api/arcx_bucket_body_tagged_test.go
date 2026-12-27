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

	"github.com/Basekick-Labs/msgpack/v6"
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
// and the response timestamp), msgpack decoded alike (the same two dropped), Arrow
// IPC byte for byte. Live panel C-RAW15 first, then served shapes without a bucket:
// the engine marks a count non-nullable where DuckDB's Arrow export marks every
// column nullable, and the served schema now declares every column nullable
// (columnRelabel.delivered), so a count's IPC body is byte-identical too.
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
		`SELECT count(*) FROM cpu`,
		`SELECT count(*) AS n, max(v) FROM cpu WHERE ` + w,
		`SELECT host, count(*) FROM cpu GROUP BY host ORDER BY host`,
		`SELECT count(v) FROM cpu`,
		`SELECT date_trunc('hour', time) AS time, count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
	} {
		if d := arcxrouter.Decide(q, "mydb", arcxrouter.Deps{Mode: arcxrouter.ModeServe}); !d.Eligible {
			t.Fatalf("%s: not routed", q)
		}
		bodies := map[arcxrouter.Mode][3][]byte{}
		for _, mode := range []arcxrouter.Mode{arcxrouter.ModeOff, arcxrouter.ModeServe} {
			setArcxModeForTest(t, mode)
			before := arcxServedCount()
			js, jb := e.postBody("/api/v1/query", q, "mydb")
			as, ab := e.postBody("/api/v1/query/arrow", q, "mydb")
			ms, mb := e.postBody("/api/v1/query/msgpack", q, "mydb")
			if js != 200 || as != 200 || ms != 200 {
				t.Fatalf("%s (%v): status json %d arrow %d msgpack %d: %s", q, mode, js, as, ms, jb)
			}
			served := arcxServedCount() - before
			if want := map[arcxrouter.Mode]int64{arcxrouter.ModeOff: 0, arcxrouter.ModeServe: 3}[mode]; served != want {
				t.Fatalf("%s (%v): arcx served %d of the three requests, want %d", q, mode, served, want)
			}
			bodies[mode] = [3][]byte{volatileJSON.ReplaceAll(jb, nil), ab, stableMsgPack(t, mb)}
		}
		off, on := bodies[arcxrouter.ModeOff], bodies[arcxrouter.ModeServe]
		if !bytes.Equal(off[0], on[0]) {
			t.Errorf("%s: JSON bodies differ\n off   %s\n serve %s", q, off[0], on[0])
		}
		if !bytes.Equal(off[2], on[2]) {
			t.Errorf("%s: msgpack bodies differ\n off   %s\n serve %s", q, off[2], on[2])
		}
		if !bytes.Equal(off[1], on[1]) {
			t.Errorf("%s: Arrow IPC bodies differ (%d and %d bytes)\n off   %s\n serve %s", q, len(off[1]), len(on[1]), ipcSummary(t, off[1]), ipcSummary(t, on[1]))
		}
	}
}

// stableMsgPack is a msgpack response with its elapsed time and timestamp dropped,
// re-encoded (map keys sorted) for a byte comparison.
func stableMsgPack(t *testing.T, b []byte) []byte {
	t.Helper()
	var m map[string]any
	if err := msgpack.Unmarshal(b, &m); err != nil {
		t.Fatalf("msgpack body: %v", err)
	}
	delete(m, "execution_time_ms")
	delete(m, "timestamp")
	out, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return out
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
func (s *shadowOutcomes) ArcxShadowErrorCorrupt(string)     { s.add(metrics.ShadowErrorCorrupt) }
func (s *shadowOutcomes) ArcxShadowSkipped(_, r string)     { s.add(r) }
func (s *shadowOutcomes) ArcxShadowDeclined(string)         { s.add(metrics.ShadowDeclined) }
func (s *shadowOutcomes) ArcxLatency(string, string, int64) {}
func (s *shadowOutcomes) ArcxDecline(_, mode, class string) { s.add("decline:" + mode + ":" + class) }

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
		if _, _, served := arcxrouter.RunArrow(ctx, d, deps, arcxrouter.ModeShadow); served {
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

// bn-1b over a NAIVE time column (Parquet written outside Arc without a UTC flag,
// served since ts-gate), where finding 4 lived: the restored unquoted forms are the
// rewritten ones, TIMESTAMPTZ on both paths, and a month or year footer follows the
// column on both; each matches in shadow, names and types included.
func TestArcxShadowMatchesRelabelledBucketsOverANaiveColumn(t *testing.T) {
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
		q := fmt.Sprintf(`COPY (SELECT TIMESTAMP '2024-01-01 %02d:00:00' + INTERVAL (g*7) MINUTE AS time,
 (g*1.0)::DOUBLE AS v, CASE WHEN g %% 2 = 0 THEN 'a' ELSE 'b' END AS host FROM range(8) r(g)) TO '%s' (FORMAT parquet)`, h, filepath.Join(dir, "f.parquet"))
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	e.h.InvalidateCaches()
	ctx := context.Background()
	const w = `(time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-01T03:00:00Z'`
	for q, duckType := range map[string]string{
		`SELECT date_trunc('hour', time), count(*) FROM cpu WHERE ` + w + ` GROUP BY 1 ORDER BY 1`:   "TIMESTAMPTZ",
		`SELECT date_trunc('day', time), count(*) FROM cpu GROUP BY 1`:                               "TIMESTAMPTZ",
		`SELECT date_trunc('minute', TIME), count(*) FROM cpu WHERE ` + w + ` GROUP BY 1 ORDER BY 1`: "TIMESTAMPTZ",
		`SELECT date_trunc('month', TIME), count(*) FROM cpu GROUP BY 1`:                             "TIMESTAMP",
		`SELECT date_trunc('Year', "Time"), count(*) FROM cpu GROUP BY 1 ORDER BY 1`:                 "TIMESTAMP",
		`SELECT date_trunc('hour', time), avg(v) FROM cpu GROUP BY 1`:                                "TIMESTAMPTZ",
		`SELECT host, date_trunc('minute', Time), count(*) FROM cpu WHERE ` + w + ` GROUP BY 1, 2`:   "TIMESTAMPTZ",
	} {
		tr := e.h.convertSQLToStoragePathsWithHeaderDB(ctx, q, "mydb")
		rows, err := e.duck.QueryContext(ctx, tr)
		if err != nil {
			t.Fatal(err)
		}
		cts, err := rows.ColumnTypes()
		rows.Close()
		if err != nil {
			t.Fatal(err)
		}
		pos, _, ok := arcxrouter.ExpectedBucketColumnName(q)
		if !ok {
			t.Fatalf("%s: not routed", q)
		}
		if got := cts[pos].DatabaseTypeName(); got != duckType {
			t.Fatalf("%s: DuckDB's bucket is %s, want %s (the fixture is not naive)", q, got, duckType)
		}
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

// bn-1b deep review LOW-1: with a NULL in the result the two Arrow IPC bodies are
// not byte-identical: the validity bitmap's padding bits and the value bytes under a
// NULL slot, which Arrow leaves undefined, differ (DuckDB writes 0xfd where the
// engine writes 0x01). Schema and values are identical, so such a body is compared
// decoded: the schema (names, types, nullability, metadata), the batch boundaries
// and every array. JSON and msgpack stay byte-for-byte as above.
func TestArcxBodiesWithANullBucketEqualTheDuckDBPathLogically(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, h := range []int{2, 0, 1} {
		dir := filepath.Join(e.dataDir, "mydb", "cpu", "2024", "01", "01", fmt.Sprintf("%02d", h))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		q := fmt.Sprintf(`COPY (SELECT CASE WHEN g %% 4 = 3 THEN NULL ELSE TIMESTAMPTZ '2024-01-01 %02d:00:00+00' + INTERVAL ((7-g)*7) MINUTE END AS time,
 (g*1.0)::DOUBLE AS v FROM range(8) r(g)) TO '%s' (FORMAT parquet)`, h, filepath.Join(dir, "f.parquet"))
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	e.h.InvalidateCaches()
	for _, q := range []string{
		`SELECT date_trunc('hour', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('day', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('month', TIME), count(*) FROM cpu GROUP BY 1 ORDER BY 1`,
		`SELECT date_trunc('hour', time), avg(v) FROM cpu GROUP BY 1 ORDER BY 1`,
	} {
		bodies := map[arcxrouter.Mode][3][]byte{}
		for _, mode := range []arcxrouter.Mode{arcxrouter.ModeOff, arcxrouter.ModeServe} {
			setArcxModeForTest(t, mode)
			before := arcxServedCount()
			js, jb := e.postBody("/api/v1/query", q, "mydb")
			as, ab := e.postBody("/api/v1/query/arrow", q, "mydb")
			ms, mb := e.postBody("/api/v1/query/msgpack", q, "mydb")
			if js != 200 || as != 200 || ms != 200 {
				t.Fatalf("%s (%v): status json %d arrow %d msgpack %d: %s", q, mode, js, as, ms, jb)
			}
			served := arcxServedCount() - before
			if want := map[arcxrouter.Mode]int64{arcxrouter.ModeOff: 0, arcxrouter.ModeServe: 3}[mode]; served != want {
				t.Fatalf("%s (%v): arcx served %d of the three requests, want %d", q, mode, served, want)
			}
			bodies[mode] = [3][]byte{volatileJSON.ReplaceAll(jb, nil), ab, stableMsgPack(t, mb)}
		}
		off, on := bodies[arcxrouter.ModeOff], bodies[arcxrouter.ModeServe]
		if !bytes.Contains(off[0], []byte("null")) {
			t.Fatalf("%s: no NULL bucket in the result; the fixture is vacuous: %s", q, off[0])
		}
		if !bytes.Equal(off[0], on[0]) {
			t.Errorf("%s: JSON bodies differ\n off   %s\n serve %s", q, off[0], on[0])
		}
		if !bytes.Equal(off[2], on[2]) {
			t.Errorf("%s: msgpack bodies differ\n off   %s\n serve %s", q, off[2], on[2])
		}
		if diff := ipcLogicalDiff(off[1], on[1]); diff != "" {
			t.Errorf("%s: Arrow IPC bodies differ logically (%s)\n off   %s\n serve %s", q, diff, ipcSummary(t, off[1]), ipcSummary(t, on[1]))
		}
	}
}

// ipcLogicalDiff compares two Arrow IPC bodies decoded ("" = equal): the schema
// exactly, the batch boundaries and every array (array.Equal ignores the bytes Arrow
// leaves undefined under NULL slots and in bitmap padding).
func ipcLogicalDiff(a, b []byte) string {
	ra, err := ipc.NewReader(bytes.NewReader(a))
	if err != nil {
		return "off unreadable: " + err.Error()
	}
	defer ra.Release()
	rb, err := ipc.NewReader(bytes.NewReader(b))
	if err != nil {
		return "serve unreadable: " + err.Error()
	}
	defer rb.Release()
	if !ra.Schema().Equal(rb.Schema()) {
		return "schema"
	}
	n := 0
	for ra.Next() {
		if !rb.Next() {
			return "fewer batches"
		}
		ba, bb := ra.RecordBatch(), rb.RecordBatch()
		if ba.NumRows() != bb.NumRows() {
			return fmt.Sprintf("batch %d rows", n)
		}
		for i := 0; i < int(ba.NumCols()); i++ {
			if !array.Equal(ba.Column(i), bb.Column(i)) {
				return fmt.Sprintf("batch %d column %d", n, i)
			}
		}
		n++
	}
	if rb.Next() {
		return "more batches"
	}
	if ra.Err() != nil || rb.Err() != nil {
		return "read error"
	}
	return ""
}
