// cf-1 through the REAL engine (built from arcX a95c798): a file the engine refuses
// is an error on the serve paths and is never handed to DuckDB; shadow skips its
// DuckDB re-run; a plain engine error still falls back.

//go:build cgo && arcx_engine

package arcxrouter

import (
	"bytes"
	"context"
	"database/sql"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
	"github.com/valyala/fasthttp"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
)

// spyDB is the router's DuckDB: every call is counted and fails. A refusal path
// that reached it would be handing the query (and the file) to DuckDB.
type spyDB struct {
	mu    sync.Mutex
	calls int
}

func (s *spyDB) QueryContext(context.Context, string, ...interface{}) (*sql.Rows, error) {
	s.mu.Lock()
	s.calls++
	s.mu.Unlock()
	return nil, errors.New("spy: DuckDB must not run on a refused file")
}

func (s *spyDB) count() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls
}

// refusalRecorder records serve outcomes and shadow outcomes; any other metric call
// panics on the nil embedded Metrics.
type refusalRecorder struct {
	Metrics
	mu       sync.Mutex
	outcomes []string
}

func (r *refusalRecorder) add(o string) {
	r.mu.Lock()
	r.outcomes = append(r.outcomes, o)
	r.mu.Unlock()
}
func (r *refusalRecorder) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.outcomes...)
}
func (r *refusalRecorder) ArcxServeOutcome(_, o string)      { r.add(o) }
func (r *refusalRecorder) ArcxPlanOutcome(string, string)    {}
func (r *refusalRecorder) ArcxShadowErrorCorrupt(string)     { r.add(metrics.ShadowErrorCorrupt) }
func (r *refusalRecorder) ArcxShadowError(string)            { r.add(metrics.ShadowError) }
func (r *refusalRecorder) ArcxShadowErrorAgree(string)       { r.add(metrics.ShadowErrorAgree) }
func (r *refusalRecorder) ArcxLatency(string, string, int64) {}
func (r *refusalRecorder) ArcxDecline(_, mode, class string) { r.add("decline:" + mode + ":" + class) }

// cf1Hour names one partition file: a cf-1 fixture from arcX (cf1FixtureDir), "good" (a clean file
// with the columns of every fixture), or "junk" (not Parquet: a plain engine error).
type cf1Hour struct {
	hour int
	file string
}

type cf1Env struct {
	deps Deps
	rec  *refusalRecorder
	spy  *spyDB
	log  *bytes.Buffer
	base string
	// paths of the files written, by fixture name
	paths map[string]string
}

func newCF1Env(t *testing.T, mode Mode, files ...cf1Hour) *cf1Env {
	t.Helper()
	base := t.TempDir()
	e := &cf1Env{rec: &refusalRecorder{}, spy: &spyDB{}, log: &bytes.Buffer{}, base: base, paths: map[string]string{}}
	for _, f := range files {
		dir := filepath.Join(base, "mydb", "m", "2026", "02", "03", twoDigits(f.hour))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(dir, f.file+".parquet")
		switch f.file {
		case "good":
			writeGoodCF1File(t, p)
		case "junk":
			if err := os.WriteFile(p, []byte("PAR1this is not a parquet footerPAR1"), 0o644); err != nil {
				t.Fatal(err)
			}
		default:
			b, err := os.ReadFile(filepath.Join(cf1FixtureDir(t), cf1FixtureFiles[f.file]))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}
		e.paths[f.file] = p
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "mydb", "m")
	deps.AllowedDirs = []string{base + "/"}
	deps.Mode = mode
	deps.Metrics = e.rec
	deps.DB = e.spy
	deps.Logger = zerolog.New(e.log)
	deps.ServeStream = func(*fiber.Ctx, array.RecordReader, time.Time) bool {
		t.Error("ServeStream called: a refused query must never stream")
		return false
	}
	e.deps = deps
	return e
}

// cf1FixtureFiles maps each fixture's role, the only name tests and their output
// use, to its file in arcX's tests/fixtures/cf1-arc (described in its README).
var cf1FixtureFiles = map[string]string{
	"footer":       "footer_overlap.parquet",
	"page":         "page_snappy_1g.parquet",
	"delta-cap":    "limit_delta_2e45.parquet",
	"schema-depth": "schema_depth_129.parquet",
}

// cf1FixtureDir is where the cf-1 crafted files live: the PRIVATE arcX repo's
// tests/fixtures/cf1-arc. Arc is public and must not carry them (crafted files can
// exhaust memory or crash the process). ARCX_FIXTURES names the directory; otherwise
// the sibling arcX checkout the cgo build already assumes (arcxengine.go:
// <arc>/../arcx). Only the arcx_engine-tagged build runs these tests, and it already
// needs that checkout, so absent fixtures FAIL the test, with the path and the fix: a
// skip would leave a plain `go test` reading `ok` with the cf-1 coverage gone.
// ARCX_CF1_FIXTURES_OPTIONAL=1 turns that into a skip, with the same message.
func cf1FixtureDir(t testing.TB) string {
	t.Helper()
	dir, missing := cf1FixtureLookup()
	if missing == "" {
		return dir
	}
	if os.Getenv("ARCX_CF1_FIXTURES_OPTIONAL") == "1" {
		msg := "SKIPPED " + t.Name() + " (ARCX_CF1_FIXTURES_OPTIONAL=1): " + missing
		fmt.Fprintln(os.Stderr, msg)
		t.Skip(msg)
		return ""
	}
	t.Fatalf("%s: %s; or set ARCX_CF1_FIXTURES_OPTIONAL=1 to skip these tests", t.Name(), missing)
	return ""
}

// cf1FixtureLookup returns the fixture directory, or why it is unusable (naming
// the path looked at and how to fix it).
func cf1FixtureLookup() (dir, missing string) {
	dir = os.Getenv("ARCX_FIXTURES")
	if dir == "" {
		dir = filepath.Join("..", "..", "..", "arcx", "tests", "fixtures", "cf1-arc")
	}
	if _, err := os.Stat(filepath.Join(dir, "README.md")); err != nil {
		return dir, fmt.Sprintf("the cf-1 fixtures are not at %s (%v): check out arcX beside Arc, or set ARCX_FIXTURES to arcX's tests/fixtures/cf1-arc", dir, err)
	}
	return dir, ""
}

// fixtureProbe is a testing.TB that records cf1FixtureDir's verdict. Fatalf and Skip
// end the goroutine, as the real ones do.
type fixtureProbe struct {
	testing.TB
	fatal, skip string
}

func (p *fixtureProbe) Helper()      {}
func (p *fixtureProbe) Name() string { return "probe" }
func (p *fixtureProbe) Fatalf(format string, args ...any) {
	p.fatal = fmt.Sprintf(format, args...)
	runtime.Goexit()
}
func (p *fixtureProbe) Skip(args ...any) {
	p.skip = fmt.Sprint(args...)
	runtime.Goexit()
}

func probeFixtureDir() *fixtureProbe {
	p := &fixtureProbe{}
	done := make(chan struct{})
	go func() {
		defer close(done)
		cf1FixtureDir(p)
	}()
	<-done
	return p
}

// Absent fixtures FAIL a tagged run, naming the missing path and the fix; only the
// explicit opt-out turns that into a skip, with the same message.
func TestCF1FixturesAbsentFailLoudly(t *testing.T) {
	absent := filepath.Join(t.TempDir(), "no-arcx-checkout")
	t.Setenv("ARCX_FIXTURES", absent)
	t.Setenv("ARCX_CF1_FIXTURES_OPTIONAL", "")
	p := probeFixtureDir()
	if p.skip != "" || !strings.Contains(p.fatal, absent) || !strings.Contains(p.fatal, "ARCX_FIXTURES") ||
		!strings.Contains(p.fatal, "ARCX_CF1_FIXTURES_OPTIONAL=1") {
		t.Fatalf("absent fixtures must fail with the path and the fix: fatal %q skip %q", p.fatal, p.skip)
	}
	t.Setenv("ARCX_CF1_FIXTURES_OPTIONAL", "1")
	p = probeFixtureDir()
	if p.fatal != "" || !strings.Contains(p.skip, absent) {
		t.Fatalf("with the opt-out, absent fixtures must skip with the path: fatal %q skip %q", p.fatal, p.skip)
	}
}

func twoDigits(n int) string { return string([]byte{byte('0' + n/10), byte('0' + n%10)}) }

// goodCF1SQL writes a clean file holding every fixture's columns (a, b, c, id, g, s),
// so a union with any fixture is name-compatible, in 64 row groups. The row groups
// are what makes "rows, then the refusal" deterministic: the engine's unordered scan
// hands row-group items, in plan order, to at most 16 workers, so with the refused file in a
// later partition its item is claimed only after dozens of good ones, and the first
// batch the reader sees is always good. (With one good row group the two items race,
// and the refused file's header check usually wins: the first-batch case.)
const goodCF1SQL = `COPY (SELECT r::BIGINT AS a, (r %% 7)::BIGINT AS b, (r %% 11)::BIGINT AS c, r::BIGINT AS id,
	'g' || (r %% 3) AS g, 'v' || (r %% 5) AS s FROM range(131072) t(r)) TO '%s' (FORMAT parquet, ROW_GROUP_SIZE 2048)`

func writeGoodCF1File(t *testing.T, p string) {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(fmt.Sprintf(goodCF1SQL, p)); err != nil {
		t.Fatal(err)
	}
	var groups int
	if err := db.QueryRow(fmt.Sprintf("SELECT count(DISTINCT row_group_id) FROM parquet_metadata('%s')", p)).Scan(&groups); err != nil || groups < 48 {
		t.Fatalf("the good file has %d row groups (%v); the mid-stream tests need dozens", groups, err)
	}
}

func (e *cf1Env) decide(t *testing.T, q string) Decision {
	t.Helper()
	d := Decide(q, "mydb", e.deps)
	if !d.Eligible {
		t.Fatalf("not routed: %s", q)
	}
	return d
}

func (e *cf1Env) wantOutcomes(t *testing.T, want ...string) {
	t.Helper()
	got := e.rec.got()
	if strings.Join(got, ",") != strings.Join(want, ",") {
		t.Fatalf("outcomes %v, want %v\nlog:\n%s", got, want, e.log.String())
	}
}

const (
	pageMsg   = "a page contradicts its header or the Parquet format"
	limitMsg  = "decoding needs memory far beyond the file"
	footerMsg = "column chunks overlap"
	depthMsg  = "the file's schema is nested or sized beyond arcx's limits"
)

// Every kind, eager shapes (aggregate, grouped, top-N, footer count) and the
// first-batch case of an unordered scan: Run and RunArrow return the refusal, count
// corrupt/limit, never stream, never fall back, never call DuckDB, and log the file.
func TestCF1ServeRefusalIsTerminal(t *testing.T) {
	app := fiber.New()
	for _, c := range []struct {
		fixture, kind, msg, outcome string
		queries                     []string
	}{
		{"footer", arcxengine.KindFooter, footerMsg, metrics.ServeCorrupt, []string{
			"SELECT count(*) FROM m",
			"SELECT sum(a) FROM m",
			"SELECT b, count(*) FROM m GROUP BY b",
			"SELECT a, b FROM m ORDER BY a DESC LIMIT 3",
			"SELECT a FROM m", // lazy, but the footer is read before the stream exists
		}},
		{"page", arcxengine.KindPage, pageMsg, metrics.ServeCorrupt, []string{
			"SELECT sum(c) FROM m",
			"SELECT id, c FROM m ORDER BY id DESC LIMIT 3",
			"SELECT c FROM m", // the first batch: refused before any byte
		}},
		{"delta-cap", arcxengine.KindLimit, limitMsg, metrics.ServeLimit, []string{
			"SELECT s, count(*) FROM m GROUP BY s",
			"SELECT count(*) FROM m WHERE s = 'v1'",
			"SELECT s FROM m", // the first batch
		}},
		{"schema-depth", arcxengine.KindLimit, depthMsg, metrics.ServeLimit, []string{
			"SELECT count(*) FROM m",
		}},
	} {
		for _, q := range c.queries {
			t.Run(c.fixture+"/"+q, func(t *testing.T) {
				e := newCF1Env(t, ModeServe, cf1Hour{10, c.fixture})
				d := e.decide(t, q)
				check := func(entry string, refusal *arcxengine.ErrCorrupt) {
					t.Helper()
					if refusal == nil {
						t.Fatalf("%s: no refusal\nlog:\n%s", entry, e.log.String())
					}
					if refusal.Kind != c.kind || refusal.Msg != c.msg {
						t.Fatalf("%s: refusal %+v, want %s: %s", entry, refusal, c.kind, c.msg)
					}
					if strings.Contains(refusal.ClientMessage(), e.base) {
						t.Fatalf("%s: client line names the path: %q", entry, refusal.ClientMessage())
					}
				}
				fc := app.AcquireCtx(&fasthttp.RequestCtx{})
				defer app.ReleaseCtx(fc)
				handled, refusal := Run(fc, d, e.deps, ModeServe, time.Now())
				if handled {
					t.Fatal("Run reported handled: the caller must answer the refusal")
				}
				check("Run", refusal)
				r, refusal, served := RunArrow(context.Background(), d, e.deps, ModeServe)
				if served || r != nil {
					t.Fatal("RunArrow served a refused file")
				}
				check("RunArrow", refusal)
				e.wantOutcomes(t, c.outcome, c.outcome)
				if n := e.spy.count(); n != 0 {
					t.Fatalf("DuckDB was called %d times", n)
				}
				// The operator's log: Error level, the full path in detail.
				log := e.log.String()
				if !strings.Contains(log, `"level":"error"`) || !strings.Contains(log, e.paths[c.fixture]) ||
					!strings.Contains(log, "REFUSED") {
					t.Fatalf("the log does not name the refused file at error level:\n%s", log)
				}
			})
		}
	}
}

// A refusal after rows were sent: the stream's Err is the refusal (through the
// relabel and vanish wrappers), counted stream_refused exactly once however often
// Err is read, logged with the full path resolved from the base name; no DuckDB.
func TestCF1ServeMidStreamRefusal(t *testing.T) {
	for _, c := range []struct{ fixture, kind, col string }{
		{"page", arcxengine.KindPage, "c"},
		{"delta-cap", arcxengine.KindLimit, "s"},
	} {
		t.Run(c.fixture, func(t *testing.T) {
			e := newCF1Env(t, ModeServe, cf1Hour{10, "good"}, cf1Hour{11, c.fixture})
			d := e.decide(t, "SELECT "+c.col+" FROM m")
			r, refusal, served := RunArrow(context.Background(), d, e.deps, ModeServe)
			if refusal != nil || !served {
				t.Fatalf("expected a stream (the good file's rows come first): refusal %v served %v\n%s", refusal, served, e.log.String())
			}
			var rows int64
			for r.Next() {
				rows += r.RecordBatch().NumRows()
			}
			err := r.Err()
			_ = r.Err()
			r.Release()
			if rows == 0 {
				t.Fatal("no rows before the refusal: this is the first-batch case, not mid-stream")
			}
			got, ok := arcxengine.AsCorrupt(err)
			if !ok || got.Kind != c.kind {
				t.Fatalf("Err = %T %v, want a %s refusal", err, err, c.kind)
			}
			if got.Detail != c.fixture+".parquet" {
				t.Fatalf("mid-stream detail %q, want the base name", got.Detail)
			}
			e.wantOutcomes(t, metrics.ServeStreamRefused)
			if n := e.spy.count(); n != 0 {
				t.Fatalf("DuckDB was called %d times", n)
			}
			if !strings.Contains(e.log.String(), `"files":["`+e.paths[c.fixture]+`"]`) {
				t.Fatalf("the log does not resolve the base name to the file:\n%s", e.log.String())
			}
		})
	}
}

// Shadow: a refusal (eager, first batch, mid-stream) counts error_corrupt and never
// re-runs DuckDB (the spy would be called by oracleError).
func TestCF1ShadowSkipsTheDuckDBRerun(t *testing.T) {
	for _, c := range []struct {
		name  string
		files []cf1Hour
		q     string
	}{
		{"eager footer", []cf1Hour{{10, "footer"}}, "SELECT sum(a) FROM m"},
		{"eager limit", []cf1Hour{{10, "delta-cap"}}, "SELECT s, count(*) FROM m GROUP BY s"},
		{"first batch", []cf1Hour{{10, "page"}}, "SELECT c FROM m"},
		{"mid-stream", []cf1Hour{{10, "good"}, {11, "page"}}, "SELECT c FROM m"},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newCF1Env(t, ModeShadow, c.files...)
			d := e.decide(t, c.q)
			plan, ok := e.deps.planEngine(context.Background(), d)
			if !ok {
				t.Fatal("not planned")
			}
			e.deps.runShadow(context.Background(), d, plan.sql)
			e.wantOutcomes(t, metrics.ShadowErrorCorrupt)
			if n := e.spy.count(); n != 0 {
				t.Fatalf("shadow re-ran DuckDB %d times on a refused file", n)
			}
			if !strings.Contains(e.log.String(), `"level":"error"`) || !strings.Contains(e.log.String(), "refused a file") {
				t.Fatalf("no error-level refusal log:\n%s", e.log.String())
			}
		})
	}
}

// A plain engine error (a junk file: status 2) still falls back and counts `error`
// in serve, and still takes shadowEngineError's re-run in shadow.
func TestCF1PlainErrorStillFallsBack(t *testing.T) {
	app := fiber.New()
	e := newCF1Env(t, ModeServe, cf1Hour{10, "junk"})
	d := e.decide(t, "SELECT sum(a) FROM m")
	fc := app.AcquireCtx(&fasthttp.RequestCtx{})
	defer app.ReleaseCtx(fc)
	if handled, refusal := Run(fc, d, e.deps, ModeServe, time.Now()); handled || refusal != nil {
		t.Fatalf("a plain error must fall back: handled %v refusal %v", handled, refusal)
	}
	if r, refusal, served := RunArrow(context.Background(), d, e.deps, ModeServe); served || r != nil || refusal != nil {
		t.Fatal("a plain error must fall back on the Arrow entry too")
	}
	e.wantOutcomes(t, metrics.ServeError, metrics.ServeError)

	s := newCF1Env(t, ModeShadow, cf1Hour{10, "junk"})
	sd := s.decide(t, "SELECT sum(a) FROM m")
	plan, _ := s.deps.planEngine(context.Background(), sd)
	s.deps.runShadow(context.Background(), sd, plan.sql)
	s.wantOutcomes(t, metrics.ShadowError)
	if s.spy.count() != 1 {
		t.Fatalf("a plain shadow error re-runs DuckDB once (error-class compare); got %d", s.spy.count())
	}
}

// A refusal is terminal even when a plan file has been removed, and its detail is
// never searched for removed paths. The detail carries text read from the file (a
// column name): a crafted name that spells another plan file's path, with that file
// removed mid-query, must not turn the refusal into a DuckDB fallback. The refusal
// here is the engine's own shape, with the crafted column in its detail.
func TestCF1RefusalIsCheckedBeforeTheRemovedFile(t *testing.T) {
	e := newCF1Env(t, ModeServe, cf1Hour{10, "page"}, cf1Hour{11, "good"})
	d := e.decide(t, "SELECT sum(c) FROM m")
	plan, ok := e.deps.planEngine(context.Background(), d)
	if !ok || len(plan.entries) != 2 {
		t.Fatalf("not planned over both files: %v %v", ok, plan.entries)
	}
	other := e.paths["good"]
	crafted := &arcxengine.ErrCorrupt{Kind: arcxengine.KindPage, Msg: pageMsg,
		Detail: "decode " + e.paths["page"] + ": row group 0 column " + other + " page 0: SNAPPY preamble says 8007 bytes, the header 1073741824; corrupt file"}
	if err := os.Remove(other); err != nil {
		t.Fatal(err)
	}
	// The removed-file check alone WOULD match the crafted detail: the probe is real.
	if !e.deps.logRemovedBeforeRead(d, plan, crafted) {
		t.Fatal("probe is vacuous: the removed-file check does not see the crafted path")
	}
	e.log.Reset()
	got := e.deps.serveFailure(d, plan, "arcx serve", crafted)
	if got != crafted {
		t.Fatalf("serveFailure = %v, want the refusal (never a removed-file fallback)", got)
	}
	e.wantOutcomes(t, metrics.ServeCorrupt)
	if strings.Contains(e.log.String(), "was removed") {
		t.Fatalf("the refusal was filed as a removed file:\n%s", e.log.String())
	}
	if n := e.spy.count(); n != 0 {
		t.Fatalf("DuckDB was called %d times", n)
	}

	// Mid-stream, the same: the stream's refusal stays the refusal, counted
	// stream_refused, never a *FileVanishedError (a msgpack 503 retry).
	e.rec.outcomes = nil
	r := e.deps.vanishChecked(&erroringRecordReader{err: crafted}, d, plan)
	err := r.Err()
	if c, ok := arcxengine.AsCorrupt(err); !ok || c != crafted {
		t.Fatalf("stream Err = %T %v, want the refusal", err, err)
	}
	var vanished *FileVanishedError
	if errors.As(err, &vanished) {
		t.Fatal("a stream refusal was reported as a removed file")
	}
	e.wantOutcomes(t, metrics.ServeStreamRefused)
}

// erroringRecordReader is an engine stream that ends at once with err.
type erroringRecordReader struct {
	array.RecordReader
	err error
}

func (r *erroringRecordReader) Next() bool { return false }
func (r *erroringRecordReader) Err() error { return r.err }
