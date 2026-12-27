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
			b, err := os.ReadFile(filepath.Join(cf1FixtureDir(t), f.file+".parquet"))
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

// cf1FixtureDir is where the cf-1 crafted files live: the PRIVATE arcX repo's
// tests/fixtures/cf1-arc. Arc is public and must not carry Parquet bombs (the 2^45
// delta file aborts DuckDB). ARCX_FIXTURES names the directory; otherwise the sibling
// arcX checkout the cgo build already assumes (arcxengine.go: <arc>/../arcx). Absent,
// the test SKIPS, loudly, on stderr as well: only the arcx_engine-tagged build runs
// these tests, and that build already needs the arcX checkout.
func cf1FixtureDir(t *testing.T) string {
	t.Helper()
	dir, missing := cf1FixtureLookup()
	if missing != "" {
		msg := "SKIPPED " + t.Name() + ": " + missing
		fmt.Fprintln(os.Stderr, msg)
		t.Skip(msg)
	}
	return dir
}

// cf1FixtureLookup returns the fixture directory, or why it is unusable (naming
// the path looked at).
func cf1FixtureLookup() (dir, missing string) {
	dir = os.Getenv("ARCX_FIXTURES")
	if dir == "" {
		dir = filepath.Join("..", "..", "..", "arcx", "tests", "fixtures", "cf1-arc")
	}
	if _, err := os.Stat(filepath.Join(dir, "limit_delta_2e45.parquet")); err != nil {
		return dir, fmt.Sprintf("the cf-1 fixtures are not at %s (set ARCX_FIXTURES to arcX's tests/fixtures/cf1-arc): %v", dir, err)
	}
	return dir, ""
}

// The skip is loud: with the fixtures absent, a test that needs them is SKIPPED (not
// passed, not failed) with a message naming the missing path, which `go test -v`
// prints on its --- SKIP line (and cf1FixtureDir also writes it to stderr).
func TestCF1FixturesAbsentSkipLoudly(t *testing.T) {
	absent := filepath.Join(t.TempDir(), "no-arcx-checkout")
	t.Setenv("ARCX_FIXTURES", absent)
	if _, missing := cf1FixtureLookup(); !strings.Contains(missing, absent) {
		t.Fatalf("the skip reason does not name the missing path: %q", missing)
	}
	var skipped, reached bool
	t.Run("needs fixtures", func(st *testing.T) {
		defer func() { skipped = st.Skipped() }()
		cf1FixtureDir(st)
		reached = true
	})
	if !skipped || reached {
		t.Fatalf("absent fixtures: skipped %v, ran on %v; want a skip", skipped, reached)
	}
}

func twoDigits(n int) string { return string([]byte{byte('0' + n/10), byte('0' + n%10)}) }

// goodCF1SQL writes a clean file holding every fixture's columns (a, b, c, id, g, s),
// so a union with any fixture is name-compatible, in 64 row groups. The row groups
// are what makes "rows, then the refusal" deterministic: the engine's unordered scan
// hands row-group items, in plan order, to at most 16 workers, so with the bomb in a
// later partition its item is claimed only after dozens of good ones, and the first
// batch the reader sees is always good. (With one good row group the two items race,
// and the bomb's header check usually wins: the first-batch case.)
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
		{"footer_overlap", arcxengine.KindFooter, footerMsg, metrics.ServeCorrupt, []string{
			"SELECT count(*) FROM m",
			"SELECT sum(a) FROM m",
			"SELECT b, count(*) FROM m GROUP BY b",
			"SELECT a, b FROM m ORDER BY a DESC LIMIT 3",
			"SELECT a FROM m", // lazy, but the footer is read before the stream exists
		}},
		{"page_snappy_1g", arcxengine.KindPage, pageMsg, metrics.ServeCorrupt, []string{
			"SELECT sum(c) FROM m",
			"SELECT id, c FROM m ORDER BY id DESC LIMIT 3",
			"SELECT c FROM m", // the first batch: refused before any byte
		}},
		{"limit_delta_2e45", arcxengine.KindLimit, limitMsg, metrics.ServeLimit, []string{
			"SELECT s, count(*) FROM m GROUP BY s",
			"SELECT count(*) FROM m WHERE s = 'v1'",
			"SELECT s FROM m", // the first batch
		}},
		{"schema_depth_129", arcxengine.KindLimit, depthMsg, metrics.ServeLimit, []string{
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
		{"page_snappy_1g", arcxengine.KindPage, "c"},
		{"limit_delta_2e45", arcxengine.KindLimit, "s"},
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
		{"eager footer", []cf1Hour{{10, "footer_overlap"}}, "SELECT sum(a) FROM m"},
		{"eager limit", []cf1Hour{{10, "limit_delta_2e45"}}, "SELECT s, count(*) FROM m GROUP BY s"},
		{"first batch", []cf1Hour{{10, "page_snappy_1g"}}, "SELECT c FROM m"},
		{"mid-stream", []cf1Hour{{10, "good"}, {11, "page_snappy_1g"}}, "SELECT c FROM m"},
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

// A refused file that is gone by the time the error is classified falls back as a
// removed file: the removed-file check runs first, on the path in the refusal's text.
func TestCF1RemovedFileIsCheckedBeforeTheRefusal(t *testing.T) {
	e := newCF1Env(t, ModeServe, cf1Hour{10, "page_snappy_1g"})
	d := e.decide(t, "SELECT sum(c) FROM m")
	plan, ok := e.deps.planEngine(context.Background(), d)
	if !ok {
		t.Fatal("not planned")
	}
	refusal := &arcxengine.ErrCorrupt{Kind: arcxengine.KindPage, Msg: pageMsg,
		Detail: "decode " + e.paths["page_snappy_1g"] + ": row group 0 column c page 0: …; corrupt file"}
	if e.deps.logRemovedBeforeRead(d, plan, refusal) {
		t.Fatal("a present file read as removed")
	}
	if err := os.Remove(e.paths["page_snappy_1g"]); err != nil {
		t.Fatal(err)
	}
	if !e.deps.logRemovedBeforeRead(d, plan, refusal) {
		t.Fatal("a refusal's path must be visible to the removed-file check")
	}
	src, err := os.ReadFile("router.go")
	if err != nil {
		t.Fatal(err)
	}
	body := string(src)
	i := strings.Index(body, "func (h Deps) serveQuery(")
	body = body[i:]
	body = body[:strings.Index(body[1:], "\nfunc ")+1]
	removed, corrupt := strings.Index(body, "h.logRemovedBeforeRead("), strings.Index(body, "arcxengine.AsCorrupt(err)")
	if removed < 0 || corrupt < 0 || removed > corrupt {
		t.Fatalf("serveQuery must check a removed file (%d) before a refusal (%d)", removed, corrupt)
	}
}
