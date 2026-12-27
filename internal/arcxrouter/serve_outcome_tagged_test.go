// Serve outcome counters: every serve-mode engine call lands in exactly one
// bucket, through the real engine. The recorder embeds a nil Metrics, so any
// OTHER metric call on these paths panics — which also proves a serve error no
// longer reaches the shadow `error` counter.

//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/gofiber/fiber/v2"

	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
)

type outcomeRecorder struct {
	Metrics  // nil: any method other than ArcxServeOutcome / ArcxDecline / ArcxPlanOutcome panics
	outcomes []string
	plans    []string
	classes  []string // mode/class of each ArcxDecline
}

func (r *outcomeRecorder) ArcxServeOutcome(_, outcome string) {
	r.outcomes = append(r.outcomes, outcome)
}

// ArcxDecline is a serve path's `declined` outcome (metrics.IncArcxDecline moves
// arcx_serve.declined), so it lands in outcomes like the other buckets.
func (r *outcomeRecorder) ArcxDecline(_, mode, class string) {
	if mode == metrics.DeclineModeServe {
		r.outcomes = append(r.outcomes, metrics.ServeDeclined)
	} else {
		r.outcomes = append(r.outcomes, mode+"/declined")
	}
	r.classes = append(r.classes, mode+"/"+class)
}

// ArcxPlanOutcome records, so tests can assert the planning cell; any OTHER metric
// call still panics on the nil embedded Metrics.
func (r *outcomeRecorder) ArcxPlanOutcome(shape, outcome string) {
	r.plans = append(r.plans, shape+"/"+outcome)
}

// serveFixture writes clickbench/hits/.../a.parquet: a good file, or garbage
// that the engine fails to read (an execution error, not a decline).
func serveFixture(t *testing.T, corrupt bool) (Deps, *outcomeRecorder, string) {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	base := t.TempDir()
	dir := filepath.Join(base, "clickbench", "hits", "2026", "02", "03", "10")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "a.parquet")
	if corrupt {
		if err := os.WriteFile(file, []byte("PAR1this is not a parquet footerPAR1"), 0o644); err != nil {
			t.Fatal(err)
		}
	} else if _, err := db.Exec(`COPY (SELECT TIMESTAMPTZ '2026-02-03 10:00:00+00' + to_seconds(r) AS time,
		['a', 'b'][1 + r % 2] AS SearchPhrase FROM range(100) t(r)) TO '` + file + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	rec := &outcomeRecorder{}
	deps := withLocalRead(t, newLocalDeps(t, base), "clickbench", "hits")
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	deps.Mode = ModeServe
	deps.Metrics = rec
	return deps, rec, file
}

func decide(t *testing.T, deps Deps, q string) Decision {
	t.Helper()
	d := Decide(q, "clickbench", deps)
	if !d.Eligible {
		t.Fatalf("should route: %s", q)
	}
	return d
}

func wantOutcomes(t *testing.T, rec *outcomeRecorder, want ...string) {
	t.Helper()
	if len(rec.outcomes) != len(want) {
		t.Fatalf("outcomes %v, want %v", rec.outcomes, want)
	}
	for i := range want {
		if rec.outcomes[i] != want[i] {
			t.Fatalf("outcomes %v, want %v", rec.outcomes, want)
		}
	}
}

const (
	servedQuery = "SELECT SearchPhrase, count(*) FROM hits GROUP BY 1"
	// A raw timestamp group key routes (the router cannot see types) and the
	// engine declines it. If arcx learns this shape, pick another engine decline.
	declinedQuery = "SELECT time, SearchPhrase, count(*) FROM hits GROUP BY 1, 2"
)

// On success RunArrow counts nothing: its caller (the Arrow hook) may still turn
// the reader down and counts served or canceled itself.
func TestServeOutcomeArrowLeavesServedToCaller(t *testing.T) {
	deps, rec, _ := serveFixture(t, false)
	r, _, served := RunArrow(context.Background(), decide(t, deps, servedQuery), deps, ModeServe)
	if !served || r == nil {
		t.Fatal("should serve")
	}
	r.Release()
	wantOutcomes(t, rec)
}

func TestServeOutcomeArrowDeclined(t *testing.T) {
	deps, rec, _ := serveFixture(t, false)
	if _, _, served := RunArrow(context.Background(), decide(t, deps, declinedQuery), deps, ModeServe); served {
		t.Fatal("the engine must decline a raw timestamp key")
	}
	wantOutcomes(t, rec, metrics.ServeDeclined)
}

func TestServeOutcomeArrowError(t *testing.T) {
	deps, rec, _ := serveFixture(t, true)
	if _, _, served := RunArrow(context.Background(), decide(t, deps, servedQuery), deps, ModeServe); served {
		t.Fatal("a corrupt file cannot serve")
	}
	wantOutcomes(t, rec, metrics.ServeError)
}

// A planned file removed before the engine reads it is DuckDB's to answer, not an
// arcx error: planned, removed, then queried.
func TestServeOutcomeFileRemoved(t *testing.T) {
	deps, rec, file := serveFixture(t, false)
	d := decide(t, deps, servedQuery)
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok {
		t.Fatal("planEngine declined")
	}
	if err := os.Remove(file); err != nil {
		t.Fatal(err)
	}
	if r, refused := deps.serveQuery(d, plan, "arcx serve"); r != nil || refused != nil {
		t.Fatal("a removed file cannot serve")
	}
	wantOutcomes(t, rec, metrics.ServeFileRemoved)
}

func TestServeOutcomeRunServeServedAndNoStreamer(t *testing.T) {
	deps, rec, _ := serveFixture(t, false)
	d := decide(t, deps, servedQuery)
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok {
		t.Fatal("planEngine declined")
	}
	// No streamer wired: the reader is released and DuckDB answers.
	if handled, _ := deps.runServe(nil, context.Background(), d, plan, time.Now()); handled {
		t.Fatal("no streamer: must fall back")
	}
	wantOutcomes(t, rec, metrics.ServeNoStreamer)

	rec.outcomes = nil
	deps.ServeStream = func(_ *fiber.Ctx, r array.RecordReader, _ time.Time) bool {
		r.Release()
		return true
	}
	if handled, _ := deps.runServe(nil, context.Background(), d, plan, time.Now()); !handled {
		t.Fatal("with a streamer: must serve")
	}
	wantOutcomes(t, rec, metrics.ServeServed)

	// A streamer that does not take the reader: canceled, not served.
	rec.outcomes = nil
	deps.ServeStream = func(_ *fiber.Ctx, r array.RecordReader, _ time.Time) bool {
		r.Release()
		return false
	}
	if handled, _ := deps.runServe(nil, context.Background(), d, plan, time.Now()); handled {
		t.Fatal("a streamer that declines must not report handled")
	}
	wantOutcomes(t, rec, metrics.ServeCanceled)
}

// The headline fix, on the JSON/msgpack path itself: an engine error there is a
// serve error, and never reaches the shadow counter (the recorder's nil Metrics
// would panic on ArcxShadowError).
func TestServeOutcomeRunServeError(t *testing.T) {
	deps, rec, _ := serveFixture(t, true)
	d := decide(t, deps, servedQuery)
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok {
		t.Fatal("planEngine declined")
	}
	if handled, _ := deps.runServe(nil, context.Background(), d, plan, time.Now()); handled {
		t.Fatal("a corrupt file cannot serve")
	}
	wantOutcomes(t, rec, metrics.ServeError)
}

// arcx_plan: each request's planning outcome lands in exactly its cell, once.
func TestPlanOutcomeCountedPerRequest(t *testing.T) {
	deps, rec, file := serveFixture(t, false)
	glob, err := storage.GetStoragePath(deps.Storage, "clickbench", "hits")
	if err != nil {
		t.Fatal(err)
	}
	local := "SELECT * FROM read_parquet(" + quotePath(glob) + ", hive_partitioning=false)"
	for _, c := range []struct {
		name, converted string
		exclude         bool
		want            string
	}{
		{"planned", local, false, "scan_agg_grouped/planned"},
		{"cold tier", "SELECT * FROM read_parquet([" + quotePath(glob) + ", 's3://cold/clickbench/hits/**/*.parquet'])", false, "scan_agg_grouped/outside_local"},
		{"unparsed", "", false, "scan_agg_grouped/read_unparsed"},
		{"exclusion wrapper", "SELECT * FROM (SELECT * EXCLUDE (__arc_file) FROM read_parquet(" + quotePath(glob) + ", filename='__arc_file') WHERE __arc_file NOT IN ('x'))", false, "scan_agg_grouped/open_compaction_sql"},
		{"exclusion snapshot", local, true, "scan_agg_grouped/open_compaction_snapshot"},
	} {
		t.Run(c.name, func(t *testing.T) {
			rec.plans, rec.outcomes = nil, nil
			d := deps
			d.ConvertedSQL = c.converted
			if c.exclude {
				rel, _ := filepath.Rel(d.Storage.(*storage.LocalBackend).GetBasePath(), file)
				d.Exclude = func(context.Context, string) []string { return []string{filepath.ToSlash(rel)} }
			}
			r, _, _ := RunArrow(context.Background(), decide(t, d, servedQuery), d, ModeServe)
			if r != nil {
				r.Release()
			}
			if len(rec.plans) != 1 || rec.plans[0] != c.want {
				t.Fatalf("plan outcomes %v, want [%s]", rec.plans, c.want)
			}
		})
	}
}
