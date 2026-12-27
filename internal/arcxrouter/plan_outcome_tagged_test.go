//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/storage"
)

// planRecorder records planning outcomes and ignores every other metric, so it can
// ride along a shadow run (whose goroutine reports shadow outcomes).
type planRecorder struct {
	mu    sync.Mutex
	plans []string
}

func (r *planRecorder) ArcxPlanOutcome(shape, outcome string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.plans = append(r.plans, shape+"/"+outcome)
}
func (r *planRecorder) got() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.plans...)
}
func (*planRecorder) ArcxShadowMatch(string)            {}
func (*planRecorder) ArcxShadowMismatch(string)         {}
func (*planRecorder) ArcxShadowArgDivergence(string)    {}
func (*planRecorder) ArcxShadowOracleDivergence(string) {}
func (*planRecorder) ArcxShadowTieDivergence(string)    {}
func (*planRecorder) ArcxShadowError(string)            {}
func (*planRecorder) ArcxServeOutcome(string, string)   {}
func (*planRecorder) ArcxShadowOracleError(string)      {}
func (*planRecorder) ArcxShadowErrorAgree(string)       {}
func (*planRecorder) ArcxShadowPanic(string)            {}
func (*planRecorder) ArcxShadowErrorCorrupt(string)     {}
func (*planRecorder) ArcxShadowSkipped(string, string)  {}
func (*planRecorder) ArcxDecline(_, _, _ string)        {}
func (*planRecorder) ArcxLatency(string, string, int64) {}

// Run (the JSON/msgpack entry) counts each request's outcome in serve AND shadow mode
// (shadow is the default), planned and refused alike (deep review: moving the count
// off either path passed every test).
func TestPlanOutcomeCountedOnRun(t *testing.T) {
	app := fiber.New()
	for _, mode := range []Mode{ModeServe, ModeShadow} {
		for _, c := range []struct {
			name      string
			converted func(deps Deps) string
			want      string
		}{
			{"planned", func(deps Deps) string { return withLocalRead(t, deps, "clickbench", "hits").ConvertedSQL }, "scan_agg_grouped/planned"},
			{"refused", func(Deps) string { return "" }, "scan_agg_grouped/read_unparsed"},
		} {
			t.Run(map[Mode]string{ModeServe: "serve", ModeShadow: "shadow"}[mode]+"/"+c.name, func(t *testing.T) {
				deps, _, _ := serveFixture(t, false)
				rec := &planRecorder{}
				deps.Metrics, deps.Mode = rec, mode
				deps.ConvertedSQL = c.converted(deps)
				fc := app.AcquireCtx(&fasthttp.RequestCtx{})
				defer app.ReleaseCtx(fc)
				Run(fc, decide(t, deps, servedQuery), deps, mode, time.Now())
				if got := rec.got(); len(got) != 1 || got[0] != c.want {
					t.Fatalf("plan outcomes %v, want [%s]", got, c.want)
				}
			})
		}
	}
}

// The refusal reasons the other tests do not reach, each through planEngineOutcome.
func TestPlanOutcomeReasons(t *testing.T) {
	deps, _, file := serveFixture(t, false)
	local := withLocalRead(t, deps, "clickbench", "hits").ConvertedSQL
	d := decide(t, deps, servedQuery)

	// not_local: a non-local (here: absent) backend.
	nl := deps
	nl.Storage = nil
	if _, got := nl.planEngineOutcome(context.Background(), d); got != planNotLocal {
		t.Errorf("not local: %s", got)
	}
	// no_storage_path: a reserved database name.
	nsp := d
	nsp.Ctx = arcxengine.Context{Database: "_reserved", Measurement: "hits", TimeColumn: "time", AllowedDirs: d.Ctx.AllowedDirs}
	if _, got := deps.planEngineOutcome(context.Background(), nsp); got != planNoStoragePath {
		t.Errorf("no storage path: %s", got)
	}
	// not_one_read: two reads.
	two := deps
	two.ConvertedSQL = local + " UNION ALL " + local
	if _, got := two.planEngineOutcome(context.Background(), d); got != planNotOneRead {
		t.Errorf("two reads: %s", got)
	}
	// engine_sql: a decision the builder cannot render.
	bad := d
	bad.Shape = "no_such_shape"
	ok := deps
	ok.ConvertedSQL = local
	if _, got := ok.planEngineOutcome(context.Background(), bad); got != planEngineSQL {
		t.Errorf("engine sql: %s", got)
	}
	// canceled: the request ended while the router listed.
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, got := ok.planEngineOutcome(ctx, d); got != planCanceled {
		t.Errorf("canceled: %s", got)
	}
	// unreadable under the whole glob: one label for one cause (a partition read says
	// the same).
	if os.Geteuid() != 0 {
		dir := filepath.Dir(file)
		if err := os.Chmod(dir, 0); err != nil {
			t.Fatal(err)
		}
		_, got := ok.planEngineOutcome(context.Background(), d)
		_ = os.Chmod(dir, 0o755)
		if got != planUnreadable {
			t.Errorf("unreadable directory under **: %s", got)
		}
	}
	// outside_root: a path the walk cannot place under the storage root.
	base := deps.Storage.(*storage.LocalBackend).GetBasePath()
	// A path that exists on no level, so the walk reaches the filesystem root (a temp
	// dir would meet macOS's /var symlink first, also a refusal).
	if r := symlinkOnPath(base, "/no-such-arcx-root/x", map[string]bool{}); r.reason != planOutsideRoot {
		t.Errorf("outside root: %+v", r)
	}
}
