package arcxrouter

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
)

// Every class the parser can return is a cell of the closed arcx_decline set, and
// every cell has a producer: a class missing from metrics would count as `invalid`
// silently (the counting call sites sit behind the arcx_engine tag). Compared as
// SETS: a class the engine adds later is appended after Arc's own cells there (the
// index is the slot), so the two orders legitimately differ.
func TestDeclineClassesMatchTheMetricsSet(t *testing.T) {
	produced := map[string]bool{arcxengine.ClassUnknown: true, arcxengine.ClassUnrecognized: true}
	for _, c := range arcxengine.DeclineClasses() {
		if produced[c] {
			t.Fatalf("engine class %q repeats or collides with an Arc label", c)
		}
		produced[c] = true
	}
	cells := map[string]bool{}
	for _, c := range metrics.ArcxDeclineClasses() {
		if cells[c] {
			t.Fatalf("metrics class %q repeats", c)
		}
		cells[c] = true
		if !produced[c] {
			t.Errorf("metrics cell %q has no producer", c)
		}
	}
	for c := range produced {
		if !cells[c] {
			t.Errorf("class %q is not a metrics cell: it would count as invalid", c)
		}
	}
}

type declineRec struct{ got []string }

func (r *declineRec) ArcxDecline(shape, mode, class string) {
	r.got = append(r.got, shape+"/"+mode+"/"+class)
}

func TestCountEngineDeclineByTypeOnly(t *testing.T) {
	r := &declineRec{}
	// An old engine: no reason, still a decline (gotcha #4: the type decides).
	class, declined := countEngineDecline(r, "scan", metrics.DeclineModeServe, arcxengine.ErrUnsupported{})
	if !declined || class != metrics.DeclineClassUnknown {
		t.Fatalf("empty decline: %q %v", class, declined)
	}
	// An engine error whose text looks like a decline reason is not a decline.
	for _, err := range []error{
		errors.New("arcx: unsupported: cap: too many keys"),
		errors.New("cap: too many keys"),
	} {
		if class, declined := countEngineDecline(r, "scan", metrics.DeclineModeServe, err); declined || class != "" {
			t.Fatalf("%v counted as a decline (%q)", err, class)
		}
	}
	if len(r.got) != 1 || r.got[0] != "scan/serve/unknown" {
		t.Fatalf("recorded %v", r.got)
	}
}

// The reason travels only through Err (so the global sanitizer applies); the class
// is its own field.
func TestWithDeclineLogsReasonOnlyThroughErr(t *testing.T) {
	const reason = "schema: column name case differs across files (`Host` vs `host`)"
	saved := zerolog.ErrorMarshalFunc
	defer func() { zerolog.ErrorMarshalFunc = saved }()
	zerolog.ErrorMarshalFunc = func(error) interface{} { return "SANITIZED" }

	var buf bytes.Buffer
	log := zerolog.New(&buf)
	withDecline(log.Warn(), metrics.DeclineClassSchema, errors.New("arcx: unsupported: "+reason)).
		Str("shape", "scan").Msg("arcx shadow: engine declined an eligible shape")

	if strings.Contains(buf.String(), "Host") || strings.Contains(buf.String(), "case differs") {
		t.Fatalf("the reason escaped Err: %s", buf.String())
	}
	var line map[string]any
	if err := json.Unmarshal(buf.Bytes(), &line); err != nil {
		t.Fatal(err)
	}
	if line["decline_class"] != "schema" || line["error"] != "SANITIZED" || line["level"] != "warn" {
		t.Fatalf("line %v", line)
	}
}

// Both engine call sites (engineStream's callers) count through countEngineDecline with their own mode, and
// nothing else moves a `declined` bucket: a direct ServeDeclined/ShadowDeclined
// increment beside IncArcxDecline would double-count and break the row sum. The
// files are tagged, so this reads their source.
func TestEngineDeclineWiring(t *testing.T) {
	src := func(p string) string {
		b, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		return string(b)
	}
	router := src("router.go")
	// bn-1b: the engine is called in one place, engineStream (which serves the result
	// under its delivered schema), from the two sites.
	if n := strings.Count(router, "arcxengine.QueryStream("); n != 1 {
		t.Fatalf("router.go calls the engine in %d places; only engineStream may", n)
	}
	if n := strings.Count(router, "engineStream(") - strings.Count(router, "func engineStream("); n != 2 {
		t.Fatalf("router.go has %d engine call sites; each must count its declines", n)
	}
	// Each mode inside its own function, so a swap between the sites fails here.
	body := func(sig string) string {
		i := strings.Index(router, sig)
		if i < 0 {
			t.Fatalf("router.go has no %s", sig)
		}
		rest := router[i+len(sig):]
		if j := strings.Index(rest, "\nfunc "); j >= 0 {
			rest = rest[:j]
		}
		return rest
	}
	for _, c := range []struct{ fn, want string }{
		{"func (h Deps) runShadow(", "countEngineDecline(h.Metrics, d.Shape, metrics.DeclineModeShadow, err)"},
		{"func (h Deps) serveQuery(", "countEngineDecline(h.Metrics, d.Shape, metrics.DeclineModeServe, err)"},
	} {
		if strings.Count(router, c.want) != 1 || !strings.Contains(body(c.fn), c.want) {
			t.Fatalf("router.go: %s must hold the one %s", c.fn, c.want)
		}
	}
	for _, bad := range []string{"metrics.ServeDeclined", "metrics.ShadowDeclined"} {
		if strings.Contains(router, bad) {
			t.Fatalf("router.go names %s: declines are counted only through ArcxDecline", bad)
		}
	}
	// The hook names ServeDeclined only to refuse it (TestArcxServeOutcomeRefusesDeclined).
	hook := src("../api/arcx_hook.go")
	for _, bad := range []string{"IncArcxServeOutcome(metrics.ServeDeclined)", "IncArcxShadowOutcome(metrics.ShadowDeclined)", "metrics.ShadowDeclined"} {
		if strings.Contains(hook, bad) {
			t.Fatalf("arcx_hook.go names %s: declines are counted only through IncArcxDecline", bad)
		}
	}
	if !strings.Contains(hook, "metrics.Get().IncArcxDecline(mode, class)") {
		t.Fatal("arcx_hook.go's ArcxDecline does not call IncArcxDecline")
	}
}
