//go:build cgo && arcx_engine

package arcxrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
	"github.com/valyala/fasthttp"

	"github.com/basekick-labs/arc/internal/metrics"
)

// classRecorder records declines and serve outcomes; any other metric panics on the
// nil embedded Metrics, so a decline counted twice or through another method fails.
type classRecorder struct {
	Metrics
	mu       sync.Mutex
	declines []string // mode/class
	outcomes []string
}

func (r *classRecorder) ArcxDecline(_, mode, class string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.declines = append(r.declines, mode+"/"+class)
}
func (r *classRecorder) ArcxServeOutcome(_, outcome string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.outcomes = append(r.outcomes, outcome)
}
func (*classRecorder) ArcxPlanOutcome(string, string) {}

// declineLines are the log lines carrying decline_class, decoded; want of them.
func declineLines(t *testing.T, buf *bytes.Buffer, want int) []map[string]any {
	t.Helper()
	var found []map[string]any
	for _, l := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) != nil {
			continue
		}
		if _, ok := m["decline_class"]; ok {
			found = append(found, m)
		}
	}
	if len(found) != want {
		t.Fatalf("%d decline lines, want %d:\n%s", len(found), want, buf.String())
	}
	return found
}

// checkDeclineLine: the class is a field, the reason rides only in `error` (where
// the global sanitizer applies in a real process), and no field echoes a fixture
// path (the engine keeps file content out of the reason).
func checkDeclineLine(t *testing.T, line map[string]any, level, class, base string) {
	t.Helper()
	if line["level"] != level || line["decline_class"] != class {
		t.Fatalf("line %v, want level %s class %s", line, level, class)
	}
	reason, _ := line["error"].(string)
	if !strings.HasPrefix(reason, "arcx: unsupported: "+class+": ") {
		t.Fatalf("error field %q does not carry the %s reason", reason, class)
	}
	detail := strings.TrimPrefix(reason, "arcx: unsupported: "+class+": ")
	for k, v := range line {
		s, _ := v.(string)
		if k != "error" && strings.Contains(s, detail) {
			t.Fatalf("field %s repeats the reason: %q", k, s)
		}
		if strings.Contains(s, base) {
			t.Fatalf("field %s names a fixture path: %q", k, s)
		}
	}
}

// The case-drift filtered count (cd-reason) and a raw-timestamp group key decline
// through the real engine: each is counted once under its class in serve and in
// shadow, and its reason is logged via Err at today's levels (serve Debug, shadow
// Warn). A class of `unknown` here means a pre-ur-1 libarcx.a was linked.
func TestEngineDeclineClassEndToEnd(t *testing.T) {
	f := newQIFixture(t)
	sdeps, _, _ := serveFixture(t, false)
	cases := []struct {
		name, q, db, class string
		deps               Deps
		converted          func(string) string
	}{
		{"case drift", `SELECT count(*) AS "count" FROM "drift" WHERE ` + gfQW, "prod", metrics.DeclineClassSchema,
			f.deps, func(q string) string { return f.converted(t, q) }},
		{"timestamp key", declinedQuery, "clickbench", metrics.DeclineClassType,
			sdeps, func(string) string { return sdeps.ConvertedSQL }},
	}
	app := fiber.New()
	for _, c := range cases {
		base := c.deps.AllowedDirs[0]
		t.Run(c.name+"/serve", func(t *testing.T) {
			var buf bytes.Buffer
			deps := c.deps
			deps.Logger = zerolog.New(&buf).Level(zerolog.DebugLevel)
			rec := &classRecorder{}
			deps.Metrics, deps.Mode = rec, ModeServe
			deps.ConvertedSQL = c.converted(c.q)
			d := Decide(c.q, c.db, deps)
			if !d.Eligible {
				t.Fatalf("not routed: %s", c.q)
			}
			if r, _, served := RunArrow(context.Background(), d, deps, ModeServe); served || r != nil {
				t.Fatalf("served; the engine must decline %s", c.q)
			}
			// Also the JSON entry (Run): the same serveQuery, its own call.
			fc := app.AcquireCtx(&fasthttp.RequestCtx{})
			defer app.ReleaseCtx(fc)
			if handled, refusal := Run(fc, d, deps, ModeServe, time.Now()); handled || refusal != nil {
				t.Fatalf("Run served; the engine must decline %s", c.q)
			}
			want := metrics.DeclineModeServe + "/" + c.class
			if len(rec.declines) != 2 || rec.declines[0] != want || rec.declines[1] != want {
				t.Fatalf("declines %v, want [%s %s]\n%s", rec.declines, want, want, buf.String())
			}
			if len(rec.outcomes) != 0 {
				t.Fatalf("a decline also moved serve outcomes %v (double count)", rec.outcomes)
			}
			for _, line := range declineLines(t, &buf, 2) {
				checkDeclineLine(t, line, "debug", c.class, base)
			}
			t.Logf("serve: %s", strings.TrimSpace(strings.SplitN(buf.String(), "\n", 2)[0]))
		})
		t.Run(c.name+"/shadow", func(t *testing.T) {
			var buf bytes.Buffer
			deps := c.deps
			deps.Logger = zerolog.New(&buf).Level(zerolog.DebugLevel)
			rec := &classRecorder{}
			deps.Metrics, deps.Mode = rec, ModeShadow
			deps.ConvertedSQL = c.converted(c.q)
			d := Decide(c.q, c.db, deps)
			if !d.Eligible {
				t.Fatalf("not routed: %s", c.q)
			}
			plan, ok := deps.planEngine(context.Background(), d)
			if !ok {
				t.Fatalf("not planned: %s", c.q)
			}
			deps.runShadow(context.Background(), d, plan.sql)
			want := metrics.DeclineModeShadow + "/" + c.class
			if len(rec.declines) != 1 || rec.declines[0] != want {
				t.Fatalf("declines %v, want [%s]\n%s", rec.declines, want, buf.String())
			}
			checkDeclineLine(t, declineLines(t, &buf, 1)[0], "warn", c.class, base)
			t.Logf("shadow: %s", strings.TrimSpace(buf.String()))
		})
	}
}
