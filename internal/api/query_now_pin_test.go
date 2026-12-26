package api

import (
	"bytes"
	"context"
	"go/ast"
	"go/format"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/database"
	"github.com/basekick-labs/arc/internal/pruning"
	"github.com/rs/zerolog"
)

// newPinTestHandler is a handler over a local tree with hours 08-11 of
// 2026-03-31 for db.cpu, at ./data in a temporary working directory (the
// mock backend's root). The mock does not fold names, so the transform cache
// is on whatever volume the test runs on.
func newPinTestHandler(t *testing.T) *QueryHandler {
	t.Helper()
	t.Chdir(t.TempDir())
	for _, h := range []string{"08", "09", "10", "11"} {
		dir := filepath.Join("data", "db", "cpu", "2026", "03", "31", h)
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "f.parquet"), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	p := pruning.NewPartitionPruner(zerolog.Nop())
	return &QueryHandler{
		storage:    &mockLocalBackend{basePath: "./data"},
		pruner:     p,
		queryCache: database.NewQueryCache(time.Minute, 128),
		logger:     zerolog.Nop(),
	}
}

// pinnedTransform runs the transform as executeQuery does: one pin from the
// request clock, on the transform's context.
func pinnedTransform(t *testing.T, h *QueryHandler, at time.Time, sql, headerDB string) (string, bool, time.Time) {
	t.Helper()
	h.requestClock = func() time.Time { return at }
	queryNow := h.requestNow()
	ctx := pruning.WithQueryNow(context.Background(), queryNow)
	got, cached, _, err := h.getTransformedSQLForQueryWithRefs(ctx, sql, headerDB)
	if err != nil {
		t.Fatalf("%s: %v", sql, err)
	}
	pin, _ := pruning.QueryNow(ctx)
	return got, cached, pin
}

func hourIn(sql, hh string) bool { return strings.Contains(sql, "/2026/03/31/"+hh+"/") }

// The transform reads the request's pinned instant on the fast path (header
// database, unquoted interval: arcli's and apex's form) and on the general
// path, never a clock: here every clock has crossed into hour 11 while the
// pin is still in hour 10, and the list must start at the pin's hour 09.
func TestTransformReadsTheRequestPin(t *testing.T) {
	pin := time.Date(2026, 3, 31, 10, 59, 59, 999999999, time.UTC)
	for _, c := range []struct{ sql, headerDB string }{
		{"SELECT time, v FROM cpu WHERE time > now() - INTERVAL 1 HOUR", "db"},
		{"SELECT time, v FROM db.cpu WHERE time > now() - INTERVAL '1 hour'", ""},
		{"SELECT time, v FROM cpu WHERE time > now() - INTERVAL '1 HOURS'", "db"},
	} {
		h := newPinTestHandler(t)
		h.pruner.SetClock(func() time.Time { return pin.Add(time.Second) })
		got, _, at := pinnedTransform(t, h, pin, c.sql, c.headerDB)
		if want := pin.Truncate(time.Microsecond); !at.Equal(want) {
			t.Errorf("pin %s, want %s (UTC, µs)", at, want)
		}
		if !hourIn(got, "09") || hourIn(got, "08") {
			t.Errorf("%s: the list must start at hour 09:\n%s", c.sql, got)
		}
	} // A bare current_timestamp may name a column (pr-ct): without a complete
	// schema anchor lacking it, it prunes nothing.
	h := newPinTestHandler(t)
	h.pruner.SetClock(func() time.Time { return pin.Add(time.Second) })
	ct := "SELECT time, v FROM cpu WHERE time > current_timestamp - INTERVAL '1 HOURS'"
	if got, _, _ := pinnedTransform(t, h, pin, ct, "db"); hourIn(got, "09") || !strings.Contains(got, "/**/") {
		t.Errorf("%s: pruned without a schema anchor:\n%s", ct, got)
	}
}

// A transform-cache hit keeps the request's own pin: the cache holds SQL,
// keyed by the hours the range covers at the pin, so a hit is a list built
// for the same hours (an earlier or a later instant in them), and a request
// whose range starts an hour later misses.
func TestTransformCacheHitUsesTheRequestPin(t *testing.T) {
	h := newPinTestHandler(t)
	// One live hour throughout, so only the pin's range can change the key.
	h.pruner.SetClock(func() time.Time { return time.Date(2026, 3, 31, 11, 30, 0, 0, time.UTC) })
	const q = "SELECT time, v FROM db.cpu WHERE time > now() - INTERVAL '1 hour'"
	a, cachedA, _ := pinnedTransform(t, h, time.Date(2026, 3, 31, 10, 40, 0, 0, time.UTC), q, "")
	if cachedA || !hourIn(a, "09") || hourIn(a, "08") {
		t.Fatalf("first transform: cached=%v\n%s", cachedA, a)
	}
	// An earlier pin in the same hours: a hit, and its lower bound (09:20)
	// is inside the listed hour 09.
	b, cachedB, pinB := pinnedTransform(t, h, time.Date(2026, 3, 31, 10, 20, 0, 0, time.UTC), q, "")
	if !cachedB || b != a {
		t.Fatalf("same hours: cached=%v\n%s", cachedB, b)
	}
	if !pinB.Equal(time.Date(2026, 3, 31, 10, 20, 0, 0, time.UTC)) {
		t.Fatalf("a cache hit must keep the request's pin, got %s", pinB)
	}
	// A pin whose range starts in hour 10 keys differently: rebuilt, without 09.
	c, cachedC, _ := pinnedTransform(t, h, time.Date(2026, 3, 31, 11, 5, 0, 0, time.UTC), q, "")
	if cachedC || hourIn(c, "09") || !hourIn(c, "10") {
		t.Fatalf("next hour: cached=%v\n%s", cachedC, c)
	}
}

// executeQuery and executeQueryArrow pin once, after any wait and before the
// transform, and hand the SAME instant to the transform's context and to the
// context the arcx hook reads; the hook copies it into the router's Deps.
func TestRequestPinIsWiredToTransformAndRouter(t *testing.T) {
	body := func(path, name string) string {
		t.Helper()
		fset := token.NewFileSet()
		file, err := parser.ParseFile(fset, path, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, d := range file.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && fn.Name.Name == name {
				var b bytes.Buffer
				if err := format.Node(&b, fset, fn.Body); err != nil {
					t.Fatal(err)
				}
				return b.String()
			}
		}
		t.Fatalf("%s missing from %s", name, path)
		return ""
	}
	order := func(fn, src string, parts ...string) {
		t.Helper()
		at := 0
		for _, p := range parts {
			i := strings.Index(src[at:], p)
			if i < 0 {
				t.Fatalf("%s: %q missing or out of order", fn, p)
			}
			at += i + len(p)
		}
	}
	q := body("query.go", "executeQuery")
	if strings.Count(q, "h.requestNow()") != 1 {
		t.Fatal("executeQuery must pin exactly once")
	}
	order("executeQuery", q,
		"h.freshWait(",
		"queryNow := h.requestNow()",
		"transformCtx = pruning.WithQueryNow(transformCtx, queryNow)",
		"h.getTransformedSQLForQueryWithRefs(transformCtx,",
		"ctx = pruning.WithQueryNow(ctx, queryNow)",
		"h.tryArcxRouter(c, ctx,")
	a := body("query_arrow.go", "executeQueryArrow")
	if strings.Count(a, "h.requestNow()") != 1 {
		t.Fatal("executeQueryArrow must pin exactly once")
	}
	order("executeQueryArrow", a,
		"queryNow := h.requestNow()",
		"transformCtx = pruning.WithQueryNow(transformCtx, queryNow)",
		"h.getTransformedSQLWithRefs(transformCtx,",
		"ctx = pruning.WithQueryNow(ctx, queryNow)",
		"arcxArrowDispatch(\n\t\t\th, c, ctx,")
	order("tryArcxRouter", body("arcx_hook.go", "tryArcxRouter"), "Now:", "queryNowOf(ctx)", "arcxrouter.Decide(")
	order("tryArcxRouterArrow", body("arcx_hook.go", "tryArcxRouterArrow"), "Now:", "queryNowOf(execCtx)", "arcxrouter.Decide(")
}

// A transform-cache producer that pinned nothing (estimate, queryMeasurement,
// the Flight SQL schema route, the fresh-flush dry run) takes one instant for
// the key and the list. Its clock steps across the hour a relative bound
// reaches (now() - 10 minutes at 11:10:00): the entry it stores is keyed to the
// hour its list starts at, so a pinned request at the first instant that hits
// it reads hour 10.
func TestUnpinnedProducerKeysAndListsAtOneInstant(t *testing.T) {
	h := newPinTestHandler(t)
	h.pruner.SetClock(func() time.Time { return time.Date(2026, 3, 31, 11, 30, 0, 0, time.UTC) })
	const q = "SELECT time, v FROM db.cpu WHERE time > now() - INTERVAL '10 minutes'"
	before := time.Date(2026, 3, 31, 11, 9, 59, 999999000, time.UTC)
	after := time.Date(2026, 3, 31, 11, 10, 0, 1000, time.UTC)
	reads := 0
	h.requestClock = func() time.Time {
		reads++
		if reads == 1 {
			return before
		}
		return after
	}
	prod, cached, _, err := h.getTransformedSQLWithRefs(context.Background(), q, "")
	if err != nil || cached {
		t.Fatalf("producer: cached=%v err=%v", cached, err)
	}
	if reads != 1 {
		t.Fatalf("the producer read its clock %d times, want once", reads)
	}
	if !hourIn(prod, "10") {
		t.Fatalf("the list must start at the key's hour 10:\n%s", prod)
	}
	keyCtx := pruning.WithQueryNow(context.Background(), before)
	if got, _, ok := h.queryCache.GetWithMetadata(h.queryTransformCacheKey(keyCtx, q, "")); !ok || got != prod {
		t.Fatalf("the entry must be keyed at the instant its list was built (hit=%v)", ok)
	}
	cons, hit, _ := pinnedTransform(t, h, before, q, "")
	if !hit || !hourIn(cons, "10") {
		t.Fatalf("pinned consumer: cached=%v\n%s", hit, cons)
	}
}
