//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/storage"
)

// entries-parity: the engine's file list is the files DuckDB's glob reads, or the
// query is not planned. Each anomaly below is one DuckDB's glob reads differently
// from the engine's listing; Arc writes none of them.
type parityTree struct {
	t      *testing.T
	db     *sql.DB
	base   string
	hour   string // prod/cpu/2026/02/03/10 (absolute)
	anchor string
	deps   Deps
}

func newParityTree(t *testing.T) *parityTree {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	base := t.TempDir()
	p := &parityTree{t: t, db: db, base: base, hour: filepath.Join(base, "prod", "cpu", "2026", "02", "03", "10")}
	p.parquet(filepath.Join(p.hour, "a.parquet"), 10)
	p.parquet(filepath.Join(base, "prod", "cpu", "2026", "02", "03", "daily.parquet"), 5)
	p.anchor = filepath.Join(t.TempDir(), "schema", "cpu.parquet")
	p.deps = newLocalDeps(t, base)
	p.deps.IsAnchorFor = func(path, d, m string) bool { return path == p.anchor }
	return p
}

func (p *parityTree) parquet(path string, n int) {
	p.t.Helper()
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		p.t.Fatal(err)
	}
	if _, err := p.db.Exec(`COPY (SELECT TIMESTAMPTZ '2026-02-03 10:00:00+00' + to_seconds(r) AS time, r::DOUBLE AS v
		FROM range(` + strconv.Itoa(n) + `) t(r)) TO '` + path + `' (FORMAT parquet)`); err != nil {
		p.t.Fatal(err)
	}
}

func (p *parityTree) glob() string {
	g, err := storage.GetStoragePath(p.deps.Storage, "prod", "cpu")
	if err != nil {
		p.t.Fatal(err)
	}
	return g
}

// converted is DuckDB's read: the measurement's `**` glob (unpruned), or the pruner's
// hour and day patterns for 2026-02-03 10:00 (pruned).
func (p *parityTree) converted(pruned bool) string {
	paths := []string{quotePath(p.anchor)}
	if pruned {
		paths = append(paths, quotePath(filepath.ToSlash(p.hour)+"/*.parquet"),
			quotePath(filepath.ToSlash(filepath.Dir(p.hour))+"/*.parquet"))
	} else {
		paths = append(paths, quotePath(p.glob()))
	}
	return "SELECT count(*) FROM read_parquet([" + strings.Join(paths, ", ") + "], hive_partitioning=false, union_by_name=true)"
}

// The engine prunes only a scan or date_trunc shape bounded on both sides
// (engineTimeWhere); every other query takes its full listing.
const (
	unbounded  = "SELECT count(*) FROM cpu"
	startOnly  = "SELECT v FROM cpu WHERE time >= '2026-02-03T10:00:00Z'"
	bounded    = "SELECT v FROM cpu WHERE time >= '2026-02-03T10:00:00Z' AND time < '2026-02-03T11:00:00Z'"
	aggBounded = "SELECT count(*) FROM cpu WHERE time >= '2026-02-03T10:00:00Z' AND time < '2026-02-03T11:00:00Z'"
)

// plans reports whether q plans against DuckDB's read (pruned or not).
func (p *parityTree) plans(q string, pruned bool) bool {
	p.t.Helper()
	d := Decide(q, "prod", p.deps)
	if !d.Eligible {
		p.t.Fatalf("should route: %s", q)
	}
	deps := p.deps
	deps.ConvertedSQL = p.converted(pruned)
	_, ok := deps.planEngine(context.Background(), d)
	return ok
}

// duckCount is DuckDB's own count over its read: the oracle that the anomaly matters.
func (p *parityTree) duckCount(pruned bool) int64 {
	p.t.Helper()
	sql := strings.Replace(p.converted(pruned), p.anchor, "", 1)
	sql = strings.Replace(sql, "['', ", "[", 1)
	var n int64
	if err := p.db.QueryRow(sql).Scan(&n); err != nil {
		p.t.Fatal(err)
	}
	return n
}

func TestEntriesParityNormalTreePlans(t *testing.T) {
	p := newParityTree(t)
	// Arc's own debris: in-flight writes, staging partials, OS files. Not *.parquet,
	// so DuckDB's patterns never read them either.
	for _, f := range []string{".arc-123.tmp", "a.parquet.part", ".DS_Store"} {
		if err := os.WriteFile(filepath.Join(p.hour, f), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	for _, c := range []struct {
		q      string
		pruned bool
	}{{unbounded, false}, {startOnly, true}, {bounded, true}, {startOnly, false}} {
		if !p.plans(c.q, c.pruned) {
			t.Errorf("%s (duckdb pruned=%v): a normal tree must plan", c.q, c.pruned)
		}
	}
}

func TestEntriesParityRefuses(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup func(p *parityTree)
		// the query shapes that must refuse: on the engine's full listing (unbounded,
		// DuckDB unpruned) and its pruned path (bounded, DuckDB pruned).
		full, prunedPath bool
	}{
		{"dot-file", func(p *parityTree) { p.parquet(filepath.Join(p.hour, ".dot.parquet"), 7) }, true, true},
		{"symlink to a listed file", func(p *parityTree) {
			if err := os.Symlink(filepath.Join(p.hour, "a.parquet"), filepath.Join(p.hour, "dup.parquet")); err != nil {
				p.t.Fatal(err)
			}
		}, true, true},
		{"broken symlink", func(p *parityTree) {
			if err := os.Symlink(filepath.Join(p.base, "gone.parquet"), filepath.Join(p.hour, "gone.parquet")); err != nil {
				p.t.Fatal(err)
			}
		}, true, true},
		{"symlinked hour directory", func(p *parityTree) {
			other := filepath.Join(p.base, "elsewhere")
			p.parquet(filepath.Join(other, "l.parquet"), 3)
			if err := os.Symlink(other, filepath.Join(filepath.Dir(p.hour), "11")); err != nil {
				p.t.Fatal(err)
			}
		}, true, false},
		{"name the listing's key rules drop", func(p *parityTree) {
			p.parquet(filepath.Join(p.hour, strings.Repeat("n", 246)+".parquet"), 2)
		}, true, true},
		{"directory named like a data file", func(p *parityTree) {
			if err := os.MkdirAll(filepath.Join(p.hour, "x.parquet"), 0o755); err != nil {
				p.t.Fatal(err)
			}
		}, true, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			p := newParityTree(t)
			c.setup(p)
			if c.full && p.plans(unbounded, false) {
				t.Errorf("full listing: must not plan")
			}
			if c.prunedPath && p.plans(bounded, true) {
				t.Errorf("pruned path: must not plan")
			}
		})
	}
}

// The divergence is real: DuckDB's glob reads the dot-file and the symlink twice.
func TestEntriesParityDuckDBReadsWhatTheListingDrops(t *testing.T) {
	p := newParityTree(t)
	base := p.duckCount(false)
	p.parquet(filepath.Join(p.hour, ".dot.parquet"), 7)
	if got := p.duckCount(false); got != base+7 {
		t.Fatalf("DuckDB `**` over a dot-file: %d, want %d", got, base+7)
	}
	if err := os.Symlink(filepath.Join(p.hour, "a.parquet"), filepath.Join(p.hour, "dup.parquet")); err != nil {
		t.Fatal(err)
	}
	if got := p.duckCount(false); got != base+7+10 {
		t.Fatalf("DuckDB `**` over a symlink to a listed file: %d, want %d (read twice)", got, base+17)
	}
	local := p.deps.Storage.(*storage.LocalBackend)
	keys, _ := local.List(context.Background(), "prod/cpu/")
	for _, k := range keys {
		if strings.HasSuffix(k, ".dot.parquet") {
			t.Fatal("the listing drops a dot-file")
		}
	}
}

// A data file off Arc's layout: read by both when DuckDB's read is the whole tree, by
// the engine alone when DuckDB's read is pruned (a start-only range).
func TestEntriesParityOffLayoutFile(t *testing.T) {
	p := newParityTree(t)
	p.parquet(filepath.Join(filepath.Dir(p.hour), "10.bak", "a.parquet"), 10)
	if !p.plans(unbounded, false) {
		t.Error("DuckDB unpruned reads the whole tree too: must plan")
	}
	if p.plans(startOnly, true) {
		t.Error("DuckDB pruned skips it while the engine's full listing reads it: must not plan")
	}
	if !p.plans(bounded, true) {
		t.Error("both pruned to the same hours: must plan")
	}
	if p.plans(aggBounded, true) {
		t.Error("an aggregate's full listing against DuckDB's pruned read: must not plan")
	}
	if base := p.duckCount(true); base != 15 {
		t.Fatalf("DuckDB pruned count %d, want 15 (the .bak copy unread)", base)
	}
}

// An unreadable partition directory: DuckDB's glob fails on it; the engine's pruned
// path must not answer as if it were empty.
func TestEntriesParityUnreadablePartition(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads every directory")
	}
	p := newParityTree(t)
	if err := os.Chmod(p.hour, 0o000); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(p.hour, 0o755) })
	if p.plans(bounded, true) {
		t.Error("an unreadable partition must not plan")
	}
}

func TestInPartitionLayout(t *testing.T) {
	for rel, want := range map[string]bool{
		"2026/02/03/10/a.parquet":   true,
		"2026/02/03/a.parquet":      true,
		"a.parquet":                 false,
		"2026/02/03/10/x/a.parquet": false,
		"2026/02/03/1b/a.parquet":   false,
		"2026/2/03/a.parquet":       false,
		"2026/02/03/24/a.parquet":   false,
		"2026/13/03/a.parquet":      false,
		"2026/02/30/a.parquet":      false,
		"2024/02/29/23/a.parquet":   true,
		".hid/02/03/a.parquet":      false,
	} {
		if got := inPartitionLayout(rel); got != want {
			t.Errorf("%q: %v, want %v", rel, got, want)
		}
	}
}

// An impossible date in a layout-shaped path (deep review H1, probed end to end: a copy
// under `…/24/` doubled a bounded count in serve mode). The pruner never generates it,
// so DuckDB's pruned read never opens it; the engine's full listing would.
func TestEntriesParityImpossibleDate(t *testing.T) {
	for _, rel := range []string{"24/copy.parquet", "../../13/03/copy.parquet"} {
		p := newParityTree(t)
		p.parquet(filepath.Join(filepath.Dir(p.hour), rel), 10)
		if p.plans(aggBounded, true) {
			t.Errorf("%s: an aggregate's full listing against DuckDB's pruned read must not plan", rel)
		}
		if p.plans(startOnly, true) {
			t.Errorf("%s: a start-only full listing against DuckDB's pruned read must not plan", rel)
		}
		if !p.plans(unbounded, false) {
			t.Errorf("%s: both reading the whole tree: must plan", rel)
		}
	}
}

// DuckDB reading the whole tree while the engine could prune: the engine follows
// DuckDB's read (deep review L2), so a file outside the pruned partitions is still read.
func TestEntriesParityFollowsAnUnprunedRead(t *testing.T) {
	p := newParityTree(t)
	p.parquet(filepath.Join(filepath.Dir(p.hour), "10.bak", "a.parquet"), 10)
	d := Decide(bounded, "prod", p.deps)
	deps := p.deps
	deps.ConvertedSQL = p.converted(false)
	plan, ok := deps.planEngine(context.Background(), d)
	if !ok || !strings.Contains(plan.sql, "10.bak") {
		t.Fatalf("planned=%v: the engine must read what DuckDB's whole-tree read does: %s", ok, plan.sql)
	}
}
