//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// tier-guard: the router's own open-compaction snapshot removing a file means the
// rewrite (its own, earlier snapshot) and the engine need not read the same side of
// the compaction, so the query is not planned. engineQueryEntries' filtering itself is
// pinned in engine_paths_exclude_test.
func TestOpenCompactionExclusionIsNotPlanned(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "db", "m", "2026", "10", "20", "10")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, f := range []string{"in.parquet", "out_b1_compacted.parquet"} {
		if err := os.WriteFile(filepath.Join(dir, f), []byte("x"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	be, err := storage.NewLocalBackend(root, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	deps := Deps{Storage: be, Logger: zerolog.Nop(), Mode: ModeShadow,
		Exclude: func(_ context.Context, prefix string) []string {
			if prefix != "db/m/" {
				t.Errorf("prefix %q", prefix)
			}
			return []string{"db/m/2026/10/20/10/in.parquet"}
		}}
	d := Decision{Eligible: true, Shape: ShapeCountStar,
		Ctx: arcxengine.Context{Database: "db", Measurement: "m", TimeColumn: "time", AllowedDirs: []string{root + "/"}}}
	deps = withLocalRead(t, deps, "db", "m")
	if sql, ok := deps.buildEngineSQL(context.Background(), d); ok {
		t.Fatalf("an exclusion must not plan: %s", sql)
	}
	// No exclusion: the same read plans, both files listed.
	deps.Exclude = nil
	sql, ok := deps.buildEngineSQL(context.Background(), d)
	if !ok || !strings.Contains(sql, "in.parquet") || !strings.Contains(sql, "out_b1_compacted.parquet") {
		t.Fatalf("engine SQL %q (ok=%v)", sql, ok)
	}
}

// The exclusions are taken before the listing: a job's inputs are named only
// once its output is in storage, so a listing taken after holds the output.
// Here the output lands at the moment the exclusions are taken; the other
// order would list without it and still leave the input out: neither side.
// An exclusion snapshotted while the compaction's output lands is still an exclusion:
// not planned.
func TestOpenCompactionExclusionBeforeListingIsNotPlanned(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "db", "m", "2026", "10", "20", "10")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	_ = os.WriteFile(filepath.Join(dir, "in.parquet"), []byte("x"), 0o600)
	be, err := storage.NewLocalBackend(root, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	deps := Deps{Storage: be, Logger: zerolog.Nop(), Mode: ModeShadow,
		Exclude: func(context.Context, string) []string {
			_ = os.WriteFile(filepath.Join(dir, "out_b1_compacted.parquet"), []byte("x"), 0o600)
			return []string{"db/m/2026/10/20/10/in.parquet"}
		}}
	d := Decision{Eligible: true, Shape: ShapeCountStar,
		Ctx: arcxengine.Context{Database: "db", Measurement: "m", TimeColumn: "time", AllowedDirs: []string{root + "/"}}}
	deps = withLocalRead(t, deps, "db", "m")
	if sql, ok := deps.buildEngineSQL(context.Background(), d); ok {
		t.Fatalf("an exclusion must not plan: %s", sql)
	}
}
