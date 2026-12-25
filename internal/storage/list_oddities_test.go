package storage

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

// ListWithOddities lists exactly what List does and reports, for names ending in the
// suffix, what a glob reader may read differently (the arcx router's entries-parity).
func TestListWithOddities(t *testing.T) {
	base := t.TempDir()
	b, err := NewLocalBackend(base, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	hour := filepath.Join(base, "db", "m", "2026", "02", "03", "10")
	mk := func(rel string) {
		p := filepath.Join(hour, rel)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	mk("a.parquet")
	mk(".arc-1.tmp")                                                             // in-flight write: not *.parquet, not odd
	mk("a.parquet.part")                                                         // staging partial: not odd
	mk(".DS_Store")                                                              // OS debris: not odd
	mk(".dot.parquet")                                                           // odd: List drops it
	mk(strings.Repeat("n", 246) + ".parquet")                                    // odd: ValidateKey drops it
	if err := os.MkdirAll(filepath.Join(hour, "d.parquet"), 0o755); err != nil { // odd: a directory
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(hour, "a.parquet"), filepath.Join(hour, "l.parquet")); err != nil { // odd
		t.Skipf("symlinks unavailable: %v", err)
	}
	other := t.TempDir()
	if err := os.Symlink(other, filepath.Join(filepath.Dir(hour), "11")); err != nil { // odd: symlinked dir, any name
		t.Fatal(err)
	}
	ctx := context.Background()
	plain, err := b.List(ctx, "db/m/")
	if err != nil {
		t.Fatal(err)
	}
	keys, odd, err := b.ListWithOddities(ctx, "db/m/", ".parquet")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(keys, plain) {
		t.Fatalf("keys %v differ from List %v", keys, plain)
	}
	sort.Strings(odd)
	want := []string{
		"db/m/2026/02/03/10/" + strings.Repeat("n", 246) + ".parquet",
		"db/m/2026/02/03/10/.dot.parquet",
		"db/m/2026/02/03/10/d.parquet",
		"db/m/2026/02/03/10/l.parquet",
		"db/m/2026/02/03/11",
	}
	sort.Strings(want)
	if !reflect.DeepEqual(odd, want) {
		t.Fatalf("odd = %v\nwant %v", odd, want)
	}
	// A clean tree has none.
	clean := t.TempDir()
	cb, _ := NewLocalBackend(clean, zerolog.Nop())
	_ = os.MkdirAll(filepath.Join(clean, "db", "m", "2026", "02", "03"), 0o755)
	_ = os.WriteFile(filepath.Join(clean, "db", "m", "2026", "02", "03", "a.parquet"), []byte("x"), 0o644)
	if _, odd, err := cb.ListWithOddities(ctx, "db/m/", ".parquet"); err != nil || len(odd) != 0 {
		t.Fatalf("clean tree: odd=%v err=%v", odd, err)
	}
}
