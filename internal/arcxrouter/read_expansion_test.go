package arcxrouter

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

type rxTree struct {
	t     *testing.T
	base  string
	local *storage.LocalBackend
	hot   string // slash form, trailing slash
}

func newRxTree(t *testing.T) *rxTree {
	t.Helper()
	base := t.TempDir()
	local, err := storage.NewLocalBackend(base, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	glob, err := storage.GetStoragePath(local, "db", "m")
	if err != nil {
		t.Fatal(err)
	}
	return &rxTree{t: t, base: base, local: local, hot: filepath.ToSlash(strings.TrimSuffix(glob, "**/*.parquet"))}
}

func (r *rxTree) file(rel string) {
	r.t.Helper()
	p := filepath.Join(r.base, "db", "m", filepath.FromSlash(rel))
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		r.t.Fatal(err)
	}
	if err := os.WriteFile(p, []byte("x"), 0o644); err != nil {
		r.t.Fatal(err)
	}
}

func (r *rxTree) expand(paths ...string) ([]string, string) {
	r.t.Helper()
	for i, p := range paths {
		paths[i] = r.hot + p
	}
	keys, reason, err := expandRead(context.Background(), r.local, "db/m/", r.hot, paths)
	if err != nil {
		r.t.Fatal(err)
	}
	return keys, reason
}

func TestExpandReadShapes(t *testing.T) {
	r := newRxTree(t)
	r.file("2026/02/03/10/b.parquet")
	r.file("2026/02/03/10/a.parquet")
	r.file("2026/02/03/10/.arc-1.tmp")
	r.file("2026/02/03/10/a.parquet.part")
	r.file("2026/02/03/day.parquet")
	r.file("2026/02/03/11/c.parquet")
	r.file("root.parquet")
	r.file("2026/02/03/10/sub/deep.parquet")

	keys, why := r.expand("**/*.parquet")
	want := []string{"db/m/2026/02/03/10/a.parquet", "db/m/2026/02/03/10/b.parquet", "db/m/2026/02/03/10/sub/deep.parquet",
		"db/m/2026/02/03/11/c.parquet", "db/m/2026/02/03/day.parquet", "db/m/root.parquet"}
	if why != "" || !reflect.DeepEqual(keys, want) {
		t.Fatalf("** : %v %q\nwant %v", keys, why, want)
	}
	// Day pattern listed before the hour (as the rewriter's map order may): sorted out.
	keys, why = r.expand("2026/02/03/*.parquet", "2026/02/03/10/*.parquet")
	want = []string{"db/m/2026/02/03/10/a.parquet", "db/m/2026/02/03/10/b.parquet", "db/m/2026/02/03/day.parquet"}
	if why != "" || !reflect.DeepEqual(keys, want) {
		t.Fatalf("dirs: %v %q", keys, why)
	}
	keys, why = r.expand("2026/02/03/11/c.parquet")
	if why != "" || !reflect.DeepEqual(keys, []string{"db/m/2026/02/03/11/c.parquet"}) {
		t.Fatalf("literal: %v %q", keys, why)
	}
}

func TestExpandReadRefuses(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup func(r *rxTree)
		paths []string
		why   string
	}{
		{"missing partition", nil, []string{"2026/02/03/12/*.parquet"}, "no longer exists"},
		{"empty partition", func(r *rxTree) { _ = os.MkdirAll(filepath.Join(r.base, "db/m/2026/02/03/13"), 0o755) }, []string{"2026/02/03/13/*.parquet"}, "holds no data file"},
		{"missing literal", nil, []string{"2026/02/03/10/gone.parquet"}, "no longer exists"},
		{"empty measurement", func(r *rxTree) { _ = os.RemoveAll(filepath.Join(r.base, "db")) }, []string{"**/*.parquet"}, "matches no file"},
		{"dot-file", func(r *rxTree) { r.file("2026/02/03/10/.d.parquet") }, []string{"2026/02/03/10/*.parquet"}, "would drop"},
		{"backslash name (the pins disagree)", func(r *rxTree) { r.file("2026/02/03/10/b\\\\s.parquet") }, []string{"2026/02/03/10/*.parquet"}, "would drop"},
		{"long name", func(r *rxTree) { r.file("2026/02/03/10/" + strings.Repeat("n", 246) + ".parquet") }, []string{"2026/02/03/10/*.parquet"}, "would drop"},
		{"directory named like a file", func(r *rxTree) { _ = os.MkdirAll(filepath.Join(r.base, "db/m/2026/02/03/10/x.parquet"), 0o755) }, []string{"2026/02/03/10/*.parquet"}, "non-regular"},
		{"symlinked file", func(r *rxTree) {
			_ = os.Symlink(filepath.Join(r.base, "db/m/2026/02/03/10/a.parquet"), filepath.Join(r.base, "db/m/2026/02/03/10/l.parquet"))
		}, []string{"2026/02/03/10/*.parquet"}, "symlink"},
		{"symlinked partition", func(r *rxTree) {
			o := filepath.Join(r.base, "other")
			_ = os.MkdirAll(o, 0o755)
			_ = os.WriteFile(filepath.Join(o, "z.parquet"), []byte("x"), 0o644)
			_ = os.Symlink(o, filepath.Join(r.base, "db/m/2026/02/03/14"))
		}, []string{"2026/02/03/14/*.parquet"}, "symlink"},
		{"symlink under the whole glob", func(r *rxTree) {
			_ = os.Symlink(filepath.Join(r.base, "db/m/2026/02/03/10/a.parquet"), filepath.Join(r.base, "db/m/2026/02/03/10/l.parquet"))
		}, []string{"**/*.parquet"}, "reads differently"},
		{"duplicate", nil, []string{"2026/02/03/10/*.parquet", "2026/02/03/10/a.parquet"}, "twice"},
		{"overlapping whole glob", nil, []string{"**/*.parquet", "2026/02/03/10/*.parquet"}, "twice"},
		{"unknown shape: brace", nil, []string{"2026/02/03/{10,11}/*.parquet"}, "does not expand"},
		{"unknown shape: star dir", nil, []string{"2026/02/03/*/*.parquet"}, "does not expand"},
		{"unknown shape: inner globstar", nil, []string{"2026/**/*.parquet"}, "does not expand"},
		{"unknown shape: backslash", nil, []string{"2026/02/03/1\\\\0/*.parquet"}, "does not expand"},
	} {
		t.Run(c.name, func(t *testing.T) {
			r := newRxTree(t)
			r.file("2026/02/03/10/a.parquet")
			if c.setup != nil {
				c.setup(r)
			}
			keys, why := r.expand(c.paths...)
			if !strings.Contains(why, c.why) {
				t.Fatalf("got %v %q, want a refusal containing %q", keys, why, c.why)
			}
		})
	}
}

func TestExpandReadUnreadablePartition(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root reads every directory")
	}
	r := newRxTree(t)
	r.file("2026/02/03/10/a.parquet")
	d := filepath.Join(r.base, "db/m/2026/02/03/10")
	if err := os.Chmod(d, 0); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.Chmod(d, 0o755) })
	if _, why := r.expand("2026/02/03/10/*.parquet"); !strings.Contains(why, "cannot be read") {
		t.Fatalf("got %q", why)
	}
}

// A glob character in the storage root: DuckDB reads `…/arc[1]/db/m/**/*.parquet` as a
// pattern (both pins read the sibling `arc1`), the listing reads it literally.
func TestExpandReadRefusesGlobCharactersInTheRoot(t *testing.T) {
	base := filepath.Join(t.TempDir(), "arc[1]")
	if err := os.MkdirAll(filepath.Join(base, "db", "m"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(base, "db", "m", "a.parquet"), []byte("x"), 0o644); err != nil {
		t.Fatal(err)
	}
	local, err := storage.NewLocalBackend(base, zerolog.Nop())
	if err != nil {
		t.Skipf("backend refuses the root: %v", err)
	}
	hot := filepath.ToSlash(filepath.Join(base, "db", "m")) + "/"
	keys, why, err := expandRead(context.Background(), local, "db/m/", hot, []string{hot + "**/*.parquet"})
	if err != nil || !strings.Contains(why, "glob character") {
		t.Fatalf("got %v %q %v", keys, why, err)
	}
}
