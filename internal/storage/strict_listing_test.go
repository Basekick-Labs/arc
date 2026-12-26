package storage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/rs/zerolog"
)

// A directory that vanishes during a walk (a compaction removed it after the
// walk read its parent) is skipped by a plain listing and is
// ErrListingChanged under WithStrictListing, for List and ListObjects. An
// absent prefix is an empty listing either way.
func TestStrictListingReportsAVanishedDirectory(t *testing.T) {
	root := t.TempDir()
	b, err := NewLocalBackend(root, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	defer b.Close()
	ctx := context.Background()
	setup := func() {
		for _, k := range []string{"db/cpu/2026/01/01/00/a.parquet", "db/cpu/2026/01/01/01/b.parquet"} {
			if err := b.Write(ctx, k, []byte("x")); err != nil {
				t.Fatal(err)
			}
		}
	}
	vanish := func() {
		onLocalListingEntry = func(path string) {
			if strings.HasSuffix(filepath.ToSlash(path), "/2026/01/01/00") {
				_ = os.RemoveAll(filepath.Join(root, "db/cpu/2026/01/01/01"))
			}
		}
	}
	t.Cleanup(func() { onLocalListingEntry = nil })

	setup()
	vanish()
	keys, err := b.List(ctx, "db/cpu/")
	if err != nil || len(keys) != 1 {
		t.Fatalf("plain list: %v %v, want the vanished directory skipped", keys, err)
	}
	setup()
	vanish()
	if _, err := b.List(WithStrictListing(ctx), "db/cpu/"); !errors.Is(err, ErrListingChanged) {
		t.Fatalf("strict list: %v, want ErrListingChanged", err)
	}
	setup()
	vanish()
	if _, err := b.ListObjects(WithStrictListing(ctx), "db/cpu/"); !errors.Is(err, ErrListingChanged) {
		t.Fatalf("strict ListObjects: %v, want ErrListingChanged", err)
	}
	onLocalListingEntry = nil
	setup()
	if keys, err := b.List(WithStrictListing(ctx), "db/cpu/"); err != nil || len(keys) != 2 {
		t.Fatalf("strict list, nothing vanishing: %v %v", keys, err)
	}
	if keys, err := b.List(WithStrictListing(ctx), "db/none/"); err != nil || len(keys) != 0 {
		t.Fatalf("strict list of an absent prefix: %v %v", keys, err)
	}
}
