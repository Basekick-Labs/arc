package arcxrouter

import (
	"context"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/pruning"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// entries-parity: a directory named like a data file is not an object to List, but a
// glob reader's `*.parquet` matches its name. The pruned path refuses rather than
// guess which (it used to skip it, as List does).
func TestEngineParquetEntries_RefusesADirectoryNamedLikeAFile(t *testing.T) {
	base := t.TempDir()
	local, err := storage.NewLocalBackend(base, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	hour := filepath.Join(base, "prod/cpu/2026/02/03/10")
	if err := os.MkdirAll(filepath.Join(hour, "not-an-object.parquet"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(hour, "real.parquet"), []byte("local fixture"), 0644); err != nil {
		t.Fatal(err)
	}
	expected, err := local.List(context.Background(), "prod/cpu/")
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(expected, []string{"prod/cpu/2026/02/03/10/real.parquet"}) {
		t.Fatalf("baseline LocalBackend.List = %v", expected)
	}
	actual, pruned, refuse := engineParquetEntries(context.Background(), local, ShapeDateTruncCent, "prod", "cpu", "time >= '2026-02-03T10:00:00Z' AND time < '2026-02-03T11:00:00Z'", nil, pruning.NewPartitionPruner(zerolog.Nop()))
	if pruned || refuse == "" {
		t.Fatalf("pruned=%v refuse=%q entries=%v: a directory named like a data file must refuse", pruned, refuse, actual)
	}
}

// entries-parity: DuckDB's partition patterns follow a symlink anywhere on the way
// (and read a symlinked file, a dangling one silently skipped); the engine's sandbox
// resolves them elsewhere or fails. Every kind refuses (it used to keep a file symlink
// and fall back to the full listing on a directory one, which misses it).
func TestEngineParquetEntries_RefusesSymlinks(t *testing.T) {
	for _, kind := range []string{"file", "dangling-file", "hour-directory", "day-directory", "measurement-directory"} {
		t.Run(kind, func(t *testing.T) {
			base := t.TempDir()
			target := t.TempDir()
			local, err := storage.NewLocalBackend(base, zerolog.Nop())
			if err != nil {
				t.Fatal(err)
			}
			hourRel := "prod/cpu/2026/02/03/10"
			hour := filepath.Join(base, hourRel)
			if err := os.MkdirAll(hour, 0755); err != nil {
				t.Fatal(err)
			}
			var link, dest string
			switch kind {
			case "file", "dangling-file":
				link, dest = filepath.Join(hour, "link.parquet"), filepath.Join(target, "target.parquet")
				if kind == "file" {
					if err := os.WriteFile(dest, []byte("local fixture"), 0644); err != nil {
						t.Fatal(err)
					}
				}
			case "hour-directory":
				link, dest = hour, target
				if err := os.Remove(link); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(target, "linked.parquet"), []byte("local fixture"), 0644); err != nil {
					t.Fatal(err)
				}
			case "day-directory":
				link, dest = filepath.Dir(hour), target
				if err := os.Remove(hour); err != nil {
					t.Fatal(err)
				}
				if err := os.Remove(link); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Join(target, "10"), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(target, "10/linked.parquet"), []byte("local fixture"), 0644); err != nil {
					t.Fatal(err)
				}
			case "measurement-directory":
				link, dest = filepath.Join(base, "prod/cpu"), target
				// This entire tree is a fixture created above, not repository data.
				if err := os.RemoveAll(link); err != nil {
					t.Fatal(err)
				}
				if err := os.MkdirAll(filepath.Join(target, "2026/02/03/10"), 0755); err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(target, "2026/02/03/10/linked.parquet"), []byte("local fixture"), 0644); err != nil {
					t.Fatal(err)
				}
			}
			if err := os.Symlink(dest, link); err != nil {
				t.Fatal(err)
			}
			listed, err := local.List(context.Background(), "prod/cpu/")
			if err != nil {
				t.Fatal(err)
			}
			var expected []string
			for _, key := range listed {
				if filepath.Ext(key) == ".parquet" {
					expected = append(expected, key)
				}
			}
			actual, pruned, refuse := engineParquetEntries(context.Background(), local, ShapeDateTruncCent, "prod", "cpu", "time >= '2026-02-03T10:00:00Z' AND time < '2026-02-03T11:00:00Z'", nil, pruning.NewPartitionPruner(zerolog.Nop()))
			if pruned || refuse == "" {
				t.Fatalf("%s: pruned=%v refuse=%q entries=%v (List: %v): a symlink must refuse", kind, pruned, refuse, actual, expected)
			}
		})
	}
}

func TestEngineParquetEntries_NormalizedBasePaths(t *testing.T) {
	base := t.TempDir()
	cwd, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	relative, err := filepath.Rel(cwd, base)
	if err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{base + string(filepath.Separator), base + string(filepath.Separator) + ".", relative} {
		t.Run(path, func(t *testing.T) {
			local, err := storage.NewLocalBackend(path, zerolog.Nop())
			if err != nil {
				t.Fatal(err)
			}
			if local.GetBasePath() != filepath.Clean(base) {
				t.Fatalf("base = %q, want %q", local.GetBasePath(), base)
			}
			key := "prod/cpu/2026/02/03/10/real.parquet"
			full := filepath.Join(base, key)
			if err := os.MkdirAll(filepath.Dir(full), 0755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, []byte("local fixture"), 0644); err != nil {
				t.Fatal(err)
			}
			actual, pruned, _ := engineParquetEntries(context.Background(), local, ShapeDateTruncCent, "prod", "cpu", "time >= '2026-02-03T10:00:00Z' AND time < '2026-02-03T11:00:00Z'", nil, pruning.NewPartitionPruner(zerolog.Nop()))
			if !pruned || !reflect.DeepEqual(actual, []string{key}) {
				t.Fatalf("entries = %v, pruned = %v; want %s", actual, pruned, key)
			}
		})
	}
}

// A start-only range has an assumed end (now+24h). Pruning to it would drop a
// partition stamped past that end, which the DuckDB path keeps
// (pruning/open_end.go), so this path declines and takes the full listing.
func TestEngineQueryEntries_StartOnlyRangeKeepsFutureStampedPartitions(t *testing.T) {
	base := t.TempDir()
	local, err := storage.NewLocalBackend(base, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	now := time.Now().UTC()
	keys := []string{
		"prod/cpu/" + now.Add(-30*time.Minute).Format("2006/01/02/15") + "/current.parquet",
		"prod/cpu/" + now.Add(72*time.Hour).Format("2006/01/02/15") + "/future.parquet",
	}
	sort.Strings(keys)
	for _, key := range keys {
		full := filepath.Join(base, key)
		if err := os.MkdirAll(filepath.Dir(full), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(full, []byte("local fixture"), 0644); err != nil {
			t.Fatal(err)
		}
	}
	start := now.Add(-time.Hour).Format(time.RFC3339)
	cases := []struct {
		name  string
		shape string
		where string
		preds []scanPred
	}{
		{"date_trunc now()", ShapeDateTruncCent, "time > now() - INTERVAL '1 hour'", nil},
		{"date_trunc literal", ShapeDateTruncCent, "time >= '" + start + "'", nil},
		{"flat scan literal", ShapeScan, "", []scanPred{{col: "time", op: ">=", str: start, isStr: true}}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			pruner := pruning.NewPartitionPruner(zerolog.Nop())
			if _, pruned, _ := engineParquetEntries(context.Background(), local, tc.shape, "prod", "cpu", tc.where, tc.preds, pruner); pruned {
				t.Fatal("a start-only range was pruned to its assumed end")
			}
			got, _, _, err := engineQueryEntries(context.Background(), local, tc.shape, "prod", "cpu", tc.where, tc.preds, pruner, nil, true)
			if err != nil {
				t.Fatal(err)
			}
			sort.Strings(got)
			if !reflect.DeepEqual(got, keys) {
				t.Fatalf("entries = %v, want %v (the future-stamped partition must be kept)", got, keys)
			}
		})
	}
}
