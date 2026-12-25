package arcxrouter

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"sort"
	"strings"

	"github.com/basekick-labs/arc/internal/storage"
)

// read-expansion: the engine's file list IS the read DuckDB runs (ConvertedSQL's
// read_parquet paths, parsed by tierGuard), expanded with DuckDB's glob semantics as
// probed on both pins. Only the shapes Arc's rewriter emits are expanded:
//
//   - <measurement>/**/*.parquet  the unpruned read: every .parquet under the
//     measurement, any depth, its root included;
//   - <literal dir>/*.parquet     a pruned hour, day or open-end partition: one
//     directory read;
//   - <literal file>.parquet      a file-time-pruned literal path.
//
// Anything else is refused, and so is anything DuckDB's glob reads differently from
// this listing or fails on (entries-parity):
//   - a symlink anywhere (DuckDB follows symlinked files and `*`-matched directories
//     and skips broken links; the engine's sandbox resolves them elsewhere);
//   - a dot-prefixed or key-invalid .parquet name (DuckDB reads it; the pins even
//     disagree on a backslash);
//   - a non-regular entry named *.parquet; an unreadable directory;
//   - a pattern or literal that expands to NO file (DuckDB fails the whole read with
//     "No files found"; the rewriter only emits paths that existed, so this means
//     files went away since the transform);
//   - a file reached twice (DuckDB reads it once per matching pattern; the rewriter's
//     patterns never overlap, so this is unexpected).
// The list is sorted, so a LIMIT without ORDER BY sees the same files in the same
// order from one request to the next.

// globMeta are the characters that make a DuckDB path a pattern (a backslash
// escapes in a glob; refused rather than interpreted).
const globMeta = "*?[]{}\\"

// expandRead returns the engine's list for one read's data paths (the schema anchor
// already removed), as backend-relative keys, or why the router must not plan.
// hotPrefix is the measurement's directory (slash form, trailing slash); prefix the
// same as a key ("db/m/").
func expandRead(ctx context.Context, local *storage.LocalBackend, prefix, hotPrefix string, paths []string) (entries []string, why refusal, err error) {
	basePath := local.GetBasePath()
	// A glob character in the measurement's own directory (the storage root included:
	// a relative local_path under such a working directory passes startup) makes DuckDB
	// read it as a pattern, while the listing reads it literally (deep review LOW-1).
	if strings.ContainsAny(hotPrefix, globMeta) {
		return nil, refuse(planGlobInRoot, "the measurement's directory holds a glob character, which DuckDB reads as a pattern"), nil
	}
	seen := make(map[string]bool)
	// Directories already proven symlink-free: a 30-day read shares its year, month
	// and day directories across 720 partitions.
	checked := make(map[string]bool)
	add := func(key string) refusal {
		if seen[key] {
			return refuse(planDuplicate, "the read reaches a file twice: "+key)
		}
		seen[key] = true
		entries = append(entries, key)
		return refusal{}
	}
	for _, p := range paths {
		if err := ctx.Err(); err != nil {
			return nil, refusal{}, err
		}
		sp := filepath.ToSlash(p)
		dir, name := path.Split(sp)
		switch {
		case sp == hotPrefix+"**/*.parquet":
			keys, r, err := expandMeasurement(ctx, local, prefix, checked)
			if err != nil || r.refused() {
				return nil, r, err
			}
			for _, k := range keys {
				if r := add(k); r.refused() {
					return nil, r, nil
				}
			}
		case name == "*.parquet" && !strings.ContainsAny(dir, globMeta):
			keys, r := expandDir(basePath, filepath.FromSlash(strings.TrimSuffix(dir, "/")), checked)
			if r.refused() {
				return nil, r, nil
			}
			for _, k := range keys {
				if r := add(k); r.refused() {
					return nil, r, nil
				}
			}
		case !strings.ContainsAny(sp, globMeta) && strings.HasSuffix(name, ".parquet"):
			key, r := literalFile(basePath, filepath.FromSlash(sp), checked)
			if r.refused() {
				return nil, r, nil
			}
			if r := add(key); r.refused() {
				return nil, r, nil
			}
		default:
			return nil, refuse(planUnknownPattern, "the read uses a path shape the router does not expand: "+sp), nil
		}
	}
	sort.Strings(entries)
	return entries, refusal{}, nil
}

// expandMeasurement is DuckDB's `<measurement>/**/*.parquet`: the full listing, which
// must hold no oddity and no symlink on the way down from the root.
func expandMeasurement(ctx context.Context, local *storage.LocalBackend, prefix string, checked map[string]bool) ([]string, refusal, error) {
	basePath := local.GetBasePath()
	if r := symlinkOnPath(basePath, filepath.Join(basePath, filepath.FromSlash(strings.TrimSuffix(prefix, "/"))), checked); r.refused() {
		return nil, r, nil
	}
	keys, odd, err := local.ListWithOddities(ctx, prefix, ".parquet")
	if err != nil {
		return nil, refusal{}, err
	}
	if len(odd) > 0 {
		return nil, refuse(planOddity, "the measurement holds an entry DuckDB's glob reads differently (a symlink, a dot or invalid name, a non-regular file): "+odd[0]), nil
	}
	var out []string
	for _, k := range keys {
		if strings.HasSuffix(k, ".parquet") {
			out = append(out, k)
		}
	}
	if len(out) == 0 {
		return nil, refuse(planEmptyMeasurement, "the read's glob matches no file (DuckDB fails it)"), nil
	}
	return out, refusal{}, nil
}

// expandDir is DuckDB's `<dir>/*.parquet`: one directory read. A missing or empty
// match fails DuckDB's read, so it refuses here.
func expandDir(basePath, dir string, checked map[string]bool) ([]string, refusal) {
	dirEntries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, refuse(planVanished, "a partition the read names no longer exists (DuckDB fails it)")
	}
	if err != nil {
		return nil, refuse(planUnreadable, "a partition directory cannot be read")
	}
	if r := symlinkOnPath(basePath, dir, checked); r.refused() {
		return nil, r
	}
	var out []string
	for _, de := range dirEntries {
		if ok, _ := filepath.Match("*.parquet", de.Name()); !ok {
			continue
		}
		key, r := checkedKey(basePath, filepath.Join(dir, de.Name()), de.Name(), de.Type())
		if r.refused() {
			return nil, r
		}
		out = append(out, key)
	}
	if len(out) == 0 {
		return nil, refuse(planVanished, "a partition the read names holds no data file (DuckDB fails it)")
	}
	return out, refusal{}
}

// literalFile is a literal path in the read: it must exist as a regular file.
func literalFile(basePath, full string, checked map[string]bool) (string, refusal) {
	info, err := os.Lstat(full)
	if errors.Is(err, fs.ErrNotExist) {
		return "", refuse(planVanished, "a file the read names no longer exists (DuckDB fails it)")
	}
	if err != nil {
		return "", refuse(planUnreadable, "a file the read names cannot be inspected")
	}
	if r := symlinkOnPath(basePath, filepath.Dir(full), checked); r.refused() {
		return "", r
	}
	return checkedKey(basePath, full, info.Name(), info.Mode().Type())
}

// checkedKey is the backend key of a matched entry, or why it is refused.
func checkedKey(basePath, full, name string, mode fs.FileMode) (string, refusal) {
	rel, err := filepath.Rel(basePath, full)
	if err != nil {
		return "", refuse(planOutsideRoot, "a matched file is outside the storage root")
	}
	rel = filepath.ToSlash(rel)
	switch {
	case mode&os.ModeSymlink != 0:
		return "", refuse(planSymlink, "the read matches a symlink: "+rel)
	case !mode.IsRegular():
		return "", refuse(planNonRegular, "the read matches a non-regular entry: "+rel)
	case strings.HasPrefix(name, ".") || storage.ValidateKey(rel) != nil:
		return "", refuse(planDroppedName, "the read matches a file the listing would drop: "+rel)
	}
	return rel, refusal{}
}

// symlinkOnPath reports a symlink, or an entry it cannot inspect, between basePath
// (exclusive) and dir (inclusive). DuckDB's path follows a symlinked directory; the
// engine's sandbox resolves it elsewhere.
func symlinkOnPath(basePath, dir string, checked map[string]bool) refusal {
	for d := filepath.Clean(dir); d != basePath; d = filepath.Dir(d) {
		if parent := filepath.Dir(d); parent == d {
			return refuse(planOutsideRoot, "a matched path is outside the storage root")
		}
		if checked[d] {
			return refusal{}
		}
		info, err := os.Lstat(d)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return refuse(planUnreadable, "a directory on the read's path cannot be inspected")
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return refuse(planSymlink, "a directory on the read's path is a symlink")
		}
		checked[d] = true
	}
	return refusal{}
}
