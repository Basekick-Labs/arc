package arcxrouter

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"time"

	"github.com/basekick-labs/arc/internal/pruning"
	"github.com/basekick-labs/arc/internal/storage"
)

// engineQueryEntries applies open-compaction exclusions to either the pruned
// list or the ordinary local listing. Exclusions must be snapshotted first:
// inputs are excluded only once the replacement output is present in storage.
//
// entries-parity: refuse is non-empty when the list cannot be proven to be the files
// DuckDB's glob reads (the query is then not planned). DuckDB's glob reads dot-files,
// names the listing's key rules drop, and symlinked files and (under a `*` component)
// directories; it skips files outside its pruned partition patterns. Arc writes none
// of these, so they are refused rather than matched. duckUnpruned: DuckDB's read is
// the measurement's whole `**` glob, so the engine's full listing reads the same tree.
func engineQueryEntries(
	ctx context.Context,
	local *storage.LocalBackend,
	shape, database, measurement, whereText string,
	preds []scanPred,
	pruner *pruning.PartitionPruner,
	exclude func(context.Context, string) []string,
	duckUnpruned bool,
) (entries []string, excluded int, refuse string, err error) {
	prefix := database + "/" + measurement + "/"
	var skip map[string]struct{}
	if exclude != nil {
		for _, key := range exclude(ctx, prefix) {
			if skip == nil {
				skip = make(map[string]struct{})
			}
			skip[key] = struct{}{}
		}
	}
	var pruned bool
	if !duckUnpruned {
		// DuckDB reading the whole tree means the engine must too: its pruned
		// partitions would leave out a file outside them that DuckDB reads.
		entries, pruned, refuse = engineParquetEntries(ctx, local, shape, database, measurement, whereText, preds, pruner)
		if refuse != "" {
			return nil, 0, refuse, nil
		}
	}
	if !pruned {
		// The pruned path checks every directory on the way for a symlink; the
		// full listing needs the same for the levels above the measurement (a
		// symlinked database directory resolves outside the engine's sandbox).
		basePath := local.GetBasePath()
		for dir := filepath.Join(basePath, database, measurement); dir != basePath; dir = filepath.Dir(dir) {
			if parent := filepath.Dir(dir); parent == dir {
				return nil, 0, "", nil
			}
			info, lerr := os.Lstat(dir)
			if errors.Is(lerr, fs.ErrNotExist) {
				continue
			}
			if lerr != nil {
				return nil, 0, "a directory above the measurement cannot be inspected", nil
			}
			if info.Mode()&os.ModeSymlink != 0 {
				return nil, 0, "a directory above the measurement is a symlink", nil
			}
		}
		var odd []string
		entries, odd, err = local.ListWithOddities(ctx, prefix, ".parquet")
		if err != nil {
			return nil, 0, "", err
		}
		if len(odd) > 0 {
			return nil, 0, "the measurement holds an entry DuckDB's glob may read differently (a symlink, a dot or invalid name, a non-regular file): " + odd[0], nil
		}
		if !duckUnpruned {
			// The engine reads every file; DuckDB only its hour/day patterns (a start-only
			// range: the pruner's patterns plus the open end). A data file outside Arc's
			// layout would be read by the engine alone.
			for _, e := range entries {
				if strings.HasSuffix(e, ".parquet") && !inPartitionLayout(strings.TrimPrefix(e, prefix)) {
					return nil, 0, "a data file sits outside Arc's partition layout, where DuckDB's pruned read skips it: " + e, nil
				}
			}
		}
	}
	filtered := entries[:0]
	for _, entry := range entries {
		if !strings.HasSuffix(entry, ".parquet") {
			continue
		}
		if _, skipped := skip[entry]; skipped {
			excluded++
			continue
		}
		filtered = append(filtered, entry)
	}
	return filtered, excluded, "", nil
}

// inPartitionLayout reports whether rel (relative to the measurement) is where Arc
// writes data: {YYYY}/{MM}/{DD}/{HH}/name (hourly) or {YYYY}/{MM}/{DD}/name (daily),
// with a REAL date and hour: the pruner only generates real ones, so DuckDB's pruned
// read never opens `…/24/` or `…/13/…` while the full listing would (deep review H1).
// The layouts compaction recovery and ingest parse (recovery_completion.go).
func inPartitionLayout(rel string) bool {
	segs := strings.Split(rel, "/")
	layout := map[int]string{4: "2006/01/02", 5: "2006/01/02/15"}[len(segs)]
	if layout == "" {
		return false
	}
	dirs := strings.Join(segs[:len(segs)-1], "/")
	t, err := time.Parse(layout, dirs)
	return err == nil && t.Format(layout) == dirs
}

// engineParquetEntries returns a fresh, range-limited file list when a routed
// query has time bounds that can be safely extracted. Other shapes keep using
// the backend's normal measurement listing.
func engineParquetEntries(
	ctx context.Context,
	local *storage.LocalBackend,
	shape, database, measurement, whereText string,
	preds []scanPred,
	pruner *pruning.PartitionPruner,
) (entries []string, pruned bool, refuse string) {
	if local == nil || pruner == nil {
		return nil, false, ""
	}
	where := engineTimeWhere(shape, whereText, preds)
	if where == "" {
		return nil, false, ""
	}

	// The date-trunc matcher restricts its WHERE to AND-conjoined time comparisons.
	// Flat scan predicates are also safe because their atoms are AND-conjoined;
	// boolean trees are represented by WhereText and are deliberately ignored.
	timeRange := pruner.ExtractTimeRange("SELECT * FROM _ WHERE " + where)
	if timeRange == nil {
		return nil, false, ""
	}
	// Only a range the query bounds on both sides is pruned. A start-only
	// predicate (`time > now() - INTERVAL '1 hour'`, the dashboard shape) gets
	// an ASSUMED end of now+24h, and pruning to it would drop rows stamped past
	// that end (forecasts, devices whose clocks run ahead). The DuckDB path
	// keeps them by adding the partitions that exist past the assumed end, and
	// the newest partition for an empty window (pruning/open_end.go, called
	// from PartitionPruner.optimize). This path does not do that yet, so it
	// takes the full listing instead: correct, and as slow as before #661.
	//
	// TODO(arcx, #661): when arcx work resumes, prune start-only ranges too by
	// reusing discoverOpenEnd/appendBeyond (with a future-stamped partition
	// test for both shapes). Also stop logging here per query:
	// GeneratePartitionPaths logs "Generated partition paths" at Info and bumps
	// QueriesOptimized, which the DuckDB path does only on a partitionCache
	// miss but this path does on every routed query.
	if timeRange.EndAssumed {
		return nil, false, ""
	}
	// GeneratePartitionPaths treats End as exclusive. Include its containing
	// hour even when the SQL uses an inclusive upper bound; the engine's WHERE
	// clause then removes rows beyond an exclusive upper bound as usual.
	timeRange.End = timeRange.End.Add(time.Nanosecond)

	basePath := local.GetBasePath()
	patterns := pruner.GeneratePartitionPaths(ctx, basePath, database, measurement, timeRange)
	if len(patterns) == 0 {
		return nil, false, ""
	}

	entries = make([]string, 0, len(patterns))
	checkedDirs := make(map[string]bool)
	for _, pattern := range patterns {
		if err := ctx.Err(); err != nil {
			return nil, false, ""
		}
		dir, name := filepath.Split(pattern)
		dir = filepath.Clean(dir)
		if name != "*.parquet" || strings.ContainsAny(dir, "*?[") {
			// Not a shape this path knows: the ordinary listing.
			return nil, false, ""
		}
		// One directory read per partition (the pruner's glob is always the last
		// component): unlike filepath.Glob it surfaces an unreadable directory, which
		// DuckDB's glob fails on while an empty match would let the engine answer.
		dirEntries, err := os.ReadDir(dir)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, false, "a partition directory cannot be read"
		}
		// DuckDB's explicit partition path follows a symlink on the way; the engine's
		// sandbox resolves it elsewhere. Arc writes none: refuse.
		for d := dir; d != basePath; d = filepath.Dir(d) {
			if parent := filepath.Dir(d); parent == d {
				return nil, false, ""
			}
			if checkedDirs[d] {
				break
			}
			info, err := os.Lstat(d)
			if err != nil {
				return nil, false, "a partition directory cannot be inspected"
			}
			if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return nil, false, "a partition directory is a symlink"
			}
			checkedDirs[d] = true
		}
		for _, de := range dirEntries {
			if ok, _ := filepath.Match("*.parquet", de.Name()); !ok {
				continue
			}
			full := filepath.Join(dir, de.Name())
			rel, err := filepath.Rel(basePath, full)
			if err != nil {
				return nil, false, ""
			}
			rel = filepath.ToSlash(rel)
			switch {
			case de.Type()&os.ModeSymlink != 0:
				return nil, false, "a partition holds a symlink"
			case !de.Type().IsRegular():
				return nil, false, "a partition holds a non-regular entry named like a data file"
			case strings.HasPrefix(de.Name(), ".") || storage.ValidateKey(rel) != nil:
				// DuckDB's `*.parquet` reads it; the listing's key rules drop it.
				return nil, false, "a partition holds a data file the listing would drop"
			}
			entries = append(entries, rel)
		}
	}
	if len(entries) == 0 {
		// A missing pruned match is not proof that the measurement is empty.
		// Preserve the existing fallback behaviour for unusual layouts.
		return nil, false, ""
	}

	sort.Strings(entries)
	return entries, true, ""
}

// engineTimeWhere returns only time bounds that are necessary conditions for a
// routed query. Date-trunc WHERE text is already restricted by its matcher. A
// flat scan predicate list is also safe because its atoms are AND-conjoined; any
// boolean tree is represented by WhereText instead and is intentionally ignored.
func engineTimeWhere(shape, whereText string, preds []scanPred) string {
	if shape == ShapeDateTruncCent {
		return whereText
	}
	if shape != ShapeScan || len(preds) == 0 {
		return ""
	}

	var bounds []string
	for _, pred := range preds {
		if !strings.EqualFold(pred.col, timeColumn) || !pred.isStr || pred.isNull {
			continue
		}
		switch pred.op {
		case ">", ">=", "<", "<=":
			bounds = append(bounds, timeColumn+" "+pred.op+" '"+escapeStringLiteral(pred.str)+"'")
		}
	}
	return strings.Join(bounds, " AND ")
}
