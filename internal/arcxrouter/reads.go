//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"path/filepath"
	"strings"

	"github.com/basekick-labs/arc/internal/storage"
)

// The arcx engine reads only the measurement's LOCAL files, listed by the router.
// DuckDB reads whatever the query rewriter put in its read_parquet calls: with tiering
// that includes the cold tier's remote paths, and for a cold-only measurement it can be
// the schema anchor alone while stale local files remain. Before planning, the router
// proves from the SQL DuckDB runs (ConvertedSQL) that both engines read the same files
// (tier-guard):
//   - every path DuckDB reads is inside the measurement's local directory, the schema
//     anchor excepted (no cold tier, no remote path);
//   - at least one of them is a data file there (not an anchor-only read, whose engine
//     listing would find files DuckDB deliberately leaves out);
//   - no open-compaction exclusion is in play (the two sides snapshot it separately).
// Phase 4 (object-store reads plus the tiering union) is what lifts this.

// convertedReads returns, for every read_parquet call in sql outside string literals
// and quoted identifiers, the paths of its FIRST argument: one quoted path or a list
// of them. Options and the exclusion wrapper's NOT IN list are not read paths. ok is
// false for any call it cannot parse.
func convertedReads(sql string) (reads [][]string, ok bool) {
	const call = "read_parquet"
	for i := 0; i < len(sql); {
		switch c := sql[i]; {
		case c == '\'':
			_, after, lok := leadingStringLiteral(sql[i:])
			if !lok {
				return nil, false
			}
			i = len(sql) - len(after)
		case c == '"':
			end := strings.IndexByte(sql[i+1:], '"')
			if end < 0 {
				return nil, false
			}
			// A quoted function name is still a call DuckDB runs; this parser does not
			// read it, so refuse rather than miss a read.
			if strings.EqualFold(sql[i+1:i+1+end], call) {
				return nil, false
			}
			i += end + 2
		case len(sql)-i >= len("parquet_scan") && strings.EqualFold(sql[i:i+len("parquet_scan")], "parquet_scan") &&
			(i == 0 || !isIdentByte(sql[i-1])):
			// read_parquet's alias: the rewriter never emits it, so its reads are not
			// ones this parser vouches for.
			return nil, false
		case len(sql)-i >= len(call) && strings.EqualFold(sql[i:i+len(call)], call) &&
			(i == 0 || !isIdentByte(sql[i-1])):
			rest := strings.TrimLeft(sql[i+len(call):], " \t\n")
			if !strings.HasPrefix(rest, "(") {
				i += len(call)
				continue
			}
			paths, after, pok := readPathArg(rest[1:])
			// The first argument must END there (options follow a comma): a path
			// expression such as `'/a/' || 'b'` is not a path this parser can vouch for.
			if next := strings.TrimLeft(after, " \t\n"); !pok || !(strings.HasPrefix(next, ",") || strings.HasPrefix(next, ")")) {
				return nil, false
			}
			reads = append(reads, paths)
			i = len(sql) - len(after)
		default:
			i++
		}
	}
	return reads, true
}

// readPathArg parses a read_parquet first argument: 'path' or ['p1', 'p2', …].
func readPathArg(s string) (paths []string, after string, ok bool) {
	s = strings.TrimLeft(s, " \t\n")
	if !strings.HasPrefix(s, "[") {
		p, rest, ok := leadingStringLiteral(s)
		if !ok {
			return nil, "", false
		}
		return []string{p}, rest, true
	}
	s = s[1:]
	for {
		p, rest, ok := leadingStringLiteral(strings.TrimLeft(s, " \t\n"))
		if !ok {
			return nil, "", false
		}
		paths = append(paths, p)
		rest = strings.TrimLeft(rest, " \t\n")
		switch {
		case strings.HasPrefix(rest, ","):
			s = rest[1:]
		case strings.HasPrefix(rest, "]"):
			return paths, rest[1:], true
		default:
			return nil, "", false
		}
	}
}

func isIdentByte(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

// tierGuard returns the reads of ConvertedSQL when the engine's local list can answer
// for them, or why not. hotPrefix is the measurement's local directory in slash form
// with its trailing slash; isAnchor recognises this measurement's schema anchor (nil:
// none is).
func tierGuard(sql, hotPrefix string, isAnchor func(string) bool) (reads [][]string, why refusal) {
	reads, ok := convertedReads(sql)
	if !ok || len(reads) == 0 {
		return nil, refuse(planReadUnparsed, "the rewritten read does not parse")
	}
	// sqlutil.ExcludeFiles with api.openCompactionFileColumn: the wrapper's file-name
	// option.
	if strings.Contains(sql, "filename='__arc_file'") {
		return nil, refuse(planOpenCompactionSQL, "the read excludes open-compaction files")
	}
	local := 0
	for _, r := range reads {
		for _, p := range r {
			if isAnchor != nil && isAnchor(p) {
				continue
			}
			sp := filepath.ToSlash(p)
			// `..` could climb out of the prefix after the string test, and a brace set
			// could name another directory: the rewriter emits neither.
			if strings.Contains(sp, "/../") || strings.HasSuffix(sp, "/..") || strings.ContainsAny(sp, "{}") {
				return nil, refuse(planNotCanonical, "the read names a path that is not canonical")
			}
			if !strings.HasPrefix(sp, hotPrefix) {
				return nil, refuse(planOutsideLocal, "the read covers files outside the measurement's local directory (cold tier or remote)")
			}
			local++
		}
	}
	if local == 0 {
		return nil, refuse(planNoLocalData, "the read lists no local data file (cold-only, or a proven-empty range)")
	}
	return reads, refusal{}
}

// TierGuardReason is tierGuard's verdict on ConvertedSQL ("" = the engine's local list
// answers for the read), for the api package's tests, which drive Arc's real rewriter.
func TierGuardReason(convertedSQL, hotPrefix string, isAnchor func(string) bool) string {
	_, why := tierGuard(convertedSQL, hotPrefix, isAnchor)
	return why.detail
}

// EngineFiles is the engine's file list for a ConvertedSQL (tierGuard, then
// expandRead over its one read's data paths), or why the router would not plan, for
// the api package's tests that drive Arc's real rewriter.
func EngineFiles(ctx context.Context, local *storage.LocalBackend, database, measurement, convertedSQL string, isAnchor func(string) bool) (keys []string, reason string, err error) {
	var why refusal
	storagePath, err := storage.GetStoragePath(local, database, measurement)
	if err != nil {
		return nil, "", err
	}
	hotPrefix := filepath.ToSlash(strings.TrimSuffix(storagePath, "**/*.parquet"))
	reads, why := tierGuard(convertedSQL, hotPrefix, isAnchor)
	if why.refused() {
		return nil, why.detail, nil
	}
	if len(reads) != 1 {
		return nil, "the rewritten SQL does not hold exactly one read_parquet", nil
	}
	var data []string
	for _, p := range reads[0] {
		if isAnchor == nil || !isAnchor(p) {
			data = append(data, p)
		}
	}
	keys, why, err = expandRead(ctx, local, database+"/"+measurement+"/", hotPrefix, data)
	return keys, why.detail, err
}
