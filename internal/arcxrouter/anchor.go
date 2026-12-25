//go:build cgo && arcx_engine

package arcxrouter

import "strings"

// starAnchor returns the schema anchor DuckDB's read lists first, for a `SELECT *`
// scan (sel-1), or why there is none to use. The rewritten SQL must hold exactly one
// read_parquet whose first path (the bare path, or the first entry of its list) is an
// anchor: the rewriter lists the anchor first (readParquetExpr) or alone (#928's
// proven-empty range).
//
// `*`'s columns are the anchor's, then those only the data files carry, so every file
// in DuckDB's read must also be one the engine can see. Two reads list files the
// engine's local list leaves out, and are refused:
//   - an open-compaction exclusion (sqlutil.ExcludeFiles) filters ROWS, but DuckDB
//     still unions the excluded files' columns;
//   - a cold tier puts remote paths in the same list.
func starAnchor(sql string, isAnchor func(string) bool) (anchor, reason string) {
	const call = "read_parquet("
	if isAnchor == nil {
		return "", "no schema anchor registry"
	}
	if n := strings.Count(sql, call); n != 1 {
		return "", "the rewritten SQL does not hold exactly one read_parquet"
	}
	// api.openCompactionFileColumn: the exclusion wrapper's file-name column.
	if strings.Contains(sql, "__arc_file") {
		return "", "the read excludes open-compaction files, whose columns DuckDB still unions"
	}
	rest := strings.TrimLeft(sql[strings.Index(sql, call)+len(call):], " ")
	list := strings.HasPrefix(rest, "[")
	if list {
		rest = rest[1:]
	}
	var paths []string
	for {
		path, after, ok := leadingStringLiteral(strings.TrimLeft(rest, " "))
		if !ok {
			return "", "the read's path list does not parse"
		}
		paths = append(paths, path)
		rest = strings.TrimLeft(after, " ")
		if !list || !strings.HasPrefix(rest, ",") {
			break
		}
		rest = rest[1:]
	}
	if list && !strings.HasPrefix(rest, "]") {
		return "", "the read's path list does not parse"
	}
	if !isAnchor(paths[0]) {
		return "", "the read lists no schema anchor first"
	}
	for _, p := range paths[1:] {
		if strings.Contains(p, "://") {
			return "", "the read lists remote (cold-tier) paths"
		}
	}
	return paths[0], ""
}

// leadingStringLiteral decodes the single-quoted SQL literal s starts with (a doubled
// quote inside it is one quote) and returns the text after it.
func leadingStringLiteral(s string) (lit, after string, ok bool) {
	if !strings.HasPrefix(s, "'") {
		return "", "", false
	}
	var b strings.Builder
	for i := 1; i < len(s); i++ {
		if s[i] != '\'' {
			b.WriteByte(s[i])
			continue
		}
		if i+1 < len(s) && s[i+1] == '\'' {
			b.WriteByte('\'')
			i++
			continue
		}
		return b.String(), s[i+1:], true
	}
	return "", "", false
}
