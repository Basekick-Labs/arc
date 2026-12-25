//go:build cgo && arcx_engine

package arcxrouter

import "strings"

// anchorFromConvertedSQL returns the schema anchor DuckDB's read lists first: the
// rewritten SQL must hold exactly one read_parquet, whose first path (the bare path,
// or the first entry of its list) is an anchor. The rewriter lists the anchor first
// (readParquetExpr) or alone (#928's proven-empty range).
func anchorFromConvertedSQL(sql string, isAnchor func(string) bool) (string, bool) {
	const call = "read_parquet("
	if isAnchor == nil || strings.Count(sql, call) != 1 {
		return "", false
	}
	rest := strings.TrimLeft(sql[strings.Index(sql, call)+len(call):], " ")
	if strings.HasPrefix(rest, "[") {
		rest = strings.TrimLeft(rest[1:], " ")
	}
	path, ok := leadingStringLiteral(rest)
	if !ok || !isAnchor(path) {
		return "", false
	}
	return path, true
}

// leadingStringLiteral decodes the single-quoted SQL literal s starts with (” is a
// quote).
func leadingStringLiteral(s string) (string, bool) {
	if !strings.HasPrefix(s, "'") {
		return "", false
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
		return b.String(), true
	}
	return "", false
}
