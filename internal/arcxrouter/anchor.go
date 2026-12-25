//go:build cgo && arcx_engine

package arcxrouter

import "strings"

// starAnchor returns the schema anchor DuckDB's read lists first, for a `SELECT *` scan
// (sel-1), or why there is none to use. reads are ConvertedSQL's, already through
// tierGuard: exactly one read_parquet whose first path is this measurement's anchor (the
// rewriter lists it first, readParquetExpr).
func starAnchor(reads [][]string, isAnchor func(string) bool) (anchor string, why refusal) {
	if isAnchor == nil {
		return "", refuse(planStarNoAnchor, "no schema anchor registry")
	}
	if len(reads) != 1 {
		return "", refuse(planNotOneRead, "the rewritten SQL does not hold exactly one read_parquet")
	}
	if !isAnchor(reads[0][0]) {
		return "", refuse(planStarNoAnchor, "the read lists no schema anchor first")
	}
	return reads[0][0], refusal{}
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
