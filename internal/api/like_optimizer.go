package api

import (
	"regexp"
	"sort"
	"strings"

	sqlutil "github.com/basekick-labs/arc/internal/sql"
)

// LIKE pattern optimizer for DuckDB queries.
//
// This optimizer reorders WHERE clause predicates to improve query performance
// by putting cheaper operations (like empty string checks) before expensive
// operations (like LIKE '%pattern%' scans).
//
// Rationale:
// - Empty string check (col <> '') is O(1) per row
// - LIKE '%pattern%' is O(n*m) where n=string length, m=pattern length
// - By filtering out empty strings first, we reduce the number of expensive LIKE operations
//
// DuckDB also orders filters by itself while it runs them, so a statement left
// as written loses nothing measurable (#2148). A reorder is done only where it
// plainly keeps the meaning.

var (
	// Pattern for: WHERE col LIKE/NOT LIKE 'pattern' AND col2 <> ''
	// We want to move the empty check first (cheaper operation)
	patternEmptyCheckAfterLike = regexp.MustCompile(
		`(?i)(WHERE\s+)(\w+\s+(?:NOT\s+)?LIKE\s+'[^']+')(\s+AND\s+)(\w+\s*<>\s*'')`)

	// Pattern for: WHERE <predicates> AND col <> '' (at end of WHERE clause)
	// Matches empty check before GROUP BY, ORDER BY, LIMIT, or end of query
	patternEndEmptyCheck = regexp.MustCompile(
		`(?i)(WHERE\s+)(.*?)(\s+AND\s+)(\w+\s*<>\s*'')(\s*(?:GROUP|ORDER|LIMIT|$))`)

	// plainConjunction matches predicates an empty check can be moved ahead of
	// without changing what the condition means (#2148): comparisons of a
	// column with a literal, joined by AND and nothing else. OR binds less
	// tightly than AND, BETWEEN has an AND of its own, and a parenthesis or
	// another clause means the text spans more than one condition.
	plainConjunction = regexp.MustCompile(
		`(?i)^` + plainPredicate + `(?:\s+AND\s+` + plainPredicate + `)*$`)

	// conditionEnds matches what may follow a whole predicate. Anything else,
	// such as || after the literal, still belongs to it.
	conditionEnds = regexp.MustCompile(
		`(?i)^\s*(?:$|[);]|(?:AND|OR|GROUP|ORDER|LIMIT|OFFSET|HAVING|QUALIFY|WINDOW|UNION|EXCEPT|INTERSECT)\b)`)
)

// plainPredicate is one comparison of a bare column name with a string or
// number literal.
const plainPredicate = `\w+(?:\s+(?:NOT\s+)?LIKE\s+'[^']*'|\s*(?:<>|!=|<=|>=|=|<|>)\s*(?:'[^']*'|-?\d+(?:\.\d+)?))`

// OptimizeLikePatterns rewrites SQL to reorder WHERE clause predicates
// for better query performance. Returns the optimized SQL and whether
// any changes were made.
func OptimizeLikePatterns(sql string) (string, bool) {
	// Fast path: no LIKE or WHERE keyword
	sqlUpper := strings.ToUpper(sql)
	if !strings.Contains(sqlUpper, "LIKE") || !strings.Contains(sqlUpper, "WHERE") {
		return sql, false
	}

	original := sql

	// Optimization 1: Move empty string checks before LIKE predicates
	// FROM: WHERE URL LIKE '%google%' AND SearchPhrase <> ''
	// TO:   WHERE SearchPhrase <> '' AND URL LIKE '%google%'
	sql = reorderEmptyCheckBeforeLike(sql)

	// Optimization 2: For complex predicates with multiple conditions,
	// ensure cheap checks come first
	sql = optimizeMultiplePredicates(sql)

	// Authoritative safety check (#1488, #1490 review). Both reorders move
	// whole captured predicates, and the per-reorder guards look only within a
	// match — they cannot see a literal or comment boundary that forms where a
	// moved predicate becomes adjacent to the unchanged head or tail of the
	// query. A reorder must never change which bytes are inside a string
	// literal or comment: if it did, the SQL DuckDB runs would stop matching
	// the SQL ValidateSQLRequest approved. original and the result hold the
	// same bytes permuted, so an identical multiset of protected-span contents
	// proves the same bytes remain code. If anything differs, discard every
	// reorder and run the query as written.
	if sql != original && !sameProtectedPartition(original, sql) {
		return original, false
	}

	return sql, sql != original
}

// sameProtectedPartition reports whether a and b have the same multiset of
// string-literal and comment regions (by content). For two strings that hold
// the same bytes in a different order, this holds exactly when the same bytes
// are code in both.
func sameProtectedPartition(a, b string) bool {
	sa, sb := protectedSpanContents(a), protectedSpanContents(b)
	if len(sa) != len(sb) {
		return false
	}
	for i := range sa {
		if sa[i] != sb[i] {
			return false
		}
	}
	return true
}

// reorderEmptyCheckBeforeLike moves empty string checks before LIKE predicates
// when they are on different columns.
func reorderEmptyCheckBeforeLike(sql string) string {
	// Match pattern: WHERE col1 LIKE '%x%' AND col2 <> ''
	// Rewrite to:    WHERE col2 <> '' AND col1 LIKE '%x%'
	//
	// Skip a match inside a literal/comment, and skip when either reordered
	// predicate is not masker-clean, so moving them cannot change the
	// statement's literal/comment structure (#1488). parts: 1=WHERE 2=LIKE
	// predicate 3=AND 4=empty check.
	return replaceMatchesOutsideSpansIdx(sql, patternEmptyCheckAfterLike, func(parts []string, m []int, spans []sqlutil.Span) string {
		if len(parts) < 5 {
			return parts[0]
		}
		// The LIKE predicate (parts[2]) and the empty check (parts[4]) are
		// swapped. Each may hold a whole string literal (the LIKE pattern,
		// ''), but moving them is safe only if no literal or comment is cut at
		// a group boundary and neither moved piece hides a comment (#1488).
		if !reorderIsStructureSafe(parts, m, spans) || !conditionEnds.MatchString(sql[m[1]:]) {
			return parts[0]
		}
		return parts[1] + parts[4] + parts[3] + parts[2]
	})
}

// optimizeMultiplePredicates handles more complex cases with multiple predicates
func optimizeMultiplePredicates(sql string) string {
	// For queries like Q23:
	// WHERE Title LIKE '%Google%' AND URL NOT LIKE '%.google.%' AND SearchPhrase <> ''
	// We want: WHERE SearchPhrase <> '' AND Title LIKE '%Google%' AND URL NOT LIKE '%.google.%'

	// Find the pattern: ... AND col <> '' at the end of WHERE clause
	// and move it to the beginning

	return replaceMatchesOutsideSpansIdx(sql, patternEndEmptyCheck, func(parts []string, m []int, spans []sqlutil.Span) string {
		match := parts[0]
		if len(parts) < 6 {
			return match
		}
		// parts[1] = "WHERE "
		// parts[2] = middle predicates
		// parts[3] = " AND "
		// parts[4] = "col <> ''"
		// parts[5] = rest (GROUP BY, etc.)

		// Don't reorder if the empty check is already first
		if strings.TrimSpace(parts[2]) == "" {
			return match
		}

		// Check if the middle predicates contain LIKE - only then is reordering beneficial
		if !strings.Contains(strings.ToUpper(parts[2]), "LIKE") {
			return match
		}

		// The empty check may only pass predicates it is ANDed with (#2148).
		if !plainConjunction.MatchString(parts[2]) {
			return match
		}

		// The middle predicates (.*?) are moved ahead of the empty check;
		// moving them is safe only if no literal or comment is cut at a group
		// boundary and neither moved piece hides a comment marker (#1488).
		if !reorderIsStructureSafe(parts, m, spans) {
			return match
		}

		// Reorder: WHERE col <> '' AND <other predicates> <rest>
		return parts[1] + parts[4] + parts[3] + parts[2] + parts[5]
	})
}

// reorderIsStructureSafe reports whether the predicates captured by the LIKE
// optimizer can be reordered without changing the statement's literal/comment
// structure: no protected span straddles any submatch group boundary (so each
// moved group holds only whole literals/comments), and no moved group contains
// a comment marker (a line comment moved ahead of another predicate would
// comment it out). m and spans come from replaceMatchesOutsideSpansIdx.
func reorderIsStructureSafe(parts []string, m []int, spans []sqlutil.Span) bool {
	for i := 0; i*2 < len(m); i++ {
		if m[2*i] < 0 {
			continue
		}
		if spanStraddles(spans, m[2*i]) || spanStraddles(spans, m[2*i+1]) {
			return false
		}
	}
	for _, p := range parts {
		if strings.Contains(p, "--") || strings.Contains(p, "/*") || strings.Contains(p, "*/") {
			return false
		}
	}
	return true
}

// protectedSpanContents returns the text of every string-literal and comment
// span of sql, sorted, so two reorderings of the same bytes can be compared
// for an identical set of protected regions.
func protectedSpanContents(sql string) []string {
	spans := sqlutil.ProtectedSpans(sql)
	out := make([]string, len(spans))
	for i, s := range spans {
		out[i] = sql[s.Start:s.End]
	}
	sort.Strings(out)
	return out
}
