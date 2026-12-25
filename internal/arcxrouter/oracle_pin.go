package arcxrouter

import (
	"regexp"
	"strings"
	"time"

	sqlutil "github.com/basekick-labs/arc/internal/sql"
)

// oracleNowToken finds now() and current_timestamp in masked SQL. A
// current_timestamp followed by "(" is matched only to be skipped: it is a
// DuckDB Catalog Error, never a now() the router read (RE2 has no lookahead).
var oracleNowToken = regexp.MustCompile(`(?i)\b(?:now\s*\(\s*\)|current_timestamp\b(?:\s*\()?)`)

// pinOracleNow returns sql with each now() and current_timestamp outside
// string literals, quoted identifiers and comments replaced by a TIMESTAMPTZ
// literal of now, and how many it replaced.
//
// The shadow oracle runs the rewritten user query, whose now() DuckDB would
// read at its own, later, instant. Pinned, it reads the router's instant and
// still does the INTERVAL arithmetic itself, so every shadow run checks the
// router's evaluation against DuckDB's. The masking is pinDeleteTime's
// (api/delete_records.go); comments are skipped too, which the masker copies
// through, so the count is exactly the operands DuckDB evaluates.
func pinOracleNow(sql string, now time.Time) (string, int) {
	masked, masks := sqlutil.MaskStringLiterals(sql, sqlutil.HasQuotes(sql))
	comments := commentSpans(masked)
	lit := "TIMESTAMPTZ '" + now.UTC().Format("2006-01-02 15:04:05.999999") + "+00'"
	var b strings.Builder
	last, n := 0, 0
	for _, m := range oracleNowToken.FindAllStringIndex(masked, -1) {
		if strings.HasSuffix(masked[m[0]:m[1]], "(") || inSpans(comments, m[0]) || continuesName(masked, m[0]) {
			continue
		}
		b.WriteString(masked[last:m[0]])
		b.WriteString(lit)
		last = m[1]
		n++
	}
	if n == 0 {
		return sql, 0
	}
	b.WriteString(masked[last:])
	return sqlutil.UnmaskStringLiterals(b.String(), masks), n
}

// pinnedOracleSQL is the oracle for a decision that evaluated operands now()
// bounds at now: converted itself when there are none, else converted pinned
// to now, ok only when the pin replaced exactly operands of them.
func pinnedOracleSQL(converted string, now time.Time, operands int) (string, bool) {
	if operands == 0 {
		return converted, true
	}
	pinned, n := pinOracleNow(converted, now)
	return pinned, n == operands
}

// commentSpans are the [start, end) ranges of the comments in masked SQL
// (every literal is a placeholder there, so each marker left is real). A line
// comment ends at \n or \r, a block comment at its first */, as the masker
// reads them.
func commentSpans(masked string) [][2]int {
	if !strings.Contains(masked, "--") && !strings.Contains(masked, "/*") {
		return nil
	}
	var spans [][2]int
	for i := 0; i+1 < len(masked); {
		switch {
		case masked[i] == '-' && masked[i+1] == '-':
			j := strings.IndexAny(masked[i:], "\n\r")
			if j < 0 {
				return append(spans, [2]int{i, len(masked)})
			}
			spans = append(spans, [2]int{i, i + j})
			i += j
		case masked[i] == '/' && masked[i+1] == '*':
			j := strings.Index(masked[i+2:], "*/")
			if j < 0 {
				return append(spans, [2]int{i, len(masked)})
			}
			spans = append(spans, [2]int{i, i + 2 + j + 2})
			i += 2 + j + 2
		default:
			i++
		}
	}
	return spans
}

func inSpans(spans [][2]int, i int) bool {
	for _, s := range spans {
		if i >= s[0] && i < s[1] {
			return true
		}
	}
	return false
}

// continuesName: the match at i continues a longer name (my_now(), x.now(),
// a$now()) rather than starting the function. \b alone lets a byte past
// ASCII, `$` or `.` through.
func continuesName(s string, i int) bool {
	if i == 0 {
		return false
	}
	c := s[i-1]
	return isAlnum(c) || c == '_' || c == '$' || c == '.' || c >= 0x80
}
