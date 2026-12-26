// rt-1g: Grafana's parenthesized column. grafana-arc-datasource expands
// $__timeFilter(col) to `(col) >= '<RFC3339>' AND (col) < '<RFC3339>'`, the
// parentheses there so a column argument cannot break out of the predicate.
// DuckDB reads `(col)` as `col`, so the router reads it the same way, at the
// token level, before any matcher runs: the matchers, the builders and the
// census then see exactly the tokens of the bare-column query, and the engine
// (whose WHERE parser has no parenthesized operand) gets the bare column.

package arcxrouter

import "strings"

// whereSpanEnd: a top-level keyword that ends the WHERE. Generous on purpose:
// ending early only leaves a pair uncollapsed (the query declines as before),
// ending late would reach HAVING.
var whereSpanEnd = map[string]bool{
	"group": true, "order": true, "limit": true, "having": true, "qualify": true,
	"window": true, "offset": true, "fetch": true, "union": true, "intersect": true,
	"except": true,
}

// collapseParenColumns rewrites `( <ident> )` to `<ident>` inside the top-level
// WHERE, where `(` opens a term (it follows WHERE, AND, OR, NOT or "(") and `)`
// is followed by a predicate operator: a comparison, BETWEEN, IS, IN, LIKE or
// NOT. Those two neighbours are what make the parentheses a no-op: after an
// identifier or IN they would be a call or a list, and before arithmetic the
// arith grammar already serves `(v) * 2 > 5` verbatim, which must not change.
//
// One pair around one undotted identifier, in one pass: the pruner reads no
// range from `((time))` or `(cpu.time)`, so those would be served over an
// unpruned list; they keep declining. toks is returned as is when nothing
// collapses, the common case.
func collapseParenColumns(toks []token) []token {
	start, end := whereSpan(toks)
	var out []token
	from := 0
	for i := start; i+3 < end; i++ {
		if !isPunctAt(toks, i, '(') || !isPunctAt(toks, i+2, ')') ||
			!parenColumn(toks[i+1]) || !termStart(toks, i-1) || !predicateOpTok(toks[i+3]) ||
			afterIsNot(toks, i) {
			continue
		}
		if out == nil {
			out = make([]token, 0, len(toks))
		}
		out = append(out, toks[from:i]...)
		out = append(out, toks[i+1])
		from = i + 3
		i += 2
	}
	if out == nil {
		return toks
	}
	return append(out, toks[from:]...)
}

// afterIsNot: the `(` at i follows `IS NOT`, where it is no term start.
// `w IS NOT (unknown) = true` is a DuckDB parse error; collapsed it would read
// as `w IS NOT unknown = true`, an IS UNKNOWN test DuckDB accepts.
func afterIsNot(toks []token, i int) bool {
	return i >= 2 && toks[i-1].kind == tokIdent && toks[i-1].lower == "not" &&
		toks[i-2].kind == tokIdent && toks[i-2].lower == "is"
}

// whereSpan returns [start, end) of the top-level WHERE's tokens (start just
// past the keyword), or an empty span when there is none. Only paren depth 0
// counts, so a WHERE inside a subquery or a FILTER clause is not one.
func whereSpan(toks []token) (int, int) {
	depth, start := 0, -1
	for i, t := range toks {
		if t.kind == tokPunct {
			switch t.punct {
			case '(':
				depth++
			case ')':
				depth--
			}
			continue
		}
		if depth != 0 || t.kind != tokIdent {
			continue
		}
		if start < 0 {
			if t.lower == "where" {
				start = i + 1
			}
			continue
		}
		if whereSpanEnd[t.lower] {
			return start, i
		}
	}
	if start < 0 {
		return 0, 0
	}
	return start, len(toks)
}

// parenColumn: an identifier that can be a column, undotted. A quoted one too:
// `("time")` is the column to DuckDB, and the pruner reads its range as it reads
// `(time)`'s (pruning.scanTimeBoundsAt maps a quoted time to the column).
func parenColumn(t token) bool {
	return isNameTok(t) && isBareIdent(t.orig) && !strings.Contains(t.orig, ".") &&
		!isScanKeyword(t.lower) && !duckdbNonColumnKeywords[t.lower]
}

// predicateOpTok: a token that continues a predicate atom after its column.
func predicateOpTok(t token) bool {
	if t.kind == tokOp {
		return true
	}
	if t.kind != tokIdent {
		return false
	}
	switch t.lower {
	case "between", "is", "in", "like", "not":
		return true
	}
	return false
}
