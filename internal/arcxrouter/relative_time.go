// rt-1a: relative time bounds. A time predicate against now(), bare or plus
// or minus one interval, is routed by
// evaluating the expression at the request's pinned instant (Deps.Now, the
// same instant the pruner built the file list at: pruning.WithQueryNow) and
// handing the engine the RFC3339-UTC literal it already serves. The engine
// never sees now(); neither it nor the router reads a clock.
//
// now() only, never a bare current_timestamp: DuckDB binds a column of that
// name before the function, so `time > current_timestamp` compares with the
// column when the files carry one (deep review, rt-1a). Call syntax cannot be
// shadowed by a column.

package arcxrouter

import (
	"time"

	"github.com/basekick-labs/arc/internal/pruning"
)

// nowLitLayout is the literal an evaluated operand becomes: the engine's
// strict RFC3339-UTC form (engineTimestampLit), always six fraction digits so
// the microsecond the pin carries is never dropped.
const nowLitLayout = "2006-01-02T15:04:05.000000Z"

// nowOperandEnd is what may follow an operand: the end of a term, of a
// parenthesised group, or of the WHERE. Anything else (arithmetic, a second
// interval, a cast, a call's parenthesis) leaves part of the expression
// unevaluated, so the query declines.
var nowOperandEnd = map[string]bool{
	"and": true, "or": true, "group": true, "order": true, "limit": true,
	"having": true, "qualify": true, "window": true, "offset": true, "fetch": true,
}

// substituteNow replaces each now() operand of a time comparison in toks with
// the literal it evaluates to at now, and returns the literals in order. The operand grammar is the pruner's
// (pruning/time_bounds.go): one optional `+`/`-` INTERVAL, quoted
// ('<int> <unit>') or not (<int> <UNIT>), units second through month and
// week. It is recognised only as the right side of `time <op>` (op one of
// = < <= > >=) or as a bound of `time BETWEEN`, starting a term.
//
// ok is false, and the query declines, when such an operand cannot be
// evaluated exactly: a zero now (no pin), a grammar the pruner does not read,
// a result outside years 0001-9999, or tokens left over after it. A now()
// anywhere else is left as it is, and declines as it always did.
func substituteNow(toks []token, now time.Time) (out []token, lits []string, ok bool) {
	// The interval arithmetic and the literal's Z are UTC, as DuckDB evaluates them
	// under Arc's pinned UTC session: a pin carried in another zone would step days
	// and months by that zone's calendar and print its wall clock as UTC.
	now = now.UTC()
	has := false
	for i := range toks {
		if isNowCall(toks, i) {
			has = true
			break
		}
	}
	if !has {
		return toks, nil, true
	}
	out = make([]token, 0, len(toks))
	for i := 0; i < len(toks); {
		t := toks[i]
		if !isNowCall(toks, i) || !nowOperandContext(out) {
			out = append(out, t)
			i++
			continue
		}
		if now.IsZero() {
			return nil, nil, false
		}
		val, next, ok := evalNowOperand(toks, i, now)
		if !ok || !endsNowOperand(toks, next) {
			return nil, nil, false
		}
		lit := val.Format(nowLitLayout)
		out = append(out, token{kind: tokStr, str: lit})
		lits = append(lits, lit)
		i = next
	}
	return out, lits, true
}

// isNowCall: toks[i] starts the call now(). A `now` that is not followed by
// "(" is a column name and stays one.
func isNowCall(toks []token, i int) bool {
	return toks[i].kind == tokIdent && toks[i].lower == "now" && isPunctAt(toks, i+1, '(')
}

// evalNowOperand evaluates the operand starting at toks[i] (now) and returns
// the index just past it.
func evalNowOperand(toks []token, i int, now time.Time) (time.Time, int, bool) {
	j := i + 1
	if !isPunctAt(toks, j, '(') || !isPunctAt(toks, j+1, ')') {
		return time.Time{}, 0, false
	}
	j += 2
	if !isPunctAt(toks, j, '+') && !isPunctAt(toks, j, '-') {
		return now, j, true
	}
	add := toks[j].punct == '+'
	if j+1 >= len(toks) || toks[j+1].kind != tokIdent || toks[j+1].lower != "interval" {
		return time.Time{}, 0, false
	}
	j += 2
	if j >= len(toks) {
		return time.Time{}, 0, false
	}
	var (
		t   time.Time
		err error
	)
	switch amt := toks[j]; amt.kind {
	case tokStr:
		t, err = pruning.QuotedIntervalAt(now, add, amt.str)
		j++
	case tokNum:
		if j+1 >= len(toks) || toks[j+1].kind != tokIdent {
			return time.Time{}, 0, false
		}
		// The token's text, sign and all: the evaluator takes digits only.
		t, err = pruning.IntervalAt(now, add, amt.orig, toks[j+1].orig)
		j += 2
	default:
		return time.Time{}, 0, false
	}
	if err != nil {
		return time.Time{}, 0, false
	}
	return t, j, true
}

// nowOperandContext reports whether the tokens already emitted end where a
// time-comparison operand starts: `time <op>`, `time BETWEEN`, or
// `time BETWEEN '<lit>' AND`, each at the start of a term.
func nowOperandContext(out []token) bool {
	n := len(out)
	switch {
	case n >= 2 && out[n-1].kind == tokOp && rangeOrEqOp(out[n-1].op) && isTimeIdent(out[n-2]):
		return termStart(out, n-3)
	case n >= 2 && isIdentTok(out[n-1], "between") && isTimeIdent(out[n-2]):
		return termStart(out, n-3)
	case n >= 4 && isIdentTok(out[n-1], "and") && out[n-2].kind == tokStr &&
		isIdentTok(out[n-3], "between") && isTimeIdent(out[n-4]):
		return termStart(out, n-5)
	}
	return false
}

// termStart: the token at k opens a term (WHERE, AND, OR, NOT or "(").
func termStart(out []token, k int) bool {
	if k < 0 {
		return false
	}
	t := out[k]
	if t.kind == tokPunct {
		return t.punct == '('
	}
	return t.kind == tokIdent && (t.lower == "where" || t.lower == "and" || t.lower == "or" || t.lower == "not")
}

func endsNowOperand(toks []token, j int) bool {
	if j >= len(toks) {
		return true
	}
	t := toks[j]
	if t.kind == tokPunct {
		return t.punct == ')'
	}
	return t.kind == tokIdent && nowOperandEnd[t.lower]
}

func rangeOrEqOp(op string) bool {
	switch op {
	case "=", "<", "<=", ">", ">=":
		return true
	}
	return false
}

// isTimeIdent: the time column, a name, so `"time"` is it too.
func isTimeIdent(t token) bool { return isNameTok(t) && t.lower == timeColumn }

func isIdentTok(t token, lower string) bool { return t.kind == tokIdent && t.lower == lower }

func isPunctAt(toks []token, j int, p byte) bool {
	return j < len(toks) && toks[j].kind == tokPunct && toks[j].punct == p
}
