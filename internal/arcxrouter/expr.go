package arcxrouter

import (
	"strconv"
	"strings"
)

// arcX ex-1 (feat/expressions, plan docs/2026-12-25-expressions.md): computed
// group keys and computed aggregate arguments, cut to EXACTLY the engine's
// ScalarExpr grammar (arcx/src/parse.rs parse_scalar_expr). The engine's
// adversarial (B2) cut that grammar to one operator per column so DuckDB's
// constant folding and reassociation can never change which row overflows or what
// the error says; accepting anything broader here would either route a shape the
// engine declines (a counted, wasted engine run) or, worse, one whose semantics
// the engine does not reproduce.
//
//	expr := '(' col '//' int ')' ( '%' | '*' ) int
//	      | 'strlen' '(' col ')'
//	      | 'CASE' 'WHEN' parg 'THEN' arm 'ELSE' arm 'END'
//	      | col ( '+' | '-' ) int
//	      | int '+' col            -- a sum argument only
//	      | int                    -- a select-list constant key only
//	arm  := col | int | 'string'
//
// parg is the agg-6b2 predicate-argument grammar (pred_arg.go), the production
// the engine's CASE reads. Literals are canonical integers only (`01`, `-0` and
// anything outside i64 decline in both), so the rendered value is what DuckDB
// echoes in a derived name. Column operands are bare: no dot (the engine's lexer
// has none), no map subscript (its derived column is materialized after the
// expressions that would read it), no reserved word.

type exprKind uint8

const (
	exprCol     exprKind = iota // an aliased bare key (`URL AS Dst`); never parsed by parseScalarExpr
	exprAddSub                  // col ± lit, or lit + col (litFirst)
	exprDivThen                 // (col // div) % rhs, or (col // div) * rhs
	exprStrlen                  // strlen(col)
	exprCase                    // CASE WHEN parg THEN arm ELSE arm END
	exprConst                   // a select-list integer literal
)

// caseArm is one CASE branch: a column, an integer literal or a string literal.
type caseArm struct {
	kind byte   // 'c' column, 'i' integer, 's' string
	text string // column spelling, canonical integer, or the UNESCAPED string
}

func (a caseArm) render(b *strings.Builder) {
	switch a.kind {
	case 's':
		b.WriteByte('\'')
		b.WriteString(escapeStringLiteral(a.text))
		b.WriteByte('\'')
	default:
		b.WriteString(a.text)
	}
}

// scalarExpr is one parsed ex-1 expression. Only the fields of its kind are set.
type scalarExpr struct {
	kind     exprKind
	col      string // the column operand, as written (exprCol/AddSub/DivThen/Strlen)
	sub      bool   // AddSub: `-`
	litFirst bool   // AddSub: `lit + col`
	lit      string // AddSub literal / Const value, canonical
	div, rhs string // DivThen literals, canonical
	modulo   bool   // DivThen: `%` (false: `*`)
	when     string // Case: the re-serialized predicate (pred_arg.go)
	then     caseArm
	els      caseArm
}

// text renders the expression in the one spelling the router emits. Every token is
// re-emitted from a validated piece (a checked column, a canonical literal, a
// re-escaped string, the predicate re-serializer's output), never from the source,
// and operators are spaced so `col - 1` cannot re-lex as `col` and a signed `-1`.
func (e scalarExpr) text() string {
	var b strings.Builder
	switch e.kind {
	case exprCol:
		b.WriteString(e.col)
	case exprAddSub:
		op := " + "
		if e.sub {
			op = " - "
		}
		if e.litFirst {
			b.WriteString(e.lit + op + e.col)
		} else {
			b.WriteString(e.col + op + e.lit)
		}
	case exprDivThen:
		op := " * "
		if e.modulo {
			op = " % "
		}
		b.WriteString("(" + e.col + " // " + e.div + ")" + op + e.rhs)
	case exprStrlen:
		b.WriteString("strlen(" + e.col + ")")
	case exprCase:
		b.WriteString("CASE WHEN ")
		b.WriteString(e.when)
		b.WriteString(" THEN ")
		e.then.render(&b)
		b.WriteString(" ELSE ")
		e.els.render(&b)
		b.WriteString(" END")
	case exprConst:
		b.WriteString(e.lit)
	}
	return b.String()
}

// sameExpr mirrors the engine's expr_same_ref for GROUP BY / ORDER BY resolution:
// columns case-insensitively, literals and operators exactly. A CASE predicate
// compares as re-serialized text, exactly — stricter than the engine's structural
// pred_same_ref (a re-spelled column there only declines here), and never folded,
// because a CASE can carry string literals whose case is part of the value.
func sameExpr(a, b scalarExpr) bool {
	if a.kind != b.kind {
		return false
	}
	arm := func(x, y caseArm) bool {
		if x.kind != y.kind {
			return false
		}
		if x.kind == 'c' {
			return strings.EqualFold(x.text, y.text)
		}
		return x.text == y.text
	}
	switch a.kind {
	case exprCol, exprStrlen:
		return strings.EqualFold(a.col, b.col)
	case exprAddSub:
		return strings.EqualFold(a.col, b.col) && a.sub == b.sub && a.lit == b.lit && a.litFirst == b.litFirst
	case exprDivThen:
		return strings.EqualFold(a.col, b.col) && a.div == b.div && a.modulo == b.modulo && a.rhs == b.rhs
	case exprCase:
		return a.when == b.when && arm(a.then, b.then) && arm(a.els, b.els)
	case exprConst:
		return a.lit == b.lit
	}
	return false
}

// materialized reports whether the engine computes this expression into a column
// (extend_with_exprs) rather than binding it to an existing one.
func (e scalarExpr) materialized() bool { return e.kind != exprCol }

// dedupKey identifies an expression for the engine's distinct-expression count:
// columns case-folded, everything else as rendered.
func (e scalarExpr) dedupKey() string {
	f := e
	f.col = strings.ToLower(f.col)
	if f.then.kind == 'c' {
		f.then.text = strings.ToLower(f.then.text)
	}
	if f.els.kind == 'c' {
		f.els.text = strings.ToLower(f.els.text)
	}
	return f.text()
}

// atScalarExpr mirrors the engine's at_scalar_expr: is the cursor at a computed
// expression rather than a bare column, a position or an aggregate call? Consumes
// nothing. A leading integer counts (the select-list constant, `lit + col`); GROUP BY
// and ORDER BY test for a position BEFORE asking.
func atScalarExpr(c *cursor) bool {
	if c.i >= len(c.toks) {
		return false
	}
	t := c.toks[c.i]
	next := func() (token, bool) {
		if c.i+1 < len(c.toks) {
			return c.toks[c.i+1], true
		}
		return token{}, false
	}
	switch t.kind {
	case tokNum:
		return true
	case tokPunct:
		return t.punct == '('
	case tokIdent:
		switch t.lower {
		case "case":
			return true
		case "strlen":
			n, ok := next()
			return ok && n.kind == tokPunct && n.punct == '('
		}
		if !isExprColumnTok(t) {
			return false
		}
		n, ok := next()
		return ok && n.kind == tokPunct && (n.punct == '+' || n.punct == '-')
	}
	return false
}

// isExprColumnTok: a column operand the engine's expr_col accepts — its
// is_column_ident (not a clause keyword, not a DuckDB reserved word) — that the
// engine's lexer also reads as ONE identifier (no dot).
func isExprColumnTok(t token) bool {
	return t.kind == tokIdent && isBareIdent(t.orig) && !strings.Contains(t.orig, ".") &&
		!isScanKeyword(t.lower) && !duckdbNonColumnKeywords[t.lower] &&
		t.lower != "between" && t.lower != "like"
}

// exprColumn consumes one column operand; a map subscript after it declines.
func exprColumn(c *cursor) (string, bool) {
	t, ok := c.next()
	if !ok || !isExprColumnTok(t) {
		return "", false
	}
	if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '[' {
		return "", false
	}
	return t.orig, true
}

// exprInt consumes one canonical integer literal in i64 (the engine's expr_int).
func exprInt(c *cursor) (string, bool) {
	t, ok := c.next()
	if !ok || t.kind != tokNum || !canonicalInt.MatchString(t.orig) {
		return "", false
	}
	if _, err := strconv.ParseInt(t.orig, 10, 64); err != nil {
		return "", false
	}
	return t.orig, true
}

func exprArm(c *cursor) (caseArm, bool) {
	if c.i >= len(c.toks) {
		return caseArm{}, false
	}
	switch t := c.toks[c.i]; t.kind {
	case tokNum:
		v, ok := exprInt(c)
		return caseArm{kind: 'i', text: v}, ok
	case tokStr:
		c.i++
		// The engine's lexer reads a strict RFC3339-UTC string as a TIMESTAMP literal,
		// which its CASE arm does not take.
		return caseArm{kind: 's', text: t.str}, !engineTimestampLit.MatchString(t.str)
	}
	col, ok := exprColumn(c)
	return caseArm{kind: 'c', text: col}, ok
}

func (c *cursor) peekPunct(p byte) bool {
	return c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == p
}

// parseScalarExpr consumes one ex-1 expression, production for production the
// engine's parse_scalar_expr. A second operator after any form is left unconsumed,
// so the caller's next production fails on it and the query declines: DuckDB folds
// `s + 1 + -2` into `s + -1` before evaluating, which a left-to-right evaluator
// would not reproduce.
func parseScalarExpr(c *cursor) (scalarExpr, bool) {
	if c.i >= len(c.toks) {
		return scalarExpr{}, false
	}
	t := c.toks[c.i]
	switch {
	case t.kind == tokPunct && t.punct == '(':
		c.i++
		col, ok := exprColumn(c)
		if !ok {
			return scalarExpr{}, false
		}
		if c.i >= len(c.toks) || c.toks[c.i].kind != tokIntDiv {
			return scalarExpr{}, false
		}
		c.i++
		div, ok := exprInt(c)
		if !ok || !c.punct(')') {
			return scalarExpr{}, false
		}
		var modulo bool
		switch op, ok := c.next(); {
		case ok && op.kind == tokPunct && op.punct == '%':
			modulo = true
		case ok && op.kind == tokPunct && op.punct == '*':
		default:
			return scalarExpr{}, false
		}
		rhs, ok := exprInt(c)
		if !ok {
			return scalarExpr{}, false
		}
		return scalarExpr{kind: exprDivThen, col: col, div: div, modulo: modulo, rhs: rhs}, true
	case t.kind == tokNum:
		lit, ok := exprInt(c)
		if !ok {
			return scalarExpr{}, false
		}
		if c.peekPunct('+') {
			c.i++
			col, ok := exprColumn(c)
			if !ok {
				return scalarExpr{}, false
			}
			return scalarExpr{kind: exprAddSub, col: col, lit: lit, litFirst: true}, true
		}
		return scalarExpr{kind: exprConst, lit: lit}, true
	case t.kind == tokIdent && t.lower == "case":
		c.i++
		if !c.ident("when") {
			return scalarExpr{}, false
		}
		when, ok := reserializePredArg(c)
		if !ok || !c.ident("then") {
			return scalarExpr{}, false
		}
		then, ok := exprArm(c)
		if !ok || !c.ident("else") {
			return scalarExpr{}, false
		}
		els, ok := exprArm(c)
		if !ok || !c.ident("end") {
			return scalarExpr{}, false
		}
		return scalarExpr{kind: exprCase, when: when, then: then, els: els}, true
	case t.kind == tokIdent && t.lower == "strlen":
		c.i++
		if !c.punct('(') {
			return scalarExpr{}, false
		}
		col, ok := exprColumn(c)
		if !ok || !c.punct(')') {
			return scalarExpr{}, false
		}
		return scalarExpr{kind: exprStrlen, col: col}, true
	}
	col, ok := exprColumn(c)
	if !ok {
		return scalarExpr{}, false
	}
	var sub bool
	switch op, ok := c.next(); {
	case ok && op.kind == tokPunct && op.punct == '+':
	case ok && op.kind == tokPunct && op.punct == '-':
		sub = true
	default:
		return scalarExpr{}, false
	}
	lit, ok := exprInt(c)
	if !ok {
		return scalarExpr{}, false
	}
	return scalarExpr{kind: exprAddSub, col: col, sub: sub, lit: lit}, true
}

// keyExprOK: may this parsed expression be a GROUP BY key? The engine refuses
// `lit + col` outside a sum; a CASE must be aliased (ex-1d: DuckDB's unaliased CASE
// name is not rendered); two literal arms of which one is an integer always decline
// at the engine's bind (an INTEGER constant pair, or mixed types), so they are not
// routed. `strlen(col)` as a KEY parses in the engine but is not one of the served
// ClickBench forms and carries no differential evidence: refused here.
func keyExprOK(e scalarExpr, alias string) bool {
	switch e.kind {
	case exprAddSub:
		return !e.litFirst
	case exprDivThen, exprConst:
		return true
	case exprCase:
		if alias == "" {
			return false
		}
		return !(e.then.kind != 'c' && e.els.kind != 'c' && (e.then.kind == 'i' || e.els.kind == 'i'))
	}
	return false
}

// aggExprFns: the aggregates that take an ex-1 computed argument. Arithmetic is a
// `sum` argument only (DuckDB 2.0 answers an ungrouped `avg(x + C)` through a
// statistics-dependent rewrite where 1.5.6 raises — the engine's ex-1b); strlen is
// an argument of the agg-1 five (and `mean`, the engine's Avg alias).
var aggExprFns = map[string]bool{"count": true, "sum": true, "min": true, "max": true, "avg": true, "mean": true}

// aggArgExprOK: may fn take e as its argument?
func aggArgExprOK(fn string, e scalarExpr) bool {
	switch e.kind {
	case exprAddSub:
		return fn == "sum"
	case exprStrlen:
		return aggExprFns[fn]
	}
	return false
}

// readAggExprArg consumes a computed aggregate argument and the call's closing `)`
// (the cursor just past `fn(`), returning the re-serialized item `fn(<expr>)`.
// Callers check atScalarExpr first, so a bare column, `*` or DISTINCT never gets here.
func readAggExprArg(c *cursor, fn string) (string, scalarExpr, bool) {
	e, ok := parseScalarExpr(c)
	if !ok || !aggArgExprOK(fn, e) || !c.punct(')') {
		return "", scalarExpr{}, false
	}
	return fn + "(" + e.text() + ")", e, true
}

// parseExprText re-parses an emitted expression text completely. ok only when the
// text is exactly the router's own rendering of what it parses to — the SQL-boundary
// re-validation (defense in depth vs a hand-built Decision), as isPredArgItem does.
func parseExprText(s string) (scalarExpr, bool) {
	toks, ok := tokenize(s)
	if !ok {
		return scalarExpr{}, false
	}
	c := &cursor{toks: toks}
	e, ok := parseScalarExpr(c)
	if !ok || !c.atEnd() || e.text() != s {
		return scalarExpr{}, false
	}
	return e, true
}

// aggExprItem re-validates an `fn(<expr>)` item: a computed-argument aggregate the
// recognizers emit, and nothing else.
func aggExprItem(item string) (scalarExpr, bool) {
	open := strings.IndexByte(item, '(')
	if open < 0 || !strings.HasSuffix(item, ")") || !aggExprFns[item[:open]] {
		return scalarExpr{}, false
	}
	inner := item[open+1 : len(item)-1]
	if isBareIdent(inner) {
		return scalarExpr{}, false // the common bare-column item: no re-lex
	}
	e, ok := parseExprText(inner)
	if !ok || !aggArgExprOK(item[:open], e) {
		return scalarExpr{}, false
	}
	return e, true
}

// exprKeyItem re-validates an expression key item and its alias: a computed key the
// grouped recognizer emits, or an aliased bare key (`URL AS Dst`, item text `URL`).
func exprKeyItem(item, alias string) (scalarExpr, bool) {
	if alias != "" && !isAggAlias(alias) {
		return scalarExpr{}, false
	}
	if isBareIdent(item) && !strings.Contains(item, ".") {
		t := token{kind: tokIdent, lower: strings.ToLower(item), orig: item}
		if alias == "" || !isExprColumnTok(t) {
			return scalarExpr{}, false
		}
		return scalarExpr{kind: exprCol, col: item}, true
	}
	e, ok := parseExprText(item)
	if !ok || !keyExprOK(e, alias) {
		return scalarExpr{}, false
	}
	return e, true
}

const (
	// maxScanAggItems mirrors the engine's MAX_AGG_ITEMS for the ungrouped select
	// list (raised from 64 to 128 by ex-1 for Q30's 91 items). The engine caps the
	// DISTINCT states behind them at 64 after de-duplication, which the router
	// cannot see: past that the engine declines (a counted decline).
	maxScanAggItems = 128
	// maxGroupKeys is the engine's MAX_GROUP_KEYS: every key item, of any kind.
	maxGroupKeys = 8
	// maxMaterializedExprs is the engine's MAX_MATERIALIZED_EXPRS (bind.rs): at most
	// eight distinct computed columns per query, a memory stopgap until agg-stream.
	maxMaterializedExprs = 8
)

// exprSet counts the distinct materialized expressions of one query, the engine's
// rule: structural de-duplication, an aliased bare key binds to its column (none).
type exprSet map[string]bool

func (s exprSet) add(e scalarExpr) {
	if e.materialized() {
		s[e.dedupKey()] = true
	}
}

func (s exprSet) ok() bool { return len(s) <= maxMaterializedExprs }

// countColKeys counts the aliased bare keys among parsed expression keys: bare
// column keys, which share the tag keys' cap.
func countColKeys(keys []scalarExpr) int {
	n := 0
	for _, k := range keys {
		if k.kind == exprCol {
			n++
		}
	}
	return n
}

// havingCountDistinct: does a re-serialized HAVING reference count(DISTINCT …)? A
// string literal spelling it only over-refuses.
func havingCountDistinct(having string) bool {
	return strings.Contains(having, "count(DISTINCT ")
}

// groupedExprsOK applies the engine's bind-time ex-1 rules to a grouped select
// list (items with their aliases; keys are the non-aggregate items) that the
// router can decide on text alone:
//   - the materialized-expression cap, counting computed keys and computed
//     aggregate arguments; a constant key next to another non-constant key without
//     a HAVING is dropped from the plan and filled at finalize (bind_grouped_agg),
//     so it does not count;
//   - count(DISTINCT) beside any expression item (ex-1c: a cd-1 re-scan plans only
//     keys and DISTINCT arguments).
func groupedExprsOK(keys []scalarExpr, aggArgs []scalarExpr, hasCountDistinct, hasHaving, hasPlainKey bool) bool {
	if hasCountDistinct && len(keys)+len(aggArgs) > 0 {
		return false
	}
	nonConst := hasPlainKey
	for _, k := range keys {
		if k.kind != exprConst {
			nonConst = true
		}
	}
	set := exprSet{}
	for _, k := range keys {
		if k.kind == exprConst && nonConst && !hasHaving {
			continue
		}
		set.add(k)
	}
	for _, a := range aggArgs {
		set.add(a)
	}
	return set.ok()
}

// scanAggExprsOK: the materialized-expression cap for an ungrouped select list.
// DuckDB rewrites an ungrouped `sum(x + C)` / `sum(C + x)` into `sum(x) + C·count(x)`
// (sum_rewriter.cpp; addition only), and so does the engine: nothing materialized.
func scanAggExprsOK(aggArgs []scalarExpr) bool {
	set := exprSet{}
	for _, a := range aggArgs {
		if a.kind == exprAddSub && !a.sub {
			continue
		}
		set.add(a)
	}
	return set.ok()
}
