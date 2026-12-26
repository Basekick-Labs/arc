// Tokenizer + shape matchers for the eligibility recognizer. Mirrors the
// whole-token discipline of the engine's parser (arcx/src/parse.rs): the SQL is
// lexed into typed tokens and matched as an exact sequence, so no prefix/substring
// can mis-accept (the class of bug the engine's Phase 0 review caught:
// `read_parquet_foo`, `SELECTcount`, junk-before-parens).
//
// Vocabulary is deliberately narrow — only what the two eligible shapes contain.
// Anything outside it makes the whole input unrecognized (→ decline). This is the
// USER-facing shape (bare `FROM measurement`), distinct from the engine's
// `read_parquet(...)` form; the router recognizes here and rebuilds engine SQL
// from the parsed parts.

package arcxrouter

import (
	"regexp"
	"slices"
	"strconv"
	"strings"

	arcsql "github.com/basekick-labs/arc/internal/sql"
)

type tokKind int

const (
	tokIdent  tokKind = iota // keyword or identifier, incl. dotted db.measurement
	tokStr                   // single-quoted string literal (date_trunc unit, WHERE string literal)
	tokNum                   // integer literal (GROUP BY 1, WHERE numeric literal, optional leading -)
	tokFloat                 // decimal float literal `digit.digit` (WHERE DOUBLE eq, optional leading -)
	tokPunct                 // one of ( ) * , + - / [ ] %
	tokOp                    // comparison operator: = != <> < <= > >= (scan WHERE)
	tokIntDiv                // `//` — DuckDB integer (trunc) division, lexed GREEDILY (agg-3b)
	// tokSci is a scientific-notation literal `d[.d](e|E)[+-]d+` (res-3c), optional
	// leading -. DuckDB types it DOUBLE. Only the HAVING operand grammar consumes it;
	// every other shape refuses it as an unexpected token, as `1e3` was refused before
	// (tokNum then the identifier `e3`).
	tokSci
	// tokQuoted is a double-quoted identifier (qi-1, Grafana's visual query builder
	// quotes every name it emits), de-quoted. DuckDB reads a quoted word as an
	// identifier, never as grammar: `DESC "nulls" "last"` and `"count"(*)`'s callee
	// are not the keyword and the function. A kind of its own, so every keyword and
	// function-name match (they all test tokIdent) refuses it without being touched;
	// only the name positions opt in, through isNameTok and isMeasTok.
	tokQuoted
)

type token struct {
	kind tokKind
	// lower is the lowercased text for idents (keyword comparison); orig preserves
	// the original spelling (measurement name, unit literal) where it matters.
	lower string
	orig  string
	str   string // unescaped content for tokStr
	punct byte   // the char for tokPunct
	op    string // normalized comparison operator for tokOp: = != < <= > >=
	// measOnly marks a tokQuoted that is a measurement name only: hyphenated, which
	// Arc's measurement names may be and the engine's identifiers may not. The lexer
	// makes one only right after FROM, and only isMeasTok accepts it.
	measOnly bool
}

// isNameTok: a token that may stand where the grammar wants a NAME (a column, an
// alias, a GROUP BY / ORDER BY reference, an aggregate argument), never a keyword
// or a function name. Callers apply the same exclusions to both kinds, on the
// lowercased name, so a quoted name matches exactly where its bare spelling does.
func isNameTok(t token) bool {
	return t.kind == tokIdent || (t.kind == tokQuoted && !t.measOnly)
}

// isMeasTok: a token that may name the measurement after FROM.
func isMeasTok(t token) bool { return t.kind == tokIdent || t.kind == tokQuoted }

// quotedCall: the quoted token t, just consumed, is called. A quoted name is never
// a function the router knows (DuckDB would call `"count"(*)` as count), so the
// caller declines.
func quotedCall(c *cursor, t token) bool { return t.kind == tokQuoted && c.peekPunct('(') }

// tokenize lexes sql into the narrow vocabulary. Returns ok=false on any
// character or construct outside it (which means "not our shape" → decline).
// A trailing ';' with only whitespace after is tolerated; anything else after it
// (a second statement) declines.
func tokenize(sql string) ([]token, bool) {
	var toks []token
	b := []byte(sql)
	n := len(b)
	i := 0
	for i < n {
		c := b[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r' || c == '\f' || c == '\v':
			i++
		case c == ';':
			// Only whitespace may follow — else it's multiple statements.
			if strings.TrimSpace(sql[i+1:]) != "" {
				return nil, false
			}
			i = n
		case c == '/' && i+1 < n && b[i+1] == '/':
			// `//` (ADJACENT) is DuckDB's integer-trunc division — one token
			// (agg-3b). A spaced `/ /` is a DuckDB Parser Error (oracle-probed),
			// and whitespace is otherwise discarded here, so greedy lexing is the
			// only place adjacency can be enforced — the same lesson as the 2e
			// `--` comment CRITICAL. The spaced form stays two Puncts and no
			// shape consumes them, so it declines.
			toks = append(toks, token{kind: tokIntDiv})
			i += 2
		case c == '(' || c == ')' || c == '*' || c == ',' || c == '+' || c == '/' || c == '[' || c == ']' || c == '%':
			// `+`/`/` for 2e DOUBLE arith in WHERE (`*` was already here for SELECT *
			// / count(*) AND doubles as arith-multiply by position, same as the engine).
			// `[`/`]` for the map subscript `col['key']` (map-1); only readColumnRef
			// consumes them, so a bracket anywhere else leaves an unconsumed token and
			// the shape declines, exactly as before they were lexable. `%` for the ex-1
			// key `(col // n) % m` (expr.go); only parseScalarExpr consumes it, so a `%`
			// in a WHERE, HAVING or projection still declines.
			toks = append(toks, token{kind: tokPunct, punct: c})
			i++
		case c == '=':
			toks = append(toks, token{kind: tokOp, op: "="})
			i++
		case c == '<':
			// <=, <>, or <. Greedy so `< =` (spaced) never forms an operator.
			if i+1 < n && b[i+1] == '=' {
				toks = append(toks, token{kind: tokOp, op: "<="})
				i += 2
			} else if i+1 < n && b[i+1] == '>' {
				toks = append(toks, token{kind: tokOp, op: "!="}) // <> normalizes to !=
				i += 2
			} else {
				toks = append(toks, token{kind: tokOp, op: "<"})
				i++
			}
		case c == '>':
			if i+1 < n && b[i+1] == '=' {
				toks = append(toks, token{kind: tokOp, op: ">="})
				i += 2
			} else {
				toks = append(toks, token{kind: tokOp, op: ">"})
				i++
			}
		case c == '!':
			if i+1 < n && b[i+1] == '=' {
				// DuckDB lexes an operator run containing `!` greedily: `x!=-2` is
				// the unknown operator `!=-` (an error on both oracles), and the
				// engine declines it (agg-6b2 adversarial M4).
				if i+2 < n && (b[i+2] == '-' || b[i+2] == '+') {
					return nil, false
				}
				toks = append(toks, token{kind: tokOp, op: "!="})
				i += 2
			} else {
				return nil, false // bare `!` is not in the vocabulary
			}
		case c == '-' && i+1 < n && b[i+1] == '-':
			// `--` is a SQL LINE COMMENT — arcx has no comment handling and the engine
			// declines it (must NOT read as subtract-of-negative, a wrong answer). Match
			// the engine: decline the whole query.
			return nil, false
		case c == '-' && i+1 < n && isDigit(b[i+1]):
			// Negative integer or `digit.digit` float (e.g. a pre-1970 epoch, or a
			// DOUBLE-eq literal). The sign is part of the token → `value -5` stays a
			// signed literal (declines), NOT a subtract (the engine's mis-parse guard).
			start := i
			i++ // consume '-'
			var tok token
			tok, i = lexNumber(sql, b, start, i, n)
			toks = append(toks, tok)
		case c == '-':
			// A bare `-` (not `--`, not before a digit) is a 2e BINARY subtract in a WHERE
			// atom. The re-serializer interprets it by position.
			toks = append(toks, token{kind: tokPunct, punct: '-'})
			i++
		case isAlpha(c) || c == '_':
			// Identifier: letter/underscore start, then alnum/underscore/dot.
			// A dot is allowed INSIDE an identifier so `mydb.cpu` is one token —
			// the table reference form. Leading/trailing dots are rejected.
			start := i
			i++
			for i < n && (isAlnum(b[i]) || b[i] == '_' || b[i] == '.') {
				i++
			}
			orig := sql[start:i]
			if strings.HasPrefix(orig, ".") || strings.HasSuffix(orig, ".") || strings.Contains(orig, "..") {
				return nil, false
			}
			toks = append(toks, token{kind: tokIdent, lower: strings.ToLower(orig), orig: orig})
		case isDigit(c):
			start := i
			var tok token
			tok, i = lexNumber(sql, b, start, i, n)
			toks = append(toks, tok)
		case c == '\'':
			lit, next, ok := lexString(sql, i)
			if !ok {
				return nil, false
			}
			toks = append(toks, token{kind: tokStr, str: lit})
			i = next
		case c == '"':
			// A quoted name is never skipped: it becomes a token or the whole query
			// is unlexable, so rt-2's guard falls back to its substring scan.
			name, next, ok := lexQuotedIdent(sql, i)
			if !ok {
				return nil, false
			}
			afterFrom := len(toks) > 0 && toks[len(toks)-1].kind == tokIdent && toks[len(toks)-1].lower == "from"
			tok, ok := quotedToken(name, afterFrom)
			if !ok {
				return nil, false
			}
			toks = append(toks, tok)
			i = next
		default:
			// Anything else (operators, unicode, braces) is outside the
			// vocabulary — decline rather than guess.
			return nil, false
		}
	}
	for _, t := range toks {
		if t.kind == tokFloat && decimalTooWide(t.orig) {
			return nil, false
		}
	}
	return toks, true
}

// lexNumber consumes the integer digit run beginning at i (start points at the
// literal's first byte, possibly a leading '-'), then — only if a '.' is
// IMMEDIATELY followed by a digit — the fractional part, producing a tokFloat.
// Otherwise it's a tokNum (integer). This mirrors the arcx engine's lexer: only
// `digit.digit` is a float; `5.` and `.5` are not (the '.' is left for the next
// step, which then fails to match → decline). No inf / nan spelling. res-3c: an
// exponent `(e|E)[+-]?digit+` right after makes a tokSci; a digit must follow the
// `e` or its sign (`1e`, `1e+` stay tokNum then an identifier / `+`), as in the
// engine.
func lexNumber(sql string, b []byte, start, i, n int) (token, int) {
	for i < n && isDigit(b[i]) {
		i++
	}
	kind := tokNum
	if i+1 < n && b[i] == '.' && isDigit(b[i+1]) {
		i++ // consume '.'
		for i < n && isDigit(b[i]) {
			i++
		}
		kind = tokFloat
	}
	if i < n && (b[i] == 'e' || b[i] == 'E') {
		j := i + 1
		if j < n && (b[j] == '+' || b[j] == '-') {
			j++
		}
		if j < n && isDigit(b[j]) {
			for j < n && isDigit(b[j]) {
				j++
			}
			return token{kind: tokSci, orig: sql[start:j]}, j
		}
	}
	return token{kind: kind, orig: sql[start:i]}, i
}

// decimalTooWide mirrors the engine lexer's agg-6b2 M1 rule: DuckDB 1.5.6 binds
// a DECIMAL literal against a DOUBLE in two roundings, so a wide literal can be a
// different double than the engine's parse. The rule counts every digit after the
// integer part's leading zeros (`0.0000000000000001` counts 16) — conservative, and
// exactly the engine's — and over 15 the engine declines the query, as does the router.
func decimalTooWide(orig string) bool {
	digits := strings.TrimLeft(strings.TrimPrefix(orig, "-"), "0")
	n := 0
	for i := 0; i < len(digits); i++ {
		if isDigit(digits[i]) {
			n++
		}
	}
	return n > 15
}

// lexString reads a single-quoted literal starting at start (a '). ” is an
// escaped quote (DuckDB semantics). Returns the content and the index past the
// closing quote, or ok=false if unterminated.
func lexString(sql string, start int) (string, int, bool) {
	b := []byte(sql)
	n := len(b)
	var out strings.Builder
	i := start + 1
	for i < n {
		if b[i] == '\'' {
			if i+1 < n && b[i+1] == '\'' {
				out.WriteByte('\'')
				i += 2
			} else {
				return out.String(), i + 1, true
			}
		} else {
			out.WriteByte(b[i])
			i++
		}
	}
	return "", 0, false
}

// lexQuotedIdent reads a double-quoted identifier starting at start (a "). `""` is
// an escaped quote (DuckDB semantics). Returns the unescaped name and the index past
// the closing quote, or ok=false if unterminated.
func lexQuotedIdent(sql string, start int) (string, int, bool) {
	var out strings.Builder
	for i := start + 1; i < len(sql); i++ {
		if sql[i] != '"' {
			out.WriteByte(sql[i])
			continue
		}
		if i+1 < len(sql) && sql[i+1] == '"' {
			out.WriteByte('"')
			i++
			continue
		}
		return out.String(), i + 1, true
	}
	return "", 0, false
}

// engineName is what the engine's lexer reads as ONE identifier, so a quoted name
// of this form is emitted unquoted, as the very bytes the bare spelling would give.
var engineName = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// arcMeasurementName and maxArcMeasurementName are Arc's validateIdentifier
// (api/query.go): a quoted FROM name Arc's rewrite cannot resolve becomes a path to
// nothing there, so the router must not read a real directory for it.
var arcMeasurementName = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_-]*$`)

const maxArcMeasurementName = 128

// quotedToken classifies a de-quoted name. A name the engine reads unquoted, and
// that is not one of the 105 DuckDB keywords that are no column (quoted, those are
// columns to DuckDB and grammar to the engine), is a tokQuoted. Right after FROM it
// must also be a name Arc's rewrite resolves, and it may then carry a hyphen
// (measOnly). Anything else (spaces, dots, escaped quotes, Unicode, NUL, the empty
// name, a keyword) is no token: the query is unlexable.
func quotedToken(name string, afterFrom bool) (token, bool) {
	lower := strings.ToLower(name)
	if afterFrom && (len(name) > maxArcMeasurementName || !arcMeasurementName.MatchString(name) ||
		arcsql.ContainsReservedPlaceholder(name)) {
		return token{}, false
	}
	if engineName.MatchString(name) && !duckdbNonColumnKeywords[lower] {
		return token{kind: tokQuoted, lower: lower, orig: name}, true
	}
	if afterFrom && strings.Contains(name, "-") {
		return token{kind: tokQuoted, lower: lower, orig: name, measOnly: true}, true
	}
	return token{}, false
}

func isAlpha(c byte) bool { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') }
func isDigit(c byte) bool { return c >= '0' && c <= '9' }
func isAlnum(c byte) bool { return isAlpha(c) || isDigit(c) }

// isFloatLiteral reports whether s is exactly `digit.digit` (optional leading '-'),
// matching what the tokenizer's tokFloat produces — one '.' with at least one digit
// on each side, no exponent / inf / nan. This is the SQL the engine's lexer accepts.
// Lives here (untagged) so both the recognizer and buildScanSQL can call it.
func isFloatLiteral(s string) bool {
	if s == "" {
		return false
	}
	i := 0
	if s[0] == '-' {
		i = 1
	}
	dot := -1
	digitsBefore, digitsAfter := 0, 0
	for ; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '.':
			if dot != -1 {
				return false // more than one '.'
			}
			dot = i
		case c >= '0' && c <= '9':
			if dot == -1 {
				digitsBefore++
			} else {
				digitsAfter++
			}
		default:
			return false
		}
	}
	return dot != -1 && digitsBefore > 0 && digitsAfter > 0
}

// isZeroFloatLiteral reports whether a `digit.digit` float literal is `±0.0` in
// value (any spelling: 0.0, -0.0, 00.000, …). The engine declines these because
// arrow total_cmp separates +0.0/-0.0 while DuckDB treats them equal, so the router
// must not route them. Assumes s already passed isFloatLiteral.
func isZeroFloatLiteral(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= '1' && c <= '9' {
			return false
		}
	}
	return true
}

// --- matchers -------------------------------------------------------------

// cursor is a simple forward token reader.
type cursor struct {
	toks []token
	i    int
	// sawSubscript records that readColumnRef produced a map subscript somewhere in
	// this cursor's walk. Shapes the engine does not serve derived columns in (the
	// grouped aggregate) check it after re-serializing their WHERE and decline.
	sawSubscript bool
}

// readColumnRef completes a column reference whose identifier token `t` was just
// consumed: with no `[` following it is the bare identifier; with `[ 'key' ]` it is
// the map subscript spelled `ident['key']` — the engine's canonical form
// (arcx/src/parse.rs finish_column_ref) and DuckDB's output column name for it.
// Mirrors the engine's declines exactly: the key must be a string literal without
// `'` or `\` (no escaping rules to get wrong), the subscript must close, and a
// second `[` (nested) is not a column reference. A bracket that does not complete
// a subscript leaves the cursor consumed past it and returns false, so the caller
// declines.
func readColumnRef(c *cursor, t token) (string, bool) {
	// A bare reserved keyword is not a column in DuckDB; the engine declines it.
	if duckdbNonColumnKeywords[t.lower] {
		return "", false
	}
	if c.i >= len(c.toks) || c.toks[c.i].kind != tokPunct || c.toks[c.i].punct != '[' {
		return t.orig, true
	}
	// The engine's identifier lexer has no `.`, so a dotted base (`a.b['k']`) would
	// be emitted and then declined by the engine, or refused at the SQL boundary
	// (isSubscriptRef has no dot either) with no log or metric. Refuse it here.
	if strings.IndexByte(t.orig, '.') >= 0 {
		return "", false
	}
	c.i++ // consume `[`
	keyT, ok := c.next()
	if !ok || keyT.kind != tokStr || strings.ContainsAny(keyT.str, "'\\") {
		return "", false
	}
	if !c.punct(']') {
		return "", false
	}
	if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '[' {
		return "", false
	}
	c.sawSubscript = true
	return t.orig + "['" + keyT.str + "']", true
}

// readCountDistinct completes `count(DISTINCT <col>)` after `count(` was consumed,
// mirroring the engine (arcX cd-1): the `distinct` keyword, ONE column reference
// — a bare identifier, or `m['k']` when subscript is allowed — and the closing
// `)`. `count(DISTINCT a, b)`, the row form `count(DISTINCT (a, b))`, `*`,
// expressions and `ORDER BY` inside the call all fail the `)` or column checks,
// exactly where the engine declines them. Re-serialized as
// `count(DISTINCT <col as written>)`: both engines echo the keyword upper-case
// and the column's spelling in the derived name. Returns ok=false (cursor
// consumed) on anything else; callers check `peekIdentLower() == "distinct"`
// first, so a non-DISTINCT `count(` is never consumed here.
func readCountDistinct(c *cursor, subscript bool) (string, bool) {
	if !c.ident("distinct") {
		return "", false
	}
	arg, ok := c.next()
	if !ok || !isNameTok(arg) || isScanKeyword(arg.lower) || arg.lower == "distinct" ||
		duckdbNonColumnKeywords[arg.lower] || !isBareIdent(arg.orig) {
		return "", false
	}
	ref := arg.orig
	if subscript {
		r, rok := readColumnRef(c, arg)
		if !rok {
			return "", false
		}
		ref = r
	}
	if !c.punct(')') {
		return "", false
	}
	return "count(DISTINCT " + ref + ")", true
}

func (c *cursor) next() (token, bool) {
	if c.i >= len(c.toks) {
		return token{}, false
	}
	t := c.toks[c.i]
	c.i++
	return t, true
}

func (c *cursor) atEnd() bool { return c.i >= len(c.toks) }

func (c *cursor) ident(want string) bool {
	t, ok := c.next()
	return ok && t.kind == tokIdent && t.lower == want
}

func (c *cursor) punct(want byte) bool {
	t, ok := c.next()
	return ok && t.kind == tokPunct && t.punct == want
}

// numOne matches the literal `1` (GROUP BY 1 / ORDER BY 1).
func (c *cursor) numOne() bool {
	t, ok := c.next()
	return ok && t.kind == tokNum && t.orig == "1"
}

// Moved from compare_agg.go (engine-tagged) so the untagged grouped matcher
// can apply res-2's float-only-last rule.
// tolerantAggFns: aggregates whose float result is an order-dependent reduction
// and so compares within the documented 1e-9 tolerance — sum/avg (and the mean
// alias) and the agg-6a moment family (Welford partials combined in work-list
// order on the engine, thread order on DuckDB). min/max/count stay exact.
var tolerantAggFns = map[string]bool{
	"sum": true, "avg": true, "mean": true,
	"var_pop": true, "var_samp": true, "variance": true,
	"stddev": true, "stddev_samp": true, "stddev_pop": true, "sem": true,
	// agg-6b (regr_count is an integer and stays exact)
	"covar_pop": true, "covar_samp": true, "corr": true,
	"regr_avgx": true, "regr_avgy": true, "regr_slope": true, "regr_intercept": true,
	"regr_r2": true, "regr_sxx": true, "regr_syy": true, "regr_sxy": true,
	// agg-6b' (bit_*, bool_*, count_if compare exact)
	"product": true, "fsum": true, "sumkahan": true, "kahan_sum": true, "favg": true,
	// agg-7: the interpolating order statistics (the discrete ones and mode are
	// exact). DuckDB's arm64 build fuses the interpolation into an FMA, so a
	// 1-ulp difference is architecture, not a bug (arcX agg-7 adversarial B1).
	"median": true, "quantile_cont": true, "mad": true,
	// agg-8: the shape statistics. Kept for aggItemTolerant callers only: both
	// comparators file any shape-cell difference as oraclediff before reaching
	// the tolerance branch (isShapeItem).
	"skewness": true, "kurtosis": true, "kurtosis_pop": true,
}

// aggItemTolerant reports whether the item's float result carries the documented
// tolerance (see tolerantAggFns).
func aggItemTolerant(item string) bool {
	fn, _, ok := strings.Cut(item, "(")
	return ok && tolerantAggFns[fn]
}

// OrderKey is one grouped ORDER BY key (res-2): a 1-based output position, the
// direction and the null order (DuckDB default NULLS LAST for both directions).
type OrderKey struct {
	Pos        int
	Desc       bool
	NullsFirst bool
}

const (
	maxOrderKeys = 4 // the engine's MAX_ORDER_KEYS (duplicates count)
	// maxTagKeys: bare tag keys per grouped query (mk-1). Not the engine's parse
	// cap (MAX_GROUP_KEYS = 8): the count arcX tests/multikey_topn_differential.rs
	// proves against DuckDB. Raise it only with that harness extended.
	maxTagKeys   = 4
	maxTopNLimit = (1 << 31) - 1 // the engine's MAX_TOPN_LIMIT
)

// orderTargetRefused mirrors the engine's order_target_refused (arcX res-2 B1):
// arg_* (DuckDB's tie choice is nondeterministic), the shape statistics and the
// agg-6b cancellation-prone bivariates (DuckDB 1.5.6's value is not stable
// enough to order by). The router additionally refuses the agg-6b' Kahan sums,
// which the engine serves: DuckDB's own fsum/favg swing by orders of magnitude
// across thread counts on cancelling data, so the oracle's ORDER would move
// with them and every disagreement would read as a mismatch.
var orderTargetRefusedPrefixes = []string{"fsum(", "sumkahan(", "kahan_sum(", "favg(",
	"arg_max(", "arg_min(", "max_by(", "min_by(", "skewness(", "kurtosis(",
	"kurtosis_pop(", "covar_pop(", "covar_samp(", "regr_sxy(", "regr_intercept("}

func orderTargetRefused(item string) bool {
	for _, p := range orderTargetRefusedPrefixes {
		if strings.HasPrefix(item, p) {
			return true
		}
	}
	return false
}

// orderKeyRef resolves one grouped ORDER BY reference to a select-item index:
// a position, a key / bucket alias (orderRef), an aggregate alias, or an aggregate
// expression whose re-serialization equals an item (case-insensitive, the HAVING
// matcher's rule). A hidden aggregate (not in the select list) and refused
// targets fail.
func orderKeyRef(c *cursor, items []string, orderRef func(token) int, aliases []string) (int, bool) {
	t, ok := c.next()
	if !ok {
		return -1, false
	}
	idx := -1
	switch {
	case t.kind == tokNum:
		p, err := strconv.Atoi(t.orig)
		if err != nil || p < 1 || p > len(items) {
			return -1, false
		}
		idx = p - 1
	case t.kind == tokIdent && c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '(':
		var text string
		switch {
		case quantileAggFns[t.lower]:
			txt, qok := parseQuantileAggItem(c, t.lower)
			if !qok {
				return -1, false
			}
			text = txt
		case unaryAggFns[t.lower]:
			c.i++ // '('
			if t.lower == "count" && c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '*' {
				c.i++
				if !c.punct(')') {
					return -1, false
				}
				text = "count(*)"
			} else if t.lower == "count" && c.peekIdentLower() == "distinct" {
				// cd-1: an exact integer, so a valid ORDER BY target.
				txt, dok := readCountDistinct(c, false)
				if !dok {
					return -1, false
				}
				text = txt
			} else if aggExprFns[t.lower] && atScalarExpr(c) {
				// arcX ex-1: a computed-argument aggregate, re-serialized as the select
				// list's (EqualFold below is safe: these arguments carry no string).
				txt, _, eok := readAggExprArg(c, t.lower)
				if !eok {
					return -1, false
				}
				text = txt
			} else {
				a, aok := c.next()
				if !aok || !isNameTok(a) || !isBareIdent(a.orig) || !c.punct(')') {
					return -1, false // predicate arguments / expressions: not matched
				}
				text = t.lower + "(" + a.orig + ")"
			}
		default:
			return -1, false
		}
		for i, it := range items {
			if strings.EqualFold(it, text) {
				idx = i
				break
			}
		}
	case isNameTok(t):
		if quotedCall(c, t) {
			return -1, false
		}
		if t.lower == "asc" || t.lower == "desc" {
			// `max(x) AS desc … ORDER BY desc` is a DuckDB parser error (review
			// M2); an alias of that spelling never resolves here.
			return -1, false
		}
		if !aliasRefBindable(t.lower) {
			// res-3 review: `ORDER BY true` sorts by a constant and `ORDER BY
			// current_timestamp` by now() — never by a key or alias of that name.
			return -1, false
		}
		if r := orderRef(t); r >= 0 {
			idx = r
		} else {
			for i, a := range aliases {
				if a != "" && strings.EqualFold(a, t.orig) {
					idx = i
					break
				}
			}
		}
	}
	if idx < 0 || orderTargetRefused(items[idx]) {
		return -1, false
	}
	return idx, true
}

// readAggAlias consumes an optional `AS <alias>` after a select-list aggregate
// (res-1, arcX feat/res-1-agg-aliases). The alias is a bare identifier with no
// dot that is neither one of the router's clause keywords nor the engine's
// (between, like) — the union, so a shape the router accepts is one the engine
// parses. Returns ("", true) when there is no alias, ok=false on a malformed one.
// A quoted alias (`AS "mean"`) is the same name, emitted bare: the engine has no
// quoted identifiers, and DuckDB keeps an alias's spelling either way.
func readAggAlias(c *cursor) (string, bool) {
	if c.peekIdentLower() != "as" {
		return "", true
	}
	c.next()
	a, ok := c.next()
	if !ok || !isNameTok(a) || !isBareIdent(a.orig) || strings.Contains(a.orig, ".") ||
		isScanKeyword(a.lower) || a.lower == "between" || a.lower == "like" {
		return "", false
	}
	return a.orig, true
}

// isAggAlias re-validates an alias at the SQL boundary (defense in depth).
func isAggAlias(a string) bool {
	if a == "" || !isBareIdent(a) || strings.Contains(a, ".") {
		return false
	}
	l := strings.ToLower(a)
	return !isScanKeyword(l) && l != "between" && l != "like"
}

// matchCountStar matches: select count ( * ) [AS <alias>] from <measurement-ident>
// with nothing after. Returns the measurement token (as written), the res-1 alias
// ("" = none) and ok.
func matchCountStar(toks []token) (meas, alias string, ok bool) {
	c := &cursor{toks: toks}
	if !c.ident("select") || !c.ident("count") || !c.punct('(') || !c.punct('*') || !c.punct(')') {
		return "", "", false
	}
	// res-1: `count(*) AS n` keeps the footer path (the engine's matcher accepts it).
	alias, ok = readAggAlias(c)
	if !ok || !c.ident("from") {
		return "", "", false
	}
	t, ok := c.next()
	if !ok || !isMeasTok(t) {
		return "", "", false
	}
	meas = t.orig
	// Nothing may follow — a WHERE/GROUP BY/JOIN means this isn't the bare
	// count-all shape; the footer path would silently ignore it. Decline.
	if !c.atEnd() {
		return "", "", false
	}
	return meas, alias, true
}

// matchScalarAgg matches a single-scalar footer aggregate over a bare column:
//
//	select {min|max|count} ( <col> ) from <measurement>
//
// with nothing after. `count(*)` is NOT matched here — that's matchCountStar; the
// arg must be a bare identifier, not `*`. Returns (func, col-as-written,
// measurement, ok). `func` is one of "min", "max", "count".
//
// res-1: an optional `AS <alias>` before FROM is returned as `alias` ("" = none).
func matchScalarAgg(toks []token) (fn, col, meas, alias string, ok bool) {
	c := &cursor{toks: toks}
	if !c.ident("select") {
		return "", "", "", "", false
	}
	f, ok := c.next()
	if !ok || f.kind != tokIdent {
		return "", "", "", "", false
	}
	switch f.lower {
	case "min", "max", "count":
		fn = f.lower
	default:
		return "", "", "", "", false
	}
	if !c.punct('(') {
		return "", "", "", "", false
	}
	// The argument must be a bare column identifier — NOT `*` (count(*) is the
	// existing CountStar shape) and NOT an expression.
	arg, ok := c.next()
	// A bare keyword is not a column (`count(DISTINCT)` is a DuckDB parser error;
	// the engine's footer matcher declines it) — never a footer count of `DISTINCT`.
	if !ok || !isNameTok(arg) || duckdbNonColumnKeywords[arg.lower] {
		return "", "", "", "", false
	}
	col = arg.orig
	if !c.punct(')') {
		return "", "", "", "", false
	}
	alias, ok = readAggAlias(c) // res-1
	if !ok || !c.ident("from") {
		return "", "", "", "", false
	}
	m, ok := c.next()
	if !ok || !isMeasTok(m) {
		return "", "", "", "", false
	}
	meas = m.orig
	// Nothing may follow — a WHERE/GROUP BY means the footer scalar path would
	// silently ignore it. Decline.
	if !c.atEnd() {
		return "", "", "", "", false
	}
	return fn, col, meas, alias, true
}

// matchDateTruncCount matches:
//
//	select date_trunc ( '<unit>' , time ) , count ( * ) from <measurement>
//	group by 1  [order by 1]
//
// The bucket column must be "time" (Arc's convention, F1) and the unit one of the
// supported set. Returns the unit literal as written, the measurement, the WHERE, the
// bucket column's relabel and whether the query orders by the bucket.
func matchDateTruncCount(toks []token) (unit, meas, whereText string, relabel columnRelabel, ordered bool, ok bool) {
	c := &cursor{toks: toks}
	if !c.ident("select") || !c.ident("date_trunc") || !c.punct('(') {
		return "", "", "", columnRelabel{}, false, false
	}
	// Unit literal.
	ut, ok := c.next()
	if !ok || ut.kind != tokStr {
		return "", "", "", columnRelabel{}, false, false
	}
	unit = ut.str
	if !supportedUnits[strings.ToLower(unit)] {
		return "", "", "", columnRelabel{}, false, false
	}
	if !c.punct(',') {
		return "", "", "", columnRelabel{}, false, false
	}
	// Bucket column — must be the identifier "time", in any case, quoted or not.
	col, ok := c.next()
	if !ok || !isNameTok(col) || col.lower != timeColumn {
		return "", "", "", columnRelabel{}, false, false
	}
	// Serve mode must not change a column's type (quotedFixedUnitBucket), nor its
	// name: this item is never aliased, so it is named after its text, and the builder
	// emits `time` whatever the spelling, which the engine names
	// date_trunc('<unit>', "time"). Arc's DuckDB path names it after the spelling, and
	// after its rewrite where that replaces the call: the result column is relabelled.
	if quotedFixedUnitBucket(unit, col) {
		return "", "", "", columnRelabel{}, false, false
	}
	relabel = bucketRelabel(0, unit, timeColumn, col)
	if !c.punct(')') || !c.punct(',') || !c.ident("count") || !c.punct('(') || !c.punct('*') || !c.punct(')') || !c.ident("from") {
		return "", "", "", columnRelabel{}, false, false
	}
	mt, ok := c.next()
	if !ok || !isMeasTok(mt) {
		return "", "", "", columnRelabel{}, false, false
	}
	meas = mt.orig

	// Optional WHERE — only a time-range filter on the `time` column (PR-A). The
	// engine serves `time <range-op> '<ts>'` AND-conjoined; anything else declines.
	if c.peekIdentLower() == "where" {
		c.next()
		wt, ok := reserializeTimeWhere(c)
		if !ok {
			return "", "", "", columnRelabel{}, false, false
		}
		whereText = wt
	}

	if !c.ident("group") || !c.ident("by") || !c.numOne() {
		return "", "", "", columnRelabel{}, false, false
	}
	// Optional ORDER BY 1.
	if !c.atEnd() {
		if !c.ident("order") || !c.ident("by") || !c.numOne() {
			return "", "", "", columnRelabel{}, false, false
		}
		ordered = true
	}
	if !c.atEnd() {
		return "", "", "", columnRelabel{}, false, false
	}
	// Sub-hour units (minute/second) require a time-range WHERE. The WHERE above is
	// optional, so a no-WHERE sub-hour query reaches here with whereText=="". The
	// engine's per-row decode counts only non-null in-range rows, so an unfiltered
	// sub-hour query would miss DuckDB's date_trunc(NULL)=NULL bucket — decline it
	// here (and the engine declines it too). Above-hour units answer unfiltered from
	// footers (NULL bucket included), so they are unaffected.
	if isSubHour(unit) && whereText == "" {
		return "", "", "", columnRelabel{}, false, false
	}
	return unit, meas, whereText, relabel, ordered, true
}

// reserializeTimeWhere recognizes the footer-agg WHERE — a time-range filter on the
// `time` column, AND-conjoined — and RE-SERIALIZES it token-by-token into a normalized
// string, mirroring reserializeWhere's safety property (no source-substring slice; every
// token re-emitted from the validated vocabulary, string literals re-escaped). It is
// deliberately NARROWER than reserializeWhere: only `time <op> '<str>'` atoms with `op`
// in {>, >=, <, <=}, joined by AND. `=`/`!=`, OR, parens, a non-time column, IN, BETWEEN,
// a non-string RHS → decline, matching the engine's match_footer_where exactly so the
// router never routes a shape the engine declines. The engine re-lexes this text, checks
// the RFC3339-UTC literal, and is the sole authority; a naive/offset literal declines
// engine-side (the router passes the string through, so it can't over-accept the value).
// Leaves the cursor at the first GROUP token. Caps atoms like the scan path.
func reserializeTimeWhere(c *cursor) (string, bool) {
	var b strings.Builder
	atoms := 0
	for {
		atoms++
		if atoms > maxWhereAtoms {
			return "", false
		}
		// LHS: the bare `time` column (same convention as the bucket column).
		colT, ok := c.next()
		if !ok || !isNameTok(colT) || colT.lower != timeColumn {
			return "", false
		}
		// Operator: only range ops. `=`/`!=` decline (not a range).
		opT, ok := c.next()
		if !ok || opT.kind != tokOp {
			return "", false
		}
		switch opT.op {
		case ">", ">=", "<", "<=":
		default:
			return "", false
		}
		// RHS: a string literal (the RFC3339-UTC timestamp; the engine validates it).
		rhsT, ok := c.next()
		if !ok || rhsT.kind != tokStr {
			return "", false
		}
		if atoms > 1 {
			b.WriteString(" AND ")
		}
		// Re-emit from validated pieces: constant column name, switch-checked op,
		// re-escaped literal. No input byte reaches the output un-validated.
		b.WriteString(timeColumn)
		b.WriteByte(' ')
		b.WriteString(opT.op)
		b.WriteByte(' ')
		b.WriteByte('\'')
		b.WriteString(escapeStringLiteral(rhsT.str))
		b.WriteByte('\'')

		// Continue only on AND; anything else ends the WHERE (GROUP must follow).
		if c.peekIdentLower() == "and" {
			c.next()
			continue
		}
		break
	}
	return b.String(), true
}

// op reads a comparison operator token.
func (c *cursor) op() (string, bool) {
	t, ok := c.next()
	if !ok || t.kind != tokOp {
		return "", false
	}
	return t.op, true
}

// peekIdentLower returns the lowercased next-token ident text without consuming,
// or "" if the next token isn't an ident.
func (c *cursor) peekIdentLower() string {
	if c.i >= len(c.toks) {
		return ""
	}
	t := c.toks[c.i]
	if t.kind != tokIdent {
		return ""
	}
	return t.lower
}

// matchScan matches the Phase 2a general single-table scan (user-facing form):
//
//	select <col> (, <col>)* from <measurement>
//	    [ where <col> <op> <lit> ( and <col> <op> <lit> )* ]
//
// Deliberately narrow, mirroring the engine's 2a grammar and its decline-harder
// posture — the router recognizes only what the engine answers green:
//   - projection is an explicit, non-empty list of bare columns, map subscripts
//     `col['key']` (map-1) or recognized projection functions. `*` is NOT routed
//     (the engine declines SELECT * under schema drift, which the router can't
//     detect ahead of the files — so star scans stay on DuckDB).
//   - WHERE is AND-conjoined `<col> <op> <literal>` / `<col> IS [NOT] NULL` /
//     `<col> BETWEEN lo AND hi` (desugared to two `>=`/`<=` preds). OR/IN/LIKE/
//     functions/arithmetic fall outside the vocabulary → decline.
//   - no ORDER BY / LIMIT (the engine declines them in 2a). Anything trailing
//     the (optional) WHERE declines.
//
// The engine re-validates types, union_by_name, and the sandbox; the router's job
// is only to recognize the shape and hand over the parts. Returns the projected
// columns (as written), the predicates, the measurement, and ok.
// projFuncs is the computed-projection functions the router recognizes (2f-0: only
// `length`). Matches ProjFn / PROJ_FUNCS in arcx/src/{bind,parse}.rs.
// projFuncs maps a recognized projection function to true. length(<col>) (2f-0),
// substr(<col>, <int>[, <int>]) (2f-1), and starts_with/ends_with/contains(<col>, '<str>')
// (2f-2). Matches PROJ_FUNCS / bind_proj_func in arcx/src/{parse,bind}.rs. The engine
// re-validates everything; the router mirrors the parse-level decline boundary.
var projFuncs = map[string]bool{
	"length":      true,
	"substr":      true,
	"starts_with": true,
	"ends_with":   true,
	"contains":    true,
}

// strPredFuncs are the 2f-2 funcs taking `(col, '<string-literal>')` → BOOLEAN.
var strPredFuncs = map[string]bool{"starts_with": true, "ends_with": true, "contains": true}

// matchProjFunc parses a recognized projection function `<fn>(<args>)`, cursor at the
// `(`. Returns the re-serialized item (`length(host)`, `substr(host, 1, 3)`) or ok=false.
// The first arg is always a bare column; substr then takes 1-2 int literals. Mirrors the
// engine's decline boundary: a nested function, `*`, a non-int/`+`-signed substr arg,
// wrong arity, or an unknown function declines (the engine re-checks + owns offset range).
func matchProjFunc(c *cursor, fnLower string) (string, bool) {
	if !projFuncs[fnLower] {
		return "", false
	}
	if !c.punct('(') {
		return "", false
	}
	// First arg: a bare column (never a nested function / literal / keyword).
	arg, ok := c.next()
	if !ok || !isNameTok(arg) || isScanKeyword(arg.lower) || !isBareIdent(arg.orig) {
		return "", false
	}
	if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '(' {
		return "", false // nested function (`substr(upper(host), ...)`) → decline
	}
	switch fnLower {
	case "length":
		if !c.punct(')') {
			return "", false // >1 arg → decline
		}
		return "length(" + arg.orig + ")", true
	case "substr":
		// `substr(col, <int> [, <int>])` — 1 or 2 int-literal args after the column.
		var b strings.Builder
		b.WriteString("substr(")
		b.WriteString(arg.orig)
		nargs := 0
		for {
			if !c.punct(',') {
				return "", false // substr needs at least a start arg
			}
			lit, ok := c.next()
			// An int literal only (tokNum; a `+`-signed or float/string arg isn't tokNum
			// → decline, mirroring the engine which declines a Column/non-int start/len).
			if !ok || lit.kind != tokNum || !isIntLiteral(lit.orig) {
				return "", false
			}
			b.WriteString(", ")
			b.WriteString(lit.orig)
			nargs++
			if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == ')' {
				break
			}
			if nargs >= 2 {
				return "", false // >2 int args (arity >3) → decline
			}
		}
		if !c.punct(')') {
			return "", false
		}
		b.WriteByte(')')
		return b.String(), true
	default:
		// 2f-2 string predicates: `<fn>(col, '<string-literal>')` → re-serialize with the
		// needle re-escaped. The engine re-validates the string-col type + owns the kernel.
		if strPredFuncs[fnLower] {
			if !c.punct(',') {
				return "", false
			}
			lit, ok := c.next()
			if !ok || lit.kind != tokStr {
				return "", false // non-string needle (int/column/`[`) → decline
			}
			if !c.punct(')') {
				return "", false // wrong arity → decline
			}
			// lit.str is the UNESCAPED content; re-escape (double `'`) for the emitted SQL.
			return fnLower + "(" + arg.orig + ", '" + escapeStringLiteral(lit.str) + "')", true
		}
		return "", false
	}
}

// matchScanAgg matches the agg-1 ungrouped-aggregation shape (Phase 3 slice 1):
//
//	select <agg> [, <agg>]* from <measurement> [where <pred tree>]
//
// where <agg> is `count(*)`, `{count|sum|min|max|avg}(<bare column>)` or, for count
// only, `count(<col>['<key>'])` (map-2). Each item
// is re-serialized from its VALIDATED tokens as `fn(colAsWritten)` — the function
// name lowercased (both engines lowercase it in the derived output name anyway),
// the argument's typed spelling preserved (DuckDB and arcx both echo it verbatim
// in the derived name, so canonicalizing the arg would change the client-visible
// column name). The WHERE reuses the scan's boolean-tree re-serialization — the
// same injection-proof construction, the engine is the tree authority. Anything
// after the WHERE (GROUP BY / ORDER BY / LIMIT) declines: those are
// later slices and the engine declines them too.
//
// Tried AFTER the footer matchers (count(*)/scalar agg get first refusal — the
// engine routes footer-first for those) and BEFORE matchScan.
func matchScanAgg(toks []token) (items, aliases []string, whereText string, meas string, ok bool) {
	c := &cursor{toks: toks}
	if !c.ident("select") {
		return nil, nil, "", "", false
	}
	fail := func() ([]string, []string, string, string, bool) { return nil, nil, "", "", false }
	hasExprArg := false // ex-1: a computed argument, for the ex-1c rule below

	for {
		f, ok := c.next()
		if !ok || f.kind != tokIdent {
			return fail()
		}
		switch {
		case unaryAggFns[f.lower]:
			if !c.punct('(') {
				return fail()
			}
			// `count(*)` — the only star form. `sum(*)` etc. fall through to the
			// bare-column requirement and decline.
			if f.lower == "count" && c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '*' {
				c.i++
				if !c.punct(')') {
					return fail()
				}
				items = append(items, "count(*)")
			} else if f.lower == "count" && c.peekIdentLower() == "distinct" {
				// cd-1: `count(DISTINCT <col | m['k']>)`.
				item, ok := readCountDistinct(c, true)
				if !ok {
					return fail()
				}
				items = append(items, item)
			} else if predArgAggFns[f.lower] && predArgFollows(c) {
				// agg-6b2: a predicate argument (pred_arg.go).
				text, ok := reserializePredArg(c)
				if !ok || !c.punct(')') {
					return fail()
				}
				items = append(items, f.lower+"("+text+")")
			} else if aggExprFns[f.lower] && atScalarExpr(c) {
				// arcX ex-1: `sum(col ± lit)`, `sum(lit + col)`, `fn(strlen(col))` (expr.go).
				item, _, ok := readAggExprArg(c, f.lower)
				if !ok {
					return fail()
				}
				hasExprArg = true
				items = append(items, item)
			} else {
				arg, ok := c.next()
				// A bare reserved keyword is not a column in DuckDB (`count_if(true)`,
				// `sum(end)`); the engine declines it (agg-6b2 adversarial M3).
				if !ok || !isNameTok(arg) || isScanKeyword(arg.lower) || arg.lower == "distinct" ||
					duckdbNonColumnKeywords[arg.lower] {
					return fail()
				}
				// A map subscript argument (map-2) serves for `count` only: the engine
				// counts a derived Utf8 column but declines min/max/sum/avg over Utf8
				// (agg-1 matrix), so only `count(m['k'])` is routed.
				argRef, ok := readColumnRef(c, arg)
				if !ok || (argRef != arg.orig && f.lower != "count") {
					return fail()
				}
				// The immediately-following `)` requirement declines expressions
				// (`sum(a*b)`) and DISTINCT — mirroring the engine's matcher.
				if !c.punct(')') {
					return fail()
				}
				items = append(items, f.lower+"("+argRef+")")
			}
		case quantileAggFns[f.lower]:
			item, ok := parseQuantileAggItem(c, f.lower)
			if !ok {
				return fail()
			}
			items = append(items, item)
		case twoArgAggFns[f.lower] || binaryMomentFns[f.lower]:
			// agg-4 two-arg by-time aggregates: `fn(payload, orderkey)` — both
			// bare idents, re-serialized `fn(a, b)` (fn lowercased, spellings
			// preserved). The 3-arg top-N form and any other arg-shape fall to
			// the `)` requirement and decline; `arg_max_null`/`argmax` are
			// unknown fn names and decline in the default arm.
			item, ok := parseTwoArgAggItem(c, f.lower)
			if !ok {
				return fail()
			}
			items = append(items, item)
		default:
			return fail()
		}
		// res-1: optional `AS <alias>` after the aggregate (parallel slice).
		alias, aok := readAggAlias(c)
		if !aok {
			return fail()
		}
		aliases = append(aliases, alias)
		if len(items) > maxScanAggItems {
			return fail()
		}
		if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == ',' {
			c.i++
			continue
		}
		break
	}
	if hasExprArg {
		countDistinct := false
		for _, it := range items {
			countDistinct = countDistinct || strings.HasPrefix(it, "count(DISTINCT ")
		}
		if !exprsBesideCountDistinctOK(countDistinct) {
			return fail()
		}
	}
	if !c.ident("from") {
		return fail()
	}
	mt, ok := c.next()
	if !ok || !isMeasTok(mt) {
		return fail()
	}
	meas = mt.orig

	// Optional WHERE — ALWAYS the boolean-tree re-serialization (a flat AND is a
	// tree too; the agg path has no flat-preds representation to maintain).
	if c.peekIdentLower() == "where" {
		c.next()
		wt, ok := reserializeWhere(c)
		if !ok {
			return fail()
		}
		whereText = wt
	}
	if !c.atEnd() {
		return fail()
	}
	return items, aliases, whereText, meas, true
}

// matchGroupedAgg matches the grouped class the engine serves green against
// DuckDB. It was admitted shape by shape past a perf gate (agg-2c: every no-WHERE
// single-key grouped bench shape beat DuckDB v1.5.5 on the 1.47B-row corpus;
// mimalloc slice 2026-08-27: the WHERE-bearing shapes flipped to wins too). Since
// mk-1 admission is correctness-gated (the 2026-11-12 no-decline rule), and the
// multi-tag shapes it added are a measured 1.5–1.75× loss, tracked as perf work:
//
//	select {<agg>|<key>} [, ...]* from <measurement> [where <tree>] group by {<key> | <pos>}
//	select distinct <key> [, ...]* from <measurement> [where <tree>]   (dt-1)
//
// Up to maxTagKeys bare key columns (mk-1; one until then), aggregates from
// agg-1's set (`count(*)` or `count|sum|min|max|avg(<bare col>)`) and its later
// widenings — none at all in dt-1's keys-only form (SELECT DISTINCT, or a GROUP
// BY without an aggregate, over bare or aliased column keys) — any item order, an optional WHERE
// through the same `reserializeWhere` boolean-tree surface the scan/agg shapes
// use (injection-proof: emitted text is rebuilt from validated tokens, never
// sliced from the source). Items are re-serialized from validated tokens (fn
// lowercased, ARG spelling preserved — derived-name parity); each key's spelling
// is preserved.
//
// agg-3 widened the key set with one time-bucket item
// `date_trunc('<unit>', <bare col>)` with unit in the engine's fixed-width set
// (second/minute/hour/day — bucketUnit/bucketCol return the validated parts and
// the builder re-emits them, never the source text). An optional trailing
// `ORDER BY … [LIMIT n]` follows (res-2; see the ORDER BY loop below). Non-UTC
// sessions never get
// here — the M3 tz-injection gate runs before shape matching (gotcha #3).
func matchGroupedAgg(toks []token) (m groupedMatch, ok bool) {
	var aggAliases []string // res-1: per-item alias ("" = none / key item)
	c := &cursor{toks: toks}
	if !c.ident("select") {
		return groupedMatch{}, false
	}
	fail := func() (groupedMatch, bool) { return groupedMatch{}, false }
	// dt-1: `SELECT DISTINCT <keys>` is the keys-only grouped query (DuckDB gives
	// the same set as a GROUP BY over every key), lowered to the builder's
	// positional GROUP BY. Only the token right after SELECT: `IS DISTINCT FROM`
	// is a predicate and `count(DISTINCT …)` an aggregate. A quoted "distinct" is
	// a column (peekIdentLower sees bare identifiers only). DISTINCT ON keeps one
	// row per key with its pick of the rest, which both pins make differently; the
	// item loop would refuse `on (` too, so this is the explicit statement of it.
	distinct := false
	if c.peekIdentLower() == "distinct" {
		c.next()
		if c.peekIdentLower() == "on" {
			return fail()
		}
		distinct = true
	}
	var items []string
	var bucketText, whereText, meas string
	// mk-1: the bare TAG keys, in select order, and their select-list indices.
	var tagKeys []string
	var tagItems []int
	isTag := func(i int) bool { return slices.Contains(tagItems, i) }
	// tagGated: an item named in tagGatedFns (or a hidden HAVING one) refuses a tag
	// key. The table is empty since C2 — kept as the per-name lever (see its doc).
	tagGated := false

	bucketItem := -1
	nAggs := 0
	// arcX ex-1 (expr.go): the expression KEY items — computed keys and aliased bare
	// keys — by select-list index, with their aliases; and the computed aggregate
	// arguments, for the engine's bind-time expression rules.
	var exprItems []int
	var exprKeys []scalarExpr
	var exprAggArgs []scalarExpr
	keyAliases := map[int]string{}
	isExprKey := func(i int) bool { return slices.Contains(exprItems, i) }
	// bareKeyTaken: a bare column already keyed, as a tag or an aliased bare key
	// (`SELECT URL, URL AS Dst` is undecided by the engine's item-to-slot mapping).
	bareKeyTaken := func(col string) bool {
		for _, k := range tagKeys {
			if strings.EqualFold(k, col) {
				return true
			}
		}
		for j, i := range exprItems {
			if exprKeys[j].kind == exprCol && strings.EqualFold(items[i], col) {
				return true
			}
		}
		return false
	}
	for {
		if atScalarExpr(c) {
			// A computed key (`ClientIP - 1`, `(EventTime // 60) % 60`, a CASE, a
			// select-list integer constant), optionally aliased. Re-serialized from its
			// validated parts; a repeated expression declines, as in the engine.
			e, eok := parseScalarExpr(c)
			if !eok {
				return fail()
			}
			alias, aok := readAggAlias(c)
			if !aok || !keyExprOK(e, alias) {
				return fail()
			}
			for _, k := range exprKeys {
				if sameExpr(k, e) {
					return fail()
				}
			}
			if alias != "" {
				keyAliases[len(items)] = alias
			}
			exprItems = append(exprItems, len(items))
			exprKeys = append(exprKeys, e)
			items = append(items, e.text())
			if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == ',' {
				c.i++
				continue
			}
			break
		}
		t, tok := c.next()
		if !tok || !isNameTok(t) || isScanKeyword(t.lower) || quotedCall(c, t) {
			return fail()
		}
		isCall := c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '('
		if isCall && t.lower == "to_timestamp" {
			// The epoch-math time-bucket KEY item (agg-3b) — EXACTLY the Grafana
			// `$__timeGroup` emission, token for token:
			//   to_timestamp((epoch_ns(<col>) // 1000000000 // N) * N) AS <alias>
			// Both N literals must match, N ∈ [1, 31_622_400]; the alias is
			// MANDATORY (Grafana's time-series frame needs a column named `time`;
			// the unaliased form would need DuckDB's mangled derived name
			// reproduced). The builder re-emits from the validated parts.
			if bucketItem >= 0 {
				return fail()
			}
			c.i++ // consume '('
			if !c.punct('(') || !c.ident("epoch_ns") || !c.punct('(') {
				return fail()
			}
			bc, tok := c.next()
			if !tok || !isNameTok(bc) || isScanKeyword(bc.lower) || !isBareIdent(bc.orig) || duckdbNonColumnKeywords[bc.lower] {
				return fail()
			}
			if !c.punct(')') {
				return fail()
			}
			if c.i >= len(c.toks) || c.toks[c.i].kind != tokIntDiv {
				return fail()
			}
			c.i++
			nt, tok := c.next()
			if !tok || nt.kind != tokNum || nt.orig != "1000000000" {
				return fail()
			}
			if c.i >= len(c.toks) || c.toks[c.i].kind != tokIntDiv {
				return fail()
			}
			c.i++
			wt, tok := c.next()
			if !tok || wt.kind != tokNum {
				return fail()
			}
			secs, err := strconv.Atoi(wt.orig)
			if err != nil || secs < 1 || secs > 31_622_400 {
				return fail()
			}
			if !c.punct(')') {
				return fail()
			}
			if c.i >= len(c.toks) || c.toks[c.i].kind != tokPunct || c.toks[c.i].punct != '*' {
				return fail()
			}
			c.i++
			wt2, tok := c.next()
			if !tok || wt2.kind != tokNum || wt2.orig != wt.orig {
				return fail() // width literals must MATCH — else a different expression
			}
			if !c.punct(')') || !c.ident("as") {
				return fail()
			}
			al, tok := c.next()
			if !tok || !isNameTok(al) || isScanKeyword(al.lower) || !isBareIdent(al.orig) {
				return fail()
			}
			m.epochWidthSecs = secs
			m.bucketCol = bc.orig
			m.bucketAlias = al.orig
			bucketItem = len(items)
			bucketText = "to_timestamp((epoch_ns(" + bc.orig + ") // 1000000000 // " + wt.orig + ") * " + wt.orig + ") AS " + al.orig
			items = append(items, bucketText)
		} else if isCall && t.lower == "date_trunc" {
			// The time-bucket KEY item (agg-3). One per query; fixed-width units
			// only (the engine declines calendar units).
			if bucketItem >= 0 {
				return fail()
			}
			c.i++ // consume '('
			ut, tok := c.next()
			if !tok || ut.kind != tokStr || !fixedWidthUnits[strings.ToLower(ut.str)] {
				return fail()
			}
			if !c.punct(',') {
				return fail()
			}
			bc, tok := c.next()
			if !tok || !isNameTok(bc) || isScanKeyword(bc.lower) || !isBareIdent(bc.orig) || duckdbNonColumnKeywords[bc.lower] {
				return fail()
			}
			if quotedFixedUnitBucket(ut.str, bc) {
				return fail()
			}
			if !c.punct(')') {
				return fail()
			}
			// Optional `AS <ident>` (agg-5a). Grafana's time-series frame needs a
			// column literally named `time`, so real panels alias this item — and
			// while this arm did not consume one, the ENTIRE aliased dashboard
			// emission declined while the unaliased form served (measured
			// 2026-10-02). Validated like the epoch arm's mandatory alias: a bare
			// identifier that is not a scan keyword, re-emitted from this token and
			// never from source text.
			//
			// This does NOT make the alias resolvable in GROUP BY: `groupRef` below
			// deliberately ignores `bucketAlias` because DuckDB binds a bare ident
			// there to the RAW column (oracle-probed at agg-3b). Only `orderRef`
			// honours it.
			// `c.ident` consumes unconditionally (it wraps `c.next`), so an
			// OPTIONAL keyword must save and restore the cursor — consuming on a
			// miss would eat the following `,` and break every unaliased query.
			alias := ""
			save := c.i
			if c.ident("as") {
				al, tok := c.next()
				if !tok || !isNameTok(al) || isScanKeyword(al.lower) || !isBareIdent(al.orig) {
					return fail()
				}
				alias = al.orig
			} else {
				c.i = save
			}
			m.bucketUnit = ut.str
			m.bucketCol = bc.orig
			m.bucketAlias = alias
			bucketItem = len(items)
			// Unaliased, the engine names the column after the call; Arc's DuckDB
			// path names it after its rewrite, which replaces the call.
			if alias == "" {
				m.relabel = bucketRelabel(bucketItem, ut.str, bc.orig, bc)
			}
			bucketText = "date_trunc('" + ut.str + "', " + bc.orig + ")"
			if alias != "" {
				bucketText += " AS " + alias
			}
			items = append(items, bucketText)
		} else if isCall && quantileAggFns[t.lower] {
			item, iok := parseQuantileAggItem(c, t.lower)
			if !iok {
				return fail()
			}
			tagGated = tagGated || tagGatedFns[t.lower]
			items = append(items, item)
			nAggs++
		} else if isCall && (twoArgAggFns[t.lower] || binaryMomentFns[t.lower]) {
			// agg-4 two-arg by-time aggregates (see matchScanAgg's arm), and the
			// agg-6b fn(y, x) family.
			item, iok := parseTwoArgAggItem(c, t.lower)
			if !iok {
				return fail()
			}
			tagGated = tagGated || tagGatedFns[t.lower]
			items = append(items, item)
			nAggs++
		} else if isCall {
			// agg-7: grouped `mode` is not routed (see unaryAggFns).
			if !unaryAggFns[t.lower] || t.lower == "mode" {
				return fail()
			}
			tagGated = tagGated || tagGatedFns[t.lower]
			c.i++ // consume '('
			if t.lower == "count" && c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '*' {
				c.i++
				if !c.punct(')') {
					return fail()
				}
				items = append(items, "count(*)")
			} else if t.lower == "count" && c.peekIdentLower() == "distinct" {
				// cd-1: `count(DISTINCT <bare col>)` under either key kind. A map
				// subscript argument is not routed grouped (the other grouped
				// aggregates take bare columns only).
				item, iok := readCountDistinct(c, false)
				if !iok {
					return fail()
				}
				items = append(items, item)
			} else if predArgAggFns[t.lower] && predArgFollows(c) {
				// agg-6b2: a predicate argument (pred_arg.go).
				text, tok := reserializePredArg(c)
				if !tok || !c.punct(')') {
					return fail()
				}
				items = append(items, t.lower+"("+text+")")
			} else if aggExprFns[t.lower] && atScalarExpr(c) {
				// arcX ex-1: `sum(col ± lit)`, `fn(strlen(col))` (expr.go). A grouped
				// `sum(x + C)` is evaluated, and raises, like DuckDB's (its sum rewrite
				// returns early under GROUP BY); the engine materializes it.
				item, e, iok := readAggExprArg(c, t.lower)
				if !iok {
					return fail()
				}
				exprAggArgs = append(exprAggArgs, e)
				items = append(items, item)
			} else {
				arg, tok := c.next()
				if !tok || !isNameTok(arg) || isScanKeyword(arg.lower) || duckdbNonColumnKeywords[arg.lower] {
					return fail()
				}
				if !c.punct(')') {
					return fail() // expression / DISTINCT / arity → decline
				}
				items = append(items, t.lower+"("+arg.orig+")")
			}
			nAggs++
		} else {
			// A bare column — a TAG key. mk-1 (arcX
			// docs/2026-12-24-multikey-topn-router.md): up to maxTagKeys of them,
			// the count arcX tests/multikey_topn_differential.rs proves against
			// DuckDB, ordered and unordered. agg-3c's one-tag cap was a perf gate
			// (a bucket×tag generic-path loss); the 2026-11-12 no-decline rule
			// makes speed a follow-up, not an admission gate. A repeated key
			// (any case) declines, as the engine does (`SELECT host, host` is
			// undecided by its item-to-slot mapping).
			if len(tagKeys) >= maxTagKeys || duckdbNonColumnKeywords[t.lower] || bareKeyTaken(t.orig) {
				return fail()
			}
			if c.peekIdentLower() == "as" {
				// arcX ex-1: `URL AS Dst` — an aliased bare key. The engine binds it to
				// the column itself (no computed column); it counts against the bare-key
				// cap like a tag, but it is not a tag key: HAVING does not resolve it
				// (the engine answers to the alias there only) and it is emitted aliased.
				alias, aok := readAggAlias(c)
				if !aok || alias == "" || !isExprColumnTok(t) || len(tagKeys)+countColKeys(exprKeys) >= maxTagKeys {
					return fail()
				}
				keyAliases[len(items)] = alias
				exprItems = append(exprItems, len(items))
				exprKeys = append(exprKeys, scalarExpr{kind: exprCol, col: t.orig})
				items = append(items, t.orig)
				if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == ',' {
					c.i++
					continue
				}
				break
			}
			if len(tagKeys)+countColKeys(exprKeys) >= maxTagKeys {
				return fail()
			}
			if tagKeys == nil {
				// One allocation each for up to maxTagKeys keys: this matcher runs
				// on every query.
				tagKeys, tagItems = make([]string, 0, maxTagKeys), make([]int, 0, maxTagKeys)
			}
			tagItems = append(tagItems, len(items))
			tagKeys = append(tagKeys, t.orig)
			items = append(items, t.orig)
		}
		// res-1: optional `AS <alias>` after an AGGREGATE item (keys carry their
		// own alias forms in their arms; an alias on a tag key declines).
		if last := len(items) - 1; last >= 0 && last != bucketItem && !isTag(last) && !isExprKey(last) {
			alias, aok := readAggAlias(c)
			if !aok {
				return fail()
			}
			for len(aggAliases) < last {
				aggAliases = append(aggAliases, "")
			}
			aggAliases = append(aggAliases, alias)
		}
		if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == ',' {
			c.i++
			continue
		}
		break
	}
	// At least one key of either kind. An aggregate is optional: with none in the
	// select list the HAVING may carry it (res-3b: `SELECT host … GROUP BY host
	// HAVING count(*) > 100`), or there is none at all (dt-1's keys-only form,
	// scoped after the HAVING).
	// The grouped item cap (maxGroupedItems): narrower than the engine's 128.
	if len(items) > maxGroupedItems || (bucketItem < 0 && len(tagItems) == 0 && len(exprItems) == 0) {
		return fail()
	}
	// A bucket composes with up to maxTagKeys tags (mt-1: one tag takes agg-3c's
	// composite path, two to four the generic row-encoded one; arcX
	// tests/bucket_multitag_differential.rs on both pins). A bucket beside an ex-1
	// key has no evidence (none of the ClickBench or Grafana shapes has one). Nor
	// does a bucket beside a computed aggregate argument: buildGroupedSQL refuses
	// both, so routing them would count eligible in the census and then decline
	// at planning (arcx_plan engine_sql). aggExprItem is the builder's own test.
	if bucketItem >= 0 && (len(exprItems) > 0 || len(exprAggArgs) > 0) {
		return fail()
	}
	if bucketItem >= 0 {
		for _, it := range items {
			if _, computed := aggExprItem(it); computed {
				return fail()
			}
		}
	}
	nKeys := len(tagItems) + len(exprItems)
	if bucketItem >= 0 {
		nKeys++
	}
	if nKeys > maxGroupKeys {
		return fail()
	}
	// dt-1 v1: DISTINCT over bare or aliased column keys only. Its select list is
	// keys by definition, so an aggregate (`DISTINCT count(*)`, a DuckDB Binder
	// Error the engine reproduces) is not routed; a bucket or a computed key has
	// no differential without an aggregate.
	if distinct && (nAggs > 0 || bucketItem >= 0 || countColKeys(exprKeys) != len(exprKeys)) {
		return fail()
	}
	if !c.ident("from") {
		return fail()
	}
	mt, tok := c.next()
	if !tok || !isMeasTok(mt) {
		return fail()
	}
	meas = mt.orig
	// A select list of bare columns is also a plain scan's, and matchScan
	// re-serializes the same WHERE after this matcher fails. With no GROUP BY ahead
	// this matcher cannot succeed, so fail before paying for the WHERE twice — the
	// common declining path (mk-1 lens 4: the one-tag cap used to stop 2–4 column
	// scans at their second column, before the WHERE).
	// DISTINCT is the other way round: its GROUP BY is implied, and one written
	// beside it groups first and de-duplicates after (a different query).
	if hasGroupBy(c.toks[c.i:]) == distinct {
		return fail()
	}

	// Optional WHERE — the same boolean-tree re-serialization the scan and
	// ungrouped-agg shapes route through (one shared surface, one shared review).
	if c.peekIdentLower() == "where" {
		c.next()
		wt, wok := reserializeWhere(c)
		if !wok {
			return fail()
		}
		// The engine does not serve a map subscript in a grouped shape (map-1:
		// `bind_grouped_agg` never extends the union with derived columns) — do not
		// route what it will decline.
		if c.sawSubscript {
			return fail()
		}
		whereText = wt
	}
	if !distinct && (!c.ident("group") || !c.ident("by")) {
		return fail()
	}
	// Key references are ASYMMETRIC (oracle-probed at agg-3b): in GROUP BY,
	// DuckDB binds a bare ident to the RAW COLUMN (so an alias never resolves
	// there — position, or the TAG key's bare name only); in ORDER BY it binds
	// the ALIAS. Each ref resolves to a key ITEM index, or -1.
	//
	// arcX ex-1 mirrors the engine's named_key_item for the expression keys: an
	// aliased bare key answers to its COLUMN (the column binds, as in DuckDB) and to
	// its alias, a computed key to its alias. An alias that is also a data column is
	// one DuckDB would bind as the column: the engine declines it at bind, where the
	// columns are known.
	groupRef := func(kt token) int {
		switch {
		case isNameTok(kt):
			for j, k := range tagKeys {
				if strings.EqualFold(kt.orig, k) {
					return tagItems[j]
				}
			}
			// A name DuckDB binds to a keyword or a value function (`null`, `true`,
			// `current_user`) never reaches an expression key or its alias there — the
			// filter ORDER BY applies (orderKeyRef). Tag keys keep their old resolution.
			if !aliasRefBindable(kt.lower) {
				return -1
			}
			for j, i := range exprItems {
				if exprKeys[j].kind == exprCol && strings.EqualFold(kt.orig, exprKeys[j].col) {
					return i
				}
			}
			for _, i := range exprItems {
				if a := keyAliases[i]; a != "" && strings.EqualFold(kt.orig, a) {
					return i
				}
			}
		case kt.kind == tokNum:
			if bucketItem >= 0 && kt.orig == strconv.Itoa(bucketItem+1) {
				return bucketItem
			}
			for _, ti := range tagItems {
				if kt.orig == strconv.Itoa(ti+1) {
					return ti
				}
			}
			for _, i := range exprItems {
				if kt.orig == strconv.Itoa(i+1) {
					return i
				}
			}
		}
		return -1
	}
	// exprRef resolves a GROUP BY / ORDER BY expression to the select item it
	// repeats (the engine's expr_item), or -1. The cursor must be at a computed
	// expression that is not a position (atScalarExpr, and not a number).
	exprRef := func() int {
		e, eok := parseScalarExpr(c)
		if !eok {
			return -1
		}
		for j, i := range exprItems {
			if sameExpr(exprKeys[j], e) {
				return i
			}
		}
		return -1
	}
	atExprRef := func() bool {
		return c.i < len(c.toks) && c.toks[c.i].kind != tokNum && atScalarExpr(c)
	}
	orderRef := func(kt token) int {
		if isNameTok(kt) && m.bucketAlias != "" && strings.EqualFold(kt.orig, m.bucketAlias) {
			return bucketItem
		}
		return groupRef(kt)
	}
	// GROUP BY: a comma-list of key refs covering EVERY key exactly once
	// (agg-3c: bucket + tag panels say `GROUP BY 1, 2` or `GROUP BY 1, host`).
	// DISTINCT has none: every key is grouped, which the builder emits.
	// groupedByAlias: a key named by its alias (dt-1, below).
	groupedByAlias := false
	if !distinct {
		seen := map[int]bool{}
		for {
			var ki int
			if atExprRef() {
				ki = exprRef()
			} else {
				kt, tok := c.next()
				if !tok {
					return fail()
				}
				ki = groupRef(kt)
				if ki >= 0 && isNameTok(kt) && isExprKey(ki) && !strings.EqualFold(kt.orig, items[ki]) {
					groupedByAlias = true
				}
			}
			if ki < 0 || seen[ki] {
				return fail()
			}
			seen[ki] = true
			if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == ',' {
				c.i++
				continue
			}
			break
		}
		if len(seen) != nKeys {
			return fail() // every projected key must be grouped exactly once
		}
	}
	// Optional `HAVING <tree>` (agg-5a) — clause order is GROUP BY, HAVING,
	// ORDER BY. Re-serialized from validated parts; the grammar is the engine's,
	// so a shape accepted here cannot be one the engine declines. Never beside
	// DISTINCT (the engine raises DuckDB's Binder Error or declines).
	havingText, havingUnstable := "", ""
	if c.peekIdentLower() == "having" {
		if distinct {
			return fail()
		}
		c.next()
		// res-3: aggregate aliases resolve in HAVING; the alias slice is padded to
		// the item count here (it is otherwise padded after ORDER BY below).
		aliases := append([]string(nil), aggAliases...)
		for len(aliases) < len(items) {
			aliases = append(aliases, "")
		}
		ht, hst, hok := reserializeHaving(c, havingCtx{
			items:       items,
			tagKeys:     tagKeys,
			bucketAlias: m.bucketAlias,
			aliases:     aliases,
			bucketCol:   m.bucketCol,
		})
		if !hok {
			return fail()
		}
		havingText, havingUnstable = ht, hst.unstable
		m.havingHidden = len(hst.hidden)
		tagGated = tagGated || hst.hiddenTagGated
	}
	// res-3b: after the HAVING so a hidden aggregate is gated like a selected one.
	if tagGated && len(tagKeys) > 0 {
		return fail()
	}
	// dt-1: no aggregate anywhere is the keys-only form (DISTINCT, or a GROUP BY
	// that lists every key). v1 is bare or aliased column keys and no HAVING: the
	// engine declines a bucket or computed key without an aggregate, and a HAVING
	// without one has no differential. A key named by its alias in GROUP BY is
	// refused: DuckDB binds a bare name there to the COLUMN when one exists (a
	// Binder Error the engine raises only when it sees the name), and the builder
	// emits positions. The aggregate form keeps it: there the engine declines any
	// key alias that shadows a column.
	if nAggs == 0 && m.havingHidden == 0 &&
		(havingText != "" || bucketItem >= 0 || countColKeys(exprKeys) != len(exprKeys) || groupedByAlias) {
		return fail()
	}

	// Optional `ORDER BY <ref> [ASC|DESC] [NULLS FIRST|LAST] (, <ref>){0,3}
	// [LIMIT n]` (agg-3 single ascending key; res-2 top-N, arcX
	// feat/res-2-topn). Mirrors the engine: a ref is a 1-based position, a tag
	// key, the bucket alias, an aggregate alias, or an aggregate expression equal
	// to a select item; an arg/shape/oracle-unstable aggregate is refused as a
	// target (its shadow policy tolerates differences that would reorder rows);
	// a tolerant (float) aggregate only as the LAST key; expressions decline.
	// LIMIT / OFFSET without ORDER BY route since arcX gl-1 (member.go).
	if c.peekIdentLower() == "order" {
		c.next()
		if !c.ident("by") {
			return fail()
		}
		// ORDER BY resolves key aliases too (DuckDB binds a select alias first there);
		// HAVING above saw the aggregate aliases only.
		orderAliases := append([]string(nil), aggAliases...)
		for len(orderAliases) < len(items) {
			orderAliases = append(orderAliases, "")
		}
		for i, a := range keyAliases {
			orderAliases[i] = a
		}
		for {
			var oi int
			if atExprRef() {
				// arcX ex-1: an expression repeating a select-list key (Q43).
				if oi = exprRef(); oi < 0 {
					return fail()
				}
			} else {
				var rok bool
				if oi, rok = orderKeyRef(c, items, orderRef, orderAliases); !rok {
					return fail()
				}
			}
			k := OrderKey{Pos: oi + 1}
			switch c.peekIdentLower() {
			case "asc":
				c.next()
			case "desc":
				c.next()
				k.Desc = true
			}
			if c.peekIdentLower() == "nulls" {
				c.next()
				switch c.peekIdentLower() {
				case "first":
					k.NullsFirst = true
				case "last":
				default:
					return fail()
				}
				c.next()
			}
			m.orderKeys = append(m.orderKeys, k)
			if len(m.orderKeys) > maxOrderKeys {
				return fail()
			}
			if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == ',' {
				c.i++
				continue
			}
			break
		}
		// A tolerant (float) aggregate only as the last key (arcX res-2 M2).
		for _, k := range m.orderKeys[:len(m.orderKeys)-1] {
			if p := k.Pos - 1; p != bucketItem && !isTag(p) && !isExprKey(p) && aggItemTolerant(items[p]) {
				return fail()
			}
		}
	}
	// arcX go-1: `LIMIT n` and `OFFSET m [ROW|ROWS]`, each at most once, either order
	// (DuckDB's grammar; a repeated clause is a DuckDB parser error and fails atEnd).
	// The offset range mirrors the engine: a BIGINT literal >= 0 (`-0` is 0).
	seenLimit, seenOffset := false, false
	for {
		kw := c.peekIdentLower()
		if !(kw == "limit" && !seenLimit) && !(kw == "offset" && !seenOffset) {
			break
		}
		// arcX gl-1: without ORDER BY too — SQL leaves the rows to the engine and arcx
		// returns the first groups of its deterministic order; the shadow checks
		// membership, not identity (member.go).
		c.next()
		lt, tok := c.next()
		if !tok || lt.kind != tokNum {
			return fail()
		}
		if kw == "limit" {
			n, err := strconv.Atoi(lt.orig)
			if err != nil || n < 0 || n > maxTopNLimit {
				return fail()
			}
			m.limit, m.hasLimit, seenLimit = n, true, true
			continue
		}
		n, err := strconv.ParseInt(lt.orig, 10, 64)
		if err != nil || n < 0 {
			return fail()
		}
		m.offset, seenOffset = n, true
		if r := c.peekIdentLower(); r == "row" || r == "rows" {
			c.next()
		}
	}
	if !c.atEnd() {
		return fail()
	}
	// res-3 (review H3/H4): a HAVING over an unstable item can flip a group in or
	// out of DuckDB's result. The unordered comparator tolerates that (one-sided
	// groups → WARN), and so does a key-only ORDER BY without LIMIT (no cut, so the
	// row set does not depend on order; ties among a subset of several keys are
	// allowed by that comparator's non-strict order check); the res-2 ordered comparator and the tie
	// verification re-run DuckDB strictly, so ordering by an aggregate or cutting
	// with LIMIT is refused — the same set res-2 refuses as ORDER BY targets.
	if havingUnstable != "" {
		if m.hasLimit || m.offset > 0 {
			return fail()
		}
		for _, k := range m.orderKeys {
			if p := k.Pos - 1; p != bucketItem && !isTag(p) && !isExprKey(p) {
				return fail()
			}
		}
	}
	for len(aggAliases) < len(items) {
		aggAliases = append(aggAliases, "")
	}
	// arcX ex-1: the engine's bind-time expression rules that text decides (expr.go).
	if len(exprItems) > 0 || len(exprAggArgs) > 0 {
		countDistinct := false
		for _, it := range items {
			countDistinct = countDistinct || strings.HasPrefix(it, "count(DISTINCT ")
		}
		if !exprsBesideCountDistinctOK(countDistinct || havingCountDistinct(havingText)) {
			return fail()
		}
	}
	// res-1: mirror the engine's collision decline — an aggregate alias equal
	// (case-insensitively) to a tag key, the bucket alias or another alias.
	{
		seen := map[string]bool{}
		for _, k := range tagKeys {
			seen[strings.ToLower(k)] = true
		}
		// A bucket alias spelled like a tag key: the engine declines it ("bucket
		// alias collides with a projected key" — DuckDB's ORDER BY would bind the
		// first output column), so routing it only buys a wasted engine run.
		if m.bucketAlias != "" && seen[strings.ToLower(m.bucketAlias)] {
			return fail()
		}
		if m.bucketAlias != "" {
			seen[strings.ToLower(m.bucketAlias)] = true
		}
		// arcX ex-1: every key-like name — an aliased bare key's column and every key
		// alias — is unique too, stricter than the engine's in-order check: GROUP BY,
		// HAVING and ORDER BY each bind such a name differently.
		for j := range exprItems {
			if exprKeys[j].kind == exprCol {
				if seen[strings.ToLower(exprKeys[j].col)] {
					return fail()
				}
				seen[strings.ToLower(exprKeys[j].col)] = true
			}
		}
		for _, i := range exprItems {
			if a := keyAliases[i]; a != "" {
				if seen[strings.ToLower(a)] {
					return fail()
				}
				seen[strings.ToLower(a)] = true
			}
		}
		for _, a := range aggAliases {
			if a == "" {
				continue
			}
			if seen[strings.ToLower(a)] {
				return fail()
			}
			seen[strings.ToLower(a)] = true
		}
	}
	for i, a := range keyAliases {
		aggAliases[i] = a
	}
	m.aggAliases = aggAliases
	m.items = items
	m.bucketText = bucketText
	m.bucketItem = bucketItem
	m.tagKeys = tagKeys
	m.whereText = whereText
	m.havingText = havingText
	m.havingUnstable = havingUnstable
	m.meas = meas
	return m, true
}

// groupedMatch is matchGroupedAgg's result: the re-serialized select items, the
// key set (at most one BUCKET — date_trunc or epoch-math — and up to maxTagKeys
// bare TAG keys beside it or alone; at least one key), their
// select-list indices, and the
// validated bucket parts the SQL builder re-emits (never source text).
type groupedMatch struct {
	// res-2: ORDER BY keys (1-based positions) and an explicit LIMIT (hasLimit
	// distinguishes LIMIT 0 from "no limit" — adversarial B2).
	orderKeys []OrderKey
	limit     int
	hasLimit  bool
	// arcX go-1: rows skipped before the window (0 = none: DuckDB treats OFFSET 0 as
	// absent, so 0 needs no HasLimit-style flag).
	offset int64
	items  []string
	// res-1: per-item `AS` alias of an aggregate item ("" = none / a key item).
	aggAliases []string
	bucketText string   // rebuilt bucket item text ("" = no bucket key)
	bucketItem int      // select-list index of the bucket (-1 = none)
	tagKeys    []string // the bare tag keys' spellings, select order (nil = none)
	whereText  string
	// agg-5a: re-serialized HAVING over the select items ("" = none).
	havingText string
	// res-3: shadow class of an unstable item the HAVING references ("" none,
	// "arg", "oracle") — see Decision.HavingUnstable.
	havingUnstable string
	// res-3b: number of hidden HAVING aggregates (not in the select list).
	havingHidden int
	meas         string
	bucketUnit   string
	bucketCol    string
	// agg-3b epoch-math bucket: width in whole seconds (0 = not this form) and
	// the MANDATORY alias — validated parts the builder re-emits.
	epochWidthSecs int
	bucketAlias    string
	// bn-1b: the unaliased date_trunc bucket's relabel (zero = none).
	relabel columnRelabel
}

// hasGroupBy reports whether `group by` appears in toks. A string literal lexes
// as tokStr, never as an identifier, so `'group by'` in a WHERE cannot match.
func hasGroupBy(toks []token) bool {
	for i := 0; i+1 < len(toks); i++ {
		if toks[i].kind == tokIdent && toks[i].lower == "group" &&
			toks[i+1].kind == tokIdent && toks[i+1].lower == "by" {
			return true
		}
	}
	return false
}

// parseTwoArgAggItem consumes `( <bare ident> , <bare ident> )` after an agg-4
// function name and re-serializes it as `fn(a, b)` — validated tokens only,
// never source text. Anything else (star, expression, a third argument) fails.
// unaryAggFns: the single-bare-column aggregates the engine serves — the agg-1
// set, the `mean` alias of `avg`, and the agg-6a moment family (arcX
// feat/agg6-moments: var_pop, var_samp, variance, stddev, stddev_samp,
// stddev_pop, sem). `count(*)` is the one star form and is special-cased at
// each site. Every select-list, HAVING and re-validation arm consults THIS map,
// so adding a unary aggregate the engine has proven in its differential harness
// is a one-line router change. Not here: the binary covariance/correlation
// family (twoArgAggFns/binaryMomentFns) and every sketch/collection aggregate.
// skewness/kurtosis ARE here since agg-8 (arcx computes central moments; DuckDB
// 1.5.6's raw-sum differences are filed as oraclediff — see isShapeItem).
var unaryAggFns = map[string]bool{
	"count": true, "sum": true, "min": true, "max": true, "avg": true, "mean": true,
	"var_pop": true, "var_samp": true, "variance": true,
	"stddev": true, "stddev_samp": true, "stddev_pop": true, "sem": true,
	// agg-6b': the Kahan sums, bitwise, and the Boolean-column forms of
	// bool_and / bool_or / count_if (predicate arguments are not accepted here:
	// the bare-column requirement declines `count_if(x > 0)`, as the engine does).
	// `product` is served by the engine but NOT routed: through Arc it measured
	// 64 ms vs DuckDB's 34 on 132 M rows (the overflow-band bookkeeping), and a
	// known loss is not routed.
	"fsum": true, "sumkahan": true, "kahan_sum": true, "favg": true,
	"bit_and": true, "bit_or": true, "bit_xor": true,
	"bool_and": true, "bool_or": true, "count_if": true, "countif": true,
	// agg-7 (arcX feat/agg-7-order-stats): the single-argument order statistics.
	// `mode` is routed UNGROUPED only (matchGroupedAgg refuses it): one tied group
	// declines the whole query in the engine, and small groups tie often.
	"median": true, "mad": true, "mode": true,
	// agg-8 (arcX feat/agg-8-skew-kurt): the shape statistics.
	"skewness": true, "kurtosis": true, "kurtosis_pop": true,
}

// quantileAggFns: agg-7 `fn(<bare col>, <fraction literal>)`.
var quantileAggFns = map[string]bool{
	"quantile_cont": true, "quantile_disc": true, "quantile": true,
}

// tagGatedFns: aggregates whose tag-keyed grouped form is refused (sent to DuckDB),
// read for select items and hidden HAVING items alike. EMPTY since C2: the agg-6a
// per-row-chain loss that filled it is gone (measurements: arcX
// docs/2026-11-13-c2-tag-keyed-families.md). A name goes back in only if its
// tag-keyed form measures a loss of its own beyond the routed `avg` reference.
// Grouped `mode` is refused separately (unaryAggFns).
var tagGatedFns = map[string]bool{}

// binaryMomentFns: the agg-6b two-argument family, `fn(y, x)` over two bare
// columns (arcX feat/agg6b-binary). Served ungrouped and grouped under either
// key kind (tag keys since C2 — see tagGatedFns).
var binaryMomentFns = map[string]bool{
	"covar_pop": true, "covar_samp": true, "corr": true, "regr_count": true,
	"regr_avgx": true, "regr_avgy": true, "regr_slope": true, "regr_intercept": true,
	"regr_r2": true, "regr_sxx": true, "regr_syy": true, "regr_sxy": true,
}

// twoArgAggFns: the agg-4 by-time aggregates — `fn(payload, orderkey)`.
var twoArgAggFns = map[string]bool{
	"arg_max": true, "arg_min": true, "max_by": true, "min_by": true,
}

// parseQuantileAggItem consumes `( <bare ident> , <fraction> )` after an agg-7
// quantile name and re-serializes it as `fn(col, q)`. The fraction mirrors the
// engine's parse_quantile_lit: `0`, `1`, or a canonical decimal `0.d…` / `1.0…` in
// [0, 1] (≤15 digits — the lexer already declines wider decimals). A list, a
// negative fraction, a cast or anything else fails.
func parseQuantileAggItem(c *cursor, fnLower string) (string, bool) {
	if !c.punct('(') {
		return "", false
	}
	a, ok := c.next()
	if !ok || !isNameTok(a) || isScanKeyword(a.lower) || !isBareIdent(a.orig) ||
		strings.Contains(a.orig, ".") || duckdbNonColumnKeywords[a.lower] {
		return "", false
	}
	if !c.punct(',') {
		return "", false
	}
	q, ok := c.next()
	if !ok || !isQuantileLit(q) {
		return "", false
	}
	if !c.punct(')') {
		return "", false
	}
	return fnLower + "(" + a.orig + ", " + q.orig + ")", true
}

var quantileDecimal = regexp.MustCompile(`^(0\.[0-9]+|1\.0+)$`)

// isQuantileLit: the fraction spellings both DuckDB versions echo verbatim.
func isQuantileLit(t token) bool {
	switch t.kind {
	case tokNum:
		return t.orig == "0" || t.orig == "1"
	case tokFloat:
		return quantileDecimal.MatchString(t.orig)
	}
	return false
}

func parseTwoArgAggItem(c *cursor, fnLower string) (string, bool) {
	if !c.punct('(') {
		return "", false
	}
	a1, ok := c.next()
	if !ok || !isNameTok(a1) || isScanKeyword(a1.lower) || !isBareIdent(a1.orig) || duckdbNonColumnKeywords[a1.lower] {
		return "", false
	}
	if !c.punct(',') {
		return "", false
	}
	a2, ok := c.next()
	if !ok || !isNameTok(a2) || isScanKeyword(a2.lower) || !isBareIdent(a2.orig) || duckdbNonColumnKeywords[a2.lower] {
		return "", false
	}
	if !c.punct(')') {
		return "", false
	}
	return fnLower + "(" + a1.orig + ", " + a2.orig + ")", true
}

// fixedWidthUnits is the engine's agg-3 bucket set — pure UTC epoch division
// (day = 86,400s; no DST in UTC). Calendar units (week/month/year) decline;
// count-only month/year stays on the footer date_trunc_count shape.
var fixedWidthUnits = map[string]bool{
	"second": true,
	"minute": true,
	"hour":   true,
	"day":    true,
}

// arcEpochRewriteUnits is the unit set Arc's DuckDB path rewrites date_trunc over
// (api.rewriteDateTrunc / intervalToSeconds), the fixed-length units, each with its
// width in seconds.
var arcEpochRewriteUnits = map[string]int64{
	"second": 1,
	"minute": 60,
	"hour":   3600,
	"day":    86400,
	"week":   604800,
}

// arcRenamesDateTrunc reports whether Arc's DuckDB path replaces the call
// date_trunc('<unit>', <col>) with epoch arithmetic before DuckDB sees it. An
// unaliased item is then named after that `make_timestamptz(…)` expression on the
// DuckDB path, while the engine names it `date_trunc(…)` (bn-1b relabels it,
// arcBucketColumnName). The rewrite leaves a double-quoted column alone (it
// duplicates only masker-clean text, #1488). The router's grammar admits nothing
// else in the call that would stop the rewrite: no comment (`--` is unlexable, `/*`
// matches no shape), no parenthesized column (paren_column collapses only WHERE
// operands), the unit literal plain. The tokenizer's \v whitespace, which the
// rewrite's \s does not match, is a query DuckDB refuses to parse anyway.
func arcRenamesDateTrunc(unit string, col token) bool {
	_, ok := arcEpochRewriteUnits[strings.ToLower(unit)]
	return ok && col.kind == tokIdent
}

// quotedFixedUnitBucket reports a date_trunc bucket the router must not route
// whatever its alias: a second, minute, hour or day unit over a double-quoted
// column. Arc's rewrite leaves that call alone (arcRenamesDateTrunc), so DuckDB runs
// its own date_trunc, which keeps the column's type: TIMESTAMP over a naive
// TIMESTAMP column. The engine's bucket at these units is always TIMESTAMP WITH TIME
// ZONE, the type of the rewritten form, so over a naive column the served type would
// differ from the DuckDB path's. Over Arc's own TIMESTAMPTZ time column the two
// agree, but the router cannot see the column's type. A month or year bucket follows
// the column's type in the engine, so it stays routed.
func quotedFixedUnitBucket(unit string, col token) bool {
	return fixedWidthUnits[strings.ToLower(unit)] && col.kind == tokQuoted
}

// starProjection is a scan's `SELECT *` projection, the single entry of its Cols.
const starProjection = "*"

// isStarProjection reports a `SELECT *` scan projection.
func isStarProjection(cols []string) bool {
	return len(cols) == 1 && cols[0] == starProjection
}

func matchScan(toks []token) (cols []string, preds []scanPred, whereText string, orderBy []scanOrderKey, limit int, meas string, ok bool) {
	c := &cursor{toks: toks}
	if !c.ident("select") {
		return nil, nil, "", nil, 0, "", false
	}
	fail := func() ([]string, []scanPred, string, []scanOrderKey, int, string, bool) {
		return nil, nil, "", nil, 0, "", false
	}

	// Projection: a bare `*` (sel-1), or one or more bare columns, comma-separated. A
	// function call or an alias falls outside — EXCEPT a recognized computed-projection
	// function `length(<col>)` (2f-0), which is re-serialized as an item string.
	if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '*' {
		c.i++
		cols = []string{starProjection}
		goto projected
	}
	for {
		t, ok := c.next()
		if !ok || !isNameTok(t) || isScanKeyword(t.lower) || quotedCall(c, t) {
			return fail()
		}
		// A `(` immediately after is a function call. Only `length(<bare-col>)` (2f-0)
		// is recognized; any other function / arg-shape declines (mirrors the engine's
		// parse_like_pattern-style decline boundary). The engine re-lexes the emitted SQL
		// and is the authority; the router just re-serializes what it proved.
		if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '(' {
			item, ok := matchProjFunc(c, t.lower)
			if !ok {
				return fail()
			}
			cols = append(cols, item)
		} else {
			// A bare column or a map subscript `col['key']` (map-1).
			ref, ok := readColumnRef(c, t)
			if !ok {
				return fail()
			}
			cols = append(cols, ref)
		}
		if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == ',' {
			c.i++
			continue
		}
		break
	}
projected:
	if !c.ident("from") {
		return fail()
	}
	mt, ok := c.next()
	if !ok || !isMeasTok(mt) {
		return fail()
	}
	meas = mt.orig

	// Optional WHERE. A flat AND-list is captured as []scanPred (2a/2b-1); a WHERE that
	// contains OR or parens is a boolean TREE that []scanPred can't represent, so it's
	// re-serialized to whereText and the engine owns the tree (2b-2).
	if c.peekIdentLower() == "where" {
		c.next()
		if whereHasOrOrParen(c) {
			wt, ok := reserializeWhere(c)
			if !ok {
				return fail()
			}
			whereText = wt
			// After the WHERE tree, fall through to ORDER BY / LIMIT below.
			preds = nil
			goto afterWhere
		}
		for {
			colT, ok := c.next()
			if !ok || !isNameTok(colT) || isScanKeyword(colT.lower) || duckdbNonColumnKeywords[colT.lower] {
				return fail()
			}
			// A map subscript `col['key']` is a column reference here too (map-1); the
			// pred carries its spelling and buildScanSQL re-validates it.
			colRef, ok := readColumnRef(c, colT)
			if !ok {
				return fail()
			}
			colT.orig = colRef
			// Branch: `IS [NOT] NULL` / `BETWEEN lo AND hi` / `<op> <literal>`.
			if c.peekIdentLower() == "is" {
				c.next() // consume `is`
				negated := false
				if c.peekIdentLower() == "not" {
					c.next()
					negated = true
				}
				if c.peekIdentLower() != "null" {
					return fail()
				}
				c.next() // consume `null`
				preds = append(preds, scanPred{col: colT.orig, isNull: true, negated: negated})
			} else if c.peekIdentLower() == "between" {
				// `col BETWEEN lo AND hi` → desugar to two preds (col >= lo, col <= hi),
				// matching arcx's binder exactly so buildScanSQL and the engine agree. The
				// INNER `and` is consumed EAGERLY here so the outer AND-chain loop never
				// mistakes it for a conjunction. NOT BETWEEN isn't reachable (a leading
				// `not` isn't a valid bare-column token) — it declines upstream.
				c.next() // consume `between`
				loT, ok := c.next()
				if !ok || (loT.kind != tokNum && loT.kind != tokStr && loT.kind != tokFloat) {
					return fail()
				}
				if c.peekIdentLower() != "and" {
					return fail()
				}
				c.next() // consume the INNER `and`
				hiT, ok := c.next()
				if !ok || (hiT.kind != tokNum && hiT.kind != tokStr && hiT.kind != tokFloat) {
					return fail()
				}
				// A `±0.0` float bound SERVES since the int-coercion slice: the
				// engine binds any zero spelling as the normalized compare
				// `(col + 0.0) <op> +0.0` (the 2e machinery), oracle-matched on
				// the full specials matrix — the 2b-4 decline is lifted.
				lo := scanPred{col: colT.orig, op: ">="}
				hi := scanPred{col: colT.orig, op: "<="}
				switch loT.kind {
				case tokStr:
					lo.str, lo.isStr = loT.str, true
				case tokFloat:
					lo.num, lo.isFloat = loT.orig, true
				default:
					lo.num = loT.orig
				}
				switch hiT.kind {
				case tokStr:
					hi.str, hi.isStr = hiT.str, true
				case tokFloat:
					hi.num, hi.isFloat = hiT.orig, true
				default:
					hi.num = hiT.orig
				}
				preds = append(preds, lo, hi)
			} else {
				opStr, ok := c.op()
				if !ok {
					return fail()
				}
				litT, ok := c.next()
				if !ok {
					return fail()
				}
				switch litT.kind {
				case tokNum:
					preds = append(preds, scanPred{col: colT.orig, op: opStr, num: litT.orig, isStr: false})
				case tokFloat:
					// DOUBLE comparison. As of 2b-4 the engine serves all six ops on a
					// finite float (arrow total_cmp == DuckDB ordering). Since the
					// int-coercion slice the `±0.0` literal also serves (the engine
					// normalizes both operands — the signed-zero divergence is gone).
					preds = append(preds, scanPred{col: colT.orig, op: opStr, num: litT.orig, isFloat: true})
				case tokStr:
					preds = append(preds, scanPred{col: colT.orig, op: opStr, str: litT.str, isStr: true})
				default:
					return fail()
				}
			}
			if c.peekIdentLower() == "and" {
				c.i++
				continue
			}
			break
		}
	}
afterWhere:

	// Optional ORDER BY <col> [ASC|DESC] (, <col> [ASC|DESC])*. The engine serves
	// ORDER BY on int/µs columns only and declines strings/floats — but the router
	// recognizes the shape and lets the engine be the type authority (decline →
	// DuckDB). Positional ORDER BY (`ORDER BY 1`) is NOT this shape (numeric key);
	// it belongs to the agg matcher, so a Num here declines.
	if c.peekIdentLower() == "order" {
		c.next()
		if !c.ident("by") {
			return fail()
		}
		for {
			colT, ok := c.next()
			if !ok || !isNameTok(colT) || isScanKeyword(colT.lower) || duckdbNonColumnKeywords[colT.lower] {
				return fail()
			}
			desc := false
			switch c.peekIdentLower() {
			case "asc":
				c.next()
			case "desc":
				c.next()
				desc = true
			}
			orderBy = append(orderBy, scanOrderKey{col: colT.orig, desc: desc})
			if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == ',' {
				c.i++
				continue
			}
			break
		}
	}

	// Optional LIMIT <n>. LIMIT without ORDER BY is nondeterministic — the engine
	// declines it, so the router does too (don't route a shape the engine won't run).
	if c.peekIdentLower() == "limit" {
		c.next()
		if len(orderBy) == 0 {
			return fail() // LIMIT without ORDER BY
		}
		nt, ok := c.next()
		if !ok || nt.kind != tokNum {
			return fail()
		}
		n, err := strconv.Atoi(nt.orig)
		// arcX st-1: the engine's scan LIMIT cap (MAX_TOPN_LIMIT), as for grouped top-N.
		if err != nil || n < 0 || n > maxTopNLimit {
			return fail()
		}
		limit = n
		if limit == 0 {
			// `LIMIT 0` is a valid but degenerate shape; use a sentinel-free encoding
			// where 0 means "no limit". Route LIMIT 0 to DuckDB rather than conflate.
			return fail()
		}
	}

	if !c.atEnd() {
		return fail()
	}
	return cols, preds, whereText, orderBy, limit, meas, true
}

// whereHasOrOrParen peeks (without advancing) whether the WHERE clause ahead must go
// through the boolean-TREE re-serializer rather than the flat []scanPred path: an `or`
// keyword or a `(` (a tree the flat list can't hold), OR a `like` token. LIKE is handled
// ONLY in the tree re-serializer (reserializeAtom → writeLikePattern), so any LIKE-bearing
// WHERE — even a single `col LIKE 'x'` with no OR/paren — is routed there; the flat path
// never sees LIKE. Scans from the cursor to the first ORDER/LIMIT/end.
func whereHasOrOrParen(c *cursor) bool {
	for i := c.i; i < len(c.toks); i++ {
		t := c.toks[i]
		if t.kind == tokIdent && (t.lower == "order" || t.lower == "limit") {
			break
		}
		if t.kind == tokIdent && (t.lower == "or" || t.lower == "like") {
			return true
		}
		// An arith punct (`+`/`-`/`/`, or `*` between a col and a literal) routes to the
		// TREE re-serializer, which handles the 2e `col arith num op num` atom. (`*` also
		// appears in `count(*)`/`SELECT *`, but those aren't in a scan WHERE.)
		if t.kind == tokPunct && (t.punct == '+' || t.punct == '-' || t.punct == '/' || t.punct == '*') {
			return true
		}
		if t.kind == tokPunct && (t.punct == '(' || t.punct == ')') {
			return true
		}
	}
	return false
}

// reserializeWhere recognizes the WHERE as a boolean expression over the STRICT allowed
// vocabulary and RE-SERIALIZES it token-by-token into a normalized string (2b-2). It is
// NOT a source-substring slice (tokens carry no offsets): every token is re-emitted —
// bare-column idents via isBareIdent, comparison ops via isCmpOp, string literals
// RE-ESCAPED via escapeStringLiteral, numbers/floats re-validated, and only the structural
// tokens `(` `)` AND OR BETWEEN IS [NOT] NULL IN [NOT] LIKE. Anything else (a bare NOT-prefix,
// a function-call `ident(`, arithmetic) → decline, so the router never routes a shape the
// engine declines (a served-then-declined shadow mismatch). The engine re-lexes this text
// and is the sole tree authority; the round-trip fidelity is covered by a test.
//
// Grammar (SQL precedence): or := and (OR and)* ; and := unary (AND unary)* ;
// unary := '(' or ')' | atom . It leaves the cursor at the first ORDER/LIMIT/end token.
func reserializeWhere(c *cursor) (string, bool) {
	var b strings.Builder
	depth := 0
	atoms := 0
	if !reserializeOr(c, &b, &depth, &atoms) {
		return "", false
	}
	if depth != 0 {
		return "", false // unbalanced parens
	}
	if atoms == 0 {
		return "", false // empty WHERE / `()`
	}
	return b.String(), true
}

// maxWhereDepth / maxWhereAtoms mirror the engine's parse-time caps (a too-deep or
// too-wide WHERE declines at the router too, matching the engine's decline).
const (
	maxWhereDepth = 32
	maxWhereAtoms = 1024
)

func reserializeOr(c *cursor, b *strings.Builder, depth, atoms *int) bool {
	if !reserializeAnd(c, b, depth, atoms) {
		return false
	}
	for c.peekIdentLower() == "or" {
		c.next()
		b.WriteString(" OR ")
		if !reserializeAnd(c, b, depth, atoms) {
			return false
		}
	}
	return true
}

func reserializeAnd(c *cursor, b *strings.Builder, depth, atoms *int) bool {
	if !reserializeUnary(c, b, depth, atoms) {
		return false
	}
	for c.peekIdentLower() == "and" {
		c.next()
		b.WriteString(" AND ")
		if !reserializeUnary(c, b, depth, atoms) {
			return false
		}
	}
	return true
}

// maxArithNodes mirrors the engine's MAX_ARITH_NODES: cap the arith tree size so a wide/deep
// expr declines at the router too (matching the engine's decline, no served-then-declined shadow).
const maxArithNodes = 64

// arithParse carries the running state of an arith-expr re-serialization: the output builder,
// whether any column leaf was seen (a column-free LHS declines — DuckDB folds it in INT/DECIMAL),
// whether the CURRENT node's subtree is constant-only (for the constant-subexpr decline), whether
// any binary op was seen (a bare column/single-op defers to the existing dispatch), and the node
// count (cap). Mirrors the engine's ArithNode analysis (is_constant / has_constant_binop).
type arithParse struct {
	b        strings.Builder
	hasCol   bool
	hasOp    bool
	sawConst bool // a constant-only sub-expression was found → decline
	nodes    int
	// opCount / colCount / litCount over the whole expr, used to DEFER the single-op
	// single-column shape (`col op lit`) to the engine's proven ArithCompare path — the
	// engine's try_parse_arith_expr_atom does the same via is_single_op_single_col, so the
	// router must too or it routes a shape the engine declines (lit-left `2.0 * value`).
	opCount  int
	colCount int
	litCount int
}

// tryReserializeArithExpr attempts `<arith-expr> <cmp> <lit>` from c, re-emitting verbatim.
// Returns true (and commits) only for a COMPOUND, column-bearing, constant-fold-free expr
// followed by a comparison to a numeric literal — else restores the cursor and returns false
// (defer). Mirrors the engine so the router never routes a shape the engine declines.
func tryReserializeArithExpr(c *cursor, b *strings.Builder, atoms *int) bool {
	start := c.i
	ap := &arithParse{}
	constOnly, ok := arithAddSub(c, ap)
	if !ok || ap.sawConst || !ap.hasCol || !ap.hasOp || constOnly {
		c.i = start
		return false
	}
	// Defer the single-op single-column shape (`col op lit` — exactly 1 op, 1 col, 1 lit,
	// no parens/unary) to the engine's proven ArithCompare path. The engine's
	// is_single_op_single_col does the same; if the router served this, it would route the
	// lit-left form (`2.0 * value`) that the engine declines — a served-then-declined shadow.
	// The existing col-left single-op re-serializer (reserializeAtom) handles the served case.
	if ap.opCount == 1 && ap.colCount == 1 && ap.litCount == 1 && ap.nodes == 3 {
		c.i = start
		return false
	}
	// Must be `<cmp-op> <numeric-literal>` to be an atom.
	opStr, ok := c.op()
	if !ok || !isCmpOp(opStr) {
		c.i = start
		return false
	}
	cmpLit, ok := c.next()
	if !ok || !isNumericTok(cmpLit) {
		c.i = start
		return false
	}
	*atoms++
	if *atoms > maxWhereAtoms {
		c.i = start
		return false
	}
	b.WriteString(ap.b.String())
	b.WriteByte(' ')
	b.WriteString(opStr)
	b.WriteByte(' ')
	return writeLiteralTok(b, cmpLit)
}

// arithAddSub := arithMulDiv ( (+|-) arithMulDiv )* — lowest precedence. Returns
// (subtreeIsConstantOnly, ok). Emits verbatim with single spaces around binary ops.
func arithAddSub(c *cursor, ap *arithParse) (bool, bool) {
	// `lconst` tracks whether the CURRENT left subtree (folded left-assoc) is constant-only.
	lconst, ok := arithMulDiv(c, ap)
	if !ok {
		return false, false
	}
	for c.i < len(c.toks) && c.toks[c.i].kind == tokPunct &&
		(c.toks[c.i].punct == '+' || c.toks[c.i].punct == '-') {
		op := c.toks[c.i].punct
		c.next()
		if !ap.bumpNodes() {
			return false, false
		}
		ap.hasOp = true
		ap.opCount++
		ap.b.WriteByte(' ')
		ap.b.WriteByte(op)
		ap.b.WriteByte(' ')
		rconst, ok := arithMulDiv(c, ap)
		if !ok {
			return false, false
		}
		// This node = (left OP right). Both operands constant-only → constant-fold decline.
		if lconst && rconst {
			ap.sawConst = true
		}
		lconst = lconst && rconst // the new left subtree's constant-ness
	}
	return lconst, true
}

// arithMulDiv := arithFactor ( (*|/) arithFactor )* — tighter than +/-. `//` declines: the
// second `/` fails arithPrimary (not a primary), mirroring the engine.
func arithMulDiv(c *cursor, ap *arithParse) (bool, bool) {
	lconst, ok := arithFactor(c, ap)
	if !ok {
		return false, false
	}
	for c.i < len(c.toks) && c.toks[c.i].kind == tokPunct &&
		(c.toks[c.i].punct == '*' || c.toks[c.i].punct == '/') {
		op := c.toks[c.i].punct
		c.next()
		if !ap.bumpNodes() {
			return false, false
		}
		ap.hasOp = true
		ap.opCount++
		ap.b.WriteByte(' ')
		ap.b.WriteByte(op)
		ap.b.WriteByte(' ')
		rconst, ok := arithFactor(c, ap)
		if !ok {
			return false, false
		}
		if lconst && rconst {
			ap.sawConst = true
		}
		lconst = lconst && rconst
	}
	return lconst, true
}

// arithFactor := `-` arithFactor | arithPrimary — unary minus. Only reaches as Punct('-')
// before an ident/`(` (the tokenizer folds `-<digit>` into a signed literal).
func arithFactor(c *cursor, ap *arithParse) (bool, bool) {
	if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '-' {
		c.next()
		if !ap.bumpNodes() {
			return false, false
		}
		ap.b.WriteByte('-')
		return arithFactor(c, ap)
	}
	return arithPrimary(c, ap)
}

// arithPrimary := column | number | `(` arithAddSub `)`.
func arithPrimary(c *cursor, ap *arithParse) (bool, bool) {
	if !ap.bumpNodes() {
		return false, false
	}
	if c.i >= len(c.toks) {
		return false, false
	}
	t := c.toks[c.i]
	switch {
	case t.kind == tokPunct && t.punct == '(':
		c.next()
		ap.b.WriteByte('(')
		constInner, ok := arithAddSub(c, ap)
		if !ok {
			return false, false
		}
		if c.i >= len(c.toks) || c.toks[c.i].kind != tokPunct || c.toks[c.i].punct != ')' {
			return false, false
		}
		c.next()
		ap.b.WriteByte(')')
		return constInner, true
	case isNumericTok(t):
		c.next()
		if !writeLiteralTok(&ap.b, t) {
			return false, false
		}
		ap.litCount++
		return true, true // a literal leaf is constant
	case isNameTok(t) && !isScanKeyword(t.lower) && isBareIdent(t.orig) && !duckdbNonColumnKeywords[t.lower]:
		// A `(` right after the ident is a function call — no functions in arith.
		if c.i+1 < len(c.toks) && c.toks[c.i+1].kind == tokPunct && c.toks[c.i+1].punct == '(' {
			return false, false
		}
		c.next()
		ap.b.WriteString(t.orig)
		ap.hasCol = true
		ap.colCount++
		return false, true // a column leaf is NOT constant
	default:
		return false, false
	}
}

func (ap *arithParse) bumpNodes() bool {
	ap.nodes++
	return ap.nodes <= maxArithNodes
}

func reserializeUnary(c *cursor, b *strings.Builder, depth, atoms *int) bool {
	// 2e-multiterm: try a full-precedence arith-expr atom FIRST (`<arith-expr> <cmp> <lit>`),
	// re-emitting tokens VERBATIM (parens preserved — a dropped paren is a silent wrong answer).
	// Mirrors the engine's try_parse_arith_expr_atom: on a non-arith atom (boolean `(` group,
	// IN/LIKE/BETWEEN/IS NULL, plain/single-op compare) it restores the cursor and defers. The
	// engine re-parses this text and is the sole tree authority; this is the eligibility gate.
	if tryReserializeArithExpr(c, b, atoms) {
		return true
	}

	if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '(' {
		*depth++
		if *depth > maxWhereDepth {
			return false
		}
		c.next()
		b.WriteByte('(')
		if !reserializeOr(c, b, depth, atoms) {
			return false
		}
		if c.i >= len(c.toks) || c.toks[c.i].kind != tokPunct || c.toks[c.i].punct != ')' {
			return false
		}
		c.next()
		b.WriteByte(')')
		*depth--
		return true
	}
	return reserializeAtom(c, b, atoms)
}

// reserializeAtom emits ONE predicate atom, re-escaping/re-validating every token. Mirrors
// the flat []scanPred atom recognition, but writes normalized SQL instead of a struct.
func reserializeAtom(c *cursor, b *strings.Builder, atoms *int) bool {
	*atoms++
	if *atoms > maxWhereAtoms {
		return false
	}
	colT, ok := c.next()
	if !ok || !isNameTok(colT) || isScanKeyword(colT.lower) || !isBareIdent(colT.orig) ||
		duckdbNonColumnKeywords[colT.lower] {
		return false
	}
	// A `(` right after the ident is a function call — decline (no expression atoms).
	if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == '(' {
		return false
	}
	// A map subscript `col['key']` (map-1) is an atom head like a bare column.
	colRef, ok := readColumnRef(c, colT)
	if !ok {
		return false
	}
	isSubscript := colRef != colT.orig
	b.WriteString(colRef)

	// 2e: `<col> (+|-|*|/) <num> <op> <num>` — an arith punct right after the column. Re-emit
	// verbatim (both engines parse identically); the engine owns the Float64 type-gate, the
	// signed-zero normalization, AND the `-0.0`-divisor fold. `/` is true division (any divisor
	// incl. zero); `//` (floor-div) declines because its lexed second `/` fails isNumericTok —
	// exactly mirroring the engine's match_arith_literal decline. Arithmetic on a map
	// subscript (a VARCHAR) declines in the engine; decline it here too.
	if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct {
		if ap := c.toks[c.i].punct; ap == '+' || ap == '-' || ap == '*' || ap == '/' {
			if isSubscript {
				return false
			}
			c.next() // consume the arith punct
			arithLit, ok := c.next()
			if !ok || !isNumericTok(arithLit) {
				return false // non-numeric / column operand → decline
			}
			opStr, ok := c.op()
			if !ok || !isCmpOp(opStr) {
				return false // second arith op / missing cmp → decline
			}
			cmpLit, ok := c.next()
			if !ok || !isNumericTok(cmpLit) {
				return false
			}
			b.WriteByte(' ')
			b.WriteByte(ap)
			b.WriteByte(' ')
			if !writeLiteralTok(b, arithLit) {
				return false
			}
			b.WriteByte(' ')
			b.WriteString(opStr)
			b.WriteByte(' ')
			return writeLiteralTok(b, cmpLit)
		}
	}

	switch {
	case c.peekIdentLower() == "is":
		c.next()
		b.WriteString(" IS")
		if c.peekIdentLower() == "not" {
			c.next()
			b.WriteString(" NOT")
		}
		if c.peekIdentLower() != "null" {
			return false
		}
		c.next()
		b.WriteString(" NULL")
		return true
	case c.peekIdentLower() == "between":
		c.next()
		lo, ok := c.next()
		if !ok || !isAtomLiteralTok(lo) {
			return false
		}
		if c.peekIdentLower() != "and" {
			return false
		}
		c.next()
		hi, ok := c.next()
		if !ok || !isAtomLiteralTok(hi) {
			return false
		}
		b.WriteString(" BETWEEN ")
		if !writeLiteralTok(b, lo) {
			return false
		}
		b.WriteString(" AND ")
		return writeLiteralTok(b, hi)
	case c.peekIdentLower() == "in":
		// `col IN (lit, …)` — the engine desugars to Or-of-equals (2b-3). Re-emit the
		// list; the atom counter bumps per element (a huge IN declines like a wide OR).
		c.next() // consume `in`
		return reserializeInList(c, b, false, atoms)
	case c.peekIdentLower() == "like":
		// `col LIKE '<pattern>'` (2d). Engine reuses arrow's like kernel, which matches
		// DuckDB on every backslash-free pattern; a `\`-pattern or an ESCAPE clause declines
		// (see writeLikePattern). Re-escape the pattern; never slice source text.
		c.next() // consume `like`
		return writeLikePattern(c, b, false)
	case c.peekIdentLower() == "not":
		// `<col> not …` is valid here for `NOT IN` or `NOT LIKE`. Consume `not`; if the next
		// is neither, decline (matches the engine; `IS NOT NULL` puts `not` after `is`,
		// `NOT BETWEEN` isn't reachable).
		c.next() // consume `not`
		if c.peekIdentLower() == "in" {
			c.next() // consume `in`
			return reserializeInList(c, b, true, atoms)
		}
		if c.peekIdentLower() == "like" {
			c.next() // consume `like`
			return writeLikePattern(c, b, true)
		}
		return false
	default:
		opStr, ok := c.op()
		if !ok || !isCmpOp(opStr) {
			return false
		}
		litT, ok := c.next()
		if !ok || !isAtomLiteralTok(litT) {
			return false
		}
		b.WriteByte(' ')
		b.WriteString(opStr)
		b.WriteByte(' ')
		return writeLiteralTok(b, litT)
	}
}

// writeLikePattern re-emits `[NOT] LIKE '<pattern>'` (2d), mirroring the ENGINE's decline
// boundary exactly (arcx/src/parse.rs parse_like_pattern): the pattern must be a bare string
// literal, must NOT contain a backslash (arrow's kernel escapes `\`, DuckDB treats it literal
// — the one divergence), and must NOT be followed by an ESCAPE clause (arrow's kernel has no
// ESCAPE param). The pattern is re-escaped via escapeStringLiteral (doubled `”`), never
// sliced from source. The `col` and the caller-consumed `[NOT] LIKE` keyword precede this.
func writeLikePattern(c *cursor, b *strings.Builder, negated bool) bool {
	patT, ok := c.next()
	if !ok || patT.kind != tokStr {
		return false // non-literal pattern (ident/number/NULL) declines
	}
	if strings.Contains(patT.str, "\\") {
		return false // backslash pattern → engine declines; mirror it here
	}
	if c.peekIdentLower() == "escape" {
		return false // ESCAPE clause unsupported
	}
	if negated {
		b.WriteString(" NOT LIKE '")
	} else {
		b.WriteString(" LIKE '")
	}
	b.WriteString(escapeStringLiteral(patT.str))
	b.WriteByte('\'')
	return true
}

// reserializeInList re-emits `IN ( lit, … )` / `NOT IN ( … )` (2b-3). The engine desugars
// to Or-of-equals / And-of-not-equals; the router just re-serializes the list verbatim
// (each literal re-escaped/re-validated via writeLiteralTok) into whereText. `col` and the
// `IN`/`NOT IN` keyword are already written by the caller EXCEPT the keyword — write it here.
// Empty list, a NULL/non-literal element, a subquery all decline AT THE ROUTER (strict
// allowlist). Per-element atom bump with the cap check inside the loop (a huge IN declines).
func reserializeInList(c *cursor, b *strings.Builder, negated bool, atoms *int) bool {
	if negated {
		b.WriteString(" NOT IN (")
	} else {
		b.WriteString(" IN (")
	}
	// Require `(`.
	if lp, ok := c.next(); !ok || lp.kind != tokPunct || lp.punct != '(' {
		return false
	}
	// Empty `()` declines (DuckDB parser-errors; the engine declines too).
	if c.i < len(c.toks) && c.toks[c.i].kind == tokPunct && c.toks[c.i].punct == ')' {
		return false
	}
	first := true
	for {
		*atoms++
		if *atoms > maxWhereAtoms {
			return false
		}
		lit, ok := c.next()
		if !ok || !isAtomLiteralTok(lit) {
			return false // EOF, a subquery `select`, a bare NULL ident — all decline
		}
		if !first {
			b.WriteString(", ")
		}
		first = false
		if !writeLiteralTok(b, lit) {
			return false
		}
		// Terminator: `,` continues, `)` ends, anything else declines.
		sep, ok := c.next()
		if !ok || sep.kind != tokPunct {
			return false
		}
		if sep.punct == ',' {
			continue
		}
		if sep.punct == ')' {
			break
		}
		return false
	}
	b.WriteByte(')')
	return true
}

// isAtomLiteralTok reports whether a token is an accepted predicate RHS literal.
func isAtomLiteralTok(t token) bool {
	return t.kind == tokNum || t.kind == tokFloat || t.kind == tokStr
}

// isNumericTok reports whether the token is an int or decimal-float literal (a 2e
// arithmetic operand — NOT a string).
func isNumericTok(t token) bool {
	return t.kind == tokNum || t.kind == tokFloat
}

// writeLiteralTok re-emits a literal token with re-escaping/re-validation — the same
// discipline buildScanSQL uses, so a crafted string can't break out of the quote.
func writeLiteralTok(b *strings.Builder, t token) bool {
	switch t.kind {
	case tokStr:
		b.WriteByte('\'')
		b.WriteString(escapeStringLiteral(t.str))
		b.WriteByte('\'')
		return true
	case tokFloat:
		if !isFloatLiteral(t.orig) {
			return false
		}
		b.WriteString(t.orig)
		return true
	case tokNum:
		if !isIntLiteral(t.orig) {
			return false
		}
		b.WriteString(t.orig)
		return true
	default:
		return false
	}
}

// isScanKeyword reports whether a lowercased ident is a clause keyword that must
// not be treated as a column in the scan grammar (guards `SELECT from FROM ...`).
func isScanKeyword(lower string) bool {
	switch lower {
	case "from", "where", "and", "or", "in", "order", "by", "group", "limit", "having", "as":
		return true
	}
	return false
}
