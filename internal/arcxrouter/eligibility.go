// Package arcxrouter decides whether a query is eligible for the standalone arcx
// engine and, when built with the engine linked in, runs it (shadow or serve).
//
// This file is the pure, cgo-free eligibility recognizer — it has NO dependency
// on the arcx FFI bridge, compiles in every build (tagged or not), and is the
// cheap Go-side pre-filter that runs on EVERY query. It must reject the common
// (non-eligible) case on a string-only tokenizer pass before any handler state,
// metadata, or storage is touched.
//
// The recognizer mirrors the engine's own parser discipline (arcx/src/parse.rs):
// whole-token matching, never substring — so `read_parquet_foo`, `SELECTcount`,
// and junk-before-parens can never mis-accept. It deliberately recognizes the
// USER-facing shape (`FROM <measurement>`), not the rewritten `read_parquet(...)`
// form the engine consumes; the router builds the engine SQL itself from the
// parsed components (see Decision). The engine re-validates everything and is the
// authority for anything needing file paths (the hour-over-daily-file decline).
//
// Two shapes only, matching exactly what the engine answers green on the corpus:
//   - bare  SELECT count(*) FROM <measurement>
//   - agg   SELECT date_trunc('<unit>', time), count(*) FROM <measurement> GROUP BY 1
//           (optional ORDER BY 1), unit in {year,month,day,hour}, column == "time"

package arcxrouter

import (
	"strings"
	"time"
	"unicode"
)

// Shape fingerprints, used as the arcx result Shape and as the metric label.
const (
	ShapeCountStar     = "count_star"
	ShapeDateTruncCent = "date_trunc_count"
	// Phase 1b scalar footer aggregates over a bare column.
	ShapeMinCol   = "min_col"
	ShapeMaxCol   = "max_col"
	ShapeCountCol = "count_col"
	// Phase 2a general single-table scan: SELECT <cols> FROM m [WHERE <preds>].
	ShapeScan = "scan"
	// Phase 3 agg-1 ungrouped aggregation: SELECT <agg list> FROM m [WHERE ...].
	ShapeScanAgg = "scan_agg"
	// Phase 3 agg-2b onward: the grouped class (see matchGroupedAgg for what it
	// admits today — up to four tag keys and/or a bucket, WHERE, HAVING, top-N; and
	// since dt-1 the keys-only form, SELECT DISTINCT or a GROUP BY without an
	// aggregate).
	ShapeScanAggGrouped = "scan_agg_grouped"
)

// scanPred is one WHERE predicate `<col> <op> <literal>` from a scan. Exactly one
// of (num, str) is meaningful per isStr. The engine re-type-checks (col,op,lit);
// the router just carries the parsed parts.
type scanPred struct {
	col   string
	op    string // = != < <= > >=  (comparison predicates)
	num   string // integer OR float literal text (isStr == false; float when isFloat)
	str   string // string literal content (isStr == true)
	isStr bool
	// isFloat marks a DOUBLE-eq literal (2b-1b): num holds `digit.digit` text, op is
	// `=`/`!=`, and it's never `±0.0` (declined at match time). Emitted verbatim.
	isFloat bool
	// Null-check predicates (col IS [NOT] NULL). When isNull is true, op/num/str are
	// unused; negated distinguishes IS NOT NULL (true) from IS NULL (false).
	isNull  bool
	negated bool
}

// scanOrderKey is one ORDER BY key `<col> [ASC|DESC]` from a scan.
type scanOrderKey struct {
	col  string
	desc bool
}

// timeColumn is Arc's hardcoded time-column convention (F1): every measurement
// ingests an int64-µs column literally named "time". There is no per-measurement
// registry, so the agg shape's bucket column must be exactly this or we decline.
const timeColumn = "time"

// supportedUnits is the date_trunc units the engine buckets. Matches
// Unit::from_str in arcx/src/partition.rs. year/month/day/hour derive the bucket
// from the partition PATH; minute/second are sub-hour (the path granularity is at
// most the hour) so the engine decodes and buckets per-row — and requires a
// time-range WHERE (see isSubHour / the decline in matchDateTruncCount).
var supportedUnits = map[string]bool{
	"year":   true,
	"month":  true,
	"day":    true,
	"hour":   true,
	"minute": true,
	"second": true,
}

// isSubHour reports whether a date_trunc unit buckets below the partition path's
// finest granularity (the hour). Sub-hour units require a time-range WHERE: the
// engine's per-row decode counts only non-null in-range rows, so an UNFILTERED
// sub-hour query would miss DuckDB's date_trunc(NULL)=NULL bucket (silent wrong
// answer). A WHERE drops NULL-time rows by 3-valued logic, closing that gap. The
// engine enforces this too (defense in depth); declining here keeps a wrong shape
// off the arcx path entirely.
func isSubHour(unit string) bool {
	switch strings.ToLower(unit) {
	case "minute", "second":
		return true
	default:
		return false
	}
}

// tzInjectionTokens, collationTokens and nullOrderTokens are the session-setting
// guards' vocabulary. Since rt-2 the guards decide on TOKENS (sessionSettingGuard);
// these lists drive the fail-closed substring scan for SQL the tokens cannot be
// trusted on (unlexable, or carrying a block comment), and the null-order names.
//
// tzInjectionTokens: arcx buckets to UTC partition boundaries only, so any explicit timezone
// manipulation makes the answer potentially non-UTC and thus ineligible (M3).
// Arc's pooled DuckDB connection is UTC-pinned and pre-rewrites time functions to
// UTC epoch math, so the common case never contains these; this is the guard
// against a query that smuggles a session-TZ change in the SQL body.
var tzInjectionTokens = []string{"time zone", "timezone", "at time zone"}

// collationTokens force a decline for the same class of reason as tzInjectionTokens,
// but for string ordering (2b-4). arcx compares strings byte-wise, which equals DuckDB
// ONLY under the default BINARY collation. A `COLLATE` clause or an in-query
// `default_collation` change makes DuckDB order differently (e.g. NOCASE/ICU), so any
// string inequality/BETWEEN answer would silently diverge. Decline whenever the SQL body
// mentions collation (in the substring fallback; tokens since rt-2). NOTE: this guards only the in-query case — an out-of-band
// `SET default_collation` on the pooled DuckDB connection is invisible here and must be
// upheld by Arc keeping its pooled session at default BINARY collation (2b-4 review H1).
var collationTokens = []string{"collate", "default_collation"}

// nullOrderTokens force a decline for the footer-agg NULL bucket: arcx hard-codes the
// NULL bucket LAST under ORDER BY 1 (DuckDB's default `NULLS_LAST`). An in-query
// `SET default_null_order = 'nulls_first'` would make DuckDB order the NULL bucket
// FIRST, so arcx's fixed ordering would silently diverge (values identical, ROW ORDER
// differs). Decline whenever the SQL body mentions null-order. Same out-of-band caveat
// as collation: a `SET default_null_order` on the pooled DuckDB connection is invisible
// here and must be upheld by Arc keeping the pooled session at NULLS_LAST. Note the
// filtered footer-agg shape never emits a NULL bucket (a time filter drops NULL rows),
// so this only bites the unfiltered date_trunc agg — but the guard is cheap and
// covers both.
//
// res-2 adds `default_order`: the engine SQL spells every key's direction and null
// order explicitly, but the user's `ORDER BY 2` — what DuckDB actually serves —
// follows an in-query `SET default_order = 'desc'`. Same out-of-band caveat.
var nullOrderTokens = []string{"default_null_order", "null_order", "default_order"}

// settingGuard is which session-setting guard a query trips: a closed set, so the
// census can map it to its bucket without ever handling input text.
type settingGuard int

const (
	guardNone settingGuard = iota
	guardTZ
	guardCollation
	guardNullOrder
)

// sessionSettingGuard (rt-2) decides the three session-setting guards above on TOKENS,
// so a column or tag whose name merely contains a token (hits' `ClientTimeZone`,
// `device_timezone`, `collated_at`, `default_ordering`) no longer declines every query
// that mentions it — under the no-fallback mission each would be a failed query.
//
// It fails closed to the original substring scan whenever tokens cannot be trusted
// to show what DuckDB parses:
//   - the router's lexer rejects the SQL (`--` comments, several statements, bytes
//     outside its vocabulary, and since qi-1 any double-quoted name that is not a
//     plain identifier: `"a b"`, `"x.y"`, `"q""t"`, a keyword) — unlexable SQL is
//     never eligible anyway, and the census keeps its buckets. A quoted plain
//     identifier lexes, as a tokQuoted the token guard reads as the identifier it is;
//   - the SQL contains `/*` anywhere: DuckDB drops block comments, which breaks token
//     adjacency (`timezone/**/(…)` is a call), and `7 //* c */ 2` is `/` plus a comment
//     to DuckDB but `//` then `*` to the router. Comments are never eligible, so this
//     costs nothing.
func sessionSettingGuard(sql string) settingGuard {
	if strings.Contains(sql, "/*") {
		return fallbackSettingGuard(sql)
	}
	toks, ok := tokenize(sql)
	if !ok {
		return fallbackSettingGuard(sql)
	}
	return tokenSettingGuard(toks)
}

// fallbackSettingGuard scans the raw text first (a token inside a comment still
// declines, as before), then a normalized copy: block and `--` comments removed and
// every whitespace run — Unicode spaces and U+200B included, which DuckDB accepts
// between `TIME` and `ZONE` — collapsed to one space. `timezone/**/(`,
// `AT TIME /* c */ ZONE` and `AT TIME -- c⏎ ZONE` are calls and clauses to DuckDB. Both
// scans can only add catches.
func fallbackSettingGuard(sql string) settingGuard {
	low := strings.ToLower(sql)
	if g := substringSettingGuard(low); g != guardNone {
		return g
	}
	stripped := withoutBlockComments(low)
	if g := substringSettingGuard(stripped); g != guardNone {
		return g
	}
	return substringSettingGuard(collapseSpace(withoutLineComments(stripped)))
}

// withoutLineComments drops each `--` to the end of its line. Approximate on purpose
// (a `--` inside a string literal is dropped too): only an extra scan reads it.
func withoutLineComments(s string) string {
	var b strings.Builder
	for {
		i := strings.Index(s, "--")
		if i < 0 {
			b.WriteString(s)
			return b.String()
		}
		b.WriteString(s[:i])
		j := strings.IndexByte(s[i:], '\n')
		if j < 0 {
			return b.String()
		}
		s = s[i+j:]
	}
}

// collapseSpace turns every run of whitespace (unicode.IsSpace, plus U+200B, which
// DuckDB's lexer also skips) into one ASCII space.
func collapseSpace(s string) string {
	var b strings.Builder
	space := false
	for _, r := range s {
		if unicode.IsSpace(r) || r == '\u200b' {
			if !space {
				b.WriteByte(' ')
			}
			space = true
			continue
		}
		space = false
		b.WriteRune(r)
	}
	return b.String()
}

// withoutBlockComments deletes each `/* … */` (an unterminated one runs to the end),
// joining what surrounds it, so `time/**/zone` reads `timezone`. Approximate on
// purpose: its only use is an EXTRA substring scan, so any error adds a decline.
func withoutBlockComments(s string) string {
	var b strings.Builder
	for {
		i := strings.Index(s, "/*")
		if i < 0 {
			b.WriteString(s)
			return b.String()
		}
		b.WriteString(s[:i])
		j := strings.Index(s[i+2:], "*/")
		if j < 0 {
			return b.String()
		}
		s = s[i+2+j+2:]
	}
}

// substringSettingGuard is the original scan, kept verbatim as the fail-closed path.
func substringSettingGuard(low string) settingGuard {
	for _, t := range tzInjectionTokens {
		if strings.Contains(low, t) {
			return guardTZ
		}
	}
	for _, t := range collationTokens {
		if strings.Contains(low, t) {
			return guardCollation
		}
	}
	for _, t := range nullOrderTokens {
		if strings.Contains(low, t) {
			return guardNullOrder
		}
	}
	return guardNone
}

// tokenSettingGuard checks the guards in the original order (tz, collation, null
// order) over identifiers and string literals. What it catches (adversarial-probed on
// both DuckDB pins):
//   - tz: an identifier whose function name CONTAINS `timezone` called with `(`
//     (`timezone(…)`, `timezone_hour(…)`, `pg_timezone_names()`, `x.timezone(…)`);
//     `extract(timezone…`; adjacent identifiers `time` `zone` (`AT TIME ZONE`, `WITH
//     TIME ZONE`, whatever whitespace); `timezone` set by SET/RESET/PRAGMA (unreachable
//     in production — Arc's dangerousSQLPattern rejects those statements before the
//     census and the router — kept as defence in depth); a string literal holding a word
//     that STARTS with `timezone`, or `time` then `zone` (`current_setting('TimeZone')`,
//     `date_part('timezone_hour', …)`).
//   - collation: the `COLLATE` keyword (reserved, so never a column), an identifier
//     CONTAINING `collate` called with `(` (`icu_collate_de(x)`), `default_collation`
//     called or set; either word in a literal.
//   - null order: `default_null_order`, `null_order` or `default_order` called or set,
//     or as a literal word.
//
// An identifier, quoted or not, that is neither called nor set is a column in
// DuckDB's grammar (none of these setting names is a keyword on either pin), so
// `GROUP BY timezone`, `SELECT "timezone"` and `GROUP BY null_order` pass. Adjacent
// string literals are joined first (DuckDB joins `'Time'\n'Zone'`). The one literal
// NOT scanned is a map subscript key — `tags['timezone']`: a COLUMN identifier, `[`,
// literal, `]`, not followed by another `[` — which is always data, never a setting
// name. A keyword before the bracket makes it a list literal, which IS scanned:
// `current_setting(ARRAY['TimeZone'][1])` and `date_part(ARRAY['timezone'], ts)` read
// the zone (deep review H1). A function inside the subscript
// (`tags[current_setting('timezone')]`) is scanned too.
func tokenSettingGuard(toks []token) settingGuard {
	isPunct := func(i int, c byte) bool {
		return i >= 0 && i < len(toks) && toks[i].kind == tokPunct && toks[i].punct == c
	}
	// A quoted name is an identifier here (qi-1): `"timezone"('UTC', time)` is the
	// tz function and `SET "TimeZone"` the setting, to DuckDB. Only the verbs before
	// a setting (settingVerbBefore) must be keywords.
	isIdent := func(i int) bool { return i >= 0 && i < len(toks) && isMeasTok(toks[i]) }
	last := func(id string) string { return id[strings.LastIndexByte(id, '.')+1:] }
	first := func(id string) string {
		if j := strings.IndexByte(id, '.'); j >= 0 {
			return id[:j]
		}
		return id
	}
	// The scanned literals' words, adjacent literals joined, map-subscript keys left out.
	var lits [][]literalWord
	for i := 0; i < len(toks); i++ {
		if toks[i].kind != tokStr {
			continue
		}
		if isPunct(i-1, '[') && isIdent(i-2) && !duckdbNonColumnKeywords[toks[i-2].lower] &&
			isPunct(i+1, ']') && !isPunct(i+2, '[') {
			continue
		}
		var joined strings.Builder
		joined.WriteString(toks[i].str)
		for i+1 < len(toks) && toks[i+1].kind == tokStr {
			i++
			joined.WriteString(toks[i].str)
		}
		lits = append(lits, literalWords(strings.ToLower(joined.String())))
	}

	for i, t := range toks {
		if !isIdent(i) {
			continue
		}
		fn := last(t.lower)
		called := isPunct(i+1, '(')
		if called && strings.Contains(fn, "timezone") {
			return guardTZ
		}
		if fn == "extract" && called && isIdent(i+2) && strings.HasPrefix(first(toks[i+2].lower), "timezone") {
			return guardTZ
		}
		if fn == "time" && isIdent(i+1) && first(toks[i+1].lower) == "zone" {
			return guardTZ
		}
		if fn == "timezone" && settingVerbBefore(toks, i) {
			return guardTZ
		}
	}
	for _, ws := range lits {
		for k, w := range ws {
			if strings.HasPrefix(w.text, "timezone") {
				return guardTZ
			}
			if w.text == "time" && k+1 < len(ws) && ws[k+1].text == "zone" && ws[k+1].afterSpaceOnly {
				return guardTZ
			}
		}
	}

	for i, t := range toks {
		if !isIdent(i) {
			continue
		}
		fn := last(t.lower)
		called := isPunct(i+1, '(')
		if fn == "collate" || (called && strings.Contains(fn, "collate")) ||
			(fn == "default_collation" && (called || settingVerbBefore(toks, i))) {
			return guardCollation
		}
	}
	for _, ws := range lits {
		for _, w := range ws {
			if w.text == "collate" || w.text == "default_collation" {
				return guardCollation
			}
		}
	}

	nullOrder := func(w string) bool {
		for _, t := range nullOrderTokens {
			if w == t {
				return true
			}
		}
		return false
	}
	for i, t := range toks {
		if isIdent(i) && nullOrder(last(t.lower)) && (isPunct(i+1, '(') || settingVerbBefore(toks, i)) {
			return guardNullOrder
		}
	}
	for _, ws := range lits {
		for _, w := range ws {
			if nullOrder(w.text) {
				return guardNullOrder
			}
		}
	}
	return guardNone
}

// settingVerbBefore: the identifier at i is the target of SET / RESET / PRAGMA,
// optionally after SESSION / LOCAL / GLOBAL.
func settingVerbBefore(toks []token, i int) bool {
	verb := func(j int) bool {
		if j < 0 || toks[j].kind != tokIdent {
			return false
		}
		switch toks[j].lower {
		case "set", "reset", "pragma":
			return true
		}
		return false
	}
	if verb(i - 1) {
		return true
	}
	if i-1 >= 0 && toks[i-1].kind == tokIdent {
		switch toks[i-1].lower {
		case "session", "local", "global":
			return verb(i - 2)
		}
	}
	return false
}

// literalWord is one `[a-z0-9_]+` run of a lowercased literal; afterSpaceOnly says
// the bytes since the previous word were all whitespace (DuckDB's `time zone` spelling).
type literalWord struct {
	text           string
	afterSpaceOnly bool
}

func literalWords(l string) []literalWord {
	var out []literalWord
	isWord := func(c byte) bool {
		return (c >= 'a' && c <= 'z') || (c >= '0' && c <= '9') || c == '_'
	}
	spaceOnly := false
	for i := 0; i < len(l); {
		if !isWord(l[i]) {
			if l[i] != ' ' && l[i] != '\t' && l[i] != '\n' && l[i] != '\r' && l[i] != '\f' && l[i] != '\v' {
				spaceOnly = false
			}
			i++
			continue
		}
		j := i
		for j < len(l) && isWord(l[j]) {
			j++
		}
		out = append(out, literalWord{text: l[i:j], afterSpaceOnly: spaceOnly && len(out) > 0})
		spaceOnly = true
		i = j
	}
	return out
}

// matchResult is what eligibleShape resolves a recognized query into. `unit` is
// set only for the date_trunc agg; `col` only for the scalar column aggregates
// (min/max/count(col)). measurement is the bare FROM token as written.
type matchResult struct {
	shape       string
	unit        string // date_trunc agg only
	col         string // min/max/count(col) only
	measurement string
	cols        []string   // scan only: projected columns (as written)
	preds       []scanPred // scan only: AND-conjoined WHERE predicates (flat case)
	whereText   string     // re-serialized WHERE: boolean tree (scan, 2b-2) OR time-range (date_trunc agg, PR-A)
	havingText  string     // agg-5a: re-serialized HAVING over the grouped select items ("" = none)
	// res-3: shadow class of an unstable item the HAVING references ("", "arg", "oracle").
	havingUnstable string
	havingHidden   int // res-3b
	// (OR / parens). Mutually exclusive with preds — set only when the flat AND-list
	// can't represent the WHERE (2b-2). buildScanSQL emits it verbatim; the engine is
	// the tree authority.
	orderBy []scanOrderKey // scan only: ORDER BY keys
	limit   int            // LIMIT n: scan (0 = none); grouped only under hasLimit (res-2)
	// scan_agg only: re-serialized aggregate items ("count(*)", "sum(colAsWritten)"),
	// in select-list order — validated token-by-token in matchScanAgg.
	aggItems []string
	// res-1: per-item `AS` alias ("" = none), parallel to aggItems; and the
	// alias of the single aggregate of a footer shape (count(*), min/max/count).
	aggAliases []string
	aggAlias   string
	// scan_agg_grouped only: the bare tag keys (as written, select order; mk-1:
	// up to maxTagKeys). aggItems holds the whole select list, keys included.
	tagKeys []string
	// agg-3 bucket key: the validated date_trunc parts (empty = a bare tag key).
	// The SQL builder re-emits from THESE, never from the item text.
	bucketUnit string
	bucketCol  string
	// res-2 grouped ORDER BY keys (1-based positions; replaced agg-3c's single
	// ascending key) and an explicit LIMIT.
	orderKeys []OrderKey
	hasLimit  bool
	offset    int64 // arcX go-1 (0 = none)
	// agg-3c: rebuilt bucket item text ("" = no bucket key). tagKeys holds the
	// TAG keys' spellings; at least one key of either kind is set.
	bucketText string
	// agg-3b epoch-math bucket: width secs (0 = not this form) + mandatory alias.
	epochWidthSecs int
	bucketAlias    string
	// rt-1a: the literal each now() operand became, in
	// query order (substituteNow); its length is how many the oracle pins.
	nowLits []string
	// bn-1b: an unaliased date_trunc bucket's relabel, from the engine's name for it
	// to Arc's DuckDB path's (zero = none).
	relabel columnRelabel
	// date_trunc_count only: the query ends ORDER BY 1, which the footer builder
	// sends to the engine and the shadow compares in order (bn-1b).
	orderByBucket bool
}

// eligibleShape is eligibleShapeAt with no pinned instant: a now() bound declines.
func eligibleShape(sql string) (matchResult, bool) {
	return eligibleShapeAt(sql, time.Time{})
}

// eligibleShapeAt recognizes the arcx shapes on the raw user SQL, a now() time
// bound read at now (substituteNow). ok=false means
// "not one of our shapes" — decline silently, the overwhelmingly common path, so
// it must be cheap (a token-level session-setting guard, then the shape matchers).
func eligibleShapeAt(sql string, now time.Time) (matchResult, bool) {
	// Session-setting guards first (M3 tz, 2b-4 collation, null order): correctness
	// gates — never let a non-UTC, non-BINARY or reordered-NULLs query reach arcx. A
	// non-UTC session renders timestamps differently, so the scalar timestamp shapes
	// inherit the exclusion. Token-level since rt-2 (see sessionSettingGuard).
	if sessionSettingGuard(sql) != guardNone {
		return matchResult{}, false
	}
	return matchShapeAt(sql, now)
}

// matchShape is eligibleShape without the session-setting guards: the shape matchers
// alone. rt-2's structural test calls it directly, to prove that the tz and collation
// functions the guards catch are also outside every matcher's allow-list.
func matchShape(sql string) (matchResult, bool) {
	return matchShapeAt(sql, time.Time{})
}

// matchShapeAt is matchShape with a now() time bound read at now (substituteNow),
// over the query with its parenthesized WHERE columns read bare (collapseParenColumns).
func matchShapeAt(sql string, now time.Time) (matchResult, bool) {
	toks, ok := tokenize(sql)
	if !ok {
		return matchResult{}, false
	}
	// rt-1g: before substituteNow, whose operand context is the bare `time <op>`.
	toks = collapseParenColumns(toks)
	toks, nowLits, ok := substituteNow(toks, now)
	if !ok {
		return matchResult{}, false
	}
	m, ok := matchTokens(toks)
	if !ok {
		return matchResult{}, false
	}
	m.nowLits = nowLits
	return m, true
}

// matchTokens tries each shape on the lexed query, most specific first.
func matchTokens(toks []token) (matchResult, bool) {
	if u, meas, whereText, relabel, ordered, ok := matchDateTruncCount(toks); ok {
		return matchResult{shape: ShapeDateTruncCent, unit: u, measurement: meas, whereText: whereText, relabel: relabel, orderByBucket: ordered}, true
	}
	if meas, alias, ok := matchCountStar(toks); ok {
		return matchResult{shape: ShapeCountStar, measurement: meas, aggAlias: alias}, true
	}
	if fn, col, meas, alias, ok := matchScalarAgg(toks); ok {
		shape := map[string]string{"min": ShapeMinCol, "max": ShapeMaxCol, "count": ShapeCountCol}[fn]
		return matchResult{shape: shape, col: col, measurement: meas, aggAlias: alias}, true
	}
	// Agg-1 ungrouped aggregation: tried after the footer shapes (they keep first
	// refusal — the engine itself routes footer-first) and before the scan. Catches
	// the shapes the footer matchers just declined (a WHERE, a multi-agg list,
	// sum/avg) — the engine's parse-level fall-through, mirrored.
	if items, aliases, whereText, meas, ok := matchScanAgg(toks); ok {
		return matchResult{shape: ShapeScanAgg, aggItems: items, aggAliases: aliases, whereText: whereText, measurement: meas}, true
	}
	// The allow-listed grouped shape (agg-2b → agg-2c full agg set → mimalloc
	// slice optional WHERE). Tried before the scan (a bare-column-led grouped
	// select would fail the scan anyway; count-led ones fall through the agg
	// matchers above).
	if gm, ok := matchGroupedAgg(toks); ok {
		return matchResult{
			shape:          ShapeScanAggGrouped,
			aggItems:       gm.items,
			aggAliases:     gm.aggAliases,
			tagKeys:        gm.tagKeys,
			bucketText:     gm.bucketText,
			bucketUnit:     gm.bucketUnit,
			bucketCol:      gm.bucketCol,
			epochWidthSecs: gm.epochWidthSecs,
			bucketAlias:    gm.bucketAlias,
			orderKeys:      gm.orderKeys,
			limit:          gm.limit,
			hasLimit:       gm.hasLimit,
			offset:         gm.offset,
			whereText:      gm.whereText,
			havingText:     gm.havingText,
			havingUnstable: gm.havingUnstable,
			havingHidden:   gm.havingHidden,
			measurement:    gm.meas,
			relabel:        gm.relabel,
		}, true
	}
	// Scan is tried LAST: it's the broadest shape (a bare column list matches many
	// SELECTs), so the specific aggregate shapes get first refusal.
	if cols, preds, whereText, orderBy, limit, meas, ok := matchScan(toks); ok {
		return matchResult{
			shape:       ShapeScan,
			cols:        cols,
			preds:       preds,
			whereText:   whereText,
			orderBy:     orderBy,
			limit:       limit,
			measurement: meas,
		}, true
	}
	return matchResult{}, false
}
