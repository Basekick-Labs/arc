package pruning

import (
	"math"
	"regexp"
	"strconv"
	"strings"
	"time"

	"github.com/basekick-labs/arc/internal/sql"
)

// The time-range scanner behind ExtractTimeRange and the exact-shape checks
// (IsExactTimeRange, IsStartOnlyTimeRange).
//
// A range is used to leave partitions (and, with file-time pruning, files)
// out of a query, so it must hold for every row the query can return. The
// regexes it replaces read the first matching "time >= …" anywhere in the
// first WHERE clause and applied it to every table, which returned too few
// rows for, among others: a bound under OR or NOT, a column merely ending in
// "time", arithmetic after the literal, an inclusive end on an hour boundary,
// a commented-out bound, a bound in a subquery, JOIN, UNION or CTE, and a
// column named "timestamp" (the partition column is always "time").
//
// The rule now: a bound is taken only from a top-level AND term of the one
// WHERE clause of a single-table query, and only when that whole term is a
// bare comparison of the time column with a literal, with now() plus or
// minus one interval, or with epoch_ms(n), make_timestamp(n) or
// to_timestamp(x) of one numeric literal (#1491). Every other term is
// ignored, which can only widen the
// range (each term of an AND narrows the result), so ignoring is always
// safe. A top-level OR, or a query shape where the WHERE does not belong to
// exactly one table, yields no range at all.
//
// A bound need not be the predicate's exact instant, only one no row the
// predicate keeps lies beyond: a literal with a UTC offset bounds by both
// instants DuckDB may compare it as (literalSpan).

// timeBounds is what the scanner found.
type timeBounds struct {
	start, end *time.Time
	// exact: every top-level AND term that mentions the time column was read
	// as a bound, so the range holds a superset of the rows the query's time
	// predicate keeps, and nothing else constrains time. Not the predicate's
	// exact instants: an offset literal's bound covers both readings
	// (literalSpan).
	exact bool
	// proofSafe: every bound is a literal or now() plus or minus an
	// interval, and no end is inclusive: the shapes the empty-range proof
	// and the open-ended shortcut were built and tested for.
	proofSafe bool
}

var (
	// structuralWord marks shapes whose WHERE need not belong to one table.
	structuralWord = regexp.MustCompile(`(?i)\b(join|union|intersect|except|with)\b`)
	fromWord       = regexp.MustCompile(`(?i)\bfrom\b`)
	whereWord      = regexp.MustCompile(`(?i)\bwhere\b`)
	subSelect      = regexp.MustCompile(`(?i)\(\s*select\b`)
	// whereEndWord ends the WHERE clause when found at paren depth 0.
	whereEndWord = regexp.MustCompile(`(?i)^(group\s+by|order\s+by|limit|offset|having|qualify|window|fetch)\b`)
	// mentionsTime finds the time column as a whole word (not downtime,
	// time_bucket or "time" inside another identifier).
	mentionsTime = regexp.MustCompile(`(?i)(^|[^a-z0-9_])time($|[^a-z0-9_])`)

	// A bare bound term: the time column (optionally qualified, optionally
	// parenthesised) compared with one operand, in either order.
	// epochCall is epoch_ms(n), make_timestamp(n) or to_timestamp(x) with
	// one plain numeric literal and nothing else (#1491). No groups: the
	// operand's capture layout is shared with betweenRHS. epochCallParts
	// reads the call back from the operand's text.
	//
	//
	// A bare current_timestamp is not an operand (pr-ct): DuckDB binds a
	// column of that name before the keyword, and the pruner has no schema,
	// so reading it as now() pruned such a column by the wrong instant and
	// left out partitions DuckDB reads. No schema signal here proves the
	// column absent across tiers and peers, so it never bounds the read;
	// that only widens it. now() is call syntax, which no column shadows.
	// The arcx router reads now() only, for the same reason
	// (arcxrouter/relative_time.go).
	epochCall      = `(?:epoch_ms|make_timestamp|to_timestamp)\s*\(\s*-?\d+(?:\.\d+)?\s*\)`
	epochCallParts = regexp.MustCompile(`(?i)^(epoch_ms|make_timestamp|to_timestamp)\s*\(\s*(-?\d+(?:\.\d+)?)\s*\)$`)
	timeCol        = `(?:[a-z_][a-z0-9_]*\s*\.\s*)?(?:\(\s*time\s*\)|time)`
	operand        = `(__STR_\d+__(?:\s*::\s*timestamp(?:tz)?)?|timestamp\s+__STR_\d+__|` + epochCall + `|now\s*\(\s*\)(?:\s*([+-])\s*interval\s*(?:(__STR_\d+__)|(\d+)\s*(second|seconds|minute|minutes|hour|hours|day|days|week|weeks|month|months)))?)`
	colOpRHS       = regexp.MustCompile(`(?i)^` + timeCol + `\s*(>=|<=|>|<)\s*` + operand + `$`)
	lhsOpCol       = regexp.MustCompile(`(?i)^` + operand + `\s*(>=|<=|>|<)\s*` + timeCol + `$`)
	betweenRHS     = regexp.MustCompile(`(?i)^` + timeCol + `\s+between\s+` + operand + `\s+and\s+` + operand + `$`)

	quotedInterval = regexp.MustCompile(`(?i)^\s*(\d+)\s*(second|seconds|minute|minutes|hour|hours|day|days|week|weeks|month|months)\s*$`)
)

// scanTimeBounds reads the time bounds of sqlStr. ok is false when the query
// has no usable range: no WHERE, a shape the WHERE may not belong to one
// table in, or a top-level OR.
func scanTimeBounds(sqlStr string) (timeBounds, bool) {
	return scanTimeBoundsAt(sqlStr, time.Now().UTC())
}

// scanTimeBoundsAt is scanTimeBounds with now() read as now.
func scanTimeBoundsAt(sqlStr string, now time.Time) (timeBounds, bool) {
	timeRangeScans.Add(1)
	masked, masks := sql.MaskStringLiterals(sqlStr, sql.HasQuotes(sqlStr))
	masked, ok := stripMaskedComments(masked)
	if !ok {
		return timeBounds{}, false
	}
	// One trailing statement terminator is allowed by the query API.
	masked = strings.TrimRight(strings.TrimSpace(masked), ";")
	// A quoted identifier spelling the time column reads as the column.
	for ph, name := range sql.IdentifierNames(masks) {
		if strings.EqualFold(name, "time") {
			masked = strings.ReplaceAll(masked, ph, "time")
		}
	}
	masked = separateTokens(masked)
	// Every position below is taken in this one string: the FROM inside
	// EXTRACT(… FROM …) and similar is masked here, and changes its length.
	shape, _ := sql.MaskFromKeywordsInFunctionBodies(masked)
	// An aggregate's FILTER (WHERE …) filters that aggregate's input, not
	// the query's rows, so its WHERE is not a second WHERE (#1360). It is
	// blanked only to count and find the query's WHERE. Why that is safe:
	// the range is applied to every table reference Arc rewrites into a
	// read_parquet, and Arc rewrites only references after FROM, after JOIN
	// and in comma joins. The FROM count and the JOIN/UNION/WITH/subquery
	// checks below still read the whole query, FILTER bodies included, so
	// the outer table stays the only reference that gets the range. A table
	// read some other way inside a FILTER (TABLE t, PIVOT t …) is never
	// rewritten, so it is never pruned either (it fails as an unknown
	// table). Do not move those checks onto the blanked string.
	wheres := blankAggregateFilters(shape)
	if len(fromWord.FindAllStringIndex(shape, -1)) != 1 || structuralWord.MatchString(shape) ||
		subSelect.MatchString(shape) || len(whereWord.FindAllStringIndex(wheres, -1)) != 1 {
		return timeBounds{}, false
	}
	f := fromWord.FindStringIndex(shape)
	loc := whereWord.FindStringIndex(wheres)
	// The WHERE must follow the FROM (never slice on the assumption that the
	// one WHERE left after blanking aggregate FILTERs is the query's), and a
	// comma join (FROM a, b) is a second table without a JOIN keyword.
	if f == nil || loc == nil || f[1] > loc[0] || hasTopLevelComma(shape[f[1]:loc[0]]) {
		return timeBounds{}, false
	}
	terms, ok := topLevelConjuncts(shape[loc[1]:])
	if !ok {
		return timeBounds{}, false
	}
	literals := literalValues(masks)
	b := timeBounds{exact: true, proofSafe: true}
	b.addTerms(terms, literals, now)
	if b.start == nil && b.end == nil {
		return timeBounds{}, false
	}
	return b, true
}

// aggregateFilter finds the FILTER keyword of an aggregate's filter clause:
// the whole word followed by "(", right after the ")" that closes the
// aggregate call (or its WITHIN GROUP (…)). The ")" keeps DuckDB's
// filter(list, lambda) function out of the blanking. That is tidiness, not
// safety: a lambda holds no WHERE unless it holds a subquery, which the
// unblanked checks refuse.
var aggregateFilter = regexp.MustCompile(`(?i)\)\s*(filter)\s*\(`)

// blankAggregateFilters returns s with every aggregate FILTER clause, keyword
// and parenthesised body, replaced by spaces of the same length, so every
// index into s still lines up. Literals are already masked, so the body's
// parens balance; an unbalanced body is left as it is.
func blankAggregateFilters(s string) string {
	locs := aggregateFilter.FindAllStringSubmatchIndex(s, -1)
	if len(locs) == 0 {
		return s
	}
	b := []byte(s)
	for _, l := range locs {
		kw, open := l[2], l[1]-1 // the keyword's start, the "(" after it
		depth, end := 0, -1
		for i := open; i < len(b); i++ {
			if b[i] == '(' {
				depth++
			} else if b[i] == ')' {
				depth--
				if depth == 0 {
					end = i
					break
				}
			}
		}
		if end < 0 {
			continue
		}
		for i := kw; i <= end; i++ {
			b[i] = ' '
		}
	}
	return string(b)
}

// addTerms reads each AND term; a parenthesised group that is itself an
// AND of terms (and nothing else) is read term by term.
func (b *timeBounds) addTerms(terms []string, literals map[string]string, now time.Time) {
	for _, term := range terms {
		term = trimOuterParens(term)
		lo, hi, isBound, safe := readBoundTerm(term, literals, now)
		if !isBound {
			if inner, ok := topLevelConjuncts(term); ok && len(inner) > 1 {
				b.addTerms(inner, literals, now)
				continue
			}
			if mentionsTime.MatchString(term) {
				b.exact = false
			}
			continue
		}
		if !safe {
			b.proofSafe = false
		}
		if lo != nil && (b.start == nil || lo.After(*b.start)) {
			b.start = lo
		}
		if hi != nil && (b.end == nil || hi.Before(*b.end)) {
			b.end = hi
		}
	}
}

// readBoundTerm parses one top-level AND term as a bare time bound. The end
// it returns is exclusive: an inclusive end (<=, BETWEEN) is moved one
// microsecond (Arc's timestamp precision) past its literal, so the hour it
// falls on is read.
func readBoundTerm(term string, literals map[string]string, now time.Time) (lo, hi *time.Time, ok, proofSafe bool) {
	lo, hi, ok, proofSafe = readBoundTermUnchecked(term, literals, now)
	// The year limit applies to the bound as returned, after an inclusive
	// end's microsecond and a to_timestamp bound's slack: either can carry
	// 9999-12-31 into year 10000, which HasColdFilesInRange (it compares
	// the range as text) reads as earlier than every real partition.
	if ok && (!inBoundYears(lo) || !inBoundYears(hi)) {
		return nil, nil, false, false
	}
	return lo, hi, ok, proofSafe
}

// inBoundYears reports whether a bound lies in years 0001-9999 (nil is a
// side the term does not bound).
func inBoundYears(t *time.Time) bool {
	return t == nil || (!t.Before(minEpochCallTime) && t.Before(maxEpochCallTime))
}

func readBoundTermUnchecked(term string, literals map[string]string, now time.Time) (lo, hi *time.Time, ok, proofSafe bool) {
	if m := betweenRHS.FindStringSubmatch(term); m != nil {
		a, _, okA := operandTime(m[1:6], literals, now)
		_, z, okZ := operandTime(m[6:11], literals, now)
		if !okA || !okZ {
			return nil, nil, false, false
		}
		if isToTimestampCall(m[1]) {
			a = a.Add(-epochCallSlack)
		}
		if isToTimestampCall(m[6]) {
			z = z.Add(epochCallSlack)
		}
		z = z.Add(time.Microsecond)
		return &a, &z, true, false
	}
	var op string
	var opnd []string
	if m := colOpRHS.FindStringSubmatch(term); m != nil {
		op, opnd = m[1], m[2:7]
	} else if m := lhsOpCol.FindStringSubmatch(term); m != nil {
		opnd, op = m[1:6], flipOp(m[6])
	} else {
		return nil, nil, false, false
	}
	earliest, latest, okT := operandTime(opnd, literals, now)
	if !okT {
		return nil, nil, false, false
	}
	// After flipOp: a start takes the earliest reading, an end the latest.
	t := latest
	if op == ">=" || op == ">" {
		t = earliest
	}
	safe := operandProofSafe(opnd)
	if isToTimestampCall(opnd[0]) {
		// Widen on the open side: a start earlier, an end later.
		if op == ">=" || op == ">" {
			t = t.Add(-epochCallSlack)
		} else {
			t = t.Add(epochCallSlack)
		}
	}
	switch op {
	case ">=", ">":
		return &t, nil, true, safe
	case "<=":
		t = t.Add(time.Microsecond)
		return nil, &t, true, false
	default: // "<"
		return nil, &t, true, safe
	}
}

// operandProofSafe: a literal, or now() with an interval (not a bare now()).
func operandProofSafe(m []string) bool {
	whole := strings.ToLower(strings.TrimSpace(m[0]))
	if strings.HasPrefix(whole, "__str_") || strings.HasPrefix(whole, "timestamp") {
		return true
	}
	return strings.HasPrefix(whole, "now") && m[1] != ""
}

func flipOp(op string) string {
	switch op {
	case ">=":
		return "<="
	case ">":
		return "<"
	case "<=":
		return ">="
	default:
		return ">"
	}
}

// operandTime evaluates one operand capture: [whole, sign, quotedInterval,
// amount, unit], to the earliest and the latest instant DuckDB may compare
// the time column with. They differ only for an offset literal
// (literalSpan).
func operandTime(m []string, literals map[string]string, now time.Time) (lo, hi time.Time, ok bool) {
	whole := strings.TrimSpace(m[0])
	if strings.HasPrefix(whole, "__STR_") || strings.HasPrefix(strings.ToLower(whole), "timestamp") {
		lit, ok := literals[placeholderIn(whole)]
		if !ok {
			return time.Time{}, time.Time{}, false
		}
		return literalSpan(lit)
	}
	if strings.HasSuffix(whole, ")") && epochCallParts.MatchString(whole) {
		t, ok := epochCallTime(whole)
		return t, t, ok
	}
	// now(), with at most one interval. Anything else is not a bound:
	// reading an unknown operand as now() narrows the range.
	if lw := strings.ToLower(whole); !strings.HasPrefix(lw, "now") {
		return time.Time{}, time.Time{}, false
	}
	if m[1] == "" {
		return now, now, true
	}
	amount, unit := m[3], m[4]
	if m[2] != "" {
		lit, ok := literals[m[2]]
		if !ok {
			return time.Time{}, time.Time{}, false
		}
		q := quotedInterval.FindStringSubmatch(lit)
		if q == nil {
			return time.Time{}, time.Time{}, false
		}
		amount, unit = q[1], q[2]
	}
	t, err := evaluateRelativeTimeAt(now, amount, unit, m[1] == "+")
	return t, t, err == nil
}

// rfc3339Literal is the arcx engine's timestamp-literal grammar, a strict
// subset of what DuckDB accepts: seconds required, at most six fraction
// digits, and Z or a ±HH, ±HHMM or ±HH:MM offset right after the clock.
var rfc3339Literal = regexp.MustCompile(`^(\d{4}-\d{2}-\d{2})[T ](\d{2}:\d{2}:\d{2}(?:\.\d{1,6})?)(?:Z|([+-])(\d{2})(?::?(\d{2}))?)$`)

// literalSpan reads a time literal as the earliest and the latest instant
// DuckDB may compare the time column with. The pruner has no schema, and an
// offset's meaning depends on the column (probed on both pins, rt-1b): a
// TIMESTAMPTZ column applies it, a naive TIMESTAMP column drops it, and an
// explicit ::timestamp or ::timestamptz cast reverses that. So an offset
// literal spans both instants; a caller takes the earliest for a start and
// the latest for an end, which keeps every row any of those readings keeps.
//
// An offset outside the subset is never a bound: parseDateTime would apply
// it, and the wall instant a naive column compares with can lie outside
// that bound. So is a literal either instant of which lies outside years
// 0001-9999 (DuckDB answers there, but a consumer that compares the range
// as text reads year 10000 as earlier than every partition).
func literalSpan(lit string) (lo, hi time.Time, ok bool) {
	g := rfc3339Literal.FindStringSubmatch(lit)
	if g == nil {
		if utcOffsetSuffix.MatchString(lit) {
			return time.Time{}, time.Time{}, false
		}
		t, err := parseDateTime(lit)
		return t, t, err == nil
	}
	wall, err := time.Parse("2006-01-02 15:04:05", g[1]+" "+g[2])
	if err != nil {
		return time.Time{}, time.Time{}, false
	}
	applied := wall
	if g[3] != "" {
		hh, _ := strconv.Atoi(g[4])
		mm := 0
		if g[5] != "" {
			mm, _ = strconv.Atoi(g[5])
		}
		if hh > 23 || mm > 59 {
			return time.Time{}, time.Time{}, false
		}
		off := time.Duration(hh)*time.Hour + time.Duration(mm)*time.Minute
		if g[3] == "-" {
			off = -off
		}
		applied = wall.Add(-off)
	}
	lo, hi = wall, applied
	if applied.Before(wall) {
		lo, hi = applied, wall
	}
	if !inBoundYears(&lo) || !inBoundYears(&hi) {
		return time.Time{}, time.Time{}, false
	}
	return lo, hi, true
}

// epochCallTime evaluates an epochCall operand (#1491) to the instant DuckDB
// compares the time column with, or reports it is not a bound:
//
//   - epoch_ms(BIGINT) and make_timestamp(BIGINT) (microseconds) return a
//     TIMESTAMP, exactly; a decimal argument is a binder error in DuckDB.
//   - to_timestamp(DOUBLE) returns a TIMESTAMPTZ, compared in the session
//     time zone, which Arc pins to UTC (database/duckdb.go). DuckDB goes
//     through a double, so its instant can be off from the exact one by
//     tens of microseconds near year 9999 (a double's spacing at 2.5e11 s
//     is about 30 µs): epochCallSlack widens the bound by a second on its
//     open side (readBoundTerm), far more than that.
//
// An instant outside years 0001-9999 is not a bound, and neither is a bound
// that leaves them once adjusted (readBoundTerm). A literal cannot
// spell one (parseDateTime takes four-digit years), and a consumer that
// stores the range as text compares it as text: HasColdFilesInRange reads
// "10000-01-01" as earlier than "2026-…".
func epochCallTime(whole string) (time.Time, bool) {
	p := epochCallParts.FindStringSubmatch(whole)
	if p == nil {
		return time.Time{}, false
	}
	var t time.Time
	// Each name exactly, lowered: (?i) folds Unicode, so the regex also
	// matches names that are none of the three (epoch_mſ), which DuckDB
	// does not have. EqualFold would fold them the same way.
	switch name := strings.ToLower(p[1]); {
	case name == "epoch_ms" || name == "make_timestamp":
		n, err := strconv.ParseInt(p[2], 10, 64)
		if err != nil {
			return time.Time{}, false
		}
		if name == "epoch_ms" {
			t = time.UnixMilli(n)
		} else {
			t = time.UnixMicro(n)
		}
	case name == "to_timestamp":
		f, err := strconv.ParseFloat(p[2], 64)
		// Bound the seconds before converting; past this the year check
		// below fails anyway, and int64 conversion of a huge float is not.
		if err != nil || math.Abs(f) > maxEpochCallSeconds {
			return time.Time{}, false
		}
		sec := math.Floor(f) // floor, not truncation: -1.9 is -2 s + 0.1 s
		t = time.Unix(int64(sec), int64((f-sec)*1e9))
	default:
		return time.Time{}, false
	}
	t = t.UTC()
	if t.Before(minEpochCallTime) || !t.Before(maxEpochCallTime) {
		return time.Time{}, false
	}
	return t, true
}

// epochCallSlack widens a to_timestamp bound (see epochCallTime).
const epochCallSlack = time.Second

// maxEpochCallSeconds bounds to_timestamp's argument: about year 9999.
const maxEpochCallSeconds = 253402300800

var (
	minEpochCallTime = time.Date(1, 1, 1, 0, 0, 0, 0, time.UTC)
	maxEpochCallTime = time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC)
)

// isToTimestampCall reports whether an operand is a to_timestamp call, the
// one epochCall shape whose instant is approximate.
func isToTimestampCall(whole string) bool {
	p := epochCallParts.FindStringSubmatch(strings.TrimSpace(whole))
	return p != nil && strings.ToLower(p[1]) == "to_timestamp"
}

var placeholderPattern = regexp.MustCompile(`__STR_\d+__`)

var (
	// numberThenLetter: DuckDB ends a numeric literal at the first letter
	// that cannot continue it, so "1OR" is the number 1 then OR.
	numberThenLetter = regexp.MustCompile(`(^|[^A-Za-z0-9_.])(\d+(?:\.\d+)?)([A-Za-df-zA-DF-Z_])`)
	anyPlaceholder   = regexp.MustCompile(`__(?:STR|IDENT)_\d+__`)
)

// separateTokens puts a space around each masked literal and between a
// number and a letter that follows it, so keyword boundaries are where
// DuckDB's lexer puts them ('y'OR and 1OR are both followed by an OR).
func separateTokens(s string) string {
	s = anyPlaceholder.ReplaceAllString(s, " $0 ")
	return numberThenLetter.ReplaceAllString(s, "$1$2 $3")
}

// utcOffsetSuffix is a +hh, +hhmm or +hh:mm (or minus) offset after a clock
// time (never the day of a date-only literal), in any spelling: literalSpan
// refuses those outside rfc3339Literal.
var utcOffsetSuffix = regexp.MustCompile(`\d{2}:\d{2}(?::\d{2}(?:\.\d+)?)?\s*[+-]\d{2}(?::?\d{2})?$`)

func placeholderIn(s string) string { return placeholderPattern.FindString(s) }

// literalValues maps each string-literal placeholder to the literal's text,
// quotes removed and the ” escape collapsed.
func literalValues(masks []sql.StringMask) map[string]string {
	out := make(map[string]string, len(masks))
	for _, m := range masks {
		if m.Identifier {
			continue
		}
		v := m.Original
		if len(v) >= 2 && v[0] == '\'' && v[len(v)-1] == '\'' {
			v = strings.ReplaceAll(v[1:len(v)-1], "''", "'")
		} else {
			continue // E'', dollar quotes and the like are not read as times
		}
		out[m.Placeholder] = v
	}
	return out
}

// stripMaskedComments removes -- and /* */ comments from masked SQL (string
// literals are placeholders, so every comment marker left is real). A nested
// or unterminated block comment is refused.
func stripMaskedComments(s string) (string, bool) {
	if !strings.Contains(s, "--") && !strings.Contains(s, "/*") {
		return s, true
	}
	var b strings.Builder
	for i := 0; i < len(s); {
		switch {
		case strings.HasPrefix(s[i:], "--"):
			j := strings.IndexAny(s[i:], "\n\r") // as DuckDB, and sql.MaskStringLiterals
			if j < 0 {
				return b.String(), true
			}
			b.WriteByte(' ')
			i += j
		case strings.HasPrefix(s[i:], "/*"):
			end, closed, nested := sql.BlockComment(s, i)
			if nested || !closed {
				return "", false
			}
			b.WriteByte(' ')
			i = end
		default:
			b.WriteByte(s[i])
			i++
		}
	}
	return b.String(), true
}

// nesting tracks how deep a scan is inside brackets and CASE … END, the
// constructs whose AND, OR and commas are not top-level.
type nesting struct{ depth int }

// step advances over s[i] (and returns how many bytes it consumed: a whole
// word, so a keyword is seen once). lower is s with ASCII letters lowered.
func (n *nesting) step(lower string, i int) int {
	switch c := lower[i]; {
	case c == '(' || c == '[' || c == '{':
		n.depth++
	case c == ')' || c == ']' || c == '}':
		n.depth--
	case isWordByte(c) && (i == 0 || !isWordByte(lower[i-1])):
		e := i
		for e < len(lower) && isWordByte(lower[e]) {
			e++
		}
		switch lower[i:e] {
		case "case":
			n.depth++
		case "end":
			n.depth--
		}
		return e - i
	}
	return 1
}

// asciiLower lowers ASCII letters only, keeping every byte where it was, so
// indexes into the result index the input (strings.ToLower may change the
// length of non-ASCII text).
func asciiLower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 'a' - 'A'
		}
	}
	return string(b)
}

// wordAt reports the whole word w at lower[i].
func wordAt(lower string, i int, w string) bool {
	if !strings.HasPrefix(lower[i:], w) || (i > 0 && isWordByte(lower[i-1])) {
		return false
	}
	e := i + len(w)
	return e >= len(lower) || !isWordByte(lower[e])
}

// topLevelConjuncts splits a WHERE clause (starting just after the keyword)
// into its top-level AND terms, stopping at the first clause keyword at
// depth 0. The AND of a BETWEEN stays inside its term. ok is false for a
// top-level OR, or unbalanced nesting.
func topLevelConjuncts(clause string) ([]string, bool) {
	var terms []string
	lower := asciiLower(clause)
	var n nesting
	start, end := 0, len(clause)
	betweenOpen := false
	for i := 0; i < len(clause); {
		top := n.depth == 0
		if top && (i == 0 || !isWordByte(lower[i-1])) {
			switch {
			case whereEndWord.MatchString(lower[i:]):
				end = i
				goto done
			case wordAt(lower, i, "or"):
				return nil, false
			case wordAt(lower, i, "between"):
				betweenOpen = true
			case wordAt(lower, i, "and"):
				if betweenOpen {
					betweenOpen = false
				} else {
					terms = append(terms, strings.TrimSpace(clause[start:i]))
					start = i + len("and")
				}
			}
		}
		i += n.step(lower, i)
		if n.depth < 0 {
			return nil, false
		}
	}
done:
	if n.depth != 0 {
		return nil, false
	}
	terms = append(terms, strings.TrimSpace(clause[start:end]))
	return terms, true
}

// hasTopLevelComma reports a comma outside brackets and CASE … END.
func hasTopLevelComma(s string) bool {
	lower := asciiLower(s)
	var n nesting
	for i := 0; i < len(s); {
		if n.depth == 0 && s[i] == ',' {
			return true
		}
		i += n.step(lower, i)
	}
	return false
}

func isWordByte(c byte) bool {
	return c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')
}

// trimOuterParens removes parentheses that enclose the whole term.
func trimOuterParens(s string) string {
	for {
		s = strings.TrimSpace(s)
		if len(s) < 2 || s[0] != '(' || s[len(s)-1] != ')' {
			return s
		}
		depth := 0
		for i := 0; i < len(s); i++ {
			switch s[i] {
			case '(':
				depth++
			case ')':
				depth--
				if depth == 0 && i != len(s)-1 {
					return s // the first paren closes before the end: (a) op (b)
				}
			}
		}
		if depth != 0 {
			return s
		}
		s = s[1 : len(s)-1]
	}
}
