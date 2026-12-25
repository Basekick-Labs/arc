package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strings"
	"time"

	"github.com/basekick-labs/arc/internal/fieldschema"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/basekick-labs/arc/internal/storage"
)

// Bare SQL time keywords in a DELETE's WHERE (pr-ct).
//
// DuckDB binds current_timestamp, current_date, current_time, localtimestamp
// and localtime (bare, or quoted with no qualifier) to a COLUMN of that name
// when the relation has one, and to the value otherwise. A single statement
// over every file of the measurement with union_by_name has the column if any
// file has it, NULL in the files without it. A DELETE is not one statement:
// it counts in chunks, recounts and rewrites each file alone, and a record is
// replayed later onto one file. Each of those reads the keyword by the files
// in front of it, so a file without the column read it as now() and the
// DELETE removed rows the statement would have kept (data loss, every build).
//
// So each keyword is decided once per DELETE, against the measurement's
// columns, and rewritten to a spelling with exactly one meaning, which is
// also what a record stores:
//
//   - no such column: the DELETE's pinned instant, as a literal;
//   - a column: keywordColumnSpelling, a qualified reference that is only
//     ever the column. A file without the column cannot bind it, and
//     bindKeywordColumns gives it the column as a typed NULL there, as the
//     single statement does. It is never a reason to skip a file.

// timeKeywordFamily is the type a pinned keyword is written as.
type timeKeywordFamily int

const (
	keywordTimestampTZ timeKeywordFamily = iota
	keywordTimestamp
	keywordDate
	keywordTime
)

// timeKeywords are the keywords DuckDB reads as a value when no column has
// their name. current_localtimestamp and current_localtime are not among
// them: bare, they are a Binder Error unless a column exists, so they are
// ordinary column names.
var timeKeywords = map[string]timeKeywordFamily{
	"current_timestamp": keywordTimestampTZ,
	"localtimestamp":    keywordTimestamp,
	"current_date":      keywordDate,
	"current_time":      keywordTime,
	"localtime":         keywordTime,
}

// keywordQualifier is the alias DuckDB gives the unaliased read_parquet(...)
// every DELETE statement reads (count, recount, rewrite, cold count, record
// replay), so a reference qualified by it can only be a column.
const keywordQualifier = "read_parquet"

// keywordColumnPrefix starts every keywordColumnSpelling; a clause without it
// needs no column check (bindKeywordColumns).
const keywordColumnPrefix = `COALESCE(` + keywordQualifier + `."`

// keywordColumnSpelling is the column keyword as Arc writes it once it has
// decided the measurement has that column. The typed NULL carries the
// column's type into the text a record stores, so a file without the column
// can be given it as NULL of that type where the clause is replayed; an
// untyped NULL does not bind in `col + INTERVAL 1 HOUR`, date_trunc, epoch
// or extract. typ is at most the column's union type, so on a file that has
// the column the COALESCE returns its value unchanged.
func keywordColumnSpelling(name, typ string) string {
	return keywordColumnPrefix + name + `", CAST(NULL AS ` + typ + `))`
}

// keywordColumnRef finds keywordColumnSpelling in a masked clause; group 1 is
// the quoted name's placeholder.
var keywordColumnRef = regexp.MustCompile(`COALESCE\(read_parquet\.(__IDENT_\d+__), CAST\(NULL AS `)

// timeKeywordToken is one keyword reference in a masked clause.
type timeKeywordToken struct {
	start, end int    // span in the masked clause
	name       string // the keyword, lower-case
	// column: qualified by keywordQualifier (or by the measurement, which
	// unqualifyMeasurement turns into it): always the column.
	column bool
}

// findTimeKeywords returns the keyword references of a masked clause, in
// order: bare or quoted, not called, not qualified by anything but
// keywordQualifier, and not themselves a qualifier.
func findTimeKeywords(masked string, idents map[string]string) []timeKeywordToken {
	var out []timeKeywordToken
	for i := 0; i < len(masked); {
		if !isIdentChar(masked[i]) {
			i++
			continue
		}
		start := i
		for i < len(masked) && isIdentChar(masked[i]) {
			i++
		}
		name := masked[start:i]
		if orig, ok := idents[name]; ok {
			name = orig
		}
		kw := lowerASCII(name)
		if _, ok := timeKeywords[kw]; !ok {
			continue
		}
		if next := skipSQLSpace(masked, i); next < len(masked) && (masked[next] == '(' || masked[next] == '.') {
			continue
		}
		if !precededByDot(masked, start) {
			out = append(out, timeKeywordToken{start: start, end: i, name: kw})
			continue
		}
		dot := start - 1
		for masked[dot] != '.' {
			dot--
		}
		qEnd := dot
		for qEnd > 0 && isSQLSpace(masked[qEnd-1]) {
			qEnd--
		}
		qStart := qEnd
		for qStart > 0 && isIdentChar(masked[qStart-1]) {
			qStart--
		}
		q := masked[qStart:qEnd]
		if orig, ok := idents[q]; ok {
			q = orig
		}
		if strings.EqualFold(q, keywordQualifier) && !precededByDot(masked, qStart) {
			out = append(out, timeKeywordToken{start: qStart, end: i, name: kw, column: true})
		}
	}
	return out
}

func isSQLSpace(c byte) bool { return c == ' ' || c == '\t' || c == '\n' || c == '\r' }

// lowerASCII lower-cases ASCII letters only, as DuckDB folds identifiers.
func lowerASCII(s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'A' && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if c := b[j]; c >= 'A' && c <= 'Z' {
					b[j] = c + ('a' - 'A')
				}
			}
			return string(b)
		}
	}
	return s
}

// timeKeywordNames returns the keywords where references, nil for none.
func timeKeywordNames(where string) map[string]bool {
	masked, masks := sqlutil.MaskStringLiterals(where, sqlutil.HasQuotes(where))
	toks := findTimeKeywords(masked, sqlutil.IdentifierNames(masks))
	if len(toks) == 0 {
		return nil
	}
	out := make(map[string]bool, len(toks))
	for _, t := range toks {
		out[t.name] = true
	}
	return out
}

// timeKeywordVerdict is the decision for one keyword.
type timeKeywordVerdict struct {
	present bool
	typ     string // the column's type, when present
}

// applyTimeKeywords rewrites where's keyword references by verdicts. A
// keyword with no column becomes its literal at now; forWindow writes
// current_timestamp as now() instead, which the window extractor reads at
// now (it reads no literal with an offset). A qualified reference to a column
// the measurement does not have is left a qualified reference, which fails
// to bind as it would in one statement, but not in Arc's spelling, so
// bindKeywordColumns never turns it into a NULL.
func applyTimeKeywords(where string, verdicts map[string]timeKeywordVerdict, now time.Time, forWindow bool) string {
	masked, masks := sqlutil.MaskStringLiterals(where, sqlutil.HasQuotes(where))
	toks := findTimeKeywords(masked, sqlutil.IdentifierNames(masks))
	if len(toks) == 0 {
		return where
	}
	var b strings.Builder
	last := 0
	for _, t := range toks {
		v := verdicts[t.name]
		var rep string
		switch {
		case v.present:
			rep = keywordColumnSpelling(t.name, v.typ)
		case t.column:
			rep = keywordQualifier + "." + t.name
		case forWindow && timeKeywords[t.name] == keywordTimestampTZ:
			rep = "now()"
		default:
			rep = pinnedTimeLiteral(timeKeywords[t.name], now)
		}
		b.WriteString(masked[last:t.start])
		b.WriteString(rep)
		last = t.end
	}
	b.WriteString(masked[last:])
	return sqlutil.UnmaskStringLiterals(b.String(), masks)
}

// pinnedTimeLiteral is now as a literal of family, in UTC (the engine's time
// zone). current_time is TIMETZ in DuckDB; it has been pinned as TIME since
// DELETE records began, and is kept so.
func pinnedTimeLiteral(f timeKeywordFamily, now time.Time) string {
	now = now.UTC()
	switch f {
	case keywordTimestamp:
		return "TIMESTAMP '" + now.Format("2006-01-02 15:04:05.999999") + "'"
	case keywordDate:
		return "DATE '" + now.Format("2006-01-02") + "'"
	case keywordTime:
		return "TIME '" + now.Format("15:04:05.999999") + "'"
	default:
		return "TIMESTAMPTZ '" + now.Format("2006-01-02 15:04:05.999999") + "+00'"
	}
}

// bindKeywordColumns gives the source read the keyword columns it lacks, as
// typed NULLs: every keywordColumnSpelling in where whose column source does
// not have becomes COALESCE(NULL, CAST(NULL AS type)). source is the
// read_parquet(...) expression the statement reads; its columns are read
// from the footers, and only when where holds Arc's spelling. The column
// exists in the measurement (Arc decided so), so this is the column a single
// statement over every file would have read as NULL in these files.
func bindKeywordColumns(ctx context.Context, q coldQueryer, source, where string) (string, error) {
	if !strings.Contains(where, keywordColumnPrefix) {
		return where, nil
	}
	masked, masks := sqlutil.MaskStringLiterals(where, sqlutil.HasQuotes(where))
	idents := sqlutil.IdentifierNames(masks)
	var refs [][]int
	for _, l := range keywordColumnRef.FindAllStringSubmatchIndex(masked, -1) {
		// Lower-case exactly, as Arc writes it: a caller's own copy of the
		// spelling is rewritten at the request (applyTimeKeywords).
		if _, ok := timeKeywords[idents[masked[l[2]:l[3]]]]; ok {
			refs = append(refs, l)
		}
	}
	if len(refs) == 0 {
		return where, nil
	}
	cols, err := sourceColumns(ctx, q, source)
	if err != nil {
		return "", fmt.Errorf("read the columns of the files: %w", err)
	}
	var b strings.Builder
	last := 0
	for _, l := range refs {
		if cols[idents[masked[l[2]:l[3]]]] {
			continue
		}
		ref := l[0] + len("COALESCE(")
		b.WriteString(masked[last:ref])
		b.WriteString("NULL")
		last = l[3]
	}
	if last == 0 {
		return where, nil
	}
	b.WriteString(masked[last:])
	return sqlutil.UnmaskStringLiterals(b.String(), masks), nil
}

// sourceColumns is source's columns, lower-cased (DuckDB binds them ignoring
// case), from DESCRIBE: the footers only.
func sourceColumns(ctx context.Context, q coldQueryer, source string) (map[string]bool, error) {
	rows, err := q.QueryContext(ctx, "SELECT column_name FROM (DESCRIBE SELECT * FROM "+source+")")
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	cols := make(map[string]bool)
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			return nil, err
		}
		cols[lowerASCII(name)] = true
	}
	return cols, rows.Err()
}

// deleteFieldSchema is the field schema registry as a DELETE reads it.
// *fieldschema.Registry.
type deleteFieldSchema interface {
	FreshFields(ctx context.Context, database, measurement string) ([]fieldschema.Field, bool, error)
}

// SetFieldSchema installs the measurement field schema registry: its anchor
// is part of the columns a time keyword is decided against.
func (h *DeleteHandler) SetFieldSchema(r deleteFieldSchema) { h.fieldSchema = r }

// errTimeKeywordUnreadable: the columns a keyword is decided against could
// not all be read. The DELETE is refused (retryable): a guess either way can
// delete rows the statement would keep.
var errTimeKeywordUnreadable = errors.New("could not read the measurement's columns")

// errTimeKeywordType: the column's types cannot be written into the clause
// with one meaning in every file.
var errTimeKeywordType = errors.New("unsupported column type")

// errTimeKeywordUnreachable: allow_unreachable, with a keyword only the
// files' footers can decide: files left unread could hold the column.
var errTimeKeywordUnreachable = errors.New("allow_unreachable cannot be used here")

// timeKeywordHint is how to write the WHERE without the ambiguity.
const timeKeywordHint = "write now() for the current time"

// onKeywordFooterRead, when set (tests), is called with the number of files
// each footer read of the decision covers.
var onKeywordFooterRead func(files int)

// decideTimeKeywords decides, for each keyword in names, whether the
// measurement has a column of that name, after the DELETE's flushes.
//
// A fresh, complete field schema anchor (it carries every field the files
// hold) that has none of the names decides every one absent by itself: no
// footer is read, so nothing a footer read refuses applies, and neither
// does the allow_unreachable refusal. That is the common case: a
// measurement without such a column, and a DELETE that means the time.
//
// Otherwise the columns are the anchor's and the footers of the files the
// DELETE can read, hot and cold: those in window when the anchor is complete,
// every file of the measurement when it is not. Any read that fails refuses
// the DELETE (errTimeKeywordUnreadable).
//
// One connection, held for every query of the decision: a second one asked
// of the pool while it is held waits for ever on a pool of one.
func (h *DeleteHandler) decideTimeKeywords(ctx context.Context, database, measurement string, names map[string]bool, window *deleteWindow, allowUnreachable bool) (map[string]timeKeywordVerdict, error) {
	types := make(map[string][]string)
	complete := false
	if h.fieldSchema != nil {
		fields, ok, err := h.fieldSchema.FreshFields(ctx, database, measurement)
		if err != nil {
			return nil, fmt.Errorf("%w: the field schema anchor: %v", errTimeKeywordUnreadable, err)
		}
		complete = ok
		for _, f := range fields {
			if n := lowerASCII(f.Name); names[n] {
				types[n] = append(types[n], f.Type)
			}
		}
	}
	out := make(map[string]timeKeywordVerdict, len(names))
	if complete && len(types) == 0 {
		for n := range names {
			out[n] = timeKeywordVerdict{}
		}
		return out, nil
	}
	if allowUnreachable {
		return nil, errTimeKeywordUnreachable
	}
	if !complete {
		window = nil
	}
	prefix := database + "/" + measurement + "/"
	listed, err := h.storage.List(ctx, prefix)
	if err != nil {
		return nil, fmt.Errorf("%w: listing files: %v", errTimeKeywordUnreadable, err)
	}
	var paths []string
	for _, p := range listed {
		if !strings.HasSuffix(strings.ToLower(p), ".parquet") || !window.keeps(p) {
			continue
		}
		qp, err := readParquetPath(h.storage, p)
		if err != nil {
			return nil, fmt.Errorf("%w: %s: %v", errTimeKeywordUnreadable, p, err)
		}
		paths = append(paths, qp)
	}
	if tier := h.coldTier; tier != nil && tier.ColdConfigured() {
		backend := tier.ColdBackend()
		if backend == nil {
			return nil, fmt.Errorf("%w: cold storage is enabled but not usable on this node", errTimeKeywordUnreadable)
		}
		lister, ok := backend.(storage.ObjectLister)
		if !ok {
			return nil, fmt.Errorf("%w: the cold storage backend cannot list its objects", errTimeKeywordUnreadable)
		}
		objects, err := lister.ListObjects(ctx, prefix)
		if err != nil {
			return nil, fmt.Errorf("%w: listing cold storage: %v", errTimeKeywordUnreadable, err)
		}
		for _, o := range objects {
			if !strings.HasSuffix(strings.ToLower(o.Path), ".parquet") || !window.keeps(o.Path) {
				continue
			}
			if first, _, _ := strings.Cut(o.Path, "/"); storage.IsReservedRootDir(first) {
				continue
			}
			qp, err := readParquetPath(backend, o.Path)
			if err != nil {
				return nil, fmt.Errorf("%w: cold file %s: %v", errTimeKeywordUnreadable, o.Path, err)
			}
			paths = append(paths, qp)
		}
	}
	var conn *sql.Conn
	defer func() {
		if conn != nil {
			conn.Close()
		}
	}()
	db := func() (*sql.Conn, error) {
		if conn == nil {
			c, release, err := h.countConn(ctx)
			if err != nil {
				return nil, err
			}
			_ = release // conn.Close below discards it the same way
			conn = c
		}
		return conn, nil
	}
	for start := 0; start < len(paths); start += deleteScanChunk {
		chunk := paths[start:min(start+deleteScanChunk, len(paths))]
		c, err := db()
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errTimeKeywordUnreadable, err)
		}
		if onKeywordFooterRead != nil {
			onKeywordFooterRead(len(chunk))
		}
		if err := fileTypes(ctx, c, chunk, names, types); err != nil {
			return nil, fmt.Errorf("%w: reading file footers: %v", errTimeKeywordUnreadable, h.errText(err))
		}
	}
	for n := range names {
		if len(types[n]) == 0 {
			out[n] = timeKeywordVerdict{}
			continue
		}
		c, err := db()
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errTimeKeywordUnreadable, err)
		}
		typ, err := unionType(ctx, c, types[n])
		if err != nil {
			return nil, fmt.Errorf("%w: column %q: %v", errTimeKeywordType, n, err)
		}
		out[n] = timeKeywordVerdict{present: true, typ: typ}
	}
	return out, nil
}

// fileTypes adds the type each of names has in each file of paths to types,
// from the footers (parquet_schema): per file, since a chunk's union would
// hide a narrower type a file holds, the one bindKeywordColumns' COALESCE
// meets there. Only top-level columns count (a struct field of that name is
// not the column); one that is itself nested has no plain type, and is
// recorded as such, so unionType refuses it.
func fileTypes(ctx context.Context, c *sql.Conn, paths []string, names map[string]bool, types map[string][]string) error {
	quoted := make([]string, len(paths))
	for i, p := range paths {
		quoted[i] = sqlutil.QuoteStringLiteral(p)
	}
	rows, err := c.QueryContext(ctx, "SELECT file_name, name, num_children, duckdb_type FROM parquet_schema(["+strings.Join(quoted, ", ")+"])")
	if err != nil {
		return err
	}
	defer rows.Close()
	// Rows come in schema order, depth first, from the root of each file:
	// remaining holds how many children each open level still has.
	var file string
	var remaining []int64
	for rows.Next() {
		var f, name string
		var children sql.NullInt64
		var typ sql.NullString
		if err := rows.Scan(&f, &name, &children, &typ); err != nil {
			return err
		}
		if f != file || len(remaining) == 0 {
			file = f
			remaining = []int64{children.Int64}
			continue
		}
		depth := len(remaining)
		remaining[depth-1]--
		if n := lowerASCII(name); depth == 1 && names[n] {
			t := typ.String
			if !typ.Valid || children.Int64 > 0 {
				t = "NESTED()"
			}
			types[n] = append(types[n], t)
		}
		if children.Int64 > 0 {
			remaining = append(remaining, children.Int64)
		}
		for len(remaining) > 1 && remaining[len(remaining)-1] == 0 {
			remaining = remaining[:len(remaining)-1]
		}
	}
	return rows.Err()
}

// plainTypeName is a type name that can be written into a clause as is:
// words, and at most one parenthesised precision. Nested types are not.
var plainTypeName = regexp.MustCompile(`^[A-Z][A-Z0-9_]*(?: [A-Z][A-Z0-9_]*)*(?:\(\d+(?:, ?\d+)?\))?$`)

// unionType is the type union_by_name gives a column whose files hold it at
// types: UNION ALL BY NAME resolves it the same way (checked for every pair of
// the scalar types Arc writes, on 1.5.6). Written TIMESTAMPTZ / TIMETZ, not
// WITH TIME ZONE: the window extractor reads no range from a clause with
// "with" in it.
//
// Every type a file holds must then bind in COALESCE with it, which is what
// keywordColumnSpelling asks of each file: union_by_name casts VARCHAR and
// TIMESTAMP files into one VARCHAR column, but COALESCE(<a TIMESTAMP>,
// CAST(NULL AS VARCHAR)) is a Binder Error, which would fail the file's
// rewrite and skip it on replay. Such a column is refused. CAST(col AS T)
// instead is not equivalent either: DuckDB 1.5.6 folds CAST(tz AS VARCHAR)
// differently from the union's cast.
func unionType(ctx context.Context, c *sql.Conn, types []string) (string, error) {
	seen := make(map[string]bool, len(types))
	var distinct []string
	for _, t := range types {
		t = strings.ToUpper(strings.TrimSpace(t))
		if !plainTypeName.MatchString(t) {
			return "", fmt.Errorf("%s cannot be written into the clause", t)
		}
		if !seen[t] {
			seen[t] = true
			distinct = append(distinct, t)
		}
	}
	typ := distinct[0]
	if len(distinct) > 1 {
		parts := make([]string, len(distinct))
		for i, t := range distinct {
			parts[i] = "SELECT CAST(NULL AS " + t + ") AS c"
		}
		if err := c.QueryRowContext(ctx, "SELECT column_type FROM (DESCRIBE "+strings.Join(parts, " UNION ALL BY NAME ")+")").Scan(&typ); err != nil {
			return "", err
		}
		typ = strings.ToUpper(typ)
		if !plainTypeName.MatchString(typ) {
			return "", fmt.Errorf("%s cannot be written into the clause", typ)
		}
		for _, t := range distinct {
			var x sql.NullString
			if err := c.QueryRowContext(ctx, "SELECT CAST(COALESCE(CAST(NULL AS "+t+"), CAST(NULL AS "+typ+")) AS VARCHAR)").Scan(&x); err != nil {
				return "", fmt.Errorf("the files hold it as %s, which do not combine with one meaning in every file (%s does not bind with %s); a DELETE naming it bare is refused", strings.Join(distinct, ", "), t, typ)
			}
		}
	}
	switch typ {
	case "TIMESTAMP WITH TIME ZONE":
		typ = "TIMESTAMPTZ"
	case "TIME WITH TIME ZONE":
		typ = "TIMETZ"
	}
	return typ, nil
}

// anyKeywordColumn reports a keyword decided to be a column.
func anyKeywordColumn(verdicts map[string]timeKeywordVerdict) bool {
	for _, v := range verdicts {
		if v.present {
			return true
		}
	}
	return false
}

// keywordColumnGate is the coordinator's view of which nodes can apply a
// DELETE record holding keywordColumnSpelling (*cluster.Coordinator).
type keywordColumnGate interface {
	DeleteKeywordColumnBlockers() []string
}

// keywordColumnBlockers names the nodes that cannot, nil without a
// coordinator that tracks it.
func keywordColumnBlockers(coord any) []string {
	g, ok := coord.(keywordColumnGate)
	if !ok {
		return nil
	}
	return g.DeleteKeywordColumnBlockers()
}

// sortedKeys is m's keys in order, for a message.
func sortedKeys(m map[string]bool) []string {
	out := make([]string, 0, len(m))
	for k := range m {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}
