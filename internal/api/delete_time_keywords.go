package api

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
	"regexp"
	"sort"
	"strconv"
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
// keywordNames maps each keyword to its constant: a name reaches SQL
// (keywordColumnSpelling) only as one of these, never as the text it was read
// as.
var keywordNames = map[string]string{
	"current_timestamp": "current_timestamp",
	"localtimestamp":    "localtimestamp",
	"current_date":      "current_date",
	"current_time":      "current_time",
	"localtime":         "localtime",
}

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
//
// name and typ are re-read through keywordNames and canonicalType, so only
// their constants reach the clause; anything else is a programming error and
// yields a spelling that cannot bind rather than caller text.
func keywordColumnSpelling(name, typ string) string {
	n, okN := keywordNames[name]
	t, okT := canonicalType(typ)
	if !okN || !okT {
		return "NULL::\"<invalid keyword column>\""
	}
	return keywordColumnPrefix + n + `", CAST(NULL AS ` + t + `))`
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
		kw, ok := keywordNames[lowerASCII(name)]
		if !ok {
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

// timeKeywordHint is how to write the WHERE without the ambiguity.
const timeKeywordHint = "write now() for the current time"

// onKeywordFooterRead, when set (tests), is called with the number of files
// each footer read of the decision covers.
var onKeywordFooterRead func(files int)

// decideTimeKeywords decides, for each keyword in names, whether the
// measurement has a column of that name, after the DELETE's flushes.
//
// The columns are the footers of every file of the measurement, hot and cold,
// plus the field schema anchor's. The anchor can add a column; it never
// proves one absent, whatever its completeness flag: completeness is judged
// from the hot listing only (a column only cold files hold is missed), and on
// a local-storage cluster files pulled from peers never reach this node's
// anchor. A keyword decided absent wrongly deletes by the clock rows a single
// statement keeps, so every footer is read. A write of now() avoids all of it.
// Any read that fails refuses the DELETE (errTimeKeywordUnreadable).
//
// One connection, held for every query of the decision: a second one asked
// of the pool while it is held waits for ever on a pool of one.
func (h *DeleteHandler) decideTimeKeywords(ctx context.Context, database, measurement string, names map[string]bool) (map[string]timeKeywordVerdict, error) {
	types := make(map[string][]string)
	if h.fieldSchema != nil {
		fields, _, err := h.fieldSchema.FreshFields(ctx, database, measurement)
		if err != nil {
			return nil, fmt.Errorf("%w: the field schema anchor: %v", errTimeKeywordUnreadable, err)
		}
		for _, f := range fields {
			if n := lowerASCII(f.Name); names[n] {
				typ := f.EngineType
				if typ == "" {
					typ = f.Type
				}
				types[n] = append(types[n], typ)
			}
		}
	}
	out := make(map[string]timeKeywordVerdict, len(names))
	paths, err := h.keywordFiles(ctx, database+"/"+measurement+"/")
	if err != nil {
		return nil, err
	}
	// countConn's release discards the connection: closed instead, it went
	// back to the pool with parquet_metadata_cache off for whoever took it
	// next.
	var conn *sql.Conn
	release := func() {}
	defer func() { release() }()
	db := func() (*sql.Conn, error) {
		if conn == nil {
			c, rel, err := h.countConn(ctx)
			if err != nil {
				return nil, err
			}
			conn, release = c, rel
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

// errTimeKeywordChanged: the measurement's files changed under the
// decision's walk twice running. Retryable.
var errTimeKeywordChanged = errors.New("measurement changed during the delete; retry")

// errListingFailed marks a walk's listing failure: the walk is tried again.
var errListingFailed = errors.New("listing failed")

// keywordFiles lists every file of the measurement, hot then cold, as DuckDB
// paths, for the decision. A walk that sees a directory vanish (a compaction
// can remove the hour directories it has yet to enter after it read their day
// directory, before its output there was listed, hiding both) or that fails to
// list is never read as "fewer files": it is walked again once, and a second
// such walk refuses the DELETE (errTimeKeywordChanged). Hot first: a tier
// move copies to cold before it removes the hot file, so a file moved during
// the walk is in one listing or the other.
func (h *DeleteHandler) keywordFiles(ctx context.Context, prefix string) ([]string, error) {
	paths, err := h.keywordWalk(ctx, prefix)
	if errors.Is(err, errListingFailed) {
		if paths, err = h.keywordWalk(ctx, prefix); errors.Is(err, errListingFailed) {
			return nil, fmt.Errorf("%w (%v)", errTimeKeywordChanged, err)
		}
	}
	return paths, err
}

// keywordHotList is the decision's hot listing; a var so a test can make it
// see the measurement change.
var keywordHotList = func(ctx context.Context, b storage.Backend, prefix string) ([]string, error) {
	return b.List(ctx, prefix)
}

func (h *DeleteHandler) keywordWalk(ctx context.Context, prefix string) ([]string, error) {
	strict := storage.WithStrictListing(ctx)
	listed, err := keywordHotList(strict, h.storage, prefix)
	if err != nil {
		return nil, fmt.Errorf("%w: hot storage: %v", errListingFailed, err)
	}
	var paths []string
	for _, p := range listed {
		if !strings.HasSuffix(strings.ToLower(p), ".parquet") {
			continue
		}
		qp, err := readParquetPath(h.storage, p)
		if err != nil {
			return nil, fmt.Errorf("%w: %s: %v", errTimeKeywordUnreadable, p, err)
		}
		paths = append(paths, qp)
	}
	tier := h.coldTier
	if tier == nil || !tier.ColdConfigured() {
		return paths, nil
	}
	backend := tier.ColdBackend()
	if backend == nil {
		return nil, fmt.Errorf("%w: cold storage is enabled but not usable on this node", errTimeKeywordUnreadable)
	}
	lister, ok := backend.(storage.ObjectLister)
	if !ok {
		return nil, fmt.Errorf("%w: the cold storage backend cannot list its objects", errTimeKeywordUnreadable)
	}
	objects, err := lister.ListObjects(strict, prefix)
	if err != nil {
		return nil, fmt.Errorf("%w: cold storage: %v", errListingFailed, err)
	}
	for _, o := range objects {
		if !strings.HasSuffix(strings.ToLower(o.Path), ".parquet") {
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
	return paths, nil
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

// keywordTypes maps every spelling of a scalar type a file footer
// (parquet_schema's duckdb_type), the anchor (EngineTypeName) or DuckDB's
// DESCRIBE can give for a keyword column to the one constant Arc writes into
// SQL. A type reaches SQL only as one of these constants, never as the text it
// was read as: footers are untrusted input. WITH TIME ZONE is written
// TIMESTAMPTZ / TIMETZ: the window extractor reads no range from a clause
// with "with" in it.
var keywordTypes = map[string]string{
	"BOOLEAN":                  "BOOLEAN",
	"TINYINT":                  "TINYINT",
	"SMALLINT":                 "SMALLINT",
	"INTEGER":                  "INTEGER",
	"BIGINT":                   "BIGINT",
	"HUGEINT":                  "HUGEINT",
	"UTINYINT":                 "UTINYINT",
	"USMALLINT":                "USMALLINT",
	"UINTEGER":                 "UINTEGER",
	"UBIGINT":                  "UBIGINT",
	"UHUGEINT":                 "UHUGEINT",
	"FLOAT":                    "FLOAT",
	"DOUBLE":                   "DOUBLE",
	"VARCHAR":                  "VARCHAR",
	"BLOB":                     "BLOB",
	"DATE":                     "DATE",
	"TIME":                     "TIME",
	"TIMETZ":                   "TIMETZ",
	"TIME WITH TIME ZONE":      "TIMETZ",
	"TIMESTAMP":                "TIMESTAMP",
	"TIMESTAMPTZ":              "TIMESTAMPTZ",
	"TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
	"TIMESTAMP_S":              "TIMESTAMP_S",
	"TIMESTAMP_MS":             "TIMESTAMP_MS",
	"TIMESTAMP_NS":             "TIMESTAMP_NS",
	"INTERVAL":                 "INTERVAL",
	"UUID":                     "UUID",
}

// decimalType is DECIMAL(p,s) exactly as DuckDB writes it, digits only.
var decimalType = regexp.MustCompile(`^DECIMAL\(([0-9]{1,2}),([0-9]{1,2})\)$`)

// canonicalType is t's constant from keywordTypes, or DECIMAL(p,s) re-rendered
// from its parsed, bounds-checked integers. ok is false for anything else:
// nested types, other spellings, and any text that is not exactly a type name.
func canonicalType(t string) (string, bool) {
	t = strings.ToUpper(strings.TrimSpace(t))
	if c, ok := keywordTypes[t]; ok {
		return c, true
	}
	m := decimalType.FindStringSubmatch(t)
	if m == nil {
		return "", false
	}
	p, err1 := strconv.Atoi(m[1])
	sc, err2 := strconv.Atoi(m[2])
	if err1 != nil || err2 != nil || p < 1 || p > 38 || sc < 0 || sc > p {
		return "", false
	}
	return fmt.Sprintf("DECIMAL(%d,%d)", p, sc), true
}

// keywordQueryer is what unionType asks DuckDB through: the decision's one
// connection.
type keywordQueryer interface {
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// unionType is the type union_by_name gives a column whose files hold it at
// types: UNION ALL BY NAME resolves it the same way (checked for every pair of
// the scalar types Arc writes, on 1.5.6). Every type is canonicalType's
// constant before any of it reaches SQL; one outside the table refuses the
// DELETE without a query.
//
// Every type a file holds must then bind in COALESCE with it, which is what
// keywordColumnSpelling asks of each file: union_by_name casts VARCHAR and
// TIMESTAMP files into one VARCHAR column, but COALESCE(<a TIMESTAMP>,
// CAST(NULL AS VARCHAR)) is a Binder Error, which would fail the file's
// rewrite and skip it on replay. Such a column is refused. CAST(col AS T)
// instead is not equivalent either: DuckDB 1.5.6 folds CAST(tz AS VARCHAR)
// differently from the union's cast.
func unionType(ctx context.Context, c keywordQueryer, types []string) (string, error) {
	seen := make(map[string]bool, len(types))
	var distinct []string
	for _, raw := range types {
		t, ok := canonicalType(raw)
		if !ok {
			return "", fmt.Errorf("a type read from the files (%q) cannot be written into the clause", raw)
		}
		if !seen[t] {
			seen[t] = true
			distinct = append(distinct, t)
		}
	}
	if len(distinct) == 0 {
		return "", errors.New("no type")
	}
	typ := distinct[0]
	if len(distinct) > 1 {
		parts := make([]string, len(distinct))
		for i, t := range distinct {
			parts[i] = "SELECT CAST(NULL AS " + t + ") AS c"
		}
		var resolved string
		if err := c.QueryRowContext(ctx, "SELECT column_type FROM (DESCRIBE "+strings.Join(parts, " UNION ALL BY NAME ")+")").Scan(&resolved); err != nil {
			return "", err
		}
		var ok bool
		if typ, ok = canonicalType(resolved); !ok {
			return "", fmt.Errorf("the union of the files' types (%q) cannot be written into the clause", resolved)
		}
		for _, t := range distinct {
			var x sql.NullString
			if err := c.QueryRowContext(ctx, "SELECT CAST(COALESCE(CAST(NULL AS "+t+"), CAST(NULL AS "+typ+")) AS VARCHAR)").Scan(&x); err != nil {
				return "", fmt.Errorf("the files hold it as %s, which do not combine with one meaning in every file (%s does not bind with %s); a DELETE naming it bare is refused", strings.Join(distinct, ", "), t, typ)
			}
		}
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

// keywordColumnBlockers names what keeps such a record from being written:
// empty once the cluster's one-way flag is on. A recorder that cannot say
// is refused: it fails closed.
func keywordColumnBlockers(coord any) []string {
	g, ok := coord.(keywordColumnGate)
	if !ok {
		return []string{"(this coordinator cannot tell whether every node replays it)"}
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
