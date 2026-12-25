package api

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/cluster/raft"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/database"
	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/governance"
	"github.com/basekick-labs/arc/internal/license"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/pruning"
	"github.com/basekick-labs/arc/internal/queryregistry"
	"github.com/basekick-labs/arc/internal/readgate"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/tiering"
	duckdb "github.com/duckdb/duckdb-go/v2"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

// RBACChecker interface for RBAC permission checking
type RBACChecker interface {
	IsRBACEnabled() bool
	CheckPermission(req *auth.PermissionCheckRequest) *auth.PermissionCheckResult
	CheckPermissionsBatch(reqs []*auth.PermissionCheckRequest) []*auth.PermissionCheckResult
	// CanAccessAnythingIn answers "may this caller enumerate inside this
	// database", which is weaker than CheckPermission with "*" and is the
	// only question a listing gate should ask. See its doc comment in
	// internal/auth.
	CanAccessAnythingIn(tokenInfo *auth.TokenInfo, database, permission string) bool
	// HasPermissionAnywhere answers "does this caller hold the permission on
	// anything", the door question for routes whose resources are in the
	// body (#1559). The handler must still check each resource.
	HasPermissionAnywhere(tokenInfo *auth.TokenInfo, permission string) (bool, error)
}

// TableReference represents a database.measurement reference extracted from SQL
type TableReference struct {
	Database    string
	Measurement string
}

// Regex patterns for SHOW commands
var (
	showDatabasesPattern = regexp.MustCompile(`(?i)^\s*SHOW\s+DATABASES\s*;?\s*$`)
	// The database name in `SHOW TABLES FROM <db>` may be quoted ("db", 'db', or
	// `db`). The capture excludes the quotes so the RBAC check and the listing
	// use the real database name. The surrounding quotes are matched
	// independently (RE2 has no backreferences) — that is acceptable here: the
	// goal is to RECOGNIZE the SHOW so it is RBAC-gated, and over-recognizing is
	// safe; only a SHOW that fails to match would slip past the gate. Not a raw
	// string literal because the pattern itself contains a backtick.
	showTablesPattern = regexp.MustCompile("(?i)^\\s*SHOW\\s+(?:TABLES|MEASUREMENTS)(?:\\s+FROM\\s+[\"'`]?([\\w.-]+)[\"'`]?)?\\s*;?\\s*$")
)

// Pre-compiled regex patterns for SQL-to-storage-path conversion
// These are compiled once at package init rather than on every query
// Note: We use 4 separate patterns instead of combined patterns because
// benchmarks showed simpler patterns execute faster despite more passes.
var (
	// Pattern for database.table references (e.g., FROM mydb.mytable)
	patternDBTable = regexp.MustCompile(`(?i)\bFROM\s+([a-zA-Z0-9_]+)\.([a-zA-Z0-9_]+)\b`)
	// Pattern for simple table references (FROM table_name)
	patternSimpleTable = regexp.MustCompile(`(?i)\bFROM\s+([a-zA-Z_][a-zA-Z0-9_]*)\b`)
	// Pattern for database.table in JOIN clauses (e.g., JOIN mydb.mytable)
	// Includes LATERAL JOIN support: "LATERAL JOIN", "JOIN LATERAL", "CROSS JOIN LATERAL"
	//
	// The join modifier (LEFT/RIGHT/ASOF/...) is REQUIRED to be followed by
	// whitespace rather than optional-with-optional-whitespace. Writing it as
	// `(?:MODIFIER)?\s*` makes the whole prefix collapse to "optionally eat
	// whitespace" for a bare JOIN, so the match would start at the space
	// *before* JOIN and replacing the match would delete the separator
	// (`FROM a JOIN x` -> `read_parquet('.../aJOIN/...')`). See #585.
	//
	// The modifier is captured (group 1) so the rewriter can preserve it —
	// emitting a bare "JOIN" would silently demote LEFT/RIGHT/FULL OUTER to an
	// inner join and strip NATURAL/ASOF semantics. See #586.
	patternJoinDBTable = regexp.MustCompile(`(?i)\b((?:(?:LEFT|RIGHT|FULL|INNER|OUTER|CROSS|NATURAL|SEMI|ANTI|ASOF|POSITIONAL)\s+)*(?:LATERAL\s+)?JOIN\s+(?:LATERAL\s+)?)([a-zA-Z0-9_]+)\.([a-zA-Z0-9_]+)\b`)
	// Pattern for simple table in JOIN clauses (JOIN table_name)
	// Includes LATERAL JOIN support: "LATERAL JOIN", "JOIN LATERAL", "CROSS JOIN LATERAL"
	// Group 1 is the join prefix, group 2 the table. See patternJoinDBTable above.
	patternJoinSimpleTable = regexp.MustCompile(`(?i)\b((?:(?:LEFT|RIGHT|FULL|INNER|OUTER|CROSS|NATURAL|SEMI|ANTI|ASOF|POSITIONAL)\s+)*(?:LATERAL\s+)?JOIN\s+(?:LATERAL\s+)?)([a-zA-Z_][a-zA-Z0-9_]*)\b`)
	// Pattern to extract CTE names from WITH clauses
	// Matches: WITH name AS, WITH RECURSIVE name AS, and comma-separated CTEs
	// CTE name extraction. DuckDB allows `WITH foo AS (...)` and
	// `WITH foo(col1, col2) AS (...)` (parenthesized column lists);
	// both forms must be recognised so the table-resolver doesn't
	// treat the CTE name as a real measurement and either (a) try to
	// rewrite `FROM foo` to a non-existent storage path, or (b) leak
	// the CTE name through RBAC as if it were a real table. The
	// optional `(...)` between the name and AS is matched non-greedily
	// to avoid swallowing too much. See review/query-path-criticals C3.
	patternCTENames = regexp.MustCompile(`(?i)\bWITH\s+(?:RECURSIVE\s+)?(\w+)(?:\s*\([^)]*\))?\s+AS\s*\(|,\s*(\w+)(?:\s*\([^)]*\))?\s+AS\s*\(`)

	// skipPrefixes are table name prefixes that should not be converted to storage paths
	skipPrefixes = []string{"read_parquet", "information_schema", "pg_", "duckdb_"}

	// Pattern for time_bucket function calls (2-argument form)
	// Matches: time_bucket(INTERVAL '1 hour', time_column) or time_bucket('1 hour', time_column)
	patternTimeBucket2Args = regexp.MustCompile(`(?i)\btime_bucket\s*\(\s*(?:INTERVAL\s*)?'(\d+)\s*(second|seconds|minute|minutes|hour|hours|day|days|week|weeks|month|months)'\s*,\s*([^,)]+)\)`)

	// Pattern for time_bucket function calls (3-argument form with origin)
	// Matches: time_bucket(INTERVAL '1 hour', time_column, TIMESTAMP '2024-01-01')
	patternTimeBucket3Args = regexp.MustCompile(`(?i)\btime_bucket\s*\(\s*(?:INTERVAL\s*)?'(\d+)\s*(second|seconds|minute|minutes|hour|hours|day|days|week|weeks|month|months)'\s*,\s*([^,]+)\s*,\s*(?:TIMESTAMP\s*)?'([^']+)'\s*\)`)

	// Pattern for date_trunc function calls
	// Matches: date_trunc('hour', time_column) or date_trunc('day', column_expr)
	patternDateTrunc = regexp.MustCompile(`(?i)\bdate_trunc\s*\(\s*'(second|minute|hour|day|week|month)'\s*,\s*([^)]+)\)`)

	// Pattern for extracting LIMIT clause value for result pre-allocation
	patternLimit = regexp.MustCompile(`(?i)\bLIMIT\s+(\d+)\b`)
)

// arrowJSONQueryFunc is set by query_arrow_json.go init() when compiled with duckdb_arrow tag.
// It executes a query via DuckDB's native Arrow API and streams the JSON response.
// Returns (rowCount, handled). If handled is false, the caller falls back to database/sql.
var arrowJSONQueryFunc func(h *QueryHandler, c *fiber.Ctx, ctx context.Context, cancel context.CancelFunc, convertedSQL string, profileMode bool, governanceMaxRows int, start time.Time, timestamp string, onComplete func(int), onFail func(string), onTimeout func()) (int, bool)

// queryGovernanceLicensed reports whether the Enterprise query-governance
// gate is open for this handler. Package-level indirection (same seam style
// as arrowJSONQueryFunc) because license.Client carries no injectable
// license, so handler tests could otherwise never exercise the licensed
// path of enforceQueryGovernance.
var queryGovernanceLicensed = func(h *QueryHandler) bool {
	return h.governanceManager != nil && h.licenseClient != nil && h.licenseClient.CanUseQueryGovernance()
}

// arrowMsgPackQueryFunc is set by query_msgpack.go init() when compiled with duckdb_arrow tag.
// It executes a query via DuckDB's native Arrow API and streams a MessagePack response.
// Returns (rowCount, handled). If handled is false, the caller MUST treat the request as
// unsupported and return 501 — the msgpack endpoint has no database/sql fallback because
// the Arrow path is the entire reason for its existence.
var arrowMsgPackQueryFunc func(h *QueryHandler, c *fiber.Ctx, ctx context.Context, cancel context.CancelFunc, convertedSQL string, profileMode bool, governanceMaxRows int, start time.Time, timestamp string, onComplete func(int), onFail func(string), onTimeout func()) (int, bool)

// errClientDisconnected is wrapped into streamErr by the streaming query
// handlers when bufio.Writer.Write or Flush fails mid-stream — the canonical
// signal in fasthttp's streaming model that the underlying TCP connection
// has been closed by the client. Callers use errors.Is to disambiguate
// client-side disconnect (operational noise, log at Warn) from server-side
// stream failures (genuine bug, log at Error).
var errClientDisconnected = errors.New("client disconnected mid-stream")

// isClientError reports whether err originated from the client side — either
// the connection was closed mid-stream, the request's deadline elapsed, or
// the request context was cancelled. These are expected operational events
// and should be logged at Warn, not Error.
func isClientError(err error) bool {
	return errors.Is(err, errClientDisconnected) ||
		errors.Is(err, context.DeadlineExceeded) ||
		errors.Is(err, context.Canceled)
}

// streamErrEvent picks the right zerolog level for a stream-truncation
// error: Warn for client-side events, Error for server-side failures.
func (h *QueryHandler) streamErrEvent(err error) *zerolog.Event {
	// A file removed while the engine read it is the data changing under the
	// query, not a server fault; the router has already logged its path (#1357).
	if _, vanished := vanishedEnginePath(err); vanished || isClientError(err) {
		return h.logger.Warn()
	}
	return h.logger.Error()
}

// isIdentChar returns true if c is a valid SQL identifier character (a-z, A-Z, 0-9, _)
func isIdentChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') ||
		(c >= '0' && c <= '9') || c == '_'
}

// hasCrossDatabaseSyntax checks if SQL contains db.table patterns without using regex.
// This is faster than regex-based detection for simple pattern matching.
// Used to reject queries that use db.table syntax when x-arc-database header is set.
func hasCrossDatabaseSyntax(sql string) bool {
	// Normalise before scanning, matching checkQueryPermissions /
	// convertSQLToStoragePaths exactly:
	//   - mask string literals so a db.table inside a literal isn't scanned;
	//   - mask FROM inside function bodies so `EXTRACT(EPOCH FROM t.ts)` isn't
	//     misread as a cross-database `t.ts` reference (false 400 on a legit
	//     query whose `t` is just a table alias);
	//   - strip comments so a db.table hidden in a comment can't bypass the scan
	//     (e.g. `FROM /* x */ otherdb.cpu`).
	features := scanSQLFeatures(sql)
	sql, _ = sqlutil.MaskStringLiterals(sql, features.hasQuotes)
	sql, _ = sqlutil.MaskFromKeywordsInFunctionBodies(sql)
	sql = stripSQLComments(sql, features.hasDashComment || features.hasBlockComment)

	sqlLower := strings.ToLower(sql)

	// Check for "FROM identifier.identifier" or "JOIN identifier.identifier" patterns.
	// Search for the bare keyword and verify it's followed by whitespace (not part of
	// a longer identifier like "fromage"), then scan past any whitespace before
	// checking for the db.table dot pattern.
	for _, keyword := range []string{"from", "join"} {
		pos := 0
		for {
			idx := strings.Index(sqlLower[pos:], keyword)
			if idx < 0 {
				break
			}
			idx += pos + len(keyword)
			pos = idx

			// All indexing below uses sqlLower, since idx is derived from
			// strings.Index(sqlLower, ...). Indexing the original sql with this
			// offset would be incorrect (and could panic) when ToLower changes
			// the byte length on non-ASCII input. The patterns we match (ASCII
			// whitespace, identifier chars, '.') are unaffected by lowercasing.

			// Verify keyword boundary on both sides: the preceding char must not
			// be an identifier char (else this is a suffix like "select_from"),
			// and the next char must be whitespace or end-of-string (else this is
			// a prefix like "fromage"/"joiner").
			startOfKeyword := idx - len(keyword)
			if startOfKeyword > 0 && isIdentChar(sqlLower[startOfKeyword-1]) {
				continue
			}
			if idx < len(sqlLower) && !isWhitespace(sqlLower[idx]) {
				continue
			}

			// Skip whitespace after keyword (spaces, tabs, newlines)
			for idx < len(sqlLower) && isWhitespace(sqlLower[idx]) {
				idx++
			}

			// Find first identifier (database name)
			start := idx
			for idx < len(sqlLower) && isIdentChar(sqlLower[idx]) {
				idx++
			}
			if idx == start || idx >= len(sqlLower) {
				continue
			}

			// Check for dot followed by another identifier (table name)
			if sqlLower[idx] == '.' && idx+1 < len(sqlLower) && isIdentChar(sqlLower[idx+1]) {
				return true
			}
		}
	}

	// A qualified name continuing the FROM list after a cross-join comma
	// (`FROM cpu, otherdb.mem`) is cross-database syntax too; the keyword scan
	// above never reaches it (#978). Scanned on the same normalised form, so
	// a comma inside a literal or a comment cannot introduce one.
	for _, ref := range findCommaJoinRefs(sql) {
		if ref.db != "" {
			return true
		}
	}
	return false
}

// isWhitespace returns true if b is a whitespace byte.
func isWhitespace(b byte) bool {
	return b == ' ' || b == '\t' || b == '\n' || b == '\r'
}

// isFunctionCallAt reports whether the identifier ending at index `pos` is a
// function call — i.e. the next non-whitespace byte is '('. SQL permits
// whitespace between a function name and its opening paren (`generate_series
// (1, 10)`), so a bare `sql[pos] == '('` check misses the spaced form and
// would extract the function name as a spurious table reference.
func isFunctionCallAt(sql string, pos int) bool {
	for pos < len(sql) && isWhitespace(sql[pos]) {
		pos++
	}
	return pos < len(sql) && sql[pos] == '('
}

// backticksToDoubleQuotes maps every backtick to a double quote. Only
// normalizeSQLForShow uses it, for a SHOW TABLES FROM with a backtick-quoted
// name, which Arc answers itself and DuckDB never sees.
//
// SECURITY: never use it on SQL that DuckDB will run, or to normalise SQL for
// a validator. DuckDB does not quote identifiers with backticks: an unquoted
// backtick is an operator character, and a backtick-quoted column fails to
// bind. The mapping also rewrites a backtick that sits inside a "…"
// identifier or a '…' literal, which moves where the masker thinks quoted text
// ends, so the validator and DuckDB disagree about the statement (#1480). The validators refuse unquoted
// backticks instead (hasUnquotedBacktick) and mask the SQL as written.
func backticksToDoubleQuotes(sql string) string {
	if !strings.ContainsRune(sql, '`') {
		return sql
	}
	return strings.ReplaceAll(sql, "`", "\"")
}

// normalizeSQLForShow prepares SQL for matching against the anchored SHOW
// patterns. It masks string literals BEFORE stripping comments, then unmasks —
// so a comment marker inside a quoted identifier (e.g. SHOW TABLES FROM
// "my--db" or `my--db`) is not mistaken for a real comment and truncated.
// Stripping comments on raw SQL first would turn that query into
// `SHOW TABLES FROM "my`, causing the gate to authorise database `my` while
// DuckDB executes against `my--db` — an RBAC bypass. Backticks are mapped to
// double quotes first so backtick-quoted names are masked too (MaskStringLiterals
// only knows ' and "). The captured database name excludes the surrounding
// quotes, so the quote-character swap does not change the resolved db.
//
// The output is used only to match the SHOW patterns (#1480). A query this
// mapping makes look like a SHOW still passes every check in
// ValidateSQLRequest on its unmapped text, and a routed SHOW is answered by
// Arc, never by DuckDB.
func normalizeSQLForShow(sql string) string {
	sql = backticksToDoubleQuotes(sql)
	features := scanSQLFeatures(sql)
	masked, masks := sqlutil.MaskStringLiterals(sql, features.hasQuotes)
	stripped := stripSQLComments(masked, features.hasDashComment || features.hasBlockComment)
	return strings.TrimSpace(sqlutil.UnmaskStringLiterals(stripped, masks))
}

// errUnquotedBacktick is the reason the validators give for an unquoted
// backtick (hasUnquotedBacktick).
const errUnquotedBacktick = "backticks are not identifier quotes in DuckDB; quote identifiers with double quotes (\"name\")"

// errUnicodeSpaceInCode refuses a Unicode space (a no-break space, say) left
// outside every literal and comment after canonicalising: there DuckDB's
// space-replacing pass and its lexer disagree, or the pass did not reach it
// (the last two bytes). The message names the fix.
const errUnicodeSpaceInCode = "Unicode space characters (such as a no-break space) are only allowed inside string literals and comments here; replace them with ASCII spaces"

// errReservedPlaceholder refuses caller SQL that spells a placeholder the
// SQL maskers generate, outside a string literal or quoted identifier
// (sqlutil.HasCallerPlaceholder).
const errReservedPlaceholder = "SQL must not contain the reserved sequences __STR_, __IDENT_ or __FROM_MASK_ outside a string literal or quoted identifier"

// hasUnquotedBacktick reports whether sql has a backtick outside a string
// literal, a quoted identifier, a dollar-quoted string or a comment.
//
// DuckDB never reads a backtick as an identifier quote; outside quoted text it
// is an operator character, so a query carrying one does not run anyway. The
// validators refuse it up front, so that they never have to guess how DuckDB
// will tokenise it (#1480).
func hasUnquotedBacktick(sql string) bool {
	if !strings.ContainsRune(sql, '`') {
		return false
	}
	features := scanSQLFeatures(sql)
	masked, _ := sqlutil.MaskStringLiterals(sql, features.hasQuotes)
	masked = stripSQLComments(masked, features.hasDashComment || features.hasBlockComment)
	return strings.ContainsRune(masked, '`')
}

// isArcAnsweredShow reports whether sql is a SHOW DATABASES or SHOW TABLES
// command, which the query handlers answer themselves.
func isArcAnsweredShow(sql string) bool {
	s := normalizeSQLForShow(sql)
	return showDatabasesPattern.MatchString(s) || showTablesPattern.MatchString(s)
}

// isSingleTableQuery returns true if query has exactly one FROM naming a
// single table and no JOINs. These queries can use a faster transformation path.
func isSingleTableQuery(sqlLower string) bool {
	fromCount := countSQLTokenStart(sqlLower, "from ")
	if fromCount != 1 {
		return false
	}
	// Check for any JOIN type. Matched as a word, not as " join ": the keyword
	// routinely starts a line (`FROM a\nJOIN b`), and the space-delimited
	// check let that shape onto the fast path, which rewrote only the FROM
	// table (#978).
	if containsSQLWord(sqlLower, "join") {
		return false
	}
	// Check for subquery (FROM followed by parenthesis)
	idx := indexSQLTokenStart(sqlLower, "from ")
	if idx >= 0 {
		rest := strings.TrimLeft(sqlLower[idx+5:], " \t\n")
		if len(rest) > 0 && rest[0] == '(' {
			return false
		}
		// A comma cross-join (`FROM a x, b y`) has one FROM and no JOIN
		// keyword yet names two tables; the fast path rewrites only the
		// first, so it must take the full rewriter (#978).
		if fromTableListContinues(sqlLower, idx+5) {
			return false
		}
	}
	return true
}

// Pools for reusing scan buffers to reduce allocations in row fetching.
// Each query reuses buffers from these pools instead of allocating new slices per row.
var (
	// scanBufferPool holds reusable scanBuffer instances
	scanBufferPool = sync.Pool{
		New: func() interface{} {
			return &scanBuffer{
				values:    make([]interface{}, 0, 32),
				valuePtrs: make([]interface{}, 0, 32),
			}
		},
	}
)

// scanBuffer holds reusable slices for row scanning
type scanBuffer struct {
	values    []interface{}
	valuePtrs []interface{}
}

// reset prepares the buffer for reuse with a specific column count
func (b *scanBuffer) reset(numCols int) {
	// Ensure capacity
	if cap(b.values) < numCols {
		b.values = make([]interface{}, numCols)
		b.valuePtrs = make([]interface{}, numCols)
	} else {
		b.values = b.values[:numCols]
		b.valuePtrs = b.valuePtrs[:numCols]
	}
	// Set up pointers
	for i := range b.values {
		b.values[i] = nil // Clear previous values
		b.valuePtrs[i] = &b.values[i]
	}
}

// extractLimit extracts the LIMIT value from SQL for result pre-allocation.
// Returns defaultLimit if no LIMIT clause is found.
func extractLimit(sql string, defaultLimit int) int {
	if match := patternLimit.FindStringSubmatch(sql); match != nil {
		if limit, err := strconv.Atoi(match[1]); err == nil && limit > 0 {
			// Cap at 100k to avoid excessive pre-allocation
			if limit > 100000 {
				return 100000
			}
			return limit
		}
	}
	return defaultLimit
}

// extractCTENames extracts CTE names from a SQL query's WITH clause.
// Returns a set of lowercase CTE names for efficient lookup.
func extractCTENames(sql string) map[string]bool {
	// The WITH predicate lives HERE, not at the call sites, because
	// patternCTENames has a second alternative (`, name AS (`) with no WITH
	// anchor: a multi-definition WINDOW clause matches it. The RBAC extractor
	// called this unconditionally while every rewriter gated it on a WITH
	// keyword, so `SELECT * FROM secret WINDOW w AS (), secret AS ()` was a
	// CTE to the permission check (zero refs -> allowed outright) and a real
	// measurement to the rewriter. One predicate, one place, every caller.
	//
	// Returning nil is safe for every caller: the only writes to the returned
	// map are below, and a read from a nil map yields false.
	if !containsSQLWord(strings.ToLower(sql), "with") {
		return nil
	}
	cteNames := make(map[string]bool)
	matches := patternCTENames.FindAllStringSubmatch(sql, -1)
	for _, match := range matches {
		// match[1] is from "WITH name AS" or "WITH RECURSIVE name AS"
		// match[2] is from ", name AS"
		if match[1] != "" {
			cteNames[strings.ToLower(match[1])] = true
		}
		if match[2] != "" {
			cteNames[strings.ToLower(match[2])] = true
		}
	}
	return cteNames
}

// replaceMatchesOutsideSpans rewrites each match of re whose start is outside
// every string-literal and comment span of sql, using fn; a match that begins
// inside such a span is left unchanged, so these text rewrites never alter the
// content of a literal or comment and the SQL keeps the structure
// ValidateSQLRequest approved (#1488). parts[0] is the whole match; fn returns
// the replacement, or parts[0] to decline. Spans and match offsets are both
// taken from this same sql, so they line up.
func replaceMatchesOutsideSpans(sql string, re *regexp.Regexp, fn func(parts []string) string) string {
	return replaceMatchesOutsideSpansIdx(sql, re, func(parts []string, _ []int, _ []sqlutil.Span) string {
		return fn(parts)
	})
}

// replaceMatchesOutsideSpansIdx is replaceMatchesOutsideSpans with the match's
// submatch indices (m, as FindAllStringSubmatchIndex returns) and the sql's
// protected spans handed to fn, for a rewrite that moves text and must check
// that no literal or comment straddles a group boundary.
func replaceMatchesOutsideSpansIdx(sql string, re *regexp.Regexp, fn func(parts []string, m []int, spans []sqlutil.Span) string) string {
	matches := re.FindAllStringSubmatchIndex(sql, -1)
	if len(matches) == 0 {
		return sql
	}
	spans := sqlutil.ProtectedSpans(sql)
	var b strings.Builder
	b.Grow(len(sql))
	last := 0
	for _, m := range matches {
		if sqlutil.InProtectedSpan(spans, m[0]) {
			continue
		}
		parts := make([]string, len(m)/2)
		for i := range parts {
			if m[2*i] >= 0 {
				parts[i] = sql[m[2*i]:m[2*i+1]]
			}
		}
		b.WriteString(sql[last:m[0]])
		b.WriteString(fn(parts, m, spans))
		last = m[1]
	}
	b.WriteString(sql[last:])
	return b.String()
}

// spanStraddles reports whether any span strictly contains pos (s.Start < pos
// < s.End): a literal or comment is cut at pos. A boundary that only touches a
// span edge is not a straddle. Reordering text across a straddle would change
// where that literal or comment ends.
func spanStraddles(spans []sqlutil.Span, pos int) bool {
	for _, s := range spans {
		if pos <= s.Start {
			return false
		}
		if pos < s.End {
			return true
		}
	}
	return false
}

// rewriteTimeBucket converts time_bucket() to epoch-based arithmetic.
// All intervals are converted to epoch-based arithmetic for consistent ~2.5x performance improvement.
// Handles both 2-arg and 3-arg (with origin) forms.
func rewriteTimeBucket(sql string) string {
	// Fast path: skip regex if keyword not present (avoids 16 allocs, 41KB per call)
	if !strings.Contains(strings.ToLower(sql), "time_bucket") {
		return sql
	}

	// First handle 3-argument form (with origin) - must come first to avoid partial matches
	sql = replaceMatchesOutsideSpans(sql, patternTimeBucket3Args, func(parts []string) string {
		match := parts[0]
		if len(parts) < 5 {
			return match
		}

		amount := parts[1]
		unit := strings.ToLower(strings.TrimSuffix(parts[2], "s"))
		column := strings.TrimSpace(parts[3])
		origin := parts[4] // e.g., "2024-01-01 00:30:00"

		// Paren-blind guard (#535): if the column arg contains parentheses the
		// regex capture may be truncated at the wrong ')'. Leave the call
		// unrewritten so DuckDB handles it natively.
		if strings.Contains(column, "(") {
			return match
		}
		// The column is emitted twice (epochBucket); if it carries a quote or
		// comment marker, duplicating it would change the statement's literal/
		// comment structure. Leave such a call unrewritten so DuckDB parses it
		// exactly as the validator read it (#1488).
		if !sqlutil.IsMaskerClean(column) {
			return match
		}

		// Parse origin timestamp
		originTime, err := parseTimeBucketOrigin(origin)
		if err != nil {
			return match // Keep original if can't parse origin
		}

		// Calculate interval in seconds
		seconds := intervalToSeconds(amount, unit)
		if seconds == 0 {
			return match // Keep original for months or invalid units
		}

		// Microseconds: an origin with a fractional second keeps it.
		return epochBucket(column, seconds, originTime.UnixMicro())
	})

	// Then handle 2-argument form (no origin)
	sql = replaceMatchesOutsideSpans(sql, patternTimeBucket2Args, func(parts []string) string {
		match := parts[0]
		if len(parts) < 4 {
			return match
		}

		amount := parts[1]
		unit := strings.ToLower(strings.TrimSuffix(parts[2], "s"))
		column := strings.TrimSpace(parts[3])

		// Paren-blind guard (#535): see the 3-arg form above. If the column arg
		// contains parentheses the capture may be truncated; leave it for DuckDB.
		if strings.Contains(column, "(") {
			return match
		}
		// See the 3-arg form: a quote/comment marker in the column would
		// desync the statement when duplicated (#1488).
		if !sqlutil.IsMaskerClean(column) {
			return match
		}

		// Use epoch-based arithmetic for all intervals (2.5x faster than date_trunc)
		seconds := intervalToSeconds(amount, unit)
		if seconds == 0 {
			return match // Keep original for months (variable length)
		}

		return epochBucket(column, seconds, defaultBucketOriginUs)
	})

	return sql
}

// defaultBucketOriginUs is DuckDB's default time_bucket origin, 2000-01-03
// 00:00:00 UTC (a Monday), in epoch microseconds. Buckets line up on it, not
// on 1970-01-01 (a Thursday), so weeks and widths such as 2 days or 7 hours
// start where DuckDB's do, and date_trunc('week') is the ISO week (#1352).
const defaultBucketOriginUs = 946857600 * 1_000_000

// epochBucket is the epoch-arithmetic form of time_bucket: the start of the
// bucket of width seconds, aligned on originUs, that holds column.
//
// Integer microseconds throughout, with floor division: DuckDB's // truncates
// toward zero, so a negative offset (a row before the origin) steps down one
// more bucket when it has a remainder. The earlier form cast epoch() (a
// DOUBLE) to BIGINT, which rounds, and put the last half second of every
// bucket in the next one; a double quotient is also only exact within about
// 272 years of the origin. This is exact for every timestamp (#1352).
func epochBucket(column string, seconds int, originUs int64) string {
	n := int64(seconds) * 1_000_000
	d := fmt.Sprintf("(epoch_us(%s) - %d)", column, originUs)
	return fmt.Sprintf("make_timestamptz(%d + (%s // %d - CASE WHEN %s %% %d < 0 THEN 1 ELSE 0 END) * %d)", originUs, d, n, d, n, n)
}

// rewriteDateTrunc converts date_trunc() to epoch-based arithmetic for 2.5x performance improvement.
// Handles: date_trunc('hour', time), date_trunc('day', time), etc.
// Months are not converted because they have variable length.
func rewriteDateTrunc(sql string) string {
	// Fast path: skip regex if keyword not present (avoids 5 allocs, 2.3KB per call)
	if !strings.Contains(strings.ToLower(sql), "date_trunc") {
		return sql
	}

	return replaceMatchesOutsideSpans(sql, patternDateTrunc, func(parts []string) string {
		match := parts[0]
		if len(parts) < 3 {
			return match
		}

		unit := strings.ToLower(parts[1])
		column := strings.TrimSpace(parts[2])

		// Paren-blind guard (#535): the column capture uses [^)]+, which stops
		// at the FIRST ')' rather than the matching one. When the column arg
		// itself contains parentheses — coalesce(time, a), (time), CAST(...),
		// nested calls — the capture is truncated and splicing the epoch
		// arithmetic onto it would corrupt the query (e.g. coalesce(time, a)
		// captured as "coalesce(time, a" puts the subtraction inside
		// coalesce's argument list, producing a binder error on SQL DuckDB
		// would have run fine). Detect a '(' in the captured
		// column and leave the call unrewritten — DuckDB runs date_trunc()
		// natively (correct, just without the epoch optimization).
		if strings.Contains(column, "(") {
			return match
		}
		// A quote/comment marker in the column would desync the statement when
		// the column is duplicated by epochBucket (#1488).
		if !sqlutil.IsMaskerClean(column) {
			return match
		}

		// Get interval in seconds
		seconds := intervalToSeconds("1", unit)
		if seconds == 0 {
			return match // Keep original for months (variable length)
		}

		// Epoch arithmetic on DuckDB's default origin: a Monday, so 'week'
		// truncates to the ISO week like date_trunc does.
		return epochBucket(column, seconds, defaultBucketOriginUs)
	})
}

// intervalToSeconds converts an interval amount and unit to seconds.
// Returns 0 for variable-length intervals (months) or invalid units.
func intervalToSeconds(amount, unit string) int {
	n, err := strconv.Atoi(amount)
	if err != nil {
		return 0
	}

	switch unit {
	case "second":
		return n
	case "minute":
		return n * 60
	case "hour":
		return n * 3600
	case "day":
		return n * 86400
	case "week":
		return n * 604800
	default:
		return 0 // months have variable length
	}
}

// parseTimeBucketOrigin parses common timestamp formats used in time_bucket origin parameter.
func parseTimeBucketOrigin(s string) (time.Time, error) {
	formats := []string{
		"2006-01-02 15:04:05",
		"2006-01-02T15:04:05",
		"2006-01-02 15:04:05Z",
		"2006-01-02T15:04:05Z",
		"2006-01-02",
	}
	for _, f := range formats {
		if t, err := time.Parse(f, s); err == nil {
			return t, nil
		}
	}
	return time.Time{}, fmt.Errorf("cannot parse timestamp: %s", s)
}

// sqlFeatures contains flags for what features are present in a SQL string
type sqlFeatures struct {
	hasQuotes       bool // single or double quotes
	hasDashComment  bool // -- comment
	hasBlockComment bool // /* comment */
}

// scanSQLFeatures scans SQL once to detect presence of quotes and comments.
// This avoids multiple strings.Contains calls.
func scanSQLFeatures(sql string) sqlFeatures {
	var f sqlFeatures
	for i := 0; i < len(sql); i++ {
		ch := sql[i]
		// `$` is treated as a quote opener: a dollar-quoted string ($tag$…$tag$)
		// contains no ' or ", so gating masking on those alone left the construct
		// unmasked and a replacement scan visible to DuckDB but not to the
		// table-position scanner (GHSA-wmjj-g8xc-6hwr).
		if ch == '\'' || ch == '"' || ch == '$' {
			f.hasQuotes = true
		} else if ch == '-' && i+1 < len(sql) && sql[i+1] == '-' {
			f.hasDashComment = true
		} else if ch == '/' && i+1 < len(sql) && sql[i+1] == '*' {
			f.hasBlockComment = true
		}
		// Early exit if we found everything
		if f.hasQuotes && f.hasDashComment && f.hasBlockComment {
			break
		}
	}
	return f
}

// stripSQLComments removes SQL comments from the query.
// Handles: -- single line comments and /* multi-line comments */
// This must be called AFTER string masking to avoid stripping comments inside strings.
func stripSQLComments(sql string, hasComments bool) string {
	// Fast path: if no comment markers, return original string (avoids allocation)
	if !hasComments {
		return sql
	}

	var result strings.Builder
	result.Grow(len(sql))

	i := 0
	for i < len(sql) {
		// Check for single-line comment (--)
		if i+1 < len(sql) && sql[i] == '-' && sql[i+1] == '-' {
			// Skip until end of line or end of string. DuckDB ends a line
			// comment at a carriage return as well as a newline: ending it
			// only at `\n` hid `--x\r; CREATE ...` from every gate.
			for i < len(sql) && sql[i] != '\n' && sql[i] != '\r' {
				i++
			}
			// Keep the line break if present
			if i < len(sql) {
				result.WriteByte(sql[i])
				i++
			}
			continue
		}

		// Check for multi-line comment (/* ... */)
		if i+1 < len(sql) && sql[i] == '/' && sql[i+1] == '*' {
			i += 2 // Skip /*
			// Skip until closing */
			for i+1 < len(sql) {
				if sql[i] == '*' && sql[i+1] == '/' {
					i += 2 // Skip */
					break
				}
				i++
			}
			// If we reached end without finding */, skip remaining
			if i+1 >= len(sql) {
				i = len(sql)
			}
			// Add a space to prevent token concatenation
			result.WriteByte(' ')
			continue
		}

		result.WriteByte(sql[i])
		i++
	}

	return result.String()
}

// QueryHandler handles SQL query endpoints
type QueryHandler struct {
	// lifetime is the context read requests run on (SetLifetime); nil
	// leaves them on Fiber's background context.
	lifetime context.Context
	// fresh serves x-arc-freshness (SetFreshFlush); nil: the feature off.
	fresh *freshFlush
	// warehouse names the Iceberg warehouse's directories in the storage
	// root, which the listings leave out (#1626); nil with Iceberg off.
	warehouse WarehouseDirs
	db        *database.DuckDB
	storage   storage.Backend
	pruner    *pruning.PartitionPruner
	// requestClock is where a request's pinned now() comes from (requestNow);
	// nil is the wall clock. A test seam.
	requestClock func() time.Time
	fieldSchema  *fieldschema.Registry // nil or disabled: SQL is built exactly as before #914
	// tierView replaces tieringManager's view in buildMultiTierReadParquet
	// (tests: a tiering.Manager needs a license).
	tierView         multiTierView
	coldGuard        coldTierGuard // test seam; nil = the tiering manager
	emptyRangeAnchor bool          // #928: answer a proven-empty range from a complete anchor alone
	queryCache       *database.QueryCache
	// openCompactions lists compaction jobs whose output and inputs can both
	// be in storage (compaction.OpenJobs); nil without a compaction manager.
	openCompactions OpenCompactions
	// reads counts the reads in flight on this handler's routes, on Flight
	// SQL (which goes through them) and on the continuous queries that share
	// it (Reads). Never nil after NewQueryHandler.
	reads *readgate.Gate
	// vanishedInvalidatedAt rate-limits the cache wipe after a partition
	// removed mid-query (UnixNano; see invalidateAfterVanished).
	vanishedInvalidatedAt atomic.Int64
	// vanishedHTTPClearedAt rate-limits the HTTP cache clear after an object
	// removed mid-query, separately, so a local vanish cannot use up the
	// slot a remote one needs (UnixNano).
	vanishedHTTPClearedAt atomic.Int64
	// clearHTTPCache drops cache_httpfs's listings and blocks; nil means
	// h.db.ClearHTTPCache (tests replace it).
	clearHTTPCache          func()
	logger                  zerolog.Logger
	authManager             *auth.AuthManager
	rbacManager             RBACChecker
	debugEnabled            bool          // Cached check for debug logging to avoid repeated level checks
	queryTimeout            time.Duration // Query timeout (0 = no timeout)
	disableClientDisconnect bool
	slowQueryThreshold      time.Duration // Slow query WARN threshold (0 = disabled)

	// Cluster routing support
	router *cluster.Router

	// Cluster catch-up gating (#392). nil/false in OSS / standalone — gate is
	// a no-op. The interface keeps the gate testable without a real
	// coordinator stack.
	coordinator        replicationReadiness
	queryGateOnCatchup bool

	// databaseRegistry: the cluster database registry SHOW DATABASES lists
	// (#1988); nil off a cluster.
	databaseRegistry showDatabasesRegistry

	// coldMark: the cluster's cold mark (#1552), nil off a cluster;
	// coldMarkState caches its trust check and coalesces read barriers.
	// See query_cold_mark.go.
	coldMark      clusterColdMark
	coldMarkState coldMarkState

	// gate503LogLastNano rate-limits the "gate fired" Warn to at most one per
	// second under sustained 503 storms. Without sampling a high-RPS catch-up
	// would flood operator logs.
	gate503LogLastNano atomic.Int64
	// gate503Total counts every gated 503 since startup. Exposed via the
	// query handler's Stats endpoint and as a Prometheus counter so operators
	// can alert on a non-zero rate without inferring from HTTP error logs.
	gate503Total atomic.Int64
	// readLease503Total counts reads refused while this node held no read
	// lease (refuseRead); readLease503LogLastNano samples its log line.
	readLease503Total       atomic.Int64
	readLease503LogLastNano atomic.Int64

	// Tiering support for multi-tier query routing (hot/cold)
	tieringManager *tiering.Manager
	// coldRemoval overrides, in tests, whether cold files were removed
	// recently and what the cold backend is (coldGlobAfterRemoval).
	coldRemoval func() (recent bool, cold storage.Backend)
	// coldDatabases overrides coldDatabaseSource in tests.
	coldDatabases func(context.Context) ([]string, error)

	// Query governance (Enterprise feature - rate limiting and quotas)
	governanceManager *governance.Manager
	licenseClient     *license.Client

	// Query management (Enterprise feature - active query tracking and cancellation)
	queryRegistry *queryregistry.Registry
}

// isDebugEnabled returns true if debug logging is enabled.
// This is cached at handler creation to avoid repeated level checks in hot paths.
func (h *QueryHandler) isDebugEnabled() bool {
	return h.debugEnabled
}

// QueryRequest represents a SQL query request
type QueryRequest struct {
	SQL string `json:"sql"`
}

// QueryResponse represents a SQL query response.
//
// Types is Arc's wire type name per column, parallel to Columns: the names
// the msgpack response carries (#1967). omitzero, not omitempty: an empty
// answer sends "types":[], and a response without them (an error, or the
// database/sql fallback) has no key at all.
type QueryResponse struct {
	Success         bool                   `json:"success"`
	Columns         []string               `json:"columns"`
	Types           []string               `json:"types,omitzero"`
	Data            [][]interface{}        `json:"data"`
	RowCount        int                    `json:"row_count"`
	ExecutionTimeMs float64                `json:"execution_time_ms"`
	Timestamp       string                 `json:"timestamp"`
	Error           string                 `json:"error,omitempty"`
	Profile         *database.QueryProfile `json:"profile,omitempty"`
}

// dangerousSQLPattern is a single combined regex for all dangerous SQL
// operations. Using one pattern instead of N separate ones reduces regex
// matching to a single pass. Run AFTER comment-stripping and string-
// literal masking via ValidateSQLRequest — `DROP /* */ TABLE` would slip
// past a `\b...\b` regex without comment removal, and `SELECT 'DROP
// TABLE x'` would false-positive without literal masking.
//
// Beyond classic DDL/DML, the following RCE-class operations are
// blocked because the user-facing query API is read-only:
//   - ATTACH/DETACH: mount remote DBs / extensions; can be used to
//     pivot to attacker-controlled storage.
//   - COPY (... TO ...): write query result to an arbitrary
//     filesystem path. Direct exfiltration vector.
//   - EXPORT/IMPORT DATABASE: bulk-export the catalog or pull
//     attacker-controlled DDL/DML.
//   - PRAGMA: many DuckDB pragmas are state-changing (memory_limit,
//     extension_directory, profile_output, etc.).
//   - SET (any session var): includes enable_external_access,
//     extension_directory, custom credentials.
//   - LOAD/INSTALL: load extensions (e.g. shellfs, httpfs) which
//     introduce arbitrary RCE.
//   - CALL: invoke extension procedures.
//
// Arc's internal startup code (configureDatabase, configureS3Access,
// configureAzureAccess in internal/database/duckdb.go) issues these
// commands directly via db.Exec without going through ValidateSQLRequest,
// so the denylist does not block legitimate Arc operations. Only user-
// supplied SQL via the /api/v1/query* endpoints is gated.
// The pattern is split so each alternative is anchored to its own
// boundary. Original DDL/DML keywords keep their trailing `\b` (they
// end at an identifier word). The RCE-class additions are anchored at
// the START with `\b` and terminate naturally because they are
// followed by mandatory whitespace/parentheses/equals — using a
// trailing `\b` there fails for `COPY (SELECT...)` because `\s` →
// `(` is a non-word→non-word transition.
var dangerousSQLPattern = regexp.MustCompile(`(?i)(?:` +
	// Classic DDL/DML — keyword followed by another word.
	`\b(?:DROP\s+(?:TABLE|DATABASE|INDEX|VIEW)` +
	`|DELETE\s+FROM` +
	`|TRUNCATE\s+TABLE` +
	`|ALTER\s+TABLE` +
	`|CREATE\s+(?:TABLE|DATABASE|INDEX)` +
	`|INSERT\s+(?:OR\s+\w+\s+)?INTO` +
	`|MERGE\s+INTO` +
	`|UPDATE\s+\w+\s+SET)\b` +
	// RCE / file-system / extension-loading class. Anchored at start
	// with \b; the terminator is whatever the keyword's argument shape
	// requires (quote, paren, equals, or whitespace+identifier).
	`|\bATTACH\b` +
	`|\bDETACH\b` +
	`|\bCOPY\b` +
	`|\bEXPORT\s+DATABASE\b` +
	`|\bIMPORT\s+DATABASE\b` +
	`|\bPRAGMA\b` +
	// SET / RESET match the bare keyword (any session-state mutation
	// is forbidden in the read-only API). The previous "\s+\w+\s*=" form
	// was bypassable via DuckDB's `SET x TO 1`, `SET VARIABLE x = 1`,
	// and `RESET x` syntax — gemini round 1.
	`|\bSET\b` +
	`|\bRESET\b` +
	`|\bLOAD\b` +
	`|\bINSTALL\b` +
	// CALL matches the bare keyword. The previous "\s+\w+" form was
	// bypassable via `CALL(proc)` (no whitespace before paren) — gemini
	// round 1.
	`|\bCALL\b` +
	// PREPARE / EXECUTE match bare keywords as defense-in-depth against
	// dynamic SQL evaluation (#739).
	`|\bPREPARE\b` +
	`|\bEXECUTE\b` +
	// Secrets manager: CREATE/DROP SECRET lets any authenticated user replace
	// or delete Arc's S3 credentials (redirecting reads to attacker-controlled
	// creds, or knocking out S3 access entirely) and probe the secret manager.
	// Arc's own secret management (internal/database, incl. the #600 credential
	// refresher) runs on the server side, never through user SQL. Matches the
	// keyword pair with anything between (CREATE OR REPLACE [TEMPORARY|
	// PERSISTENT] SECRET, DROP SECRET IF EXISTS, ...): normalised input has
	// comments stripped, so only whitespace/keywords can sit between them.
	`|\b(?:CREATE|DROP)\b[^;]*?\bSECRET\b` +
	`)`)

// Patterns for SQL injection prevention in queryMeasurement endpoint
var (
	// Valid identifier pattern: alphanumeric, underscore, hyphen (common for database/measurement names)
	validIdentifierPattern = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_-]*$`)

	// Valid ORDER BY pattern: column name with optional ASC/DESC
	validOrderByPattern = regexp.MustCompile(`(?i)^[a-zA-Z_][a-zA-Z0-9_]*(\s+(ASC|DESC))?(,\s*[a-zA-Z_][a-zA-Z0-9_]*(\s+(ASC|DESC))?)*$`)

	// Dangerous patterns for WHERE clause
	dangerousQueryPatterns = []string{
		";",  // Statement terminator
		"--", // SQL comment
		"/*", // Multi-line comment start
		"*/", // Multi-line comment end
	}
	// Keywords are matched as whole words (containsSQLWord), so identifiers
	// such as created_at or dataset pass. The former xp_/sp_ entries are gone:
	// they are SQL Server procedure prefixes DuckDB has no notion of, and as
	// substrings they refused any identifier containing them. The delete API's
	// copy of the same two strings is tracked in #1077.
	// numberGluedToWord matches a numeric literal at a token start that runs
	// straight into letters, so `1UNION` can be split into `1 UNION` before the
	// whole-word keyword scan. The literal is DuckDB's whole number token, not
	// just its first digit run: digits with `_` separators, an optional
	// fraction (`1.`, `.5`, `1.5`) and an optional exponent with or without a
	// sign. DuckDB lexes `1e0UNION` and `1_0.5e1UNION` as a number then UNION;
	// a digit-run-only match split those as `1 e0union`, which left no word
	// boundary before the keyword (#1080). Runs on lower-cased input.
	numberGluedToWord = regexp.MustCompile(`(^|[^A-Za-z0-9_.])((?:[0-9][0-9_]*(?:\.[0-9_]*)?|\.[0-9][0-9_]*)(?:e[+-]?[0-9][0-9_]*)?)([a-z])`)
	// maskPlaceholder matches the lower-cased placeholders sqlutil.MaskStringLiterals
	// leaves for string literals and quoted identifiers.
	maskPlaceholder        = regexp.MustCompile(`__(?:str|ident)_[0-9]+__`)
	dangerousQueryKeywords = []string{
		"DROP",   // DDL
		"DELETE", // DML (in WHERE context means injection attempt)
		"INSERT",
		"UPDATE",
		"TRUNCATE",
		"ALTER",
		"CREATE",
		"EXEC",
		"EXECUTE",
		"UNION",
	}
)

// validateIdentifier validates database and measurement names to prevent SQL injection
func validateIdentifier(name string) error {
	if name == "" {
		return fmt.Errorf("name cannot be empty")
	}
	if len(name) > 128 {
		return fmt.Errorf("name too long (max 128 characters)")
	}
	if !validIdentifierPattern.MatchString(name) {
		return fmt.Errorf("name contains invalid characters (allowed: alphanumeric, underscore, hyphen)")
	}
	if containsMaskPlaceholder(name) {
		return fmt.Errorf("name contains a reserved sequence (__STR_, __IDENT_ or __FROM_MASK_)")
	}
	return nil
}

// containsMaskPlaceholder reports whether name carries the text of a
// placeholder the SQL maskers generate. Such names are
// reserved: the SQL transform builds storage paths from names while the
// SQL is still masked, and restores placeholders by their text.
func containsMaskPlaceholder(name string) bool {
	return sqlutil.ContainsReservedPlaceholder(name)
}

// validateHeaderDatabase validates the value of the x-arc-database HTTP
// header before it is interpolated into storage paths. The header
// content lands in `read_parquet('<base>/<database>/.../*.parquet')`
// — without validation, an attacker controls the path and can inject
// SQL via single-quote breakout, control characters, or path
// traversal. Empty header is allowed (handlers fall back to default-
// database behaviour).
//
// SECURITY: Defense-in-depth — the read_parquet interpolation sites
// also escape via sql.EscapeStringLiteral, but rejecting bad headers
// at the entry point produces a clear 400 instead of an obscure
// downstream SQL error. See review/query-path-criticals C2.
func validateHeaderDatabase(name string) error {
	if name == "" {
		return nil // empty header is allowed
	}
	return validateIdentifier(name)
}

// validateOrderByClause validates ORDER BY clause to prevent SQL injection
func validateOrderByClause(orderBy string) error {
	if orderBy == "" {
		return fmt.Errorf("order_by cannot be empty")
	}
	if len(orderBy) > 256 {
		return fmt.Errorf("order_by too long (max 256 characters)")
	}
	if !validOrderByPattern.MatchString(orderBy) {
		return fmt.Errorf("order_by contains invalid characters or format")
	}
	return nil
}

// validateWhereClauseQuery validates WHERE clause to prevent SQL injection
func validateWhereClauseQuery(where string) error {
	if len(where) > 4096 {
		return fmt.Errorf("where clause too long (max 4096 characters)")
	}

	// Refused before anything is masked: a backtick is not a quote, so the
	// masker must see the clause exactly as DuckDB will (#1480).
	if hasUnquotedBacktick(where) {
		return errors.New(errUnquotedBacktick)
	}

	// Scan a string-literal-masked copy (#987): a keyword or comment marker
	// inside a value is data, not SQL. The raw clause is what the quote and
	// parenthesis counts below check and what reaches the SQL assembly;
	// ValidateSQLRequest then validates the assembled statement.
	whereMasked, _ := sqlutil.MaskStringLiterals(where, sqlutil.HasQuotes(where))
	// DuckDB lexes a number glued to a word as two tokens (`1UNION` is `1`
	// then `UNION`), while the whole-word scan below treats digits as
	// identifier bytes and would not see the keyword. Split a number that
	// starts a token from the letters that follow it; an identifier such as
	// x1union, whose digits are not at a token start, is left alone.
	whereLower := numberGluedToWord.ReplaceAllString(strings.ToLower(whereMasked), "$1$2 $3")
	// The masker's placeholders are identifier-shaped (__str_0__), so a keyword
	// glued to a literal (`host='a'union select ...`) would have no word
	// boundary either. Blank them for the keyword scan; the punctuation scan
	// above does not care, and nothing after this reads the placeholders.
	whereLowerKeywords := maskPlaceholder.ReplaceAllString(whereLower, " ")

	// Check for dangerous patterns outside string literals.
	for _, pattern := range dangerousQueryPatterns {
		if strings.Contains(whereLower, strings.ToLower(pattern)) {
			return fmt.Errorf("where clause contains forbidden pattern: %s", pattern)
		}
	}
	for _, keyword := range dangerousQueryKeywords {
		if containsSQLWord(whereLowerKeywords, strings.ToLower(keyword)) {
			return fmt.Errorf("where clause contains forbidden pattern: %s", keyword)
		}
	}

	// Check for unmatched quotes
	if strings.Count(where, "'")%2 != 0 {
		return fmt.Errorf("where clause has unmatched single quotes")
	}
	if strings.Count(where, "\"")%2 != 0 {
		return fmt.Errorf("where clause has unmatched double quotes")
	}

	// Check for unmatched parentheses
	if strings.Count(where, "(") != strings.Count(where, ")") {
		return fmt.Errorf("where clause has unmatched parentheses")
	}

	return nil
}

// NewQueryHandler creates a new query handler
// queryTimeoutSeconds: timeout for query execution in seconds (0 = no timeout)
// slowQueryThresholdMs: threshold in milliseconds for slow query WARN logging (0 = disabled)
func NewQueryHandler(db *database.DuckDB, storage storage.Backend, logger zerolog.Logger, queryTimeoutSeconds int, slowQueryThresholdMs int) *QueryHandler {
	handlerLogger := logger.With().Str("component", "query-handler").Logger()
	pruner := pruning.NewPartitionPruner(logger)
	pruner.SetStorageBackend(storage) // Enable S3/Azure partition filtering

	var queryTimeout time.Duration
	if queryTimeoutSeconds > 0 {
		queryTimeout = time.Duration(queryTimeoutSeconds) * time.Second
		handlerLogger.Info().Int("timeout_seconds", queryTimeoutSeconds).Msg("Query timeout configured")
	}

	var slowQueryThreshold time.Duration
	if slowQueryThresholdMs > 0 {
		slowQueryThreshold = time.Duration(slowQueryThresholdMs) * time.Millisecond
		handlerLogger.Info().Int("threshold_ms", slowQueryThresholdMs).Msg("Slow query logging enabled")
	}

	return &QueryHandler{
		reads:              &readgate.Gate{},
		db:                 db,
		storage:            storage,
		pruner:             pruner,
		queryCache:         database.NewQueryCache(database.QueryCacheTTL, database.DefaultQueryCacheMaxSize),
		logger:             handlerLogger,
		rbacManager:        nil,
		debugEnabled:       handlerLogger.GetLevel() <= zerolog.DebugLevel,
		queryTimeout:       queryTimeout,
		slowQueryThreshold: slowQueryThreshold,
	}
}

// SetCancelOnClientDisconnect controls whether query contexts are cancelled
// when the client connection closes before the response finishes. Some HTTP
// clients half-close their write side after sending a request; operators can
// disable this behavior for those clients.
func (h *QueryHandler) SetCancelOnClientDisconnect(enabled bool) {
	h.disableClientDisconnect = !enabled
}

// watchQueryClientDisconnect starts the connection watcher and returns a
// once-only metric recorder for the later streaming-error path.
func (h *QueryHandler) watchQueryClientDisconnect(queryCtx context.Context, conn net.Conn, queryID string, cancel context.CancelFunc, path string) func() {
	var disconnectOnce sync.Once
	recordDisconnect := func() {
		disconnectOnce.Do(func() {
			metrics.Get().IncQueryClientDisconnect(path)
		})
	}
	if h.disableClientDisconnect {
		return recordDisconnect
	}
	watchClientDisconnect(queryCtx, conn, func() {
		recordDisconnect()
		h.logger.Warn().Str("query_id", queryID).Msg("Query cancelled after client disconnect")
		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.CancelWithReason(queryID, "client disconnected")
		}
		cancel()
	})
	return recordDisconnect
}

// logSlowQuery emits a WARN log and increments the slow query counter if
// the query duration exceeds the configured threshold.
func (h *QueryHandler) logSlowQuery(sql string, start time.Time, rowCount int, tokenName string) {
	if h.slowQueryThreshold <= 0 {
		return
	}
	elapsed := time.Since(start)
	if elapsed < h.slowQueryThreshold {
		return
	}
	metrics.Get().IncSlowQueries()
	// ForLog is used rather than the round-trip masker because the two want
	// different output: this one keeps the statement's shape and drops the
	// values, while the masker produces placeholders it can substitute back.
	// Both follow DuckDB's literal rules and share the scanners that implement
	// them.
	h.logger.Warn().
		Str("sql", sqlutil.ForLog(sql)).
		Float64("execution_time_ms", float64(elapsed.Milliseconds())).
		Int("row_count", rowCount).
		Str("token_name", tokenName).
		Msg("Slow query detected")
}

// getTokenID extracts the token id from the Fiber context, or 0 if auth is
// not configured or no token is present. Governance policies are keyed by
// token id, so it is the field an operator needs in order to find the policy
// behind a capped result; it is captured before the async stream writers run,
// for the same reason getTokenName is.
func getTokenID(c *fiber.Ctx) int64 {
	if ti := auth.GetTokenInfo(c); ti != nil {
		return ti.ID
	}
	return 0
}

// logGovernanceRowCap emits the operator-side half of the #724 signal. The
// wire marker tells the client its result may be incomplete; this tells the
// operator which policy did it, and feeds the counter they can alert on.
//
// It is a separate Warn record rather than a promotion of the per-format
// "query completed" line, matching logSlowQuery: the completion line stays at
// Info so existing log filters on it keep working, and one record does not
// change severity depending on its fields. It fires only for queries that
// actually reached a cap, so a token that merely has a policy generates no
// extra log volume.
func (h *QueryHandler) logGovernanceRowCap(format, sql string, tokenID int64, tokenName string, rowCap int, rowCount int64) {
	if !rowCapReached(rowCap, rowCount) {
		return
	}
	metrics.Get().IncGovernanceQueriesCapped()
	h.logger.Warn().
		Str("format", format).
		Str("sql", sqlutil.ForLog(sql)).
		Int64("token_id", tokenID).
		Str("token_name", tokenName).
		Int("row_cap", rowCap).
		Int64("row_count", rowCount).
		Msg("Query result reached the governance row cap; client received a partial result")
}

// getTokenName extracts the token name from the Fiber context, or returns
// empty string if auth is not configured or no token is present.
func getTokenName(c *fiber.Ctx) string {
	if ti := auth.GetTokenInfo(c); ti != nil {
		return ti.Name
	}
	return ""
}

// SetAuthAndRBAC sets the auth and RBAC managers for permission checking.
// Called once at startup before RegisterRoutes (see cmd/arc/main.go), so a
// plain pointer assignment is sufficient — there is no concurrent reader.
// Mirrors MsgPackHandler.SetAuthAndRBAC and the other ingest handlers.
func (h *QueryHandler) SetAuthAndRBAC(am *auth.AuthManager, rm RBACChecker) {
	h.authManager = am
	h.rbacManager = rm
}

// SetRouter sets the cluster router for request forwarding.
// When set, query requests from nodes that cannot handle queries will be forwarded.
// Note: Currently writers always process queries locally (CanQuery=true).
// This is provided for future extensibility (e.g., prefer_readers mode).
func (h *QueryHandler) SetRouter(router *cluster.Router) {
	h.router = router
}

// readLeaseReadiness is a coordinator that can say whether this node may
// serve reads at all (cluster.Coordinator.ReadReady).
type readLeaseReadiness interface {
	ReadReady() (bool, string)
}

// The gate must not silently turn off: a coordinator that stopped
// satisfying the interface would pass every read.
var _ readLeaseReadiness = (*cluster.Coordinator)(nil)

// forwardsOnly reports a request this node sends to a peer instead of reading
// itself (a compactor forwards queries): the peer applies its own gate.
func (h *QueryHandler) forwardsOnly(c *fiber.Ctx) bool {
	return h.router != nil && QueryForwardDecision(h.router, c) == ForwardToPeer
}

// refuseRead answers a read with 503 while this node may not serve reads.
func (h *QueryHandler) refuseRead(c *fiber.Ctx, why string) error {
	total := h.readLease503Total.Add(1)
	now := time.Now().UnixNano()
	last := h.readLease503LogLastNano.Load()
	if now-last >= gate503LogIntervalNanos && h.readLease503LogLastNano.CompareAndSwap(last, now) {
		h.logger.Warn().Int64("refused_total", total).Str("path", c.Path()).Str("why", why).
			Msg("Read refused: this node's cluster state may be behind the leader's (sampled at 1Hz)")
	}
	c.Set("Retry-After", "1")
	// Logged above, sampled: a node cut off from its leader refuses every
	// read, and one Error line per query would bury everything else.
	c.Locals(ingestRefusedLocal, true)
	return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
		"success": false,
		"error":   "cluster_state_not_synced",
		"message": "This node cannot serve reads now: " + why + ". Retry shortly, or send the query to another node.",
	})
}

// replicationReadiness is the subset of cluster.Coordinator the query gate
// consumes. Defining the interface here (rather than depending on the
// concrete *cluster.Coordinator) keeps the gate independently testable —
// query_gate_test.go injects a fake without spinning up a real coordinator.
// The concrete *cluster.Coordinator satisfies this interface implicitly.
type replicationReadiness interface {
	ReplicationReady() bool
	ReplicationCatchUpStatus() map[string]int64
}

// SetCluster wires the cluster coordinator and the query-gate-on-catchup
// behavior flag into the query handler. Consulted by checkReplicationReady,
// which refuses reads with 503 while this node holds no read lease on a
// shared-object-store cluster (always), and while peer file replication is
// still draining (only with queryGateOnCatchup, #392). A nil coordinator
// makes both no-ops.
//
// Initialization-only: must be called once during process startup before
// the HTTP server starts accepting requests. Order relative to
// RegisterRoutes does not matter (Fiber resolves field reads at request
// time, and request handling does not begin until server.Start). Runtime
// re-wiring is not supported — the fields are read lock-free per request.
//
// The explicit nil branch protects against the typed-nil interface trap:
// assigning a nil *cluster.Coordinator to an interface field yields a
// non-nil interface that panics on method call. The current caller in
// main.go is gated on clusterCoordinator != nil so the branch is dead
// today, but we keep it so a future caller passing nil literally can't
// break the gate.
func (h *QueryHandler) SetCluster(coordinator *cluster.Coordinator, queryGateOnCatchup bool) {
	if coordinator == nil {
		h.coordinator = nil
		h.coldMark = nil
		h.databaseRegistry = nil
	} else {
		h.coordinator = coordinator
		h.coldMark = coordinator
		h.databaseRegistry = coordinator
	}
	h.queryGateOnCatchup = queryGateOnCatchup
}

// showDatabasesRegistry is the part of the cluster database registry
// (#1988) SHOW DATABASES reads: the registered names, and whether a marker
// still counts (DatabaseRegistry).
type showDatabasesRegistry interface {
	RegisteredDatabases() []string
	DatabaseRegistryDecides() bool
}

// gate503RetryAfterSeconds is the Retry-After header value returned with
// 503s from the catch-up gate. Conservative; load balancers honor this
// automatically and well-behaved clients back off before retrying.
const gate503RetryAfterSeconds = "5"

// gate503LogIntervalNanos rate-limits the "gate fired" Warn to one per
// second to prevent log floods during sustained catch-up.
const gate503LogIntervalNanos = int64(time.Second)

// checkReplicationReady is Fiber middleware in front of every user-facing read
// endpoint. It answers 503 in two cases:
//
//   - always, on a cluster whose nodes share one object store, while this
//     node holds no read lease: its cluster state may be behind the leader's,
//     and it would leave the wrong files out of the read
//     (cluster/read_lease.go, #1852). A request this node only forwards to a
//     peer is not refused here: the peer answers for itself;
//   - when the operator opted into the catch-up gate
//     (cluster.query_gate_on_catchup) and peer file replication is still
//     draining (#392). The body then carries the puller's catch-up status.
//
// Otherwise, and always with no coordinator (OSS, standalone), it passes the
// request on. Each refusal is counted and logged at most once a second.
func (h *QueryHandler) checkReplicationReady(c *fiber.Ctx) error {
	if h.coordinator == nil {
		return c.Next()
	}
	if rr, ok := h.coordinator.(readLeaseReadiness); ok && !h.forwardsOnly(c) {
		if ready, why := rr.ReadReady(); !ready {
			return h.refuseRead(c, why)
		}
	}
	if !h.queryGateOnCatchup {
		return c.Next()
	}
	if h.coordinator.ReplicationReady() {
		return c.Next()
	}

	// Track + log the gate fire.
	total := h.gate503Total.Add(1)
	now := time.Now().UnixNano()
	last := h.gate503LogLastNano.Load()
	if now-last >= gate503LogIntervalNanos && h.gate503LogLastNano.CompareAndSwap(last, now) {
		h.logger.Warn().
			Int64("gate_503_total", total).
			Str("path", c.Path()).
			Msg("Query gate fired: peer replication still draining (sampled at 1Hz)")
	}

	body := fiber.Map{
		"success": false,
		"error":   "replication_catch_up_in_progress",
		"message": "Reader is still catching up on replicated files. Retry shortly or check /api/v1/cluster for catch-up progress.",
	}
	if status := h.coordinator.ReplicationCatchUpStatus(); status != nil {
		body["catchup_status"] = status
	}
	c.Set("Retry-After", gate503RetryAfterSeconds)
	return c.Status(fiber.StatusServiceUnavailable).JSON(body)
}

// QueryGate503Total returns the total number of times the catch-up gate has
// fired since process start. Zero when the gate is disabled or has never
// fired. Exposed for Prometheus / metrics dashboards to alert on a non-zero
// rate without inferring from HTTP error logs.
func (h *QueryHandler) QueryGate503Total() int64 {
	return h.gate503Total.Load()
}

// SetWarehouseLayout hides the Iceberg warehouse's directories from SHOW
// DATABASES, SHOW TABLES and GET /api/v1/measurements (#1626), as
// DatabasesHandler.SetWarehouseLayout does from the database routes.
func (h *QueryHandler) SetWarehouseLayout(l WarehouseDirs) { h.warehouse = l }

func (h *QueryHandler) isWarehouseDir(name string) bool {
	return h.warehouse != nil && h.warehouse.IsWarehouseRootDir(name)
}

func (h *QueryHandler) isWarehouseMeasurement(db, m string) bool {
	return h.warehouse != nil && h.warehouse.IsWarehouseMeasurement(db, m)
}

// SetTieringManager sets the tiering manager for multi-tier query routing.
// When set, queries will check both hot and cold tiers for data.
func (h *QueryHandler) SetTieringManager(manager *tiering.Manager) {
	h.tieringManager = manager
}

// SetFieldSchema installs the measurement field schema registry (#914).
// When set and enabled, every read_parquet the rewriter emits for a
// measurement lists the measurement's zero-row schema anchor first, so a
// field absent from the selected files binds as a typed NULL column instead
// of failing.
func (h *QueryHandler) SetFieldSchema(r *fieldschema.Registry) {
	h.fieldSchema = r
}

// SetEmptyRangeAnchorScan enables answering a proven-empty time range from
// the measurement's schema anchor alone instead of scanning the whole
// measurement (#928). Requires the field schema registry; experimental.
func (h *QueryHandler) SetEmptyRangeAnchorScan(enabled bool) {
	h.emptyRangeAnchor = enabled
}

// currentTimestampIsNow reports whether a bare current_timestamp in a read of
// database/measurement is the time: the read lists the measurement's anchor
// first, the anchor is complete (pending-aware), and it has no column of that
// name, so no file has one. Without the anchor in memory (nil folds) it is
// not known.
func (h *QueryHandler) currentTimestampIsNow(database, measurement string) bool {
	if h.fieldSchema == nil || !h.fieldSchema.IsComplete(database, measurement) {
		return false
	}
	folds := h.fieldSchema.KnownColumnFolds(database, measurement)
	return folds != nil && folds["current_timestamp"] == ""
}

// withCurrentTimestampAsNow lets the pruner read a bare current_timestamp as
// now() for this read (pruning.boundClock) when currentTimestampIsNow, and
// records the measurement with the transform, whose cached SQL goes stale
// once that stops holding (the column appears): its partition list was
// pruned by the time.
func (h *QueryHandler) withCurrentTimestampAsNow(ctx context.Context, anchor, database, measurement string) context.Context {
	if anchor == "" || !h.currentTimestampIsNow(database, measurement) {
		return ctx
	}
	if f, ok := ctx.Value(storagePathCtxKey{}).(*storagePathFailure); ok {
		f.ctNow = append(f.ctNow, [2]string{database, measurement})
	}
	return pruning.WithCurrentTimestampAsNow(ctx)
}

// lostCurrentTimestampAsNow reports a measurement a transform pruned with a
// bare current_timestamp read as now() for which that no longer holds.
func (h *QueryHandler) lostCurrentTimestampAsNow(refs [][2]string) bool {
	for _, r := range refs {
		if !h.currentTimestampIsNow(r[0], r[1]) {
			return true
		}
	}
	return false
}

// pruneWithAnchor runs partition pruning for one table reference. When the
// empty-range shortcut is on and the measurement's anchor is complete, the
// pruner is asked for a proof; a proven-empty range is answered by the
// anchor alone. Returns the read_parquet expression to use when that
// happened, or "" with the pruner's usual result otherwise.
func (h *QueryHandler) pruneWithAnchor(ctx context.Context, path, originalSQL, keyword, anchor, options, database, measurement string) (string, interface{}, bool) {
	// The read puts the anchor in front of whatever partitions the pruner
	// returns (readParquetExpr): with a complete one, an empty open-ended
	// window may be answered from a single partition.
	if anchor != "" && h.fieldSchema != nil && h.fieldSchema.IsComplete(database, measurement) {
		ctx = pruning.WithCompleteSchemaAnchor(ctx)
	}
	ctx = h.withCurrentTimestampAsNow(ctx, anchor, database, measurement)
	if h.emptyRangeAnchor && anchor != "" && h.fieldSchema.IsComplete(database, measurement) {
		optimized, was, empty := h.pruner.OptimizeTablePathVerdict(ctx, path, originalSQL)
		if empty {
			return readParquetExpr(keyword, "", []string{anchor}, options), nil, false
		}
		return "", optimized, was
	}
	optimized, was := h.pruner.OptimizeTablePath(ctx, path, originalSQL)
	return "", optimized, was
}

// anchorFor returns the local anchor path for a measurement, or "" when
// there is none. It never blocks on a bootstrap.
func (h *QueryHandler) anchorFor(ctx context.Context, database, measurement string) string {
	if h.fieldSchema == nil || database == "" || measurement == "" {
		return ""
	}
	path, ok := h.fieldSchema.Resolve(ctx, database, measurement)
	if !ok {
		return ""
	}
	return path
}

// readParquetExpr renders `<keyword> read_parquet(<paths>, <options>)`. With
// an anchor the path list is [anchor, paths...]; with a single path and no
// anchor it is the bare path, exactly as before #914.
func readParquetExpr(keyword, anchor string, paths []string, options string) string {
	if anchor == "" && len(paths) == 1 {
		return keyword + " " + sqlutil.ReadParquet(quotePath(paths[0]), options)
	}
	quoted := make([]string, 0, len(paths)+1)
	if anchor != "" {
		quoted = append(quoted, quotePath(anchor))
	}
	for _, p := range paths {
		quoted = append(quoted, quotePath(p))
	}
	return keyword + " " + sqlutil.ReadParquetList(quoted, options)
}

// getMeasurementSchema serves GET /api/v1/databases/:database/measurements/:measurement/schema.
func (h *QueryHandler) getMeasurementSchema(c *fiber.Ctx) error {
	// A node that cannot serve queries forwards it: the registered field
	// schema readers bind is theirs.
	{
		o := h.readForwardOpts(h.router.RouteReadQuery, "")
		o.timeout = listingForwardTimeout
		if handled, err := forwardRead(c, h.router, o); handled {
			return err
		}
	}
	database, measurement, ok := h.schemaRouteParams(c)
	if !ok {
		return nil
	}
	if err := h.checkMeasurementPermission(c, database, measurement, "read"); err != nil {
		return c.Status(fiber.StatusForbidden).JSON(fiber.Map{"error": err.Error()})
	}
	if h.fieldSchema == nil || !h.fieldSchema.Enabled() {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"error": "Field schema registry is disabled (query.stable_schema)",
		})
	}
	fields, ok, err := h.fieldSchema.Fields(c.Context(), database, measurement)
	if err != nil {
		h.logger.Warn().Err(err).Str("database", database).Str("measurement", measurement).Msg("Field schema lookup failed")
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "Field schema unavailable: " + clientErrText(h.logger, err),
		})
	}
	if !ok {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"error": "No registered field schema for this measurement yet; it is built by ingest, or by POST .../schema/rebuild",
		})
	}
	return c.JSON(fiber.Map{
		"database":    database,
		"measurement": measurement,
		"fields":      fields,
	})
}

// rebuildMeasurementSchema serves POST /api/v1/databases/:database/measurements/:measurement/schema/rebuild.
func (h *QueryHandler) rebuildMeasurementSchema(c *fiber.Ctx) error {
	database, measurement, ok := h.schemaRouteParams(c)
	if !ok {
		return nil
	}
	if h.fieldSchema == nil || !h.fieldSchema.Enabled() {
		return c.Status(fiber.StatusNotFound).JSON(fiber.Map{
			"error": "Field schema registry is disabled (query.stable_schema)",
		})
	}
	switch h.fieldSchema.Rebuild(database, measurement) {
	case fieldschema.RebuildAlreadyRunning:
		return c.Status(fiber.StatusConflict).JSON(fiber.Map{
			"error": "A rebuild for this measurement is already queued or running",
		})
	case fieldschema.RebuildQueueFull:
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "The rebuild queue is full; retry later",
		})
	case fieldschema.RebuildUnavailable:
		return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
			"error": "Schema rebuild is unavailable on this node",
		})
	}
	return c.Status(fiber.StatusAccepted).JSON(fiber.Map{
		"status":      "queued",
		"database":    database,
		"measurement": measurement,
	})
}

// schemaRouteParams validates the route's database and measurement. It
// writes the 400 itself and returns ok=false, because c.JSON returns a nil
// error on success and a handler cannot tell "responded" from "fine" by the
// error alone. Names are gated on the per-name storage-segment rule rather
// than the create-time rule, like the other per-name routes: a spoke
// pseudo-database or a name an older release accepted must still resolve.
// Neither name reaches a DuckDB path: the registry keys storage objects by
// them and hashes them for the local anchor file.
func (h *QueryHandler) schemaRouteParams(c *fiber.Ctx) (string, string, bool) {
	database := strings.Clone(c.Params("database"))
	measurement := strings.Clone(c.Params("measurement"))
	if !isSafeStoragePathSegment(database) {
		_ = c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Invalid database name"})
		return "", "", false
	}
	if !isSafeStoragePathSegment(measurement) {
		_ = c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Invalid measurement name"})
		return "", "", false
	}
	return database, measurement, true
}

// missingAnchor reports whether a "No files found" error names one of this
// process's materialized field schema anchors rather than a data glob. The
// measurement's unpruned glob matching nothing answers an empty result (see
// classifyNoFiles); a missing anchor is a local file that was removed under a cached
// SQL transform, and answering an empty result for it would be a wrong
// answer. The transform cache is dropped so the next attempt re-resolves
// (and re-materializes) the anchor, and the error is surfaced.
func (h *QueryHandler) missingAnchor(err error) bool {
	pattern, ok := noFilesPattern(err)
	return ok && h.missingAnchorPath(pattern)
}

// missingAnchorPath is missingAnchor for a path, whichever error named it:
// an anchor removed while a scan reads it is the same case (plannedFile).
func (h *QueryHandler) missingAnchorPath(path string) bool {
	if h.fieldSchema == nil || !h.fieldSchema.IsLocalAnchorPath(path) {
		return false
	}
	h.queryCache.Invalidate()
	h.logger.Warn().Str("anchor", path).Msg("Field schema anchor missing on disk; SQL transform cache dropped so the next query re-materializes it")
	return true
}

// SetGovernance sets the governance manager and license client for query rate limiting and quotas.
func (h *QueryHandler) SetGovernance(manager *governance.Manager, lc *license.Client) {
	h.governanceManager = manager
	h.licenseClient = lc
}

// SetQueryRegistry sets the query registry for long-running query management.
func (h *QueryHandler) SetQueryRegistry(registry *queryregistry.Registry) {
	h.queryRegistry = registry
}

// SetLifetime sets the context the read endpoints run their queries on when
// the request carries none of its own: api.Server.QueryLifetime, which
// shutdown cancels once its grace is over (#1644). Call before serving.
// Without it a query ends only at its timeout or its client's disconnect.
func (h *QueryHandler) SetLifetime(ctx context.Context) {
	h.lifetime = ctx
}

// shuttingDown reports whether the handler's lifetime is over: shutdown has
// cancelled the queries still running (#1644).
func (h *QueryHandler) shuttingDown() bool {
	return h.lifetime != nil && h.lifetime.Err() != nil
}

// endedByShutdown reports whether a cancelled query was ended by shutdown
// (the handler's lifetime is over) rather than by Cancel() or its client.
// If so, it closes out queryID in the registry, which nothing else does for
// a shutdown cancel.
func (h *QueryHandler) endedByShutdown(queryID string) bool {
	if !h.shuttingDown() {
		return false
	}
	if h.queryRegistry != nil && queryID != "" {
		h.queryRegistry.CancelWithReason(queryID, "server shutting down")
	}
	return true
}

// bindQueryLifetime wraps next (the read-auth middleware) so the request's
// user context is the handler's lifetime. Every query derives its DuckDB
// context from c.UserContext(), so ending the lifetime ends the query, and
// the Arrow and MessagePack streams that run after the handler returns. A
// context already set is kept: the Flight SQL bridge sets its own, which its
// shutdown cancels.
func (h *QueryHandler) bindQueryLifetime(next fiber.Handler) fiber.Handler {
	return func(c *fiber.Ctx) error {
		if h.lifetime != nil && c.UserContext() == context.Background() {
			c.SetUserContext(h.lifetime)
		}
		return next(c)
	}
}

// OpenCompactions is what the query layer needs from the compactions a read
// must account for: compaction.OpenJobs on this node, and in a cluster the
// coordinator's committed jobs and pending local deletes
// (CombineOpenCompactions).
type OpenCompactions interface {
	ExcludedFor(ctx context.Context, prefix string) []string
	Open(prefix string) bool
	Generation() uint64
}

// StopReads cancels every read in flight on this node and every read that
// binds until ResumeReads, recording why in the query registry: the node lost
// its cluster read lease (#1825).
func (h *QueryHandler) StopReads(reason string) {
	h.reads.CancelAll()
	if h.queryRegistry != nil {
		h.queryRegistry.CancelAllWithReason(reason)
	}
}

// ResumeReads lets reads run again after StopReads.
func (h *QueryHandler) ResumeReads() { h.reads.Reopen() }

// SetOpenCompactions wires the compaction jobs a read must account for.
func (h *QueryHandler) SetOpenCompactions(oc OpenCompactions) { h.openCompactions = oc }

// Reads is the count of reads in flight: every query this handler serves
// enters it before its SQL is built and leaves when the handler returns,
// which is after its statement has run (internal/readgate).
// Other readers of data files (continuous queries) share it.
func (h *QueryHandler) Reads() *readgate.Gate { return h.reads }

func (h *QueryHandler) openCompactionsGeneration() uint64 {
	if h.openCompactions == nil {
		return 0
	}
	return h.openCompactions.Generation()
}

// openCompactionFileColumn names the file column the exclusion reads. Not
// "filename": DuckDB refuses that option on a file that has such a column.
const openCompactionFileColumn = "__arc_file"

// openCompactionExclusions is the storage keys a read of database.measurement
// must leave out (wrapOpenCompactions), for readers that list files
// themselves (the arcx router).
func (h *QueryHandler) openCompactionExclusions(ctx context.Context, prefix string) []string {
	if h.openCompactions == nil {
		return nil
	}
	return h.openCompactions.ExcludedFor(ctx, prefix)
}

// wrapOpenCompactions makes a read count a compaction's rows once. A legacy
// compaction puts its output in the partition before deleting its inputs, so
// a read between the two sees both; a continuous query in that window writes
// the doubled aggregate back; a cluster's staged compaction has the same
// window between its output's move and its inputs' deletes. For each such job
// on this measurement whose output is in storage, oc names its inputs. expr
// contains one read_parquet(...) call and ends with it.
// The excluded files are still opened: DuckDB does not skip a file by its
// name column. The result is volatile.
func wrapOpenCompactions(ctx context.Context, oc OpenCompactions, backend storage.Backend, expr, database, measurement string) string {
	if backend == nil {
		return expr
	}
	return snapshotOpenCompactions(ctx, oc, database, measurement).apply(backend, nil, expr)
}

// readExclusions is what a read of one measurement must leave out,
// snapshotted before the read's path list is built. keys are storage keys;
// coldKeys are those of them that name a file in cold storage, which a read
// knows by its cold address (a re-home job's source on the cold tier, #1825).
type readExclusions struct {
	keys     []string
	coldKeys []string
}

// TieredExcluder is an OpenCompactions source that says, in the same answer
// as the keys to leave out, which of them are files in cold storage
// (rehome.Registry). One call: a source asked twice could change between the
// answers, and a read would leave out both a file and its replacements, or
// neither.
type TieredExcluder interface {
	ExcludedTiered(ctx context.Context, prefix string) (keys, coldKeys []string)
}

// snapshotOpenCompactions reads the exclusions for one measurement.
func snapshotOpenCompactions(ctx context.Context, oc OpenCompactions, database, measurement string) readExclusions {
	if oc == nil || database == "" || measurement == "" {
		return readExclusions{}
	}
	prefix := database + "/" + measurement + "/"
	if !oc.Open(prefix) {
		return readExclusions{}
	}
	pruning.MarkVolatile(ctx)
	if te, ok := oc.(TieredExcluder); ok {
		keys, cold := te.ExcludedTiered(ctx, prefix)
		return readExclusions{keys: keys, coldKeys: cold}
	}
	return readExclusions{keys: oc.ExcludedFor(ctx, prefix)}
}

// apply filters expr, which contains one read_parquet(...) call and ends with
// it, by file name. Every key is named by its address on backend (the hot
// tier); a cold key also by its address on cold, the name a multi-tier read
// reports it under. With a cold key and no cold backend there is no cold
// glob in expr either, so nothing of that file is read.
func (e readExclusions) apply(backend, cold storage.Backend, expr string) string {
	if backend == nil || len(e.keys) == 0 {
		return expr
	}
	quoted := make([]string, 0, len(e.keys)+len(e.coldKeys))
	for _, k := range e.keys {
		uri, err := storage.ObjectURI(backend, k)
		if err != nil {
			continue
		}
		quoted = append(quoted, sqlutil.QuoteStringLiteral(uri))
	}
	if cold != nil {
		for _, k := range e.coldKeys {
			uri, err := storage.ObjectURI(cold, k)
			if err != nil {
				continue
			}
			quoted = append(quoted, sqlutil.QuoteStringLiteral(uri))
		}
	}
	return sqlutil.ExcludeFiles(expr, openCompactionFileColumn, quoted)
}

// coldRemovalWindow is how long after Arc removed cold files an empty cold
// glob is taken for a read planned before the removal (coldGlobAfterRemoval):
// longer than the caches that could still offer the cold tier to a new read.
const coldRemovalWindow = time.Minute

// coldGlobAfterRemoval reports a glob under the cold tier's root that matched
// nothing while Arc is removing cold files, or shortly after.
func (h *QueryHandler) coldGlobAfterRemoval(pattern string) bool {
	var cold storage.Backend
	if h.coldRemoval != nil {
		recent, backend := h.coldRemoval()
		if !recent {
			return false
		}
		cold = backend
	} else {
		if h.tieringManager == nil || !h.tieringManager.ColdRemovalRecent(coldRemovalWindow) {
			return false
		}
		cold = h.coldBackendForReads()
	}
	if cold == nil {
		return false
	}
	// The root is what every cold key's address starts with.
	uri, err := storage.ObjectURI(cold, "x")
	if err != nil {
		return false
	}
	root := strings.TrimSuffix(uri, "x")
	return root != "" && strings.HasPrefix(pattern, root)
}

// coldBackendForReads is the cold tier's backend, or nil when there is none.
func (h *QueryHandler) coldBackendForReads() storage.Backend {
	if h.tieringManager == nil {
		return nil
	}
	return h.tieringManager.GetBackendForTier(tiering.TierCold)
}

// SetFileTimePruning enables file-level time pruning on the partition pruner
// (see internal/pruning/file_time_pruning.go). Called from main.go after
// construction, like SetStorageBackend.
func (h *QueryHandler) SetFileTimePruning(enabled bool, margin time.Duration) {
	h.pruner.SetFileTimePruning(enabled, margin)
}

// FilePublished tells the query caches that a file for the measurement, in
// the hour partitionTime falls in, is now in storage: what they hold for that
// measurement stops being used, unless the hour is the current one, whose
// absence is never cached (pruning/publish.go, #1757). It is one atomic add:
// safe to call from an ingest flush worker for every file it writes.
func (h *QueryHandler) FilePublished(database, measurement string, partitionTime time.Time) {
	h.pruner.FilePublished(database, measurement, partitionTime)
}

// InvalidateCaches clears all internal caches (partition pruner and SQL transform cache).
// This should be called after compaction to prevent stale file references.
func (h *QueryHandler) InvalidateCaches() {
	h.pruner.InvalidateAllCaches()
	h.queryCache.Invalidate()
	h.logger.Info().Msg("Query caches invalidated (files removed or rewritten)")
}

// InvalidateCachesQuiet is InvalidateCaches without the Info line, for a
// caller that invalidates around every chunk of a long operation.
func (h *QueryHandler) InvalidateCachesQuiet() {
	h.pruner.InvalidateAllCachesQuiet()
	h.queryCache.Invalidate()
}

// StartBackgroundWorkers spawns the long-lived goroutines the handler
// needs: today this is the partition pruner cache janitor, which
// sweeps expired entries from globCache + partitionCache so they don't
// accumulate over the process lifetime. (Both caches are TTL-only with
// no max-size cap and no read-side eviction — get() returns "expired"
// as a miss but leaves the stale entry in the map.)
//
// The workers stop when ctx is cancelled. The handler itself remains
// usable after that, and InvalidateCaches() (called post-compaction)
// continues to reset both maps, but expired entries are no longer
// swept on a schedule — they accumulate until the next compaction
// flushes everything or the process exits. Production callers should
// pass a context tied to process lifetime via the shutdown coordinator.
func (h *QueryHandler) StartBackgroundWorkers(ctx context.Context) {
	h.pruner.StartCleanup(ctx, 0) // 0 → DefaultCleanupInterval
}

// extractTableReferences extracts all database.measurement references from SQL
// Returns a slice of TableReference structs for permission checking.
//
// identNames maps __IDENT_n__ placeholders (masked double-quoted identifiers)
// back to their unquoted names; pass the result of sqlutil.IdentifierNames on
// the same masks the sql was masked with, or nil when the sql contains no
// quoted identifiers. Resolution here MUST mirror the query transform's
// (resolveIdent in convertSQLToStoragePaths): if extraction saw placeholder
// text while execution resolved real names, a quoted reference would be
// permission-checked as `__IDENT_0__` — a grant that can never exist — while
// the query still executed against the real measurement.
func extractTableReferences(sql string, identNames map[string]string) []TableReference {
	var refs []TableReference
	seen := make(map[string]bool)

	resolve := func(name string) string {
		if orig, ok := identNames[name]; ok {
			return orig
		}
		return name
	}

	// CTE names (WITH t AS (...)) are virtual, not real measurements. The query
	// transform (convertSQLToStoragePaths) skips them, so the permission check
	// must too — otherwise a query like `WITH t AS (...) SELECT * FROM t` would
	// demand a spurious default.t:read grant (false denial).
	cteNames := extractCTENames(sql)

	// Extract database.table references (FROM database.table, JOIN database.table)
	// These take priority - we track their positions to avoid double-counting
	dbTableMatches := patternDBTable.FindAllStringSubmatch(sql, -1)
	for _, match := range dbTableMatches {
		if len(match) >= 3 {
			db, table := resolve(match[1]), resolve(match[2])
			key := db + "." + table
			if !seen[key] {
				seen[key] = true
				refs = append(refs, TableReference{
					Database:    db,
					Measurement: table,
				})
			}
		}
	}

	// Also check JOIN patterns for database.table
	joinDBMatches := patternJoinDBTable.FindAllStringSubmatch(sql, -1)
	for _, match := range joinDBMatches {
		// Group 1 is the join prefix (LEFT JOIN, ASOF JOIN, ...); the
		// database/measurement identifiers are groups 2 and 3.
		if len(match) >= 4 {
			db, table := resolve(match[2]), resolve(match[3])
			key := db + "." + table
			if !seen[key] {
				seen[key] = true
				refs = append(refs, TableReference{
					Database:    db,
					Measurement: table,
				})
			}
		}
	}

	// Extract simple table references (defaults to "default" database)
	// BUT skip tables that are part of database.table patterns we already found
	simpleMatches := patternSimpleTable.FindAllStringSubmatchIndex(sql, -1)
	for _, matchIdx := range simpleMatches {
		if len(matchIdx) >= 4 {
			tableName := resolve(sql[matchIdx[2]:matchIdx[3]])
			table := strings.ToLower(tableName)

			// Skip system tables and already-converted paths
			if shouldSkipTableConversion(table) {
				continue
			}

			// Skip CTE names — they are virtual, not real measurements.
			// Checked on the RESOLVED name too: a quoted reference to an
			// unquoted CTE names the same virtual table.
			if cteNames[table] || cteNames[strings.ToLower(sql[matchIdx[2]:matchIdx[3]])] {
				continue
			}

			// Check if this table name is followed by a dot (meaning it's a database name, not a table)
			endIdx := matchIdx[3]
			if endIdx < len(sql) && sql[endIdx] == '.' {
				// This is actually a database name in "database.table", skip it
				continue
			}

			// Skip table-valued function calls (e.g. generate_series(...),
			// read_csv(...)) — the name is followed by '(', not a real table.
			// SQL allows whitespace before the paren (`generate_series  (…)`),
			// and the query transform treats it as a function regardless, so the
			// extractor must skip whitespace too to stay in parity (else a false
			// default.<fn> ref → 403).
			if isFunctionCallAt(sql, endIdx) {
				continue
			}

			key := "default." + tableName
			if !seen[key] {
				seen[key] = true
				refs = append(refs, TableReference{
					Database:    "default",
					Measurement: tableName,
				})
			}
		}
	}

	// Also check JOIN simple patterns
	joinSimpleMatches := patternJoinSimpleTable.FindAllStringSubmatchIndex(sql, -1)
	for _, matchIdx := range joinSimpleMatches {
		// Group 1 is the join prefix (indices 2:4); the table identifier is
		// group 2, at indices 4:6.
		if len(matchIdx) >= 6 {
			tableName := resolve(sql[matchIdx[4]:matchIdx[5]])
			table := strings.ToLower(tableName)

			if shouldSkipTableConversion(table) {
				continue
			}

			// Skip CTE names — they are virtual, not real measurements.
			// Checked on the RESOLVED name too, as above.
			if cteNames[table] || cteNames[strings.ToLower(sql[matchIdx[4]:matchIdx[5]])] {
				continue
			}

			// Check if this table name is followed by a dot
			endIdx := matchIdx[5]
			if endIdx < len(sql) && sql[endIdx] == '.' {
				continue
			}

			// Skip table-valued function calls (name followed by '(', possibly
			// after whitespace) — see the simple-table loop above.
			if isFunctionCallAt(sql, endIdx) {
				continue
			}

			key := "default." + tableName
			if !seen[key] {
				seen[key] = true
				refs = append(refs, TableReference{
					Database:    "default",
					Measurement: tableName,
				})
			}
		}
	}

	// Tables continuing the FROM list after a cross-join comma (`FROM a, b`,
	// `FROM a, db.b`), which no FROM/JOIN pattern reaches. Located by the same
	// walker the query transform uses, on the same normalised SQL, so the
	// permission check and the executed query agree on the table set (#978).
	// Guards mirror the loops above; the finder already skipped table
	// functions and non-adjacent dots.
	for _, ref := range findCommaJoinRefs(sql) {
		if ref.db != "" {
			db, table := resolve(ref.db), resolve(ref.table)
			key := db + "." + table
			if !seen[key] {
				seen[key] = true
				refs = append(refs, TableReference{Database: db, Measurement: table})
			}
			continue
		}
		tableName := resolve(ref.table)
		table := strings.ToLower(tableName)
		if shouldSkipTableConversion(table) {
			continue
		}
		if cteNames[table] || cteNames[strings.ToLower(ref.table)] {
			continue
		}
		key := "default." + tableName
		if !seen[key] {
			seen[key] = true
			refs = append(refs, TableReference{Database: "default", Measurement: tableName})
		}
	}

	return refs
}

// checkQueryPermissions checks RBAC permissions for all tables referenced in a query
// Returns nil if access is allowed, or an error describing what access was denied
// Uses batch permission checking for efficiency when multiple tables are referenced
func (h *QueryHandler) checkQueryPermissions(c *fiber.Ctx, sql, permission string) error {
	// The x-arc-database header is what the query transform resolves bare
	// names against on this path, so it is also what the check must use.
	// Copied, as defence in depth: c.Get points into the request buffer the
	// next request on the connection reuses. The permission cache copies what
	// it stores itself.
	return h.checkQueryPermissionsForDefaultDB(c, sql, permission, strings.Clone(c.Get("x-arc-database")))
}

// checkQueryPermissionsForDefaultDB is checkQueryPermissions with the database
// that bare (unqualified) table references resolve to supplied explicitly.
//
// It exists because the two callers disagree about where that database comes
// from, and getting it wrong is a bypass in one direction or a false denial in
// the other. /api/v1/query resolves bare names against the x-arc-database
// header, so it passes the header. GET /api/v1/query/:measurement takes its
// database from the ?database= parameter, builds fully-qualified SQL, and hands
// the rewriter an EMPTY header — so a bare reference inside its user-supplied
// `where` fragment resolves to "default", and it must pass "" here. Passing the
// header there instead would check <header>/x while the query reads default/x.
func (h *QueryHandler) checkQueryPermissionsForDefaultDB(c *fiber.Ctx, sql, permission, defaultDB string) error {
	// If no RBAC manager, skip permission check (handled by basic auth middleware)
	// Gated on the checker being WIRED, not on the license. Enforcement must
	// survive a lapsed or revoked license: see the RBAC ENFORCEMENT MODEL note
	// in internal/auth/rbac_manager.go. CheckPermission itself resolves the
	// three cases (admin break-glass, memberships -> RBAC authoritative, no
	// memberships -> coarse permissions), so a deployment without RBAC
	// configured is unaffected.
	if h.rbacManager == nil {
		return nil
	}

	// Get token info from context
	tokenInfo := auth.GetTokenInfo(c)
	if tokenInfo == nil {
		// No token info means basic auth middleware allowed it (or auth disabled)
		return nil
	}

	// Normalise SQL before extracting table references. This MUST match the
	// normalisation that convertSQLToStoragePaths applies downstream, or the
	// permission check and the executed query disagree on which tables are
	// referenced:
	//   - mask string literals so keywords inside them don't false-positive;
	//   - mask FROM inside function bodies (e.g. EXTRACT(YEAR FROM time)) so the
	//     extractor doesn't treat the field as a default.<field> table ref —
	//     that would cause a false-positive denial;
	//   - strip comments so a comment interleaved between FROM/JOIN and the
	//     table name can't hide a reference (SECURITY: RBAC bypass — the query
	//     `SELECT * FROM /* x */ secret.cpu` would otherwise yield zero refs
	//     here yet still execute against secret.cpu after the transform).
	features := scanSQLFeatures(sql)
	normalisedSQL, permMasks := sqlutil.MaskStringLiterals(sql, features.hasQuotes)
	normalisedSQL, _ = sqlutil.MaskFromKeywordsInFunctionBodies(normalisedSQL)
	normalisedSQL = stripSQLComments(normalisedSQL, features.hasDashComment || features.hasBlockComment)

	// Extract table references from the normalised SQL. The identifier-mask
	// table rides along so quoted references are checked under their real
	// names — the same resolution the query transform applies.
	tableRefs := extractTableReferences(normalisedSQL, sqlutil.IdentifierNames(permMasks))

	// Re-point bare "default" references at the database the TRANSFORM will
	// resolve them against. Without this, a user with default.cpu:read could
	// bypass RBAC and query sensitive_db.cpu by setting x-arc-database:
	// sensitive_db — the check would use "default" while the transform used
	// the header. defaultDB is supplied by the caller rather than read here,
	// because the two callers get it from different places; see the doc
	// comment above.
	if defaultDB != "" {
		for i := range tableRefs {
			if tableRefs[i].Database == "default" {
				tableRefs[i].Database = defaultDB
			}
		}
	}
	c.Locals(queryPermissionRefsCtxKey{}, tableRefs)
	if len(tableRefs) == 0 {
		// No tables referenced (e.g., SELECT 1+1)
		return nil
	}

	if h.debugEnabled {
		h.logger.Debug().
			Str("sql", sqlutil.ForLog(sql)).
			Int("table_count", len(tableRefs)).
			Msg("Checking RBAC permissions for query")
	}

	// Build batch request for all table references
	reqs := make([]*auth.PermissionCheckRequest, len(tableRefs))
	for i, ref := range tableRefs {
		reqs[i] = &auth.PermissionCheckRequest{
			TokenInfo:   tokenInfo,
			Database:    ref.Database,
			Measurement: ref.Measurement,
			Permission:  permission,
		}
	}

	// Batch check all permissions (single RBAC data load for same token)
	results := h.rbacManager.CheckPermissionsBatch(reqs)

	// Check for any denials
	for i, result := range results {
		if !result.Allowed {
			ref := tableRefs[i]
			h.logger.Warn().
				Str("database", ref.Database).
				Str("measurement", ref.Measurement).
				Str("permission", permission).
				Str("reason", result.Reason).
				Int64("token_id", tokenInfo.ID).
				Msg("RBAC permission denied")
			return fmt.Errorf("access denied: no %s permission for %s.%s", permission, ref.Database, ref.Measurement)
		}

		if h.debugEnabled {
			h.logger.Debug().
				Str("database", tableRefs[i].Database).
				Str("measurement", tableRefs[i].Measurement).
				Str("permission", permission).
				Str("source", result.Source).
				Msg("RBAC permission granted")
		}
	}

	return nil
}

type queryPermissionRefsCtxKey struct{}

// checkEmittedQueryPermissions checks the scopes the query transform read
// that the source-SQL permission check (checkQueryPermissionsForDefaultDB,
// which leaves its references in c.Locals) did not cover (#764). When the two
// agree, which is every query today, it makes no RBAC call; a scope the
// extractor missed is checked here, and refused, before anything runs.
func (h *QueryHandler) checkEmittedQueryPermissions(c *fiber.Ctx, permission string, emitted []TableReference) error {
	if h.rbacManager == nil || len(emitted) == 0 {
		return nil
	}
	tokenInfo := auth.GetTokenInfo(c)
	if tokenInfo == nil {
		return nil
	}
	checkedRefs, _ := c.Locals(queryPermissionRefsCtxKey{}).([]TableReference)
	var missing []TableReference
	for _, ref := range emitted {
		if !slices.Contains(checkedRefs, ref) && !slices.Contains(missing, ref) {
			missing = append(missing, ref)
		}
	}
	if len(missing) == 0 {
		return nil
	}

	reqs := make([]*auth.PermissionCheckRequest, len(missing))
	for i, ref := range missing {
		reqs[i] = &auth.PermissionCheckRequest{
			TokenInfo: tokenInfo, Database: ref.Database, Measurement: ref.Measurement, Permission: permission,
		}
	}
	results := h.rbacManager.CheckPermissionsBatch(reqs)
	for i, ref := range missing {
		if i >= len(results) || results[i] == nil || !results[i].Allowed {
			h.logger.Warn().Str("database", ref.Database).Str("measurement", ref.Measurement).
				Str("permission", permission).Int64("token_id", tokenInfo.ID).
				Msg("RBAC denied storage scope emitted by query transform")
			return fmt.Errorf("access denied: no %s permission for %s.%s", permission, ref.Database, ref.Measurement)
		}
	}
	return nil
}

// filterReadableMeasurementInfos is filterReadableMeasurements for the
// cross-database listing, which carries its database per row.
func (h *QueryHandler) filterReadableMeasurementInfos(c *fiber.Ctx, infos []MeasurementInfo) []MeasurementInfo {
	if h.rbacManager == nil || len(infos) == 0 {
		return infos
	}
	tokenInfo := auth.GetTokenInfo(c)
	if tokenInfo == nil {
		return infos
	}
	reqs := make([]*auth.PermissionCheckRequest, len(infos))
	for i, info := range infos {
		reqs[i] = &auth.PermissionCheckRequest{
			TokenInfo:   tokenInfo,
			Database:    info.Database,
			Measurement: info.Measurement,
			Permission:  "read",
		}
	}
	results := h.rbacManager.CheckPermissionsBatch(reqs)
	out := make([]MeasurementInfo, 0, len(infos))
	for i, info := range infos {
		if i < len(results) && results[i] != nil && results[i].Allowed {
			out = append(out, info)
		}
	}
	return out
}

// filterReadableMeasurements returns only the measurements the caller may
// read, preserving order. See DatabasesHandler.filterReadableMeasurements —
// the listing gate asks the weak "may you enumerate here" question, so the
// per-name filter is what keeps a listing table-level and stops it disclosing
// names the caller cannot read. One batch call per listing.
func (h *QueryHandler) filterReadableMeasurements(c *fiber.Ctx, database string, names []string) []string {
	if h.rbacManager == nil || len(names) == 0 {
		return names
	}
	tokenInfo := auth.GetTokenInfo(c)
	if tokenInfo == nil {
		return names
	}
	reqs := make([]*auth.PermissionCheckRequest, len(names))
	for i, n := range names {
		reqs[i] = &auth.PermissionCheckRequest{
			TokenInfo:   tokenInfo,
			Database:    database,
			Measurement: n,
			Permission:  "read",
		}
	}
	results := h.rbacManager.CheckPermissionsBatch(reqs)
	out := make([]string, 0, len(names))
	for i, n := range names {
		if i < len(results) && results[i] != nil && results[i].Allowed {
			out = append(out, n)
		}
	}
	return out
}

// checkListingPermission gates enumerating the contents of ONE named database.
//
// It asks CanAccessAnythingIn, not CheckPermission with "*": the latter means
// "may this caller touch every measurement in the database", which denies
// every token whose role carries measurement-level grants — the canonical
// tenant shape. Callers that return names should also filter them per name,
// so a caller never learns the names it cannot read.
func (h *QueryHandler) checkListingPermission(c *fiber.Ctx, database string) error {
	if h.rbacManager == nil {
		return nil
	}
	tokenInfo := auth.GetTokenInfo(c)
	if tokenInfo == nil {
		return nil
	}
	if h.rbacManager.CanAccessAnythingIn(tokenInfo, database, "read") {
		return nil
	}
	h.logger.Warn().
		Str("database", database).
		Int64("token_id", tokenInfo.ID).
		Msg("RBAC denied listing")
	return fmt.Errorf("access denied: no read permission for database '%s'", database)
}

// checkMeasurementPermission checks RBAC permission for a specific database/measurement
// This is a simpler version for endpoints where database/measurement are known directly
func (h *QueryHandler) checkMeasurementPermission(c *fiber.Ctx, database, measurement, permission string) error {
	// If no RBAC manager, skip permission check (handled by basic auth middleware)
	// Gated on the checker being WIRED, not on the license. Enforcement must
	// survive a lapsed or revoked license: see the RBAC ENFORCEMENT MODEL note
	// in internal/auth/rbac_manager.go. CheckPermission itself resolves the
	// three cases (admin break-glass, memberships -> RBAC authoritative, no
	// memberships -> coarse permissions), so a deployment without RBAC
	// configured is unaffected.
	if h.rbacManager == nil {
		return nil
	}

	// Get token info from context
	tokenInfo := auth.GetTokenInfo(c)
	if tokenInfo == nil {
		// No token info means basic auth middleware allowed it (or auth disabled)
		return nil
	}

	result := h.rbacManager.CheckPermission(&auth.PermissionCheckRequest{
		TokenInfo:   tokenInfo,
		Database:    database,
		Measurement: measurement,
		Permission:  permission,
	})

	if !result.Allowed {
		h.logger.Warn().
			Str("database", database).
			Str("measurement", measurement).
			Str("permission", permission).
			Str("reason", result.Reason).
			Int64("token_id", tokenInfo.ID).
			Msg("RBAC permission denied")
		return fmt.Errorf("access denied: no %s permission for %s.%s", permission, database, measurement)
	}

	h.logger.Debug().
		Str("database", database).
		Str("measurement", measurement).
		Str("permission", permission).
		Str("source", result.Source).
		Msg("RBAC permission granted")

	return nil
}

// RegisterRoutes registers query endpoints
func (h *QueryHandler) RegisterRoutes(app *fiber.App) {
	// User-facing read endpoints get the read-auth + catch-up gate (#392) as
	// route-level middleware. The read-auth middleware admits a token that
	// holds read on anything (not just any valid token); each handler then
	// checks every table it reads (checkQueryPermissions and friends). The
	// gate (checkReplicationReady) refuses reads on a shared-object-store
	// cluster node that holds no read lease, and, only with
	// cluster.query_gate_on_catchup, while peer file replication is still
	// drifting.
	//
	// withAnyResourceReadAuth resolves to auth.RequireAnyResourcePermission,
	// which asks RBAC when it is wired, or a no-op passthrough when auth is
	// disabled (h.authManager == nil). It replaced withReadAuth, which asked
	// only the token's coarse permissions and so refused tokens whose read
	// authority comes from RBAC alone (#1559). SetAuthAndRBAC runs before
	// RegisterRoutes (cmd/arc/main.go), so both managers are already set here:
	// the checker is captured now, not looked up per request.
	//
	// Each read also runs on the handler's lifetime (bindQueryLifetime), so
	// shutdown can end the queries still running when its grace is over
	// (#1644). The rebuild route is a write and keeps its own context.
	readAuth := h.bindQueryLifetime(withAnyResourceReadAuth(h.authManager, h.rbacManager))
	app.Post("/api/v1/query", readAuth, h.checkReplicationReady, h.executeQuery)
	// Same execution pipeline as /api/v1/query, but the response is
	// streamed as MessagePack instead of JSON — columnar, typed, and
	// roughly 2-3x faster end-to-end on large result sets. Gated by the
	// duckdb_arrow build tag (no database/sql fallback — see the
	// wire-format dispatch in executeQuery).
	app.Post("/api/v1/query/msgpack", readAuth, h.checkReplicationReady, h.executeQueryMsgPack)
	app.Post("/api/v1/query/estimate", readAuth, h.checkReplicationReady, h.estimateQuery)
	app.Get("/api/v1/measurements", readAuth, h.checkReplicationReady, h.listMeasurements)
	// Registered field schema of a measurement (#914): the columns and types
	// every query binds for it regardless of time range. Read auth plus the
	// per-measurement RBAC check, like every other measurement-scoped read.
	app.Get("/api/v1/databases/:database/measurements/:measurement/schema", readAuth, h.checkReplicationReady, h.getMeasurementSchema)
	// Rebuild the registered schema from a bounded sample of the
	// measurement's files (merging, never dropping a field). Admin only.
	app.Post("/api/v1/databases/:database/measurements/:measurement/schema/rebuild", withAdminAuth(h.authManager), h.rebuildMeasurementSchema)
	app.Get("/api/v1/query/:measurement", readAuth, h.checkReplicationReady, h.queryMeasurement)
	h.registerArrowRoutes(app, readAuth)

	// The distributed cache-invalidate endpoint
	// (POST CacheInvalidatePath) is wired separately in cmd/arc/main.go,
	// conditionally on cluster.shared_secret being configured. It lives
	// in its own file (cache_invalidate.go) because its auth model is
	// HMAC-only, distinct from the user-token auth applied here.
}

// executeQueryMsgPack handles POST /api/v1/query/msgpack. It is a thin
// wrapper that sets the "wire_format" request-local to "msgpack" and
// delegates to executeQuery — every step (auth, RBAC, governance,
// forwarding, transform, timeout, registry, slow-query logging) is
// identical to the JSON path. The wire-format selector is consumed at
// the Arrow dispatch site to route the response stream through the
// msgpack encoder instead of JSON.
//
// Stable as of 26.09.1 (previously experimental). The response shape and
// the "types" vocabulary are a published contract — see wiretypes.go and
// arrowTypeName in query_msgpack_types.go, whose golden test pins every
// string the contract can emit. Changing either is a breaking wire change.
//
// The response is a single msgpack map:
//
//	success, columns, types, data, row_count, execution_time_ms,
//	timestamp, and profile when x-arc-profile is set.
//
// Note "data" is COLUMNAR (an array of numCols arrays), unlike the JSON
// envelope's row-major shape. Both carry the same "types" (JSON since
// #1967).
//
// Requires the duckdb_arrow build tag, which every shipped artifact sets
// and without which Arc refuses to start (#598); the 501 below is
// therefore unreachable in any supported deployment.
func (h *QueryHandler) executeQueryMsgPack(c *fiber.Ctx) error {
	c.Locals(wireFormatLocalsKey, wireFormatMsgPack)
	return h.executeQuery(c)
}

// readForwardOpts is forwardReadOpts for a QueryHandler route: registered in
// this node's query registry under description (empty: not registered), and
// cancelled when its client disconnects.
func (h *QueryHandler) readForwardOpts(route func(context.Context, *http.Request) (*http.Response, error), description string) forwardReadOpts {
	return forwardReadOpts{
		route:       route,
		registry:    h.queryRegistry,
		description: description,
		watch: func(ctx context.Context, c *fiber.Ctx, queryID string, cancel context.CancelFunc) {
			h.watchQueryClientDisconnect(ctx, c.Context().Conn(), queryID, cancel, metrics.DisconnectPathSQLJSON)
		},
		logger: h.logger,
	}
}

// forwardedQueryDescription is the registry's description of a forwarded
// query: its SQL when the body carries one, else the method and URI.
func forwardedQueryDescription(c *fiber.Ctx) string {
	// The raw body only: c.Body() would decompress an encoded body without
	// the caps the answering node applies, which BuildHTTPRequest avoids
	// for the forward itself (#1270). An encoded body is described by its
	// method and URI.
	if len(c.Request().Header.ContentEncoding()) == 0 {
		var req QueryRequest
		if err := json.Unmarshal(c.Request().Body(), &req); err == nil && req.SQL != "" {
			return req.SQL
		}
	}
	return c.Method() + " " + string(c.Request().RequestURI())
}

// queryForwardHeaderBound bounds the wait for a forwarded query's answer to
// start: the peer bounds the query itself, with its timeout and any
// governance limit on the token.
func (h *QueryHandler) queryForwardHeaderBound() time.Duration {
	if h.queryTimeout <= 0 {
		return 0
	}
	return h.queryTimeout + 30*time.Second
}

// listingForwardTimeout bounds a forwarded listing as a local one is bounded.
var listingForwardTimeout = 30 * time.Second // a var so a test can shorten it

// executeQuery handles POST /api/v1/query - returns JSON response
func (h *QueryHandler) executeQuery(c *fiber.Ctx) error {
	start := time.Now()
	// Cache timestamp format once per request to avoid repeated formatting
	timestamp := start.UTC().Format(time.RFC3339)
	// x-arc-freshness (#1760, fresh_flush.go): its refusals come before
	// anything is forwarded, counted or run. Also /api/v1/query/msgpack, in
	// its wire format.
	fresh, refused, refusal := h.freshBegin(c)
	if refused != 0 {
		return respondError(c, refused, refusal, timestamp, start)
	}
	m := metrics.Get()
	m.IncQueryRequests()
	// flushed: the fresh wait succeeded (below, after validation and RBAC).
	var flushed bool
	if fresh {
		defer freshExit(c, &flushed)
	}
	// After freshExit's defer, like the other request validation: a fresh
	// request refused here is answered x-arc-freshness: false (#1760).
	decimalMode, decimalModeErr := requestDecimalMode(c)
	if decimalModeErr != nil {
		m.IncQueryErrors()
		return respondError(c, fiber.StatusBadRequest, decimalModeErr.Error(), timestamp, start)
	}
	if decimalMode == decimalModeExact {
		m.IncQueryErrors()
		return respondError(c, fiber.StatusBadRequest, "x-arc-decimals=exact is supported only for Arrow IPC and Flight SQL", timestamp, start)
	}

	// Check if this request should be forwarded to a reader/writer node
	// Compactor nodes cannot process queries locally, so they forward to readers/writers
	switch QueryForwardDecision(h.router, c) {
	case ForwardAlreadyForwarded:
		// Already-forwarded marker on a node that cannot serve queries
		// locally: a routing loop or a spoofed X-Arc-Forwarded-By header.
		// Return a deterministic error instead of a doomed local attempt.
		m.IncQueryErrors()
		return RespondAlreadyForwarded(c)
	case ForwardToPeer:
		h.logger.Debug().Msg("Forwarding query request to reader/writer node")
		// RouteQuery, not RouteReadQuery: every build accepts a forwarded
		// /query, so no capability gates it. Registered here so
		// /api/v1/queries lists and cancels it.
		o := h.readForwardOpts(h.router.RouteQuery, forwardedQueryDescription(c))
		o.onError = m.IncQueryErrors
		if handled, err := forwardRead(c, h.router, o); handled {
			return err
		}
		goto localProcessing
	}

localProcessing:

	// Query governance enforcement (Enterprise feature - rate limiting and quotas)
	governanceMaxRows, governanceTimeout, governanceRejection := h.checkQueryGovernance(c)
	if governanceRejection != nil {
		return respondError(c, fiber.StatusTooManyRequests, governanceRejection.reason, timestamp, start)
	}

	// Parse request body
	var req QueryRequest
	if err := c.BodyParser(&req); err != nil {
		m.IncQueryErrors()
		return respondError(c, fiber.StatusBadRequest, "Invalid request body: "+err.Error(), timestamp, start)
	}

	// Validate SQL (empty, max length, dangerous patterns)
	canonicalSQL, err := ValidateSQLRequest(req.SQL)
	if err != nil {
		m.IncQueryErrors()
		return respondError(c, fiber.StatusBadRequest, err.Error(), timestamp, start)
	}
	req.SQL = canonicalSQL

	// Extract x-arc-database header for optimized query path
	headerDB := c.Get("x-arc-database")
	if err := validateHeaderDatabase(headerDB); err != nil {
		m.IncQueryErrors()
		return respondError(c, fiber.StatusBadRequest, "invalid x-arc-database header: "+err.Error(), timestamp, start)
	}

	// If header is set, reject cross-database syntax (db.table not allowed)
	if headerDB != "" && hasCrossDatabaseSyntax(req.SQL) {
		m.IncQueryErrors()
		return respondError(c, fiber.StatusBadRequest, "Cross-database queries (db.table syntax) not allowed when x-arc-database header is set", timestamp, start)
	}

	// Normalise before matching SHOW: strip comments and trim whitespace so a
	// comment cannot hide a SHOW command from the anchored regex. Without this,
	// `/* x */ SHOW DATABASES` fails the raw match, falls through to
	// checkQueryPermissions (zero table refs → allowed), and DuckDB strips the
	// comment and executes it — returning the database/table list to a caller
	// the SHOW RBAC gate would have denied. SECURITY: RBAC bypass.
	showNormalised := normalizeSQLForShow(req.SQL)
	if fresh && (showDatabasesPattern.MatchString(showNormalised) || showTablesPattern.MatchString(showNormalised)) {
		m.IncQueryErrors()
		freshReason(c, fresh, freshnessReasonShow)
		return respondError(c, fiber.StatusBadRequest, "x-arc-freshness is not supported on SHOW commands; the query was not run", timestamp, start)
	}

	// Handle SHOW DATABASES command. A caller with a grant covering every
	// database sees them all; any other sees the databases it can read
	// something in (#1562). The route door has already required read
	// somewhere.
	if showDatabasesPattern.MatchString(showNormalised) {
		visible, unavailable := databaseListingFilter(c, h.rbacManager)
		if unavailable {
			m.IncQueryErrors()
			return respondError(c, fiber.StatusServiceUnavailable, "permission store unavailable; retry later", timestamp, start)
		}
		return h.handleShowDatabases(c, start, visible)
	}

	// Handle SHOW TABLES/MEASUREMENTS command
	if matches := showTablesPattern.FindStringSubmatch(showNormalised); matches != nil {
		// Resolve the target database the same way the command does: explicit
		// `FROM db` wins, else the x-arc-database header is the implicit target,
		// else "default". Checking a different database than the listing targets
		// would be an RBAC bypass (handleShowTables lists `database` below).
		database := "default"
		if len(matches) > 1 && matches[1] != "" {
			database = matches[1]
		} else if headerDB != "" {
			database = headerDB
		}
		// Validate the resolved database name before it reaches storage. The
		// SHOW regex permits a quoted/dotted token, so `SHOW TABLES FROM ..`
		// would otherwise traverse out of the storage root when RBAC is
		// disabled (handleShowTables lists `database + "/"`). validateIdentifier
		// rejects anything but alphanumeric/underscore/hyphen.
		if err := validateIdentifier(database); err != nil {
			m.IncQueryErrors()
			return respondError(c, fiber.StatusBadRequest, "invalid database name: "+err.Error(), timestamp, start)
		}
		// Check RBAC - user needs read permission on the specific database
		// A NAMED database's contents require only "some read grant inside this
		// database" (Measurement: ""), not a grant covering every measurement in
		// it (Measurement: "*"). Asking "*" denies every token whose role carries
		// measurement-level grants — the canonical tenant shape, and the whole
		// reason rbac_measurement_permissions exists — because matchPattern("cpu",
		// "*") is false. Listing every database shows only those the caller
		// can read something in (databaseListingFilter, #1562).
		if err := h.checkListingPermission(c, database); err != nil {
			m.IncQueryErrors()
			return respondError(c, fiber.StatusForbidden, fmt.Sprintf("access denied: no read permission for database '%s'", database), timestamp, start)
		}
		return h.handleShowTables(c, start, database)
	}

	// Check RBAC permissions for all tables referenced in the query
	if err := h.checkQueryPermissions(c, req.SQL, "read"); err != nil {
		m.IncQueryErrors()
		freshReason(c, fresh, freshnessReasonForbidden)
		return respondError(c, fiber.StatusForbidden, err.Error(), timestamp, start)
	}

	// Compute effective timeout. Its deadline bounds the transform below and
	// the execution after it (#1482).
	effectiveTimeout := h.queryTimeout
	if governanceTimeout > 0 {
		effectiveTimeout = governanceTimeout
	}
	deadline := requestDeadline(effectiveTimeout)

	// x-arc-freshness: flush the measurements the query reads and wait for
	// them, outside the read gate, before its SQL is built below.
	if fresh {
		if status, msg := h.freshWait(c, req.SQL, headerDB, effectiveTimeout, deadline); status != 0 {
			return respondError(c, status, msg, timestamp, start)
		}
		if freshAfterWaitHook != nil {
			freshAfterWaitHook()
		}
		flushed = true
		// Every execution clock below (execution_time_ms, the latency
		// metrics, the stream outcome, the slow-query log) starts after the
		// wait, which X-Arc-Freshness-Wait-Ms and
		// arc_query_fresh_flush_seconds report. The deadline does not: it
		// bounds the whole request.
		start = time.Now()
	}

	// A read in flight, from before its SQL is built until its statement is
	// bound (internal/readgate): a job that swaps files waits for it.
	entered, leave := h.reads.EnterAt()
	// Held until an arcx-served stream ends, when there is one (#1858).
	defer holdRead(c.Context(), leave)()
	// One now() for the request, after the fresh wait: the pruner's file
	// list, the transform cache key and the arcx router's time bounds all
	// read it (pruning.WithQueryNow).
	queryNow := h.requestNow()
	// Convert SQL to storage paths
	transformCtx, cancelTransform := transformContext(c.Context(), deadline)
	transformCtx = pruning.WithQueryNow(transformCtx, queryNow)
	convertedSQL, cached, emittedRefs, err := h.getTransformedSQLForQueryWithRefs(transformCtx, req.SQL, headerDB)
	cancelTransform()
	if err != nil {
		m.IncQueryErrors()
		if errors.Is(err, errQueryTimedOut) {
			m.IncQueryTimeouts()
			h.logTransformTimeout(req.SQL, effectiveTimeout)
		}
		return respondError(c, transformErrorStatus(err), err.Error(), timestamp, start)
	}
	if err := h.checkEmittedQueryPermissions(c, "read", emittedRefs); err != nil {
		m.IncQueryErrors()
		return respondError(c, fiber.StatusForbidden, err.Error(), timestamp, start)
	}

	// arcx decline census (no-op stub in stock builds; no query text is emitted).
	h.recordArcxShapeCensus(req.SQL, headerDB, queryNow)

	if h.debugEnabled {
		h.logger.Debug().
			Str("original_sql", sqlutil.ForLog(req.SQL)).
			Str("converted_sql", sqlutil.ForLog(convertedSQL)).
			Bool("cache_hit", cached).
			Str("header_db", headerDB).
			Msg("Executing query")
	}

	var columns []string
	var profile *database.QueryProfile

	// Register query with management registry if available
	var queryID string
	var queryCtx context.Context
	if h.queryRegistry != nil {
		var tokenID int64
		var tokenName string
		if tokenInfo := auth.GetTokenInfo(c); tokenInfo != nil {
			tokenID = tokenInfo.ID
			tokenName = tokenInfo.Name
		}
		queryID, queryCtx = h.queryRegistry.Register(
			c.UserContext(), req.SQL, tokenID, tokenName, c.IP(),
		)
		c.Set("X-Arc-Query-ID", queryID)
	}

	// Check for profiling mode
	profileMode := c.Get("x-arc-profile") == "true"

	// Execute the query (one DuckDB query; DuckDB reads the pruned partitions
	// in parallel itself).

	// Create context with timeout if configured (0 = no timeout)
	ctx := c.UserContext()
	if queryCtx != nil {
		ctx = queryCtx
	}
	var cancel context.CancelFunc
	if !deadline.IsZero() {
		ctx, cancel = context.WithDeadline(ctx, deadline)
		// Note: cancel is called inside the stream writer callback, not deferred here,
		// because the stream writer runs after this function returns.
	}
	if cancel == nil {
		ctx, cancel = context.WithCancel(ctx)
	}
	// The arcx router reads the transform's instant from here.
	ctx = pruning.WithQueryNow(ctx, queryNow)
	// Stopped if this node loses its cluster read lease (readgate.Bind).
	cancel = h.reads.Bind(entered, ctx, cancel)
	recordDisconnect := h.watchQueryClientDisconnect(ctx, c.Context().Conn(), queryID, cancel, metrics.DisconnectPathSQLJSON)

	// arcx router hook. Decides eligibility on the RAW req.SQL (date_trunc
	// still intact, before rewriteDateTrunc's epoch rewrite) and, in serve
	// mode, may serve the response from the arcx engine. In shadow mode (the
	// default when built with -tags=arcx_engine) it compares arcx vs DuckDB
	// off to the side and returns false, so the DuckDB dispatch below serves
	// untouched. Without the tag this is a no-op stub — stock Arc is
	// unaffected. See internal/arcxrouter + docs 2026-07-05-router-phase1.
	// Build the governance/registry callbacks the arcx serve path needs to record the
	// same success/rows/latency + registry completion as the DuckDB path (else arcx-served
	// queries vanish from metrics and leak registry entries). Same closures as the DuckDB
	// dispatch below (queryID is set above, before this hook).
	var arcxOnComplete func(int)
	var arcxOnFail func(string)
	if h.queryRegistry != nil && queryID != "" {
		arcxOnComplete = func(rc int) {
			h.queryRegistry.RecordRowCap(queryID, reachedRowCap(governanceMaxRows, int64(rc)))
			h.queryRegistry.Complete(queryID, rc)
		}
		arcxOnFail = func(msg string) { h.queryRegistry.Fail(queryID, msg) }
	}
	if h.tryArcxRouter(c, ctx, cancel, start, req.SQL, headerDB, convertedSQL,
		governanceMaxRows, arcxOnComplete, arcxOnFail) {
		// The arcx serve path owns `cancel` (called inside its async stream writer),
		// so do NOT cancel here — that would cancel the in-flight stream.
		return nil
	}

	// Arrow-native path: bypasses database/sql row scanning entirely — reads typed
	// values directly from DuckDB's internal Arrow columnar chunks.
	//
	// Wire-format selector: the msgpack endpoint
	// (POST /api/v1/query/msgpack) sets c.Locals("wire_format", "msgpack")
	// in its wrapper handler so this dispatch can route to the msgpack
	// streamer instead of JSON. Unknown / missing values default to JSON.
	// When the msgpack dispatch fails ("handled=false", e.g. driver
	// doesn't implement Arrow), we return 501 instead of falling back
	// to database/sql — the entire reason for the msgpack endpoint is
	// the typed Arrow encode, and a Scan-based fallback would silently
	// defeat that contract.
	arrowDispatch := arrowJSONQueryFunc
	isMsgPack := isMsgPackWire(c)
	if isMsgPack {
		arrowDispatch = arrowMsgPackQueryFunc
	}
	// When built without -tags=duckdb_arrow, arrowMsgPackQueryFunc
	// is nil; the JSON path would silently fall through to the
	// database/sql route, but a msgpack client must NOT receive
	// JSON. Short-circuit to 501 here so the wire-format contract
	// is preserved end-to-end.
	if isMsgPack && arrowDispatch == nil {
		if cancel != nil {
			cancel()
		}
		return respondError(c, fiber.StatusNotImplemented, "msgpack query path requires the duckdb_arrow build tag", timestamp, start)
	}
	if arrowDispatch != nil {
		var onComplete func(int)
		var onFail func(string)
		var onTimeout func()
		if h.queryRegistry != nil && queryID != "" {
			onComplete = func(rc int) {
				h.queryRegistry.RecordRowCap(queryID, reachedRowCap(governanceMaxRows, int64(rc)))
				h.queryRegistry.Complete(queryID, rc)
			}
			onFail = func(msg string) {
				if !h.endedByShutdown(queryID) {
					h.queryRegistry.Fail(queryID, msg)
				}
			}
			onTimeout = func() { h.queryRegistry.TimedOut(queryID) }
		}
		_, handled := arrowDispatch(h, c, ctx, cancel, convertedSQL, profileMode, governanceMaxRows, start, timestamp, onComplete, onFail, onTimeout)
		if handled {
			// Arrow path handled the response — registry callbacks are invoked
			// inside executeArrowJSONQuery / executeArrowMsgPackQuery (either
			// directly for errors, or via the async stream writer callback
			// for success).
			return nil
		}
		if isMsgPack {
			// No database/sql fallback for the msgpack endpoint — return 501.
			if cancel != nil {
				cancel()
			}
			return respondError(c, fiber.StatusNotImplemented, "msgpack query path requires the duckdb_arrow build tag", timestamp, start)
		}
		// handled=false means Arrow path declined (e.g., driver issue).
		// Fall through to database/sql path.
	}

	var rows *sql.Rows
	var profileConn *sql.Conn // pinned connection for profiled queries — caller must close

	if profileMode {
		// Use profiled query to capture timing breakdown (with timeout support)
		rows, profileConn, profile, err = h.db.QueryWithProfileContext(ctx, convertedSQL)
	} else {
		rows, err = h.db.QueryContext(ctx, convertedSQL)
	}

	if err != nil {
		// The cause must be read before cancel() turns it into Canceled.
		ctxErr := ctx.Err()
		if cancel != nil {
			cancel()
		}
		// "No files found": an empty result for a measurement with no data
		// yet, a retryable 503 for a partition removed mid-query
		// (classifyNoFiles).
		kind := h.classifyNoFiles(err)
		if kind == noFilesVanished {
			m.RecordQueryFailure(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
			if h.queryRegistry != nil && queryID != "" {
				h.queryRegistry.Fail(queryID, vanishedPartitionMessage)
			}
			c.Set(fiber.HeaderRetryAfter, "1")
			return c.Status(fiber.StatusServiceUnavailable).JSON(QueryResponse{
				Success:         false,
				Error:           vanishedPartitionMessage,
				ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
				Timestamp:       timestamp,
			})
		}
		if kind == noFilesEmpty {
			h.logger.Info().Str("sql", sqlutil.ForLog(req.SQL)).Msg("No files found for measurement, returning empty result")
			m.IncQuerySuccess()
			// As the Arrow-JSON and MessagePack paths: an empty result is a
			// completed execution, in the lifetime average too (#1292).
			m.RecordQueryLatencyForEngine(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
			if h.queryRegistry != nil && queryID != "" {
				h.queryRegistry.Complete(queryID, 0)
			}
			return c.JSON(QueryResponse{
				Success:         true,
				Columns:         []string{},
				Data:            [][]interface{}{},
				RowCount:        0,
				ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
				Timestamp:       timestamp,
			})
		}

		m.RecordQueryFailure(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
		// Check if it was a timeout
		if effectiveTimeout > 0 && ctxErr == context.DeadlineExceeded {
			m.IncQueryTimeouts()
			if h.queryRegistry != nil && queryID != "" {
				h.queryRegistry.TimedOut(queryID)
			}
			h.logger.Error().Err(err).Str("sql", sqlutil.ForLog(req.SQL)).Dur("timeout", effectiveTimeout).Msg("Query timed out")
			return c.Status(fiber.StatusGatewayTimeout).JSON(QueryResponse{
				Success:         false,
				Error:           "Query timed out",
				ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
				Timestamp:       timestamp,
			})
		}
		if ctxErr == context.Canceled && h.endedByShutdown(queryID) {
			h.logger.Warn().Str("sql", sqlutil.ForLog(req.SQL)).Str("query_id", queryID).Msg("Query cancelled at shutdown")
			return c.Status(fiber.StatusServiceUnavailable).JSON(QueryResponse{
				Success:         false,
				Error:           "Server shutting down",
				ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
				Timestamp:       timestamp,
			})
		}
		if h.queryRegistry != nil && queryID != "" {
			if ctxErr == context.Canceled {
				// Cancelled by Cancel() (DELETE /api/v1/queries/:id or a
				// client disconnect), which recorded it — no-op.
			} else {
				h.queryRegistry.Fail(queryID, "Query execution failed")
			}
		}
		h.logger.Error().Err(err).Str("sql", sqlutil.ForLog(req.SQL)).Msg("Query execution failed")
		return c.Status(fiber.StatusInternalServerError).JSON(QueryResponse{
			Success:         false,
			Error:           clientErrText(h.logger, err),
			ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
			Timestamp:       timestamp,
		})
	}

	// Get column names
	columns, err = rows.Columns()
	if err != nil {
		rows.Close()
		if profileConn != nil {
			profileConn.Close()
		}
		if cancel != nil {
			cancel()
		}
		m.RecordQueryFailure(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
		h.logger.Error().Err(err).Msg("Failed to get column names")
		return c.Status(fiber.StatusInternalServerError).JSON(QueryResponse{
			Success:         false,
			Error:           clientErrText(h.logger, err),
			ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
			Timestamp:       timestamp,
		})
	}

	// Get column types for typed JSON serialization
	columnTypes, err := rows.ColumnTypes()
	var colTypes []colType
	if err == nil {
		colTypes = mapColumnTypes(columnTypes)
	} else {
		// Fallback: treat all columns as strings
		colTypes = make([]colType, len(columns))
	}

	// Capture token name before async callback (Fiber context not safe in callbacks)
	tokenName := getTokenName(c)
	tokenID := getTokenID(c)

	// Stream typed JSON response directly to HTTP — no full-response buffering.
	// streamCtx captures the timeout-aware context so per-row cancellation
	// can fire inside the streaming callback. See C5.
	streamCtx := ctx
	c.Set("Content-Type", "application/json")
	outcome := newQueryStreamOutcome(metrics.QueryEngineDuckDB, start)
	h.setDirectBodyStream(c.Context(), cancel, nil, "query_json", func() {
		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.Fail(queryID, "stream writer panicked")
		}
	}, func(w *bufio.Writer) {
		// One defer preserving the original order: rows first, then the
		// pinned profiling connection, then the timeout context.
		defer func() {
			rows.Close()
			if profileConn != nil {
				profileConn.Close()
			}
			if cancel != nil {
				cancel()
			}
		}()
		rowCount, streamErr := streamTypedJSONFunc(streamCtx, w, columns, colTypes, rows, governanceMaxRows, profile, start, timestamp)
		streamErr = firstStreamWriteError(streamErr, w.Flush())

		// Reported before the error branch below: a stream can reach the
		// cap and then fail on the way out, and the envelope marks it
		// capped either way, so the operator-side record has to fire on
		// both paths or it would go missing in the one case where the
		// result is both capped and truncated (#724).
		h.logGovernanceRowCap("json", convertedSQL, tokenID, tokenName, governanceMaxRows, int64(rowCount))
		// Same reasoning for the history entry (#728): recorded here,
		// before the disposition below, so a result that reached the cap
		// and then failed keeps the cap instead of losing it on the
		// Fail/TimedOut path.
		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.RecordRowCap(queryID, reachedRowCap(governanceMaxRows, int64(rowCount)))
		}

		// If the stream terminated mid-flight (Scan / Err / ctx
		// cancel) record as failure even though the JSON envelope
		// was already sent — operators must see the partial-result
		// signal. See review/query-path-criticals C5.
		if streamErr != nil {
			outcome.fail()
			if h.queryRegistry != nil && queryID != "" {
				if errors.Is(streamErr, context.DeadlineExceeded) {
					h.queryRegistry.TimedOut(queryID)
				} else {
					h.queryRegistry.Fail(queryID, sqlutil.SanitizeErrText(streamErr.Error()))
				}
			}
			// Per-handler client-disconnect counter (#426).
			if isClientError(streamErr) {
				recordDisconnect()
			}
			// Warn for client-disconnect / context expiry (headers already
			// committed, partial result was delivered). Error for genuine
			// server-side failures (scanner, db iteration).
			h.streamErrEvent(streamErr).Err(streamErr).
				Int("rows_sent", rowCount).
				Float64("execution_time_ms", float64(time.Since(start).Milliseconds())).
				Msg("Query stream truncated after headers committed; client received partial result")
			return
		}

		if h.queryRegistry != nil && queryID != "" {
			h.queryRegistry.Complete(queryID, rowCount)
		}
		outcome.succeed(int64(rowCount))

		h.logger.Info().
			Int("row_count", rowCount).
			Float64("execution_time_ms", float64(time.Since(start).Milliseconds())).
			Msg("Query completed")
		h.logSlowQuery(convertedSQL, start, rowCount, tokenName)
	}, outcome.fail)
	return nil
}

// duckdbMessage returns the message of a DuckDB error of type t, as DuckDB
// wrote it ("<Type> Error: ..."), unwrapping Arc's own wrapping.
//
// The classifiers below match on DuckDB's text, so they must read only an
// error DuckDB raised, and only from its start: DuckDB echoes user text in
// other errors (a failed CAST quotes the literal, error() its argument, a
// Binder error the SQL), and a query could otherwise forge "a file vanished"
// to get a 503 and wipe the node's caches, or forge "no files" to get an
// empty success (#1355 review).
func duckdbMessage(err error, t duckdb.ErrorType) (string, bool) {
	var de *duckdb.Error
	if !errors.As(err, &de) || de.Type != t {
		return "", false
	}
	return de.Msg, true
}

// quotedAfter returns the text between quote and the next quote when msg
// starts with lead+quote, and that text is followed by tail.
func quotedAfter(msg, lead, quote, tail string) (string, bool) {
	rest, ok := strings.CutPrefix(msg, lead+quote)
	if !ok {
		return "", false
	}
	end := strings.Index(rest, quote)
	if end <= 0 || !strings.HasPrefix(rest[end+len(quote):], tail) {
		return "", false
	}
	return rest[:end], true
}

// isNoFilesFoundError checks if a DuckDB error is the "No files found" IO error.
// This occurs when read_parquet glob pattern matches zero files on S3/Azure/local storage.
// What it means is classifyNoFiles's call: no data yet, or a pattern that
// vanished.
func isNoFilesFoundError(err error) bool {
	_, ok := noFilesPattern(err)
	return ok
}

// noFilesPattern returns the pattern a DuckDB "No files found" error names.
func noFilesPattern(err error) (string, bool) {
	msg, ok := duckdbMessage(err, duckdb.ErrorTypeIO)
	if !ok {
		return "", false
	}
	return quotedAfter(msg, "IO Error: No files found that match the pattern ", `"`, "")
}

// noFilesKind classifies a DuckDB "No files found" error.
type noFilesKind int

const (
	// noFilesOther: not that error, or a missing schema anchor; an error.
	noFilesOther noFilesKind = iota
	// noFilesEmpty: the measurement's unpruned glob matched nothing, which
	// answers an empty result (a measurement with no data yet).
	noFilesEmpty
	// noFilesVanished: a pruned partition, or a file one of Arc's patterns
	// matched, disappeared after the query was planned or while it was
	// scanned. The answer is unknown, never empty.
	noFilesVanished
)

// vanishedPartitionMessage is what a client sees for noFilesVanished: the
// condition is transient and a retry re-plans, so it is a 503 with
// Retry-After rather than DuckDB's text (which names storage paths).
const vanishedPartitionMessage = "data read by this query was removed while it ran (retention, compaction or a delete); retry the query"

// classifyNoFiles reports how a query error is answered.
//
// Only the measurement's unpruned "**/*.parquet" glob matching nothing means
// "no rows". Every other pattern Arc hands DuckDB (an hour or day partition
// glob, an explicit file from file-time pruning) was listed when the query
// was planned, so its absence at execution means files were removed in
// between: retention, compaction or a DELETE took that hour while the query
// was in flight, or a cached transform outlived the files. Answering an empty
// result there dropped every row of the query, not just that hour's, with
// success:true. The caches are cleared so the next attempt re-plans. (A tiered
// read keeps a remote path it could not verify when its listing fails, so
// "listed" is not always "checked".)
//
// DuckDB expands a glob at bind and opens each file as the scan reaches it,
// so a file removed in between fails with a different text (vanishedFile):
// compaction deleting a batch's inputs while a query reads the hour (#1355).
// That is the same condition and gets the same answer.
//
// One more pattern ends in "**/*.parquet" and is NOT the measurement's: the
// day-wide glob a day is read through when its listing FAILED
// (pruning.IsDayWideGlob). It was never listed, so its matching nothing is
// not a removal; but it stood in for that day's partitions, and an empty
// answer for it would be the whole query's. It gets the retryable answer,
// with its own log line, since the client message's "removed while it ran"
// is not what happened.
// Measured through the built binary on SeaweedFS S3 (DuckDB 1.5.6,
// 2026-11-21): DuckDB names that glob as Arc wrote it,
// "s3://bucket/prefix/db/m/2026/11/17/**/*.parquet", and the query answers
// 503 where it would have answered an empty result. The same holds for
// azure:// (DuckDB's azure extension, on the Azurite emulator) and gs://
// (Google Cloud Storage); see pruning's canWidenDay for those runs.
//
// A "**" glob can still be one of several patterns a tiered read combines,
// so an empty answer for it is only as right as it was before this check.
func (h *QueryHandler) classifyNoFiles(err error) noFilesKind {
	if path, remote, ok := vanishedFile(err); ok {
		if !h.plannedFile(path, remote) {
			return noFilesOther
		}
		h.invalidateAfterVanished(path, remote)
		return noFilesVanished
	}
	if !isNoFilesFoundError(err) || h.missingAnchor(err) {
		return noFilesOther
	}
	pattern, ok := noFilesPattern(err)
	// A day read through one recursive glob because its listing failed
	// (pruning.IsDayWideGlob) also ends in "**/*.parquet". It matching
	// nothing does not mean the measurement is empty: it stood in for that
	// day's partitions, and an empty answer for it would be the whole
	// query's answer. It is a pruned partition like any other.
	if !ok {
		return noFilesEmpty
	}
	if strings.HasSuffix(pattern, "**/*.parquet") {
		// The date shape is checked without a root first, so a query on an
		// empty measurement does not derive the storage root for nothing.
		switch {
		case h.coldGlobAfterRemoval(pattern):
			// The measurement's glob on the cold tier, matching nothing
			// while Arc removes cold files or just has: the read was
			// planned when the last cold file was still there. Its other
			// paths hold rows (the files that replaced it, #1825), and an
			// empty answer would leave them out.
			h.logger.Warn().Str("pattern", pattern).
				Msg("A measurement's cold files were removed while a query that read them was being planned; answering 503 so the query is retried without the cold tier")
		case !pruning.IsDayWideGlob(pattern, "") || !pruning.IsDayWideGlob(pattern, h.storageRoot()):
			return noFilesEmpty
		default:
			h.logger.Warn().Str("pattern", pattern).
				Msg("A day was read whole because its storage listing failed, and it holds no files; answering 503 so the query is retried once the listing works")
		}
	}
	h.invalidateAfterVanished(pattern, false)
	return noFilesVanished
}

// storageRoot is the root every glob of the primary storage is built under
// ("s3://bucket/prefix/", a local directory with its separator), or "" when
// it cannot be derived. It is GetStoragePath's own root, taken from a path
// it builds, so the two cannot disagree.
func (h *QueryHandler) storageRoot() string {
	if h.storage == nil {
		return ""
	}
	const tail = "d/m/**/*.parquet"
	path, err := storage.GetStoragePath(h.storage, "d", "m")
	if err != nil || !strings.HasSuffix(path, tail) {
		return ""
	}
	return strings.TrimSuffix(path, tail)
}

// vanishedFile returns the file a DuckDB scan could not open because it no
// longer existed, and whether it is an object-store URL. The texts were
// measured with the duckdb-go Arc ships; the local one is pinned by
// TestVanishedFileTexts, and the S3 and Azure ones were recorded against
// SeaweedFS 4.47 and Azurite 3.35 (TestClassifyVanishedFile):
//
//	local: IO Error: Cannot open file "<path>": No such file or directory
//	S3:    HTTP Error: HTTP GET error reading '<url>' in region '<r>' (HTTP 404 Not Found)
//	GCS:   the S3 form, '<url>' the gs:// URL and region '' (recorded against
//	       real GCS, #1105)
//	Azure: IO Error: AzureStorageFileSystem open file '<url>' failed with code 'BlobNotFound', ...
//
// Each must be a DuckDB error of that type and start with that text
// (duckdbMessage). The S3 reason phrase after the status code comes from the
// server, so it is not matched.
func vanishedFile(err error) (path string, remote bool, ok bool) {
	if msg, ok := duckdbMessage(err, duckdb.ErrorTypeIO); ok {
		if p, ok := quotedAfter(msg, "IO Error: Cannot open file ", `"`, ": No such file or directory"); ok {
			return p, false, true
		}
		if p, ok := quotedAfter(msg, "IO Error: AzureStorageFileSystem open file ", "'", " failed with code 'BlobNotFound'"); ok {
			return p, true, true
		}
	}
	if msg, ok := duckdbMessage(err, duckdb.ErrorTypeHTTP); ok {
		if p, ok := quotedAfter(msg, "HTTP Error: HTTP GET error reading ", "'", ""); ok {
			tail := strings.TrimPrefix(msg, "HTTP Error: HTTP GET error reading '"+p+"'")
			if i := strings.Index(tail, "(HTTP "); i >= 0 && strings.HasPrefix(tail[i:], "(HTTP 404") {
				return p, true, true
			}
		}
	}
	return "", false, false
}

// plannedFile reports whether a file a scan could not open is one Arc's
// patterns matched: a Parquet file under the local storage root, or, on a
// node that reads an object store (primary storage or a cold tier), a
// Parquet object. Arc builds every object path DuckDB reads. A missing
// schema anchor is not one: it keeps #1333's handling (missingAnchorPath).
func (h *QueryHandler) plannedFile(path string, remote bool) bool {
	if !strings.HasSuffix(path, ".parquet") {
		return false
	}
	if remote {
		return h.readsObjectStore()
	}
	if !underRoot(path, h.getStorageBasePath()) {
		return false
	}
	return !h.missingAnchorPath(path)
}

// readsObjectStore reports whether this node's queries read an object store:
// its primary storage, or a tiering cold tier. Any non-local primary, by
// Type() rather than by a list of concrete types, which missed every backend
// added after it (#1105).
func (h *QueryHandler) readsObjectStore() bool {
	if h.storage != nil && h.storage.Type() != "local" {
		return true
	}
	return h.tieringManager != nil
}

// underRoot reports whether path is inside root, matching at a separator so
// /data-other is not inside /data, and a root of "/" or with a trailing slash
// still works. An empty root (an object-store primary) holds nothing local.
func underRoot(path, root string) bool {
	return root != "" && strings.HasPrefix(path, strings.TrimSuffix(root, "/")+"/")
}

// invalidateAfterVanished clears the query caches after a vanished partition
// or file, at most once per second: an object-store listing that keeps
// failing keeps unverified paths in every plan, and a node-wide wipe per
// query would defeat the caches for everyone else. For an object it also
// clears cache_httpfs, on its own once-per-second gate: a cached listing
// still names the removed object, and until the entry expired every retry
// failed the same way while Retry-After said 1 s. The clear runs in the
// background: it takes a pooled connection, and this request's 503 must not
// wait behind running queries for one.
func (h *QueryHandler) invalidateAfterVanished(path string, remote bool) {
	now := time.Now().UnixNano()
	if remote {
		if last := h.vanishedHTTPClearedAt.Load(); now-last >= int64(time.Second) && h.vanishedHTTPClearedAt.CompareAndSwap(last, now) {
			clear := h.clearHTTPCache
			if clear == nil {
				clear = h.db.ClearHTTPCacheQuietly
			}
			go clear()
		}
	}
	last := h.vanishedInvalidatedAt.Load()
	if now-last < int64(time.Second) || !h.vanishedInvalidatedAt.CompareAndSwap(last, now) {
		return
	}
	h.pruner.InvalidateAllCaches()
	h.queryCache.Invalidate()
	h.logger.Warn().Str("path", path).
		Msg("Data a query read was removed while it ran (retention, compaction or DELETE); query caches cleared, the query answers 503 rather than an error or an empty result. If this path keeps appearing, it is missing for good (e.g. a dangling link under the storage root), not in flight")
}

// SQLValidationError represents an error from SQL validation
type SQLValidationError struct {
	Message string
}

func (e *SQLValidationError) Error() string {
	return e.Message
}

// ValidateSQLRequest validates an SQL query for common issues.
// Returns nil if valid, or an error with appropriate message.
// This is a shared function used by multiple query endpoints.
//
// SECURITY: The denylist regex must run on a normalised version of the
// SQL — comments stripped (so `DROP /* */ TABLE x` does not bypass the
// `\b...\b` token boundary) and string literals masked (so `SELECT
// 'DROP TABLE x'` does not false-positive). The cost is one full pass
// over the SQL; for the 10KB cap that's microseconds.
// transformCacheMaxSQLLength is the longest statement whose transform is
// cached: the default SQL cap, so a raised cap leaves the cache's memory
// bound where it was.
const transformCacheMaxSQLLength = config.DefaultMaxSQLLength

// maxSQLLength is query.max_sql_length (#1448). Zero, before main sets it
// and in tests that never do, means config.DefaultMaxSQLLength.
var maxSQLLength atomic.Int64

// SetMaxSQLLength sets the SQL length cap ValidateSQLRequest enforces. Load
// has already checked the value's range; n <= 0 restores the default.
func SetMaxSQLLength(n int) { maxSQLLength.Store(int64(n)) }

// MaxSQLLength is the SQL length cap in force.
func MaxSQLLength() int {
	if n := maxSQLLength.Load(); n > 0 {
		return int(n)
	}
	return config.DefaultMaxSQLLength
}

// ValidateSQLRequest checks a statement for the query API and returns the
// text every later step must use: the statement with the Unicode spaces
// DuckDB's parser replaces before parsing already replaced
// (sqlutil.StripUnicodeSpaces). Permission checks, rewrites and execution
// all read that text, so they read the statement DuckDB will run; reading
// the original would let a Unicode space mean an identifier byte to Arc and
// a separator to DuckDB. Callers must use the returned SQL, never the
// argument, from here on.
func ValidateSQLRequest(sql string) (string, error) {
	// The length cap applies to what the client sent; the canonical text
	// can only be shorter.
	if max := MaxSQLLength(); len(sql) > max {
		return "", &SQLValidationError{Message: fmt.Sprintf("SQL query exceeds maximum length (%d characters; query.max_sql_length)", max)}
	}
	canonical := sqlutil.StripUnicodeSpaces(sql)
	if err := validateSQLRequest(canonical); err != nil {
		return "", err
	}
	return canonical, nil
}

func validateSQLRequest(sql string) error {
	if strings.TrimSpace(sql) == "" {
		return &SQLValidationError{Message: "SQL query is required"}
	}

	if max := MaxSQLLength(); len(sql) > max {
		return &SQLValidationError{Message: fmt.Sprintf("SQL query exceeds maximum length (%d characters; query.max_sql_length)", max)}
	}

	// DuckDB reads a statement as a C string and stops at the first NUL, in
	// a string literal or anywhere else, so it would run a different query
	// from the one checked here. The storage-path rewrite also uses NUL as
	// its marker for a rewritten reference (#1482) and refuses one itself.
	if strings.IndexByte(sql, 0) >= 0 {
		return &SQLValidationError{Message: "SQL query must not contain a NUL byte"}
	}

	// Normalise before denylist check: mask string literals so keywords
	// inside literals don't false-positive, then strip comments so
	// keywords interleaved with comments don't slip past token
	// boundaries (`DROP /* */ TABLE x`).
	//
	// SECURITY: the SQL is masked exactly as written. Backticks were once
	// mapped to double quotes first, on the belief that DuckDB quotes
	// identifiers with them; it does not. The mapping also rewrote a backtick
	// inside a "…" identifier or a '…' literal, so every check below scanned a
	// different statement from the one DuckDB runs (#1480). An unquoted
	// backtick is refused instead. The one exception is SHOW TABLES FROM a
	// backtick-quoted name, which the query handlers answer or refuse before
	// DuckDB; the checks below still run on it unmapped.
	if hasUnquotedBacktick(sql) && !isArcAnsweredShow(sql) {
		return &SQLValidationError{Message: errUnquotedBacktick}
	}
	features := scanSQLFeatures(sql)
	normalised, vMasks := sqlutil.MaskStringLiterals(sql, features.hasQuotes)
	// The transform restores placeholders by their text after the checks
	// below have run on the masked form, so placeholder text the caller
	// wrote outside a literal or quoted identifier is refused: it would be
	// restored with the real ones, and the statement DuckDB runs would not
	// be the one checked. Text inside a literal is hidden by the literal's
	// own placeholder and stays data.
	if sqlutil.HasCallerPlaceholder(normalised, vMasks) {
		return &SQLValidationError{Message: errReservedPlaceholder}
	}
	if features.hasBlockComment && hasNestedBlockComment(normalised) {
		return &SQLValidationError{Message: "Nested block comments are not allowed"}
	}
	normalised = stripSQLComments(normalised, features.hasDashComment || features.hasBlockComment)
	// The statement was canonicalised by ValidateSQLRequest, so a Unicode
	// space DuckDB's parser would replace can only remain where DuckDB's
	// pre-pass believed it was inside quotes. Outside every literal and
	// comment, as Arc reads them, that belief is wrong, and a later rewrite
	// that removes a comment can change it: refuse rather than guess.
	if sqlutil.HasUnicodeSpace(normalised) {
		return &SQLValidationError{Message: errUnicodeSpaceInCode}
	}
	// The table-position guards below read their own copy, with the FROM of
	// EXTRACT/SUBSTRING/TRIM/OVERLAY and of `IS [NOT] DISTINCT FROM` masked, as
	// the rewriters and the RBAC extractor already see it: without it,
	// `host IS DISTINCT FROM 'a'` and `trim(BOTH FROM '  x  ')` put a literal
	// in "table position" and were refused (#1472).
	//
	// SECURITY: the copy is masked AFTER the comments are stripped and BEFORE
	// Unicode spaces are folded, and both orders matter. Before stripping, a
	// comment could open a masking frame (`/* trim( */ FROM '…' /* ) */`) and
	// hide a real FROM from the replacement-scan guard. After folding, a code
	// point DuckDB does NOT treat as a separator (U+0085, U+2028, …) would
	// read as one: DuckDB parses `is<U+0085>distinct FROM 'f.csv'` as an alias
	// and a replacement scan, which the masker must not mistake for the
	// operator. The other checks keep reading the unmasked form.
	tablePosNormalised, _ := sqlutil.MaskFromKeywordsInFunctionBodies(normalised)
	tablePosNormalised = foldUnicodeSpace(tablePosNormalised)
	normalised = foldUnicodeSpace(normalised)

	// SECURITY: reject multi-statement queries. A second statement smuggled
	// behind a semicolon (`SHOW DATABASES; SELECT 1`) bypasses the anchored
	// SHOW-command regexes (which require the SHOW to be the whole query),
	// falls through checkQueryPermissions (a SHOW has no FROM/JOIN table refs,
	// so zero are extracted → allowed), and DuckDB then executes the statement
	// list. The dangerous-keyword denylist already blocks the destructive
	// second statements, but rejecting multiple statements outright closes the
	// SHOW-smuggling class for every endpoint that calls this (query, msgpack,
	// arrow, estimate) in one place. A single trailing `;` is allowed; any
	// semicolon before the final non-space character means >1 statement.
	// Checked on the comment-stripped, literal-masked form so a `;` inside a
	// string or comment doesn't false-positive.
	if strings.Contains(strings.TrimRight(normalised, " \t\n\r;"), ";") {
		return &SQLValidationError{Message: "Multiple SQL statements are not allowed"}
	}

	if dangerousSQLPattern.MatchString(normalised) {
		return &SQLValidationError{Message: "Dangerous SQL operation not allowed"}
	}
	if unicodeEscapePattern.MatchString(normalised) {
		return &SQLValidationError{Message: `Unicode-escaped identifiers and strings (U&"...") are not allowed`}
	}

	// SECURITY: read statements only (read_statements.go). The denylist above
	// refuses the statements it names; this refuses every other statement
	// that is not a read.
	if !isReadStatement(normalised) {
		return &SQLValidationError{Message: "Only read statements are allowed (SELECT, WITH, FROM, VALUES, PIVOT, UNPIVOT, SHOW, DESCRIBE, SUMMARIZE, EXPLAIN)"}
	}

	// SECURITY: reject the DuckDB filesystem-I/O table-function family in
	// user SQL.
	//
	// Background: an earlier fix (CVE-2026-47735) blocked only the literal
	// spellings `read_parquet(` and `arc_partition_agg(`. That missed the
	// documented alias `parquet_scan(` and the rest of the I/O family
	// (`glob`, `read_blob`, `read_csv*`, `read_json*`, `read_text`,
	// `parquet_metadata`, `parquet_schema`, `delta_scan`, `iceberg_scan`,
	// …). The DuckDB sandbox allowlists the *entire* storage root and Arc's
	// RBAC layer (extractTableReferences) skips anything that looks like a
	// function call, so any of these in user SQL reads across the RBAC
	// boundary — a user scoped to db1 could read /data/db2/secrets via
	// `parquet_scan(...)` or enumerate every database via `glob(...)`.
	// (GHSA-93cm-2v4m-c56c — incomplete fix of CVE-2026-47735.)
	//
	// The match is on the function NAME anywhere in the normalised
	// (literal-masked, comment-stripped) SQL, NOT anchored to a FROM/JOIN
	// position. Position-anchoring is unsafe: DuckDB supports comma
	// cross-joins (`FROM cpu, parquet_scan(...)`) and these readers can sit
	// in subqueries, IN-lists, and lateral joins — none of which the
	// FROM/JOIN patterns reach. Whole-string name matching catches every
	// position. Only Arc's own transformation layer (convertSQLToStoragePaths,
	// which runs AFTER this validation and carries the caller's identity)
	// may emit read_parquet; user input never legitimately contains any of
	// these. A false positive on a string literally containing e.g.
	// 'read_csv' is avoided because single-quoted string literals are masked
	// before this runs (see ioDenylistNormalise).
	//
	// IMPORTANT: this uses a DIFFERENT normalisation than `normalised` above.
	// The shared `normalised` masks double-quoted identifiers, but DuckDB
	// executes `"parquet_scan"(...)` identically to the unquoted call — so
	// matching the denylist against `normalised` lets a quoted spelling slip
	// past (the name is hidden inside a `__STR__` placeholder). Confirmed live: `SELECT * FROM
	// "parquet_scan"('…/other-db/…')` executed and returned cross-tenant rows
	// (GHSA-93cm-2v4m-c56c review round 2). ioDenylistNormalise strips
	// identifier quoting so quoted function names are exposed to the regex,
	// while still masking single-quoted string literals.
	ioCheckNormalised := foldUnicodeSpace(ioDenylistNormalise(sql))
	if m := ioTableFunctionPattern.FindStringSubmatch(ioCheckNormalised); m != nil {
		return &SQLValidationError{Message: "File I/O function not allowed in user SQL: " + m[1] + "()"}
	}

	// Dynamic-SQL table functions execute a nested SQL string that neither the
	// I/O denylist above nor RBAC table extraction can see (GHSA-w6w2-x8xv-q8x2),
	// checked on the same normalised form.
	if m := dynamicSQLFunctionPattern.FindStringSubmatch(ioCheckNormalised); m != nil {
		return &SQLValidationError{Message: "Dynamic SQL function not allowed in user SQL: " + m[1] + "()"}
	}

	// Functions a SELECT can call to change or read state every user shares
	// (logging, checkpoints, sequences, settings), checked on the same form.
	if name := sideEffectFunction(ioCheckNormalised); name != "" {
		return &SQLValidationError{Message: "Function not allowed in user SQL: " + name}
	}
	if name := queryTableMacroInTablePosition(normalised, sqlutil.IdentifierNames(vMasks)); name != "" {
		return &SQLValidationError{Message: "Table function not allowed in user SQL: " + name + "()"}
	}

	// SECURITY: reject a bare single-quoted string in table position — a
	// DuckDB replacement scan (GHSA-w8x2-cccw-25f7, incomplete-fix residual of
	// GHSA-93cm-2v4m-c56c).
	//
	// DuckDB resolves `FROM '/path/*.parquet'` (a quoted string where a table
	// name is expected) as a replacement scan that reads that file directly —
	// with NO function name. So it slips past the I/O-function denylist above
	// (which keys on `name(`), and downstream extractTableReferences masks the
	// quoted path to a `__STR__` placeholder before RBAC matching, so RBAC
	// never sees the foreign path. Net: a tenant with any one legitimate grant
	// reads any Parquet inside the sandbox's allowlisted storage root — every
	// other tenant's data — via `SELECT b.s FROM cpu, '/data/arc/db2/secrets/*.parquet' b`
	// (comma form) or `SELECT * FROM '<root>/*/**/*.parquet'` (glob form).
	//
	// Only Arc's own transform layer (convertSQLToStoragePaths, which runs
	// AFTER this validation and carries the caller's identity) may put a quoted
	// path in table position via read_parquet('…'); user SQL never legitimately
	// does. A single-quoted string used as a VALUE — `WHERE msg = '…'`,
	// `date_trunc('hour', t)`, an IN-list — is NOT flagged; only a placeholder
	// standing where a table reference belongs (after FROM/JOIN, or continuing a
	// FROM clause's table list via a cross-join comma) trips it.
	//
	// The check must distinguish a single-quoted STRING from a quoted
	// IDENTIFIER: DuckDB uses `'` for strings and `"` for identifiers (a
	// backtick is not a quote, and is refused above), and a quoted identifier
	// in table position (`FROM "my table"`) is legitimate — not a replacement scan. The shared
	// `normalised` form keeps the two apart as distinct placeholder classes
	// (`__STR_n__` vs `__IDENT_n__`), and the scanner flags only the string
	// class, so a quoted identifier never trips it.
	//
	// It must NOT run on ioCheckNormalised: that form restores bare-looking
	// quoted identifiers to barewords, so a quoted RESERVED word used as an
	// alias (`FROM cpu "where", '…'`) came back as the keyword `where`, which
	// terminates the table list in the scanner and hid the string after the
	// comma from this guard (#978 review).
	if stringLiteralInTablePosition(tablePosNormalised) {
		return &SQLValidationError{Message: "String literal not allowed in table position (replacement scans are disabled); reference a table by name"}
	}

	// SECURITY: reject a double-quoted token in table position whose unquoted
	// name is not a valid identifier — `FROM "db2/**/*.parquet"` is the
	// double-quoted spelling of the replacement scan above, invisible to the
	// I/O denylist (no function name) and, in a comma cross-join, to RBAC
	// extraction as well. No legitimate Arc database or measurement can carry
	// the rejected characters, so a valid quoted name (`FROM "my-db"`) and an
	// invalid one anywhere OUTSIDE table position (`SELECT "my col"`) both
	// pass. Runs on the shared normalisation, where quoted identifiers are
	// distinct __IDENT__ placeholders. (2026-08 edge-sync audit follow-up to
	// GHSA-w8x2.)
	if name := invalidQuotedIdentifierInTablePosition(tablePosNormalised, sqlutil.IdentifierNames(vMasks)); name != "" {
		return &SQLValidationError{Message: "Quoted identifier in table position is not a valid database or measurement name (replacement scans are disabled): " + name}
	}

	return nil
}

// tablePosPlaceholder matches a MaskStringLiterals placeholder — either the
// string class (`__STR_<n>__`) or the identifier class (`__IDENT_<n>__`).
// Used to isolate placeholders with surrounding spaces before tokenising, so a
// placeholder that abuts a keyword with no whitespace (`FROM'…'` masks to the
// glued `FROM__STR_0__`) is not swallowed into one identifier token — a real
// replacement-scan bypass otherwise (GHSA-w8x2 review, blocker 2).
var tablePosPlaceholder = regexp.MustCompile(`__(?:STR|IDENT)_\d+__`)

// tablePosTokenPattern tokenises the (space-isolated) masked/normalised SQL into
// the atoms the table-position scanner cares about: a masked string placeholder
// (`__STR_<n>__`), a parenthesis, a list/struct bracket, a comma, or any other
// run of identifier bytes (keywords, table names, aliases). Everything else
// (whitespace, operators) is skipped. The placeholder alternative is matched
// BEFORE the generic identifier run so it wins even though `_`/digits are also
// identifier bytes. Brackets are tokens because a list or struct literal
// (`[1, 2]`, `{'k': v}`) carries commas that are never cross-join commas, even
// inside an armed FROM clause's ON predicate (#978 review).
var tablePosTokenPattern = regexp.MustCompile(`__(?:STR|IDENT)_\d+__|[A-Za-z_][A-Za-z0-9_]*|[(),\[\]{}]`)

// stringLiteralInTablePosition reports whether `normalised` — SQL whose string
// literals have been masked to `__STR_<n>__` placeholders, whose quoted
// identifiers have been masked to `__IDENT_<n>__` placeholders, and whose
// comments have been removed (ValidateSQLRequest's shared normalisation) — puts
// a masked string where a table reference belongs. That is DuckDB's replacement-scan syntax
// (`FROM '…'`), which reads a file with no function name and so bypasses both the
// I/O-function denylist and the RBAC table extractor (GHSA-w8x2-cccw-25f7).
//
// A placeholder is in table position when it directly follows the FROM or JOIN
// keyword, or a comma that continues an in-progress FROM clause's table list (a
// comma cross-join: `FROM cpu, '…'`, including after a subquery: `FROM (…) a, '…'`).
// A placeholder that is a VALUE — a WHERE/SELECT literal, or a function argument
// such as `date_trunc('hour', t)` (deeper in a paren group than its enclosing
// FROM clause) — is never in table position, so those do not trip.
//
// FROM-clause state is a STACK keyed by parenthesis depth, not a single scalar:
// a subquery inside a FROM clause (`FROM (SELECT … FROM inner) a, '…'`) opens its
// OWN nested FROM clause whose end (on the closing paren) must NOT clear the
// outer FROM clause — otherwise the trailing comma cross-join is wrongly
// disarmed and the replacement scan slips through (GHSA-w8x2 review, blocker 1).
func stringLiteralInTablePosition(normalised string) bool {
	return maskedTokenInTablePosition(normalised, func(tok string) bool {
		return strings.HasPrefix(tok, "__STR_")
	}) != ""
}

// invalidQuotedIdentifierInTablePosition reports the first double-quoted
// identifier standing in table position whose UNQUOTED name fails
// validateIdentifier — returning the offending name, or "".
//
// Rationale: DuckDB resolves a quoted token in table position that looks like
// a path (`FROM "db2/**/*.parquet"`) as a REPLACEMENT SCAN, reading the file
// directly with no function name — the double-quoted sibling of the
// single-quoted GHSA-w8x2 case above, and invisible to both the I/O-function
// denylist (no name to match) and RBAC extraction in positions the table
// patterns do not reach (a comma cross-join). The characters
// validateIdentifier rejects (`/`, `*`, `.`) are exactly the ones that make a
// token replacement-scan-capable, and no legitimate Arc database or
// measurement can carry them, so rejecting here loses nothing. A VALID quoted
// identifier (`FROM "my-db"`) passes untouched, as does an invalid one in any
// non-table position (`SELECT "my col" …`).
//
// normalised must be the shared ValidateSQLRequest normalisation (identifier
// placeholders intact); identNames maps those placeholders to unquoted names.
func invalidQuotedIdentifierInTablePosition(normalised string, identNames map[string]string) string {
	if identNames == nil {
		return ""
	}
	var offending string
	maskedTokenInTablePosition(normalised, func(tok string) bool {
		if !strings.HasPrefix(tok, "__IDENT_") {
			return false
		}
		name, known := identNames[tok]
		if !known {
			// A placeholder-shaped token this mask table did not produce.
			// Fail closed: it is in table position and unaccounted for.
			offending = tok
			return true
		}
		if validateIdentifier(name) != nil {
			offending = name
			return true
		}
		return false
	})
	return offending
}

// maskedTokenInTablePosition walks the masked/normalised SQL with
// walkTablePositions (the FROM-clause state machine shared with the
// storage-path rewriters and the RBAC extractor, see table_position.go) and
// returns the first placeholder token for which flag returns true while the
// token stands in table position (directly after FROM or JOIN, or after a
// comma continuing an armed FROM clause's table list). Returns "" when no
// flagged placeholder is in table position.
func maskedTokenInTablePosition(normalised string, flag func(tok string) bool) string {
	// Isolate placeholders with surrounding spaces so a keyword directly
	// abutting one (`FROM__STR_0__` from `FROM'…'`) tokenises as two atoms.
	isolated := tablePosPlaceholder.ReplaceAllString(normalised, " $0 ")
	found := ""
	walkTablePositions(isolated, func(p tablePosition) bool {
		// A masked token standing in table position: the caller's flag
		// decides whether this class of placeholder is a violation.
		if (strings.HasPrefix(p.tok, "__STR_") || strings.HasPrefix(p.tok, "__IDENT_")) && flag(p.tok) {
			found = p.tok
			return true
		}
		return false
	})
	return found
}

// fromClauseTerminator reports whether a lower-cased keyword ends the table
// list of a FROM clause, so that a later same-depth comma is a projection or
// ordering separator rather than another comma cross-join table.
func fromClauseTerminator(word string) bool {
	switch word {
	// SELECT is here for DuckDB's FROM-first form (`FROM t SELECT a, b`),
	// which ValidateSQLRequest accepts: the projection commas after it must
	// not read as cross-join tables (#978).
	case "where", "group", "having", "order", "limit", "offset", "window", "qualify", "union", "except", "intersect", "fetch", "for", "select":
		return true
	}
	return false
}

// ioDenylistNormalise produces the form of the SQL the I/O-function denylist is
// matched against. A quoted-identifier function call — `"parquet_scan"(...)`,
// which DuckDB executes identically to the unquoted form — has to reach the
// regex as a bareword rather than sit hidden inside a placeholder, while
// single-quoted values (a literal such as 'read_csv failed') stay masked and
// comments are stripped, so a name interleaved with one cannot hide.
//
// SECURITY: the identifier quotes are removed AFTER masking, by resolving the
// identifier placeholders the masker hands back. Removing them first, as this
// did before, promoted a `'` living inside a `"..."` identifier into a literal
// opener, and the masker then paired it with the next quote in the statement —
// swallowing a genuine call. The old note here reasoned that could not matter
// because the attacker's own SQL would be mis-quoted too; it does, because
// DuckDB reads the quoted identifier as a name and parses the rest normally.
// Only names that are already legal bare identifiers are substituted back:
// anything else is not a name DuckDB resolves from a bareword, and splicing it
// in would put a quote back into the text the gates scan.
func ioDenylistNormalise(sql string) string {
	features := scanSQLFeatures(sql)
	masked, masks := sqlutil.MaskStringLiterals(sql, features.hasQuotes)
	for placeholder, name := range sqlutil.IdentifierNames(masks) {
		if isBareIdentifier(name) {
			masked = strings.ReplaceAll(masked, placeholder, name)
		}
	}
	masked = stripSQLComments(masked, features.hasDashComment || features.hasBlockComment)
	return masked
}

// isBareIdentifier reports whether name could have been written without quotes,
// which is the only case where exposing it as a bareword matches what DuckDB
// would resolve.
func isBareIdentifier(name string) bool {
	if name == "" {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_':
		case c >= '0' && c <= '9':
			if i == 0 {
				return false
			}
		default:
			return false
		}
	}
	return true
}

// unicodeEscapePattern matches a U&"..." identifier or U&'...' string in
// literal-masked SQL (the masker leaves the U& prefix outside its
// placeholder). Its escapes spell a name the denylists cannot see:
// U&"\0073t_read" is st_read. The DuckDB release Arc pins does not execute
// them, so refusing them outright costs nothing and keeps a parser upgrade
// from opening the I/O denylist (#440).
var unicodeEscapePattern = regexp.MustCompile(`(?i)\bu&__(?:STR|IDENT)_\d+__`)

// ioTableFunctionPattern matches a call to any DuckDB function that reads from
// the filesystem (or an attached storage scanner), by name, in any position of
// the masked/comment-stripped SQL. This is an intentionally comprehensive
// denylist of the I/O family: each entry takes a path/glob and would let user
// SQL read across the RBAC boundary inside the sandbox's allowlisted storage
// root. The trailing `\s*\(` ensures we match the function-call form, not a
// bare identifier. Anchored matching (`\b`) avoids matching these as a
// substring of a longer identifier.
//
// Maintenance: when DuckDB adds a new path-taking table function, add it here.
// TestCoreTableFunctionsReviewed enumerates the linked DuckDB's table
// functions and fails on one that is neither refused nor reviewed, so an
// upgrade cannot add a reader silently (GHSA-r7vm-9hcg-xgf7: DuckDB added
// parquet_full_metadata and read_duckdb after this list was written).
// TestIOTableFunctionPattern_Family pins the names.
//
// An extension's functions are not listed here: they come from
// database.DeniedExtensionFunctions and DeniedExtensionFunctionPrefixes, and
// an extension is loadable only once its function surface is reviewed there
// (#440). Those entries are not all file readers: the functions of the
// extensions Arc loads itself (aws, cache_httpfs) read or change state every
// tenant shares, which is refused for the same reason.
var ioTableFunctionPattern = regexp.MustCompile(`(?i)\b(` + strings.Join(append([]string{
	"read_parquet",
	"parquet_scan",
	"parquet_metadata",
	"parquet_schema",
	"parquet_file_metadata",
	"parquet_kv_metadata",
	"parquet_bloom_probe",
	"parquet_full_metadata", // GHSA-r7vm-9hcg-xgf7
	"read_duckdb",           // reads a DuckDB database file
	"sql_auto_complete",     // suggests file names from the filesystem
	"read_csv",
	"read_csv_auto",
	"sniff_csv",
	"read_json",
	"read_json_auto",
	"read_json_objects",
	"read_json_objects_auto",
	"read_ndjson",
	"read_ndjson_auto",
	"read_ndjson_objects",
	"read_text",
	"read_blob",
	"read_xlsx",
	"glob",
	"delta_scan",
	"iceberg_scan",
	"iceberg_metadata",
	"iceberg_snapshots",
	"arc_partition_agg",
	// Scan an Arrow stream at a raw memory address. No SQL type can spell
	// the POINTER arguments today; denied rather than reviewed as safe.
	"arrow_scan",
	"arrow_scan_dumb",
	// The denied functions of the DuckDB extensions database.extensions may
	// load and of those Arc loads itself (database.engineExtensions: aws,
	// cache_httpfs), refused whether or not this node loads them, and every
	// function under an engine extension's denied prefix (#440).
}, append(database.DeniedExtensionFunctions(), deniedPrefixAlternatives()...)...), "|") + `)\s*\(`)

// deniedPrefixAlternatives turns database.DeniedExtensionFunctionPrefixes
// into regexp alternatives matching the whole function name, so a refusal
// names the function that was called.
func deniedPrefixAlternatives() []string {
	var out []string
	for _, p := range database.DeniedExtensionFunctionPrefixes() {
		out = append(out, regexp.QuoteMeta(p)+`\w*`)
	}
	return out
}

// dynamicSQLFunctionPattern matches DuckDB table functions that evaluate a
// string as SQL (or resolve a string to a relation). They are the I/O
// denylist's blind spot: the dangerous inner SQL rides as a string argument,
// so literal masking hides it and neither ioTableFunctionPattern nor RBAC's
// extractTableReferences (which skips `name(` as a table-valued function) ever
// sees the read_parquet, replacement scan, or cross-tenant reference inside it.
// A read token scoped to one database could call
// `query('SELECT * FROM read_parquet(”/other-tenant/…”)')` and read across
// the tenant boundary inside the storage root — confirmed live returning
// another database's rows on /api/v1/query and /api/v1/query/estimate
// (GHSA-w6w2-x8xv-q8x2). Same class as the quoted-name (GHSA-93cm-2v4m-c56c)
// and replacement-scan (GHSA-w8x2-cccw-25f7) evasions of the I/O denylist.
//
// Arc's read API has no user-facing need for dynamic SQL, so these are rejected
// outright rather than recursively validated (a far larger, riskier surface).
// Matched against the quote-stripped, literal-masked, comment-stripped form
// (ioDenylistNormalise) so `"query"(…)`, comment/spacing/case variants, and
// schema-qualified `main.query(…)` cannot evade it.
//
// Maintenance: this set was enumerated from duckdb_functions() against the
// pinned DuckDB release (see duckdb-go/v2 in go.mod) plus the extensions Arc
// autoloads (json). json_execute_serialized_sql is the json-extension member
// and is the reason this is not just {query, query_table}. When DuckDB or a
// loaded extension adds another string-executing table function, add it here;
// TestDynamicSQLFunctionPattern_Family pins the set.
//
// json_serialize_plan is a scalar that BINDS its SQL argument: binding a reader
// expands its glob and reads Parquet footers, so it listed every database's
// files and schemas (GHSA-r7vm-9hcg-xgf7). histogram_values is a system table
// macro whose body is query_table(source): `histogram_values('<path>', col)`
// returned another database's column values. Its sibling histogram shares the
// name of the histogram() aggregate, so it is refused in table position only
// (queryTableMacroInTablePosition).
var dynamicSQLFunctionPattern = regexp.MustCompile(`(?i)\b(query|query_table|json_execute_serialized_sql|json_serialize_plan|histogram_values)\s*\(`)

// queryTableMacros are the system table macros that read whatever their string
// argument names through query_table, under a name an aggregate also uses.
// histogram(col) the aggregate is ordinary SQL; histogram('<path>', col) the
// table macro reads the file (GHSA-r7vm-9hcg-xgf7). A table macro stands only
// in table position and an aggregate never does, so position tells them apart.
var queryTableMacros = map[string]bool{"histogram": true}

var lateralKeyword = regexp.MustCompile(`(?i)\blateral\b`)

// queryTableMacroInTablePosition returns the queryTableMacros member called in
// table position (after FROM, JOIN, LATERAL, a cross-join comma, or as the
// last part of a qualified name), or "". normalised is the shared validator
// normalisation with identifier placeholders intact; identNames resolves them,
// so `FROM "histogram"(…)` is seen. It walks with walkTablePositions, the same
// state machine RBAC extraction uses.
func queryTableMacroInTablePosition(normalised string, identNames map[string]string) string {
	isolated := tablePosPlaceholder.ReplaceAllString(foldUnicodeSpace(normalised), " $0 ")
	// LATERAL only prefixes a table reference; the walker reports LATERAL
	// itself as the table-position token, so drop it here (`FROM cpu,
	// LATERAL histogram(…)`). A quoted "lateral" is a placeholder, untouched.
	isolated = lateralKeyword.ReplaceAllString(isolated, " ")
	found := ""
	walkTablePositions(isolated, func(p tablePosition) bool {
		name := p.tok
		if strings.HasPrefix(name, "__IDENT_") {
			name = identNames[name]
		}
		if queryTableMacros[strings.ToLower(name)] && strings.HasPrefix(strings.TrimLeft(isolated[p.end:], " \t\n\r\f\v"), "(") {
			found = strings.ToLower(name)
			return true
		}
		return false
	})
	return found
}

// requestNow is a request's pinned now() (pruning.PinNow of the clock).
func (h *QueryHandler) requestNow() time.Time {
	if h.requestClock != nil {
		return pruning.PinNow(h.requestClock())
	}
	return pruning.PinNow(time.Now())
}

// queryTransformCacheKey keys a cached transform by the hours its range covers
// at ctx's pinned instant (pruning.CacheEpochCtx), so a hit is a list built
// for the same hours. The cache stores SQL only: a hit's request still reads
// its own pinned instant, never the one the entry was built at.
func (h *QueryHandler) queryTransformCacheKey(ctx context.Context, sql, headerDB string) string {
	cacheKey := h.pruner.CacheEpochCtx(ctx, sql) + ":" + strconv.FormatUint(h.openCompactionsGeneration(), 10) + ":" + sql
	if headerDB != "" {
		cacheKey = headerDB + ":" + cacheKey
	}
	return cacheKey
}

// getTransformedSQL returns the transformed SQL with caching.
// If headerDB is non-empty, uses the optimized path with that database for all tables.
// Returns the transformed SQL and whether it was a cache hit.
func (h *QueryHandler) getTransformedSQLWithRefs(ctx context.Context, sql, headerDB string) (string, bool, []TableReference, error) {
	// One instant for the cache key and the list, for a caller that pinned
	// none (estimate, queryMeasurement, the Flight SQL schema route, the
	// fresh-flush dry run, the bench). Two clock reads could store an entry
	// keyed to an hour its list starts after, which a pinned request then hits.
	if _, ok := pruning.QueryNow(ctx); !ok {
		ctx = pruning.WithQueryNow(ctx, h.requestNow())
	}
	// Fast path: queries already using read_parquet don't need transformation
	sqlLower := strings.ToLower(sql)
	if strings.Contains(sqlLower, "read_parquet") {
		// Run untransformed, so nothing Arc emitted and no scope to report.
		// A user-supplied reader is refused before this by ValidateSQLRequest
		// on every endpoint; what reaches here names "read_parquet" only in
		// a literal, alias or comment, and reads no Arc table.
		return sql, true, nil, nil
	}

	// Fast path: queries without FROM or JOIN don't need table transformation
	// (e.g., SELECT 1+1, SELECT NOW(), SHOW commands handled elsewhere)
	if !strings.Contains(sqlLower, "from") && !strings.Contains(sqlLower, "join") {
		return sql, true, nil, nil
	}

	// Build cache key - include header database if provided, the current
	// hour and the hours the query's range starts and ends in: SQL pruned
	// before an hour started is never served after it (the pruner leaves out
	// hours that have not started and have no files), including an hour a
	// relative end has just reached (CacheEpoch).
	cacheKey := h.queryTransformCacheKey(ctx, sql, headerDB)

	// Check cache
	if transformed, metadata, ok := h.queryCache.GetWithMetadata(cacheKey); ok {
		refs, err := decodeStoragePathReferences(metadata)
		if err != nil {
			return "", true, nil, err
		}
		if err := checkTransformProvenance(transformed, refs); err != nil {
			return "", true, nil, err
		}
		return transformed, true, refs, nil
	}

	// Attach the volatility flag: file-level time pruning may embed an
	// explicit live-hour file list into the transformed SQL, and caching
	// that would hide every file flushed within the cache TTL.
	ctx, volatile := pruning.WithVolatileResult(ctx)

	// Attach the storage-path collector. A name that cannot become a path is
	// reported by the rewriters through ctx, since they run inside regexp
	// replacement closures that can only return a string.
	ctx, pathFailure := withStoragePathFailure(ctx)
	// Each measurement's publish generation is read when the transform first
	// names it, before its files are listed: the cached SQL must go stale
	// with a file published during the transform as well as after it
	// (pruning/publish.go, #1757).
	pathFailure.stampOf = h.pruner.PublishStamp

	// Transform using appropriate method
	var transformed string
	if headerDB != "" {
		transformed = h.convertSQLToStoragePathsWithHeaderDB(ctx, sql, headerDB)
	} else {
		transformed = h.convertSQLToStoragePaths(ctx, sql)
	}

	// Never cache, and never execute, SQL the transform did not finish: a
	// reference it left unrewritten can keep a path-shaped quoted name.
	if err := transformContextErr(ctx); err != nil {
		return "", false, nil, err
	}
	// Never cache, and never execute, SQL built around a rejected name: the
	// transform leaves an empty path behind, which would read the backend root.
	if pathFailure.err != nil {
		return "", false, nil, pathFailure.err
	}
	refs := storagePathReferences(pathFailure)
	if err := checkTransformProvenance(transformed, refs); err != nil {
		return "", false, nil, err
	}

	// The cache is bounded by entry count and holds each statement twice (key
	// and transform), so statements longer than the default cap are not
	// cached: a raised query.max_sql_length would otherwise multiply its
	// memory bound. Transforming is linear, so re-running it is cheap.
	if !volatile.Volatile && len(sql) <= transformCacheMaxSQLLength && !storageFoldsNames(h.storage) {
		// The entry is a miss once a file is published, outside the current
		// hour, for any measurement the SQL reads: its path lists were made
		// before that file existed.
		stamps := make([]pruning.PublishStamp, 0, len(refs))
		for _, ref := range refs {
			stamps = append(stamps, pathFailure.stamps[ref])
		}
		pruner := h.pruner
		coldOnly := pathFailure.coldOnly
		ctNow := pathFailure.ctNow
		h.queryCache.SetWithMetadataCheck(cacheKey, transformed, encodeStoragePathReferences(refs),
			func() bool {
				return !pruner.StampsCurrent(stamps) || h.gainedHotTier(coldOnly) || h.lostCurrentTimestampAsNow(ctNow)
			})
	}
	return transformed, false, refs, nil
}

// storageFoldsNames reports whether backend is a local volume that folds
// names (#1509). Such a backend's transforms are not cached: a name accepted
// while no spelling of it existed would keep its glob after another spelling
// is created, and DuckDB's glob would then read that one's files.
func storageFoldsNames(backend storage.Backend) bool {
	f, ok := backend.(interface{ NamesFold() bool })
	return ok && f.NamesFold()
}

// getTransformedSQLForQuery returns the transformed SQL for a query. Simple
// single-table queries with a header database take an uncached fast path
// (their time-relative partition list must not outlive the request); the
// rest go through the cached getTransformedSQL.
func (h *QueryHandler) getTransformedSQLForQueryWithRefs(ctx context.Context, sql, headerDB string) (string, bool, []TableReference, error) {
	sqlLower := strings.ToLower(sql)

	// Fast paths that don't support parallel execution
	if strings.Contains(sqlLower, "read_parquet") {
		return sql, true, nil, nil
	}
	if !strings.Contains(sqlLower, "from") && !strings.Contains(sqlLower, "join") {
		return sql, true, nil, nil
	}

	// The fast path takes simple single-table queries with a header DB;
	// complex queries (JOINs, subqueries, CTEs) take the cached path.
	if headerDB == "" || !isSingleTableQuery(sqlLower) || containsSQLWord(sqlLower, "with") {
		return h.getTransformedSQLWithRefs(ctx, sql, headerDB)
	}

	// Bail to slow path for features the fast path can't handle. EXTRACT/
	// SUBSTRING/TRIM/OVERLAY and `IS [NOT] DISTINCT FROM` need the slow
	// path's FROM-keyword mask: the fast path rewrites whatever follows the
	// first FROM, which for `x IS DISTINCT FROM y` is the operand (#1472).
	features := scanSQLFeatures(sql)
	if features.hasQuotes || features.hasDashComment || features.hasBlockComment || sqlutil.ContainsMaskableFromKeyword(sql) {
		return h.getTransformedSQLWithRefs(ctx, sql, headerDB)
	}

	// Rewrite time functions if present
	if strings.Contains(sqlLower, "time_bucket") || strings.Contains(sqlLower, "date_trunc") {
		sql = rewriteTimeBucket(sql)
		sql = rewriteDateTrunc(sql)
		sqlLower = strings.ToLower(sql)
	}

	ctx, pathFailure := withStoragePathFailure(ctx)
	convertedSQL := h.convertSingleTableQuery(ctx, sql, sqlLower, headerDB)
	// See getTransformedSQLWithRefs.
	if err := transformContextErr(ctx); err != nil {
		return "", false, nil, err
	}
	if pathFailure.err != nil {
		return "", false, nil, pathFailure.err
	}
	refs := storagePathReferences(pathFailure)
	if err := checkTransformProvenance(convertedSQL, refs); err != nil {
		return "", false, nil, err
	}
	return convertedSQL, false, refs, nil
}

// convertSQLToStoragePaths converts table references to storage paths
// Converts: FROM database.measurement -> FROM read_parquet('path/**/*.parquet')
// Converts: FROM measurement -> FROM read_parquet('path/**/*.parquet')
// Converts: JOIN database.measurement -> JOIN read_parquet('path/**/*.parquet')
// Converts: JOIN measurement -> JOIN read_parquet('path/**/*.parquet')
// Converts: FROM a, measurement -> FROM a, read_parquet('path/**/*.parquet') (comma cross-join; also database.measurement)
// CTE names are extracted and excluded from conversion to avoid replacing virtual table references.
// String literals and comments are protected from regex matching.
func (h *QueryHandler) convertSQLToStoragePaths(ctx context.Context, sql string) string {
	// One scan of the SQL for the pruner's SQL-only facts, shared by every
	// table reference the rewrite below visits (#1479).
	ctx = pruning.WithQueryFacts(ctx)
	originalSQL := sql

	// Phase 0a: Rewrite regex functions to faster string functions BEFORE masking
	// This rewrites patterns like REGEXP_REPLACE(col, 'url_pattern', '\1') to CASE expressions
	// Must happen before masking since the regex patterns contain string literals
	sql, _ = RewriteRegexToStringFuncs(sql)

	// Phase 0b: Rewrite time functions to faster epoch-based alternatives BEFORE masking
	// This must happen first because these functions contain string literals
	// that would be masked, preventing our regex from matching
	sql = rewriteTimeBucket(sql)
	sql = rewriteDateTrunc(sql)

	// Phase 0c: Optimize LIKE patterns by reordering WHERE clause predicates
	// Moves cheap operations (empty string checks) before expensive operations (LIKE scans)
	// This allows DuckDB to short-circuit rows early, reducing LIKE evaluations
	sql, _ = OptimizeLikePatterns(sql)

	// Single pass to detect features (replaces 3 separate strings.Contains calls)
	features := scanSQLFeatures(sql)

	// Phase 1: Mask string literals to prevent regex from matching inside them
	// e.g., WHERE msg = 'SELECT * FROM mydb.cpu' should not convert the string content
	sql, masks := sqlutil.MaskStringLiterals(sql, features.hasQuotes)
	if reservedPlaceholderInTransform(ctx, sql) {
		return sql
	}

	// Phase 1b: Mask bare FROM inside EXTRACT/SUBSTRING/TRIM/OVERLAY so the
	// table-rewriter regex below does not treat e.g. `time` in
	// `EXTRACT(YEAR FROM time)` as a measurement.
	sql, fromMasks := sqlutil.MaskFromKeywordsInFunctionBodies(sql)

	// Phase 2: Strip SQL comments (after masking to preserve comments inside strings)
	// e.g., "-- FROM mydb.cpu" should not be converted
	sql = stripSQLComments(sql, features.hasDashComment || features.hasBlockComment)

	// Extract CTE names to avoid converting them to storage paths
	cteNames := extractCTENames(sql)

	// Quoted identifiers (`"rocket-01"`) were masked to __IDENT_n__
	// placeholders above, and a placeholder is word-shaped, so the table
	// patterns match it like any bare name. Resolve back to the unquoted
	// identifier before building a storage path — and validate it, because a
	// quoted token can carry characters (`..`, `/`, `*`) that a bare match
	// never could. A name that fails validation resolves to an inert sentinel
	// path segment instead: leaving the raw quoted token in the output SQL is
	// NOT safe, because DuckDB executes a path-shaped quoted token in table
	// position as a replacement scan (deep-review finding on the quoted-
	// identifier fix; ValidateSQLRequest rejects these queries up front, and
	// this keeps the transform safe for any caller that skips validation).
	identNames := sqlutil.IdentifierNames(masks)
	resolveIdent := makeIdentResolver(identNames)

	// Names the query qualifies columns with (#1447), and names it gives
	// other relations (#1450), collected before any rewrite.
	qualified, otherAliases := qualifierAndAliasNames(sql, resolveIdent)

	// Each pass below writes a one-byte sentinel for the reference it
	// rewrites and keeps the expression aside; expand puts them in at the
	// end, so no pass scans another's output (#1482, deferred_refs.go).
	refs := newDeferredRefs(ctx, cteNames, qualified, otherAliases, bareNameCounts(sql, resolveIdent))
	if refs.refuseNUL(sql) {
		return sql
	}

	// Handle tables continuing the FROM list after a cross-join comma:
	// `FROM a, b` and `FROM a, db.b` (#978). Runs FIRST, on masked SQL the
	// FROM/JOIN passes have not touched. Its references start at the comma,
	// which the emitted expression re-emits as its clause keyword.
	sql = refs.replaceComma(sql, func(ref commaJoinRef) (deferredRef, bool) {
		if ref.db != "" {
			db, _ := resolveIdent(ref.db)
			table, tableOK := resolveIdent(ref.table)
			path := h.getStoragePath(ctx, db, table)
			return refs.ref(h.buildReadParquetExpr(ctx, path, originalSQL, ","), sql, ref.end, table, tableOK, false), true
		}
		// Same guard chain as the FROM handler below.
		if cteNames[strings.ToLower(ref.table)] {
			return deferredRef{}, false
		}
		resolved, resolvedOK := resolveIdent(ref.table)
		if cteNames[strings.ToLower(resolved)] {
			return deferredRef{}, false
		}
		if shouldSkipTableConversion(strings.ToLower(resolved)) {
			return deferredRef{}, false
		}
		path := h.getStoragePath(ctx, "default", resolved)
		return refs.ref(h.buildReadParquetExpr(ctx, path, originalSQL, ","), sql, ref.end, resolved, resolvedOK, true), true
	})

	// Handle FROM database.table references
	sql = refs.replace(sql, patternDBTable, func(parts []string, end int) (deferredRef, bool) {
		if len(parts) < 3 {
			return deferredRef{}, false
		}
		db, _ := resolveIdent(parts[1])
		table, tableOK := resolveIdent(parts[2])
		path := h.getStoragePath(ctx, db, table)
		return refs.ref(h.buildReadParquetExpr(ctx, path, originalSQL, "FROM"), sql, end, table, tableOK, false), true
	})

	// Handle JOIN database.table references (includes LATERAL JOIN)
	sql = refs.replace(sql, patternJoinDBTable, func(parts []string, end int) (deferredRef, bool) {
		if len(parts) < 4 {
			return deferredRef{}, false
		}
		db, _ := resolveIdent(parts[2])
		table, tableOK := resolveIdent(parts[3])
		path := h.getStoragePath(ctx, db, table)
		return refs.ref(h.buildReadParquetExpr(ctx, path, originalSQL, joinKeyword(parts[1])), sql, end, table, tableOK, false), true
	})

	// Handle FROM simple_table references
	sql = refs.replace(sql, patternSimpleTable, func(parts []string, end int) (deferredRef, bool) {
		if len(parts) < 2 {
			return deferredRef{}, false
		}
		table := strings.ToLower(parts[1])

		// Skip if this is a CTE name - CTEs are virtual tables, not physical storage
		if cteNames[table] {
			return deferredRef{}, false
		}

		// A quoted name resolves before the skip/CTE checks below run against
		// it — a placeholder token would never match either. The CTE check
		// runs on BOTH forms: `WITH x AS (…) SELECT * FROM "x"` names the
		// same virtual table in DuckDB whether or not the reference is quoted.
		resolved, resolvedOK := resolveIdent(parts[1])
		if cteNames[strings.ToLower(resolved)] {
			return deferredRef{}, false
		}

		// Skip system tables, etc.
		if shouldSkipTableConversion(strings.ToLower(resolved)) {
			return deferredRef{}, false
		}

		// Check if followed by a dot (database.table already handled) or parenthesis (function call)
		if isDotOrCallAt(sql, end) {
			return deferredRef{}, false
		}

		path := h.getStoragePath(ctx, "default", resolved)
		return refs.ref(h.buildReadParquetExpr(ctx, path, originalSQL, "FROM"), sql, end, resolved, resolvedOK, true), true
	})

	// Handle JOIN simple_table references (includes LATERAL JOIN)
	sql = refs.replace(sql, patternJoinSimpleTable, func(parts []string, end int) (deferredRef, bool) {
		if len(parts) < 3 {
			return deferredRef{}, false
		}
		table := strings.ToLower(parts[2])

		// Skip if this is a CTE name - CTEs are virtual tables, not physical storage
		if cteNames[table] {
			return deferredRef{}, false
		}

		// Same resolve-then-check ordering as the FROM handler above.
		resolved, resolvedOK := resolveIdent(parts[2])
		if cteNames[strings.ToLower(resolved)] {
			return deferredRef{}, false
		}

		// Skip system tables, etc.
		if shouldSkipTableConversion(strings.ToLower(resolved)) {
			return deferredRef{}, false
		}

		// Check if followed by a dot or parenthesis
		if isDotOrCallAt(sql, end) {
			return deferredRef{}, false
		}

		path := h.getStoragePath(ctx, "default", resolved)
		return refs.ref(h.buildReadParquetExpr(ctx, path, originalSQL, joinKeyword(parts[1])), sql, end, resolved, resolvedOK, true), true
	})

	// A request that ended during the passes has its error recorded; the
	// caller refuses the partly rewritten SQL.
	if refs.cancelled() {
		return sql
	}

	// Restore masked FROM keywords, put the expressions in, then restore
	// string literals, in that order. The FROM restore runs before expand so
	// it never reads the storage paths expand inserts. Here that is a second
	// line: the identifier resolver already refuses a name carrying
	// placeholder text. Under a header database the database name comes
	// from the header, so the order is what keeps it out of the restore. String literals
	// go last because a literal can hold a NUL, which expand would read as a
	// sentinel. Both masks use content-addressed placeholders, so the
	// length-changing rewrites above are safe. Identifier placeholders
	// consumed by the table rewrites above are gone from the SQL (their
	// names went into storage paths); the unmask restores only the ones that
	// remain — quoted column names, aliases, and any reference left
	// unrewritten.
	sql = sqlutil.UnmaskFromKeywordsInFunctionBodies(sql, fromMasks)
	sql = refs.expand(sql)
	sql = sqlutil.UnmaskStringLiterals(sql, masks)

	return sql
}

// arcInvalidIdentifierSentinel is the path segment an invalid quoted
// identifier resolves to. No real database or measurement can collide with it
// (validateIdentifier forbids a leading dot), so the resulting read_parquet
// glob matches nothing and the query returns empty instead of the raw quoted
// token surviving into executable SQL — where a path-shaped token in table
// position would run as a DuckDB replacement scan. ValidateSQLRequest rejects
// such queries with an explicit error before the transform normally runs;
// this sentinel is the transform's own backstop.
const arcInvalidIdentifierSentinel = ".arc-invalid-quoted-identifier"

// makeIdentResolver returns the resolver the table rewriters use to map a
// captured token to a clean storage-path segment. Bare tokens pass through;
// identifier placeholders resolve to their unquoted names when valid, and to
// arcInvalidIdentifierSentinel when not. The second return is false only for
// the sentinel case, letting callers log or count if they care — every caller
// still receives a safe segment to build a path from.
//
// A placeholder-shaped token this mask table did not produce is a masked
// STRING literal (`__STR_n__`, or a name that contains one) and resolves to
// the sentinel as well. It must never become a path segment: the segment is
// quoted into read_parquet('…') while still a placeholder, and
// UnmaskStringLiterals would then restore the raw literal, quotes and all,
// INSIDE that quoted path — turning `FROM db.'…'` into a path expression
// DuckDB evaluates. ValidateSQLRequest rejects a literal in table position up
// front; this is the transform's own backstop.
func makeIdentResolver(identNames map[string]string) func(string) (string, bool) {
	return func(name string) (string, bool) {
		orig, isPlaceholder := identNames[name]
		if !isPlaceholder {
			if containsMaskPlaceholder(name) {
				return arcInvalidIdentifierSentinel, false
			}
			return name, true
		}
		if err := validateIdentifier(orig); err != nil {
			return arcInvalidIdentifierSentinel, false
		}
		return orig, true
	}
}

// storagePathFailure carries the first storage-path rejection out of the SQL
// transform.
//
// The transform runs inside regexp.ReplaceAllStringFunc closures, which can
// only return a string, so a rejection deep inside one has no way back to the
// handler. This is the same escape hatch pruning.WithVolatileResult uses for
// the same structural reason, and it is why the transform does not need to be
// rewritten to thread an error through every rewriter.
//
// Failing closed with a glob that matches nothing was the obvious alternative
// and is wrong here: isNoFilesFoundError turns a no-match glob into
// `Success: true, RowCount: 0` AND counts m.IncQuerySuccess(), so a rejected
// name would be reported to the client as a successful query over an empty
// table. A name Arc cannot turn into a path is an error, not an empty result.
type storagePathFailure struct {
	err     error
	emitted map[TableReference]struct{}
	// stampOf, when set, reads a measurement's publish generation; stamps
	// holds it for each reference as read when the reference was first
	// recorded, which is before any of its files are listed (#1757).
	stampOf func(database, measurement string) pruning.PublishStamp
	stamps  map[TableReference]pruning.PublishStamp
	// coldOnly: measurements this transform read with the hot tier left
	// out, because no tier row said hot, with each one's tier version as read
	// before that lookup (#1765). The cached SQL goes stale once a version
	// moves.
	coldOnly []coldOnlyRef
	// ctNow: measurements this transform pruned with a bare
	// current_timestamp read as now() (withCurrentTimestampAsNow).
	ctNow [][2]string
}

// errColdTierUnavailable refuses a read that needs the cold tier on a node
// where the cold tier is configured on but its backend failed to start
// (tiering.Manager.ColdTierMissing). Without this the read would leave every
// cold file out and answer with the hot rows alone, success:true (#1105).
// Answered with 503 (transformErrorStatus): the query is valid, the node
// cannot serve it.
var errColdTierUnavailable = errors.New("this query reads data in the cold storage tier, which is configured but unavailable on this node (its backend failed to start; see the startup log); refused rather than answered without that data")

// transformErrorStatus is the HTTP status for an error from the SQL
// transform: 503 for a cold tier this node cannot read, 400 otherwise (a name
// that cannot become a storage path).
func transformErrorStatus(err error) int {
	if errors.Is(err, errQueryTimedOut) {
		return fiber.StatusGatewayTimeout
	}
	if errors.Is(err, context.Canceled) {
		return fiber.StatusServiceUnavailable
	}
	if errors.Is(err, errColdTierUnavailable) {
		return fiber.StatusServiceUnavailable
	}
	if errors.Is(err, errTransformProvenance) {
		return fiber.StatusInternalServerError
	}
	return fiber.StatusBadRequest
}

// errQueryTimedOut answers a request whose deadline passed while its SQL was
// being rewritten, with the message and status (504) an execution timeout
// gets. The rewrite is linear but not free: at query.max_sql_length's ceiling
// it can take seconds, and query.timeout bounds the whole request (#1482).
var errQueryTimedOut = errors.New("Query timed out")

// transformContextErr is the error a transform run under ctx must be refused
// with, or nil. It is checked before the storage-path failure: a deadline
// that passes inside a lookup can make that lookup refuse the read (a cold
// tier it could not ask), and the refusal must still be reported as the
// timeout that caused it.
func transformContextErr(ctx context.Context) error {
	switch err := ctx.Err(); {
	case err == nil:
		return nil
	case errors.Is(err, context.DeadlineExceeded):
		return errQueryTimedOut
	default:
		return err
	}
}

// logTransformTimeout logs a request whose deadline passed while its SQL was
// being rewritten, as an execution timeout is logged.
func (h *QueryHandler) logTransformTimeout(sql string, timeout time.Duration) {
	h.logger.Error().Str("sql", sqlutil.ForLog(sql)).Dur("timeout", timeout).Msg("Query timed out while its SQL was prepared")
}

// requestDeadline is the time by which a request with the given timeout must
// be answered, or zero for none. The SQL transform and the query's execution
// share it, so query.timeout bounds the request rather than each half.
func requestDeadline(timeout time.Duration) time.Time {
	if timeout <= 0 {
		return time.Time{}
	}
	return time.Now().Add(timeout)
}

// transformContext bounds the SQL transform by deadline. Without one the
// transform runs on parent, as it always did.
func transformContext(parent context.Context, deadline time.Time) (context.Context, context.CancelFunc) {
	if deadline.IsZero() {
		return parent, func() {}
	}
	return context.WithDeadline(parent, deadline)
}

// refuseReadWithoutColdTier records errColdTierUnavailable on ctx and reports
// true when the cold tier is configured but missing and this measurement has
// cold rows in the query's time range. A bound the extractor only assumed is
// left open, and a metadata error refuses too: neither may turn into a read
// that silently skips cold data.
func (h *QueryHandler) refuseReadWithoutColdTier(ctx context.Context, database, measurement, originalSQL string) bool {
	guard := h.coldTierGuard()
	if guard == nil || !guard.ColdTierMissing() {
		return false
	}
	// Never cache a transform built in this state: "no cold rows in range"
	// is only true now, and cold rows can still arrive (a cluster peer's
	// migration replicated in, a restore). A cached hot-only read would then
	// skip them without asking again.
	pruning.MarkVolatile(ctx)
	start, end := statedBounds(h.pruner.ExtractTimeRangeCtx(ctx, originalSQL))
	has, err := guard.HasColdFilesInRange(ctx, database, measurement, start, end)
	if err != nil {
		h.logger.Warn().Err(err).Str("database", database).Str("measurement", measurement).
			Msg("Could not check this read against cold tier rows while the cold tier is unavailable; refusing it")
	}
	if err == nil && !has {
		return false
	}
	recordStoragePathFailure(ctx, errColdTierUnavailable)
	return true
}

// statedBounds is a query's time range as tier metadata may be asked about
// it: a bound the extractor only assumed is left open (nil), so a lookup
// never excludes rows the query did not exclude. No range: both open.
func statedBounds(tr *pruning.TimeRange) (start, end *time.Time) {
	if tr == nil {
		return nil, nil
	}
	if !tr.StartAssumed {
		s := tr.Start
		start = &s
	}
	if !tr.EndAssumed {
		e := tr.End
		end = &e
	}
	return start, end
}

// coldRangeHasNoRows reports whether this read may leave out cold partitions
// the cold tier could not list (#1550): only on a node whose tier metadata is
// a complete record of the cold store (tiering.Manager.ColdMetadataAuthority:
// standalone, and not since a restore that left cold files without rows),
// and only when that metadata holds no cold row for the read's range. Any
// doubt — a cluster node, an incomplete record, a metadata error — answers
// false, and the read keeps the unlisted partitions and fails as it did.
//
// The cost is one SQLite lookup, and only on a read whose cold listing
// already failed.
func (h *QueryHandler) coldRangeHasNoRows(ctx context.Context, database, measurement string, timeRange *pruning.TimeRange) bool {
	if !h.coldMetadataTrusted() {
		return false
	}
	guard := h.coldTierGuard()
	start, end := statedBounds(timeRange)
	// Quarantined rows count: their objects are still read through the glob
	// on a healthy store, so leaving them out would drop real rows.
	has, err := guard.HasAnyColdRowsInRange(ctx, database, measurement, start, end)
	if err != nil {
		h.logger.Warn().Err(err).Str("database", database).Str("measurement", measurement).
			Msg("Could not check tier metadata for cold rows in this read's range; keeping the cold partitions the cold tier could not list")
		return false
	}
	return !has
}

// coldMetadataTrusted reports whether this node's tier metadata may stand in
// for a cold listing that failed (tiering.Manager.ColdMetadataAuthority).
// Atomic loads only; asked on every tiered read.
func (h *QueryHandler) coldMetadataTrusted() bool {
	guard := h.coldTierGuard()
	return guard != nil && guard.ColdMetadataAuthoritative()
}

// coldUnlistedLog limits the Warn coldRangeHasNoRows' callers log when they
// leave cold partitions out, to one per measurement per minute: during an
// outage every read of every tiered measurement would otherwise log.
var coldUnlistedLog sync.Map // "db/measurement" -> time.Time

const coldUnlistedLogEvery = time.Minute

// noteColdUnlistedSkipped counts and (rate-limited) logs a read that left out
// cold partitions the cold tier could not list.
func (h *QueryHandler) noteColdUnlistedSkipped(database, measurement string, partitions int) {
	metrics.Get().IncQueryColdUnlistedSkipped()
	key := database + "/" + measurement
	now := time.Now()
	if last, ok := coldUnlistedLog.Load(key); ok && now.Sub(last.(time.Time)) < coldUnlistedLogEvery {
		return
	}
	coldUnlistedLog.Store(key, now)
	h.logger.Warn().
		Str("database", database).
		Str("measurement", measurement).
		Int("cold_partitions_skipped", partitions).
		Msg("The cold tier could not be listed; answering this read without its cold partitions because tier metadata holds no cold rows for its range (logged at most once a minute per measurement)")
}

type storagePathCtxKey struct{}

// withStoragePathFailure attaches a collector for storage-path rejections.
func withStoragePathFailure(ctx context.Context) (context.Context, *storagePathFailure) {
	f := &storagePathFailure{emitted: make(map[TableReference]struct{})}
	return context.WithValue(ctx, storagePathCtxKey{}, f), f
}

// reservedPlaceholderInTransform refuses, through the storage-path failure
// collector, a statement whose string-masked form spells a function-body
// FROM placeholder, which UnmaskFromKeywordsInFunctionBodies would restore
// as a FROM. ValidateSQLRequest refuses it first on every endpoint; this
// keeps the transform from restoring caller text into a checked statement
// if a path ever reaches it without that gate. (Literal and identifier
// placeholder text is refused per name by the rewriters' identifier
// resolver; see reserved_names_test.go.)
func reservedPlaceholderInTransform(ctx context.Context, masked string) bool {
	if sqlutil.ContainsFromMaskPlaceholder(masked) {
		recordStoragePathFailure(ctx, errors.New(errReservedPlaceholder))
		return true
	}
	return false
}

// recordStoragePathFailure keeps the FIRST rejection. One malformed name can
// match several rewriters, and the first is the one that names the cause.
func recordStoragePathFailure(ctx context.Context, err error) {
	if f, ok := ctx.Value(storagePathCtxKey{}).(*storagePathFailure); ok && f.err == nil {
		f.err = err
	}
}

// coldOnlyRef is a measurement read without its hot tier, and its tier
// version as read before the tier lookup that decided it.
type coldOnlyRef struct {
	ref     TableReference
	version uint64
}

// recordColdOnly notes a measurement the transform read without its hot tier.
// The first version kept, as for publish stamps: a change between two uses of
// one table must still make the SQL stale.
func recordColdOnly(ctx context.Context, database, measurement string, version uint64) {
	if f, ok := ctx.Value(storagePathCtxKey{}).(*storagePathFailure); ok {
		ref := TableReference{Database: database, Measurement: measurement}
		for _, r := range f.coldOnly {
			if r.ref == ref {
				return
			}
		}
		f.coldOnly = append(f.coldOnly, coldOnlyRef{ref: ref, version: version})
	}
}

func recordStoragePathEmission(ctx context.Context, database, measurement string) {
	if f, ok := ctx.Value(storagePathCtxKey{}).(*storagePathFailure); ok {
		ref := TableReference{Database: database, Measurement: measurement}
		if _, seen := f.emitted[ref]; !seen && f.stampOf != nil {
			if f.stamps == nil {
				f.stamps = make(map[TableReference]pruning.PublishStamp)
			}
			// The first time the reference is seen, never a later one: a
			// file published between two uses of the same table must still
			// make the cached SQL stale.
			f.stamps[ref] = f.stampOf(database, measurement)
		}
		f.emitted[ref] = struct{}{}
	}
}

// errTransformProvenance refuses a transform that reads storage but recorded
// no database or measurement for it (#764): its reads cannot be checked
// against RBAC. Arc's own inconsistency, so a 500, not the caller's 400.
var errTransformProvenance = errors.New("SQL transformation reads storage without recording what it reads")

// checkTransformProvenance refuses transformed SQL that reads storage while
// no scope was recorded for it. Every storage path the transform builds
// records its scope, so this fires only on a transform branch that builds a
// path some other way; the check is then refused rather than skipped.
func checkTransformProvenance(transformed string, refs []TableReference) error {
	if len(refs) == 0 && ioTableFunctionPattern.MatchString(ioDenylistNormalise(transformed)) {
		return errTransformProvenance
	}
	return nil
}

func storagePathReferences(f *storagePathFailure) []TableReference {
	refs := make([]TableReference, 0, len(f.emitted))
	for ref := range f.emitted {
		refs = append(refs, ref)
	}
	sort.Slice(refs, func(i, j int) bool {
		if refs[i].Database != refs[j].Database {
			return refs[i].Database < refs[j].Database
		}
		return refs[i].Measurement < refs[j].Measurement
	})
	return refs
}

func encodeStoragePathReferences(refs []TableReference) []string {
	encoded := make([]string, len(refs))
	for i, ref := range refs {
		encoded[i] = ref.Database + "\x00" + ref.Measurement
	}
	return encoded
}

func decodeStoragePathReferences(encoded []string) ([]TableReference, error) {
	refs := make([]TableReference, 0, len(encoded))
	for _, value := range encoded {
		database, measurement, ok := strings.Cut(value, "\x00")
		if !ok || database == "" || measurement == "" {
			return nil, fmt.Errorf("%w: invalid scope metadata in SQL transform cache", errTransformProvenance)
		}
		refs = append(refs, TableReference{Database: database, Measurement: measurement})
	}
	return refs, nil
}

// getStoragePath returns the storage path for a database.table, recording a
// rejection on ctx for the caller to surface. The returned path is empty on
// rejection; callers that reach this state discard the transformed SQL.
func (h *QueryHandler) getStoragePath(ctx context.Context, database, table string) string {
	return h.storagePathForBackend(ctx, h.storage, database, table)
}

// storagePathForDisplay returns the glob for a listing response field.
//
// Unlike the query path, these names come from enumerating the storage backend
// rather than from a request, so one unusable directory must not fail the whole
// listing: the field is left empty and the row still reports its file count and
// size. Logged at Debug because a listing can hold many rows.
func (h *QueryHandler) storagePathForDisplay(database, measurement string) string {
	path, err := storage.GetStoragePath(h.storage, database, measurement)
	if err != nil {
		h.logger.Debug().Err(err).
			Str("database", database).
			Str("measurement", measurement).
			Msg("Listing entry has no usable storage path")
		return ""
	}
	return path
}

// storagePathForBackend is getStoragePath against an explicit backend, for the
// cold tier, whose glob is built from a different Backend than h.storage.
func (h *QueryHandler) storagePathForBackend(ctx context.Context, backend storage.Backend, database, table string) string {
	path, err := storage.GetStoragePath(backend, database, table)
	if err != nil {
		h.logger.Warn().Err(err).
			Str("database", database).
			Str("measurement", table).
			Msg("Rejected storage path; query will fail rather than read an unintended location")
		recordStoragePathFailure(ctx, err)
		return ""
	}
	recordStoragePathEmission(ctx, database, table)
	return path
}

// quotePath returns a single-quoted DuckDB string literal for use inside
// read_parquet path interpolations.
func quotePath(path string) string {
	return sqlutil.QuoteStringLiteral(path)
}

// buildReadParquetOptions builds the read_parquet options string.
//
// Hive inference is NOT listed here: sqlutil.ReadParquet adds
// hive_partitioning=false to every call it renders, so naming it here too
// would emit the option twice (#1005).
// Note: column pruning via 'columns' parameter is not supported in current DuckDB version.
// DuckDB handles projection pushdown internally when it sees which columns are actually used.
func buildReadParquetOptions() string {
	return "union_by_name=true"
}

// isDotOrCallAt reports whether the first non-blank byte at or after end is a
// '.' (so the identifier was a database qualifier, already handled by the
// database.table pass) or a '(' (so it was a table-valued function call, not a
// measurement). Either way the identifier must not be rewritten.
//
// The whitespace set MUST match isFunctionCallAt's, which the RBAC extractor
// uses for the same decision: it skips isWhitespace (space, \t, \n, \r), so
// trimming only " \t" here made `FROM generate_series\n(1, 10)` a function to
// the permission check and a measurement to this rewriter — the extractor
// emitted no ref while the rewriter emitted a read_parquet. DuckDB rejects the
// result rather than reading it, so it is a correctness/parity defect rather
// than a bypass, but the two sides must agree. dotFollows trims the same set.
func isDotOrCallAt(sql string, end int) bool {
	rest := strings.TrimLeft(sql[end:], " \t\r\n")
	return len(rest) > 0 && (rest[0] == '.' || rest[0] == '(')
}

// joinKeyword normalises a captured join prefix (group 1 of patternJoinDBTable /
// patternJoinSimpleTable) into the keyword prepended to the rewritten table
// expression.
//
// The captured prefix carries the operator's full semantics — "LEFT JOIN ",
// "FULL OUTER JOIN ", "ASOF JOIN ", "CROSS JOIN LATERAL " — plus whatever
// whitespace the author used, which may include newlines. Emitting a bare
// "JOIN" instead would silently demote outer joins to inner joins and drop
// NATURAL's implicit join condition, turning it into a cross product (#586).
//
// Interior whitespace runs are collapsed to a single space so the rewritten SQL
// stays on one line, and the trailing separator is trimmed because callers
// append their own " read_parquet(...)". Returns "JOIN" if the prefix somehow
// normalises to nothing, so the output is always valid SQL.
func joinKeyword(prefix string) string {
	keyword := strings.Join(strings.Fields(prefix), " ")
	if keyword == "" {
		return "JOIN"
	}
	return keyword
}

// buildReadParquetExpr builds a read_parquet expression with optional partition pruning.
// keyword is the clause prefix to prepend to the result — "FROM" for FROM
// clauses, or the preserved join operator ("JOIN", "LEFT JOIN", "ASOF JOIN", …)
// for join clauses.
// If tiering is enabled and cold tier has data, builds a UNION ALL query across tiers.
func (h *QueryHandler) buildReadParquetExpr(ctx context.Context, path, originalSQL, keyword string) string {
	db, meas := h.extractDBMeasurementFromPath(path)
	// The exclusions are read before the path list is built, not after: a
	// list built first could miss a directory that did not exist yet, and
	// then be paired with exclusions read after a job put files there and
	// switched reads to them, leaving out both sides (#1825).
	//
	// The price is the other pairing: a replacement that lands after the
	// snapshot, while the file it replaces is still there when the statement
	// binds, is read beside it, and its rows count twice. Every source
	// excludes a file only once its replacement is in storage, so this order
	// can count twice and never zero; the window existed before
	// (compaction/open_jobs.go) and now also spans the build of the path
	// list. Twice is the side to err on: it is visible, and the next read is
	// right.
	excl := snapshotOpenCompactions(ctx, h.openCompactions, db, meas)
	return excl.apply(h.storage, h.coldBackendForReads(), h.buildReadParquetExprRaw(ctx, path, originalSQL, keyword))
}

// buildReadParquetExprRaw is buildReadParquetExpr without the open
// compaction exclusions.
func (h *QueryHandler) buildReadParquetExprRaw(ctx context.Context, path, originalSQL, keyword string) string {
	// A cold tier that is on but failed to start offers no cold glob below,
	// so this is the one place every read of such a node passes (#1105).
	// The guard is asked first so a node without tiering parses nothing.
	if guard := h.coldTierGuard(); guard != nil && guard.ColdTierMissing() {
		if db, meas := h.extractDBMeasurementFromPath(path); db != "" && meas != "" && h.refuseReadWithoutColdTier(ctx, db, meas, originalSQL) {
			return ""
		}
	}
	// Check if tiering is enabled and cold tier is configured
	if h.tieringManager != nil {
		router := h.tieringManager.GetRouter()
		if router != nil {
			// Extract database/measurement from the path
			database, measurement := h.extractDBMeasurementFromPath(path)
			if database != "" && measurement != "" {
				// Get glob paths for both tiers
				tieredPaths := router.GetGlobPathsForQuery(database, measurement)

				// If cold tier is configured and enabled, build multi-tier query
				if _, hasCold := tieredPaths[tiering.TierCold]; hasCold {
					h.logger.Debug().
						Str("database", database).
						Str("measurement", measurement).
						Msg("Tiering enabled: building multi-tier query")
					return h.buildMultiTierReadParquet(ctx, database, measurement, originalSQL, tieredPaths, keyword)
				}
			}
		}
	}

	// Fall back to single-tier behavior (original logic)
	options := buildReadParquetOptions()
	anchorDB, anchorMeas := h.extractDBMeasurementFromPath(path)
	anchor := h.anchorFor(ctx, anchorDB, anchorMeas)

	// Apply partition pruning
	emptyExpr, optimizedPath, wasOptimized := h.pruneWithAnchor(ctx, path, originalSQL, keyword, anchor, options, anchorDB, anchorMeas)
	if emptyExpr != "" {
		return emptyExpr
	}

	if wasOptimized {
		// Check if it's a list of paths or a single path
		if pathList, ok := optimizedPath.([]string); ok {
			// Multiple paths - use DuckDB array syntax
			h.logger.Info().Int("partition_count", len(pathList)).Str("keyword", keyword).Msg("Partition pruning: Using targeted paths")
			return readParquetExpr(keyword, anchor, pathList, options)
		} else if pathStr, ok := optimizedPath.(string); ok {
			h.logger.Info().Str("optimized_path", pathStr).Str("keyword", keyword).Msg("Partition pruning: Using optimized path")
			return readParquetExpr(keyword, anchor, []string{pathStr}, options)
		}
	}

	return readParquetExpr(keyword, anchor, []string{path}, options)
}

// buildReadParquetExprForMeasurement builds a read_parquet expression for a database/measurement pair.
// This is the tiering-aware version used by the fast path that takes database and measurement
// separately instead of a pre-constructed path, allowing proper tiering metadata lookup.
func (h *QueryHandler) buildReadParquetExprForMeasurement(ctx context.Context, database, measurement, originalSQL, keyword string) string {
	// Exclusions first, then the path list: see buildReadParquetExpr.
	excl := snapshotOpenCompactions(ctx, h.openCompactions, database, measurement)
	return excl.apply(h.storage, h.coldBackendForReads(), h.buildReadParquetExprForMeasurementRaw(ctx, database, measurement, originalSQL, keyword))
}

// buildReadParquetExprForMeasurementRaw is buildReadParquetExprForMeasurement
// without the open compaction exclusions (applied once, by the caller, to
// either tier layout).
func (h *QueryHandler) buildReadParquetExprForMeasurementRaw(ctx context.Context, database, measurement, originalSQL, keyword string) string {
	// A missing cold tier is refused in buildReadParquetExprRaw, which this
	// falls through to: with no cold backend the router offers no cold glob.
	// Check if tiering is enabled and cold tier is configured
	if h.tieringManager != nil {
		router := h.tieringManager.GetRouter()
		if router != nil {
			// Get glob paths for both tiers
			tieredPaths := router.GetGlobPathsForQuery(database, measurement)

			// If cold tier is configured and enabled, build multi-tier query
			if _, hasCold := tieredPaths[tiering.TierCold]; hasCold {
				h.logger.Debug().
					Str("database", database).
					Str("measurement", measurement).
					Msg("Tiering enabled: building multi-tier query (fast path)")
				return h.buildMultiTierReadParquet(ctx, database, measurement, originalSQL, tieredPaths, keyword)
			}
		}
	}

	// Fall back to single-tier behavior (hot tier only)
	path := h.getStoragePath(ctx, database, measurement)
	return h.buildReadParquetExprRaw(ctx, path, originalSQL, keyword)
}

// shouldSkipTableConversion returns true if the table name should not be converted to a storage path
func shouldSkipTableConversion(table string) bool {
	for _, prefix := range skipPrefixes {
		if strings.HasPrefix(table, prefix) {
			return true
		}
	}
	return false
}

// extractDBMeasurementFromPath extracts database and measurement from a storage path.
// Path format: /some/base/path/{database}/{measurement}/**/*.parquet
// or: s3://bucket/{database}/{measurement}/**/*.parquet
// or: {database}/{measurement}/**/*.parquet (relative path)
// The key insight: database/measurement are always followed by year directories (4-digit numbers)
func (h *QueryHandler) extractDBMeasurementFromPath(path string) (database, measurement string) {
	// Backslashes are forbidden in storage keys. A local backend may,
	// however, have native separators in its trusted root on Windows.
	if strings.Contains(path, `\`) {
		local, ok := h.storage.(*storage.LocalBackend)
		if !ok {
			return "", ""
		}

		root := local.GetBasePath()
		if !strings.HasSuffix(root, string(filepath.Separator)) {
			root += string(filepath.Separator)
		}

		// Only the exact local root may contain native separators. Never
		// normalise a backslash in the database, measurement or file key.
		if !strings.HasPrefix(path, root) {
			return "", ""
		}
		keyPath := strings.TrimPrefix(path, root)
		if strings.Contains(keyPath, `\`) {
			return "", ""
		}

		// The remaining suffix contains no backslashes; parse it using '/'.
		path = keyPath
	}

	// Remove any s3:// or azure:// prefix and bucket name
	if strings.Contains(path, "://") {
		parts := strings.SplitN(path, "://", 2)
		if len(parts) == 2 {
			// Remove bucket/container name
			path = parts[1]
			if idx := strings.Index(path, "/"); idx >= 0 {
				path = path[idx+1:]
			}
		}
	}

	// Object-store URIs include the configured key prefix. Remove it before
	// looking for the database and measurement, since a prefix segment can
	// itself look like a year and the scan below would then read the two
	// segments in front of it as the database and measurement (#1108).
	//
	// TrimPrefix on a path string normally matches mid-segment ("wh" matching
	// "wh-other"), which is why it needs a note rather than a reader's trust.
	// It is safe here because the value is never a bare directory name:
	// ValidateObjectPrefix returns the prefix empty or trailing-slashed
	// (internal/storage/objectprefix.go), and both fields document that
	// invariant (s3.go "sanitized, with trailing /", azure.go "validated,
	// with trailing /"). An empty prefix makes this a no-op.
	//
	// h.storage is the HOT backend, and it is the right one even though a
	// cold tier carries its own, different prefix: every path that reaches
	// this function is built by h.getStoragePath from h.storage, so the
	// prefix on the string is always this backend's. Cold globs are built
	// inside buildMultiTierReadParquet, which is given the database and
	// measurement and never parses a path back out of one. LocalBackend has
	// no GetPrefix, so the assertion fails and nothing is trimmed.
	if backend, ok := h.storage.(interface{ GetPrefix() string }); ok {
		path = strings.TrimPrefix(path, backend.GetPrefix())
	}

	// Remove glob pattern suffix (**/*.parquet)
	if idx := strings.Index(path, "**"); idx > 0 {
		path = path[:idx]
	}
	path = strings.TrimSuffix(path, "/")

	parts := strings.Split(path, "/")

	// Find database/measurement by looking for the pattern where:
	// - database is a non-numeric directory name
	// - measurement is a non-numeric directory name
	// - followed by year (4-digit number like 2024, 2025, 2026)
	// Scan from the end to find the measurement (just before the year)
	for i := len(parts) - 1; i >= 2; i-- {
		// Check if this part looks like a year (4 digits starting with 20)
		if len(parts[i]) == 4 && strings.HasPrefix(parts[i], "20") {
			if _, err := strconv.Atoi(parts[i]); err == nil {
				// parts[i] is the year, parts[i-1] is measurement, parts[i-2] is database
				if i >= 2 {
					return parts[i-2], parts[i-1]
				}
			}
		}
	}

	// Fallback: if path doesn't have year structure, take last two non-empty parts
	// This handles paths like: production/cpu/**/*.parquet
	nonEmpty := make([]string, 0)
	for _, p := range parts {
		if p != "" && p != "**" && !strings.Contains(p, "*") {
			nonEmpty = append(nonEmpty, p)
		}
	}
	if len(nonEmpty) >= 2 {
		return nonEmpty[len(nonEmpty)-2], nonEmpty[len(nonEmpty)-1]
	}

	return "", ""
}

// tierPruneResult pairs one tier's full glob with its pruning outcome.
type tierPruneResult struct {
	glob    string
	paths   []string
	outcome pruning.TierPruneOutcome
}

// combineTierPruneResults assembles the final read_parquet path list from
// per-tier pruning outcomes. Rules:
//   - Pruned tiers contribute their pruned paths; Fallback tiers contribute
//     their full glob.
//   - A verified-Empty tier is DROPPED only when at least one other tier is
//     Pruned: a positive pruning result is evidence the pruner's view of the
//     layout matches this query. Without one (an Empty/Fallback mix, e.g. a
//     spoke-namespace query where generated paths sit one level shallow, plus
//     a listing error on the other tier), the Empty verdict is not trusted to
//     hide a tier and its full glob is kept.
//   - All tiers Empty therefore also yields the full globs, mirroring the
//     single-tier zero-survivor fallback, counted as unpruned.
func combineTierPruneResults(results []tierPruneResult) ([]string, int) {
	anyPruned := false
	for _, r := range results {
		if r.outcome == pruning.TierPrunePruned {
			anyPruned = true
			break
		}
	}
	var paths []string
	prunedTiers := 0
	for _, r := range results {
		switch r.outcome {
		case pruning.TierPrunePruned:
			paths = append(paths, r.paths...)
			prunedTiers++
		case pruning.TierPruneEmpty:
			if anyPruned {
				prunedTiers++
			} else {
				paths = append(paths, r.glob)
			}
		default:
			paths = append(paths, r.glob)
		}
	}
	return paths, prunedTiers
}

// allColdPathsUnlisted reports whether every cold path the pruner kept rests
// only on a failed listing. A path a listing confirmed (or a cached listing
// did) is evidence of cold data in the range; if tier metadata says there is
// none, the metadata is the incomplete one, and the read keeps everything
// rather than trust it (#1550).
func allColdPathsUnlisted(d pruning.TierPruneDetail) bool {
	return len(d.Paths) > 0 && len(d.Unverified) == len(d.Paths)
}

// buildMultiTierReadParquet builds a read_parquet expression that queries tiers with actual data.
// Queries the tiering metadata to determine which tiers have files for this database/measurement,
// then only includes paths for tiers that actually have data.
func (h *QueryHandler) buildMultiTierReadParquet(ctx context.Context, database, measurement, originalSQL string, tieredPaths map[tiering.Tier]string, keyword string) string {
	options := buildReadParquetOptions()

	// Query metadata to find which tiers actually have data for this measurement
	tiers := h.multiTierView()
	// Read before the lookup: a change after it moves this (#1765).
	var tierVersion uint64
	if vv, ok := tiers.(tierVersionView); ok {
		tierVersion = vv.TierVersion(database, measurement)
	}
	actualTiers, err := tiers.TiersForMeasurement(ctx, database, measurement)
	if err != nil {
		h.logger.Warn().Err(err).
			Str("database", database).
			Str("measurement", measurement).
			Msg("Failed to query tier metadata, falling back to hot tier only")
		// Fall back to hot tier only on error
		return readParquetExpr(keyword, h.anchorFor(ctx, database, measurement), []string{h.getStoragePath(ctx, database, measurement)}, options)
	}

	// Read here, before the range: the tiers are pruned by it too.
	anchor := h.anchorFor(ctx, database, measurement)
	ctx = h.withCurrentTimestampAsNow(ctx, anchor, database, measurement)
	timeRange := h.pruner.ExtractTimeRangeCtx(ctx, originalSQL)
	// A cluster node whose rows hold no cold row for this measurement still
	// reads the cold tier when the trusted cold mark says the range may hold
	// cold data: the rows lag the cold store on a reader (#1552).
	if !actualTiers[tiering.TierCold] && tiers.GetBackendForTier(tiering.TierCold) != nil {
		if _, ok := tieredPaths[tiering.TierCold]; ok && h.clusterColdMayHaveData(database, measurement, timeRange) {
			// A copy: the map can be the tier cache's own.
			withCold := map[tiering.Tier]bool{tiering.TierCold: true}
			for tier, has := range actualTiers {
				withCold[tier] = withCold[tier] || has
			}
			if len(actualTiers) == 0 {
				// No rows at all: read hot as the fallback below would.
				withCold[tiering.TierHot] = true
			}
			actualTiers = withCold
			// The rows will catch up; this transform must not outlive that.
			pruning.MarkVolatile(ctx)
		}
	}

	// If no metadata found, fall back to hot tier (data might not be registered yet)
	if len(actualTiers) == 0 {
		h.logger.Debug().
			Str("database", database).
			Str("measurement", measurement).
			Msg("No tier metadata found, using hot tier")
		// Built on absent metadata, so it must not be cached: the rows appear
		// as soon as a flush, a pull or a tier scan writes them, and a cached
		// unpruned glob would outlive that by up to the transform cache TTL.
		pruning.MarkVolatile(ctx)
		return readParquetExpr(keyword, h.anchorFor(ctx, database, measurement), []string{h.getStoragePath(ctx, database, measurement)}, options)
	}

	// Collect the full glob and backend for each tier that actually has data
	type tierSource struct {
		tier    tiering.Tier
		glob    string
		backend storage.Backend
	}
	var sources []tierSource

	// Hot tier (local) - only if metadata says there's hot data
	if actualTiers[tiering.TierHot] {
		if _, ok := tieredPaths[tiering.TierHot]; ok {
			sources = append(sources, tierSource{tiering.TierHot, h.getStoragePath(ctx, database, measurement), h.storage})
		}
	} else {
		// No row claims hot data, so this read omits local files. That is the
		// correct steady state for a measurement whose data has all migrated
		// to cold, so the transform is cached like any other — an earlier
		// revision of this change marked it volatile, which would have
		// stopped every archive measurement from ever caching its transform
		// and made each query re-list cold storage.
		//
		// What makes the transient case safe instead is the writer side: the
		// replication drainer drops the query caches for a measurement whose
		// tier rows it changes, so a node that acquires hot rows for a
		// measurement it is only receiving does not keep serving a cold-only
		// read. And the cached transform goes stale once the measurement has
		// a hot row (#1765): its first hot file, written on this node, is
		// otherwise left out of a repeated query for up to the cache TTL.
		recordColdOnly(ctx, database, measurement, tierVersion)
		h.logger.Debug().
			Str("database", database).
			Str("measurement", measurement).
			Msg("No hot tier metadata for this measurement; local files are excluded from this read")
	}

	// Cold tier (S3/Azure/GCS) - only if metadata says there's cold data
	if actualTiers[tiering.TierCold] {
		if _, ok := tieredPaths[tiering.TierCold]; ok {
			coldBackend := tiers.GetBackendForTier(tiering.TierCold)
			if coldBackend != nil {
				sources = append(sources, tierSource{tiering.TierCold, h.storagePathForBackend(ctx, coldBackend, database, measurement), coldBackend})
			}
		}
	}

	// Per-tier partition pruning (#662). Each tier's hour/day paths are
	// generated against its own base and existence-filtered against its own
	// backend; a tier verified to hold no data for the time range is dropped
	// entirely (a recent-range dashboard query never lists or reads cold
	// object storage beyond the cached parent listings).
	results := make([]tierPruneResult, 0, len(sources))
	// resultSources[i] is the source of results[i]: a cold tier left out
	// below has no result, so the two no longer line up with sources.
	resultSources := make([]tierSource, 0, len(sources))
	droppedUnlisted := 0
	// skippedUnlisted: cold partitions were left out on tier metadata's word
	// (#1550), whether or not the whole tier went; the transform must not be
	// cached past the cold tier coming back.
	skippedUnlisted := false
	for _, src := range sources {
		if src.tier == tiering.TierCold && timeRange != nil && timeRange.StartAssumed {
			// An end-only predicate's assumed start (the 1970 floor) must not
			// exclude cold-archive data that can legitimately be older; scan
			// the full cold glob instead.
			results = append(results, tierPruneResult{glob: src.glob, outcome: pruning.TierPruneFallback})
			resultSources = append(resultSources, src)
			continue
		}
		isCold := src.tier == tiering.TierCold
		// Stop listing after the first failure only where the unlisted
		// partitions may then be left out: trusted tier rows on a standalone
		// node (#1550), or on a cluster node a trusted cold mark that could
		// rule this read's range out (#1552, checked without a barrier).
		// Elsewhere one transient failure would turn every later day into an
		// unchecked glob, and a day with no cold data into a "no files" 503
		// on a healthy store.
		stopAfterFailure := isCold && (h.coldMetadataTrusted() || h.coldMarkMayDrop(database, measurement, timeRange))
		d := h.pruner.PruneTierPathsDetail(ctx, src.glob, database, measurement, timeRange, src.backend, !isCold, stopAfterFailure)
		if isCold && allColdPathsUnlisted(d) {
			empty, viaMark := h.coldRangeEmpty(ctx, database, measurement, timeRange)
			if !empty {
				results = append(results, tierPruneResult{glob: src.glob, paths: d.Paths, outcome: d.Outcome})
				resultSources = append(resultSources, src)
				continue
			}
			// The cold tier could not be listed for any of these partitions,
			// and this node's tier metadata, a complete record of the cold
			// store, holds no cold row in the range: they cannot hold data,
			// and reading them would fail the whole query on the same outage
			// (#1550). Dropped as a source, not reported Empty:
			// combineTierPruneResults keeps an Empty tier's full glob unless
			// another tier pruned, and that glob is the read this avoids.
			// On a cluster node the cluster's cold mark answers instead of
			// the rows (#1552).
			h.noteColdSkipped(database, measurement, len(d.Paths), viaMark)
			skippedUnlisted = true
			droppedUnlisted++
			continue
		}
		results = append(results, tierPruneResult{glob: src.glob, paths: d.Paths, outcome: d.Outcome})
		resultSources = append(resultSources, src)
	}
	// A tier that could not be pruned (no time range, or the cold end-only
	// fallback) goes to DuckDB as its full glob. If that glob matches
	// nothing — every file of the measurement has left the tier while its
	// rows outlived them, as after compaction consumed the raw files and
	// tiering moved the daily — DuckDB reports "no files" and the whole
	// read returns nothing, cold data included. Verify such a tier holds a
	// file at all before keeping it; a listing that cannot be trusted keeps
	// the tier, as before. A transform that dropped a tier is volatile: the
	// next flush into that tier must not wait out the cache TTL.
	//
	// A cold tier whose listing failed here is left out only on standalone
	// terms (#1550): when tier metadata, a complete record of the cold store
	// on this node, holds no cold row for the range. With no range, or only
	// an end, that is a measurement with no cold rows before the end, which
	// TiersForMeasurement has mostly ruled out already; the branch matters
	// for reads the pruner did not prune (path cap, pruning off) and for cold
	// rows that are all quarantined. The cluster's cold mark never drops a
	// tier here (#1552): only the pruner site above may.
	kept := results[:0]
	droppedEmpty := 0
	for i, r := range results {
		src := resultSources[i]
		if r.outcome == pruning.TierPruneFallback {
			has, verified := pruning.TierHasFiles(ctx, src.backend, database, measurement)
			if verified && !has {
				h.logger.Debug().
					Str("database", database).
					Str("measurement", measurement).
					Str("tier", string(src.tier)).
					Msg("Tier holds no files for this measurement; dropped from the read")
				droppedEmpty++
				continue
			}
			// Tier rows only (#1550): the cold mark never drops a fallback
			// read, which has no pruned partitions to vouch for (#1552).
			if !verified && src.tier == tiering.TierCold && h.coldRangeHasNoRows(ctx, database, measurement, timeRange) {
				h.noteColdUnlistedSkipped(database, measurement, 1)
				droppedUnlisted++
				skippedUnlisted = true
				continue
			}
		}
		kept = append(kept, r)
	}
	results = kept
	if droppedEmpty > 0 || skippedUnlisted {
		pruning.MarkVolatile(ctx)
	}

	paths, prunedTiers := combineTierPruneResults(results)
	if prunedTiers > 0 || droppedEmpty > 0 || droppedUnlisted > 0 {
		h.logger.Info().
			Str("database", database).
			Str("measurement", measurement).
			Int("tiers", len(sources)).
			Int("pruned_tiers", prunedTiers+droppedEmpty+droppedUnlisted).
			Int("path_count", len(paths)).
			Msg("Multi-tier partition pruning applied")
	}

	if len(paths) == 0 {
		hotWasSource := false
		for _, src := range sources {
			if src.tier == tiering.TierHot {
				hotWasSource = true
			}
		}
		return h.noTierRead(ctx, database, measurement, keyword, options, hotWasSource)
	}

	if len(paths) == 1 {
		// Single tier - use standard read_parquet
		h.logger.Debug().
			Str("database", database).
			Str("measurement", measurement).
			Str("path", paths[0]).
			Msg("Single-tier query")
		return readParquetExpr(keyword, anchor, paths, options)
	}

	// Multiple tiers: use read_parquet with a list of paths
	h.logger.Info().
		Str("database", database).
		Str("measurement", measurement).
		Int("tier_count", len(paths)).
		Strs("paths", paths).
		Msg("Building multi-tier query")

	return readParquetExpr(keyword, anchor, paths, options)
}

// noTierRead is the read of a measurement no tier holds a file of any more:
// every one was deleted, retired or moved out while its tier rows stayed
// (#1364). It used to be "(SELECT * WHERE 1=0)", which DuckDB refuses to bind
// ("* expression without FROM clause"), so even count(*) failed; it also
// broke the read_parquet(...) shape the open-compaction wrapper expects.
//
// With the measurement's schema anchor, the anchor alone: zero rows with
// every column the anchor knows, so count(*) answers 0 and a query naming
// those columns binds. Without one, a glob DuckDB reports "No files found"
// for, which the handler answers with an empty result (classifyNoFiles), as
// for a measurement that never had a file. That glob is the hot tier's only
// when the hot tier was one of the read's sources (verified empty); a read
// the tier rows kept off hot storage must not start reading local files they
// left out (stale copies of deleted files, say), so it gets one that matches
// nothing. Not cached either way: a later flush or tier scan changes which
// tiers hold files.
func (h *QueryHandler) noTierRead(ctx context.Context, database, measurement, keyword, options string, hotWasSource bool) string {
	pruning.MarkVolatile(ctx)
	h.logger.Debug().
		Str("database", database).
		Str("measurement", measurement).
		Msg("No tier holds a file of this measurement; reading it as empty")
	// What this reads is this measurement's, as empty: record that scope
	// (#764), never the sentinel's, which no grant names and would turn an
	// empty result into a 403 for a token granted only this measurement.
	recordStoragePathEmission(ctx, database, measurement)
	if anchor := h.anchorFor(ctx, database, measurement); anchor != "" {
		return readParquetExpr(keyword, anchor, nil, options)
	}
	if hotWasSource {
		return readParquetExpr(keyword, "", []string{h.getStoragePath(ctx, database, measurement)}, options)
	}
	empty, err := storage.GetStoragePath(h.storage, database, arcInvalidIdentifierSentinel)
	if err != nil {
		recordStoragePathFailure(ctx, err)
		return ""
	}
	return readParquetExpr(keyword, "", []string{empty}, options)
}

// multiTierView is what buildMultiTierReadParquet reads from tiering: which
// tiers hold rows of a measurement, and the cold backend. *tiering.Manager
// through tieringTierView; a test sets QueryHandler.tierView.
type multiTierView interface {
	TiersForMeasurement(ctx context.Context, database, measurement string) (map[tiering.Tier]bool, error)
	GetBackendForTier(tier tiering.Tier) storage.Backend
}

type tieringTierView struct{ m *tiering.Manager }

func (v tieringTierView) TiersForMeasurement(ctx context.Context, database, measurement string) (map[tiering.Tier]bool, error) {
	return v.m.GetMetadata().GetTiersForMeasurement(ctx, database, measurement)
}

func (v tieringTierView) GetBackendForTier(tier tiering.Tier) storage.Backend {
	return v.m.GetBackendForTier(tier)
}

// coldTierGuard is what refuseReadWithoutColdTier asks of tiering; a seam so
// tests can stand in for a node whose cold backend failed to start.
type coldTierGuard interface {
	ColdTierMissing() bool
	HasColdFilesInRange(ctx context.Context, database, measurement string, start, end *time.Time) (bool, error)
	// HasAnyColdRowsInRange: HasColdFilesInRange with quarantined rows (#1550).
	HasAnyColdRowsInRange(ctx context.Context, database, measurement string, start, end *time.Time) (bool, error)
	// ColdMetadataAuthoritative: this node's cold rows are a complete record
	// of the cold store (#1550).
	ColdMetadataAuthoritative() bool
}

func (h *QueryHandler) coldTierGuard() coldTierGuard {
	if h.coldGuard != nil {
		return h.coldGuard
	}
	if h.tieringManager == nil {
		// Not the typed nil: a nil *Manager in the interface would pass a
		// nil check and then be called.
		return nil
	}
	return h.tieringManager
}

func (h *QueryHandler) multiTierView() multiTierView {
	if h.tierView != nil {
		return h.tierView
	}
	return tieringTierView{h.tieringManager}
}

// convertSingleTableQuery is a fast path for simple single-table queries.
// It avoids regex entirely by using simple string manipulation.
func (h *QueryHandler) convertSingleTableQuery(ctx context.Context, sql, sqlLower, database string) string {
	// Find "FROM table" position
	idx := indexSQLTokenStart(sqlLower, "from ")
	if idx < 0 {
		return sql
	}

	start := idx + 5
	// Skip whitespace after FROM
	for start < len(sql) && (sql[start] == ' ' || sql[start] == '\t' || sql[start] == '\n') {
		start++
	}

	// Find table name end
	end := start
	for end < len(sql) && isIdentChar(sql[end]) {
		end++
	}

	if end == start {
		return sql // No table found, return original
	}

	tableName := sql[start:end]
	tableLower := strings.ToLower(tableName)

	// Skip system tables
	if shouldSkipTableConversion(tableLower) {
		return sql
	}

	// Build replacement - use tiering-aware method that checks both hot and cold tiers
	replacement := h.buildReadParquetExprForMeasurement(ctx, database, tableName, sql, "FROM")

	// Both callers keep SQL with quotes or comments off this path, so the
	// qualifier scan can read it as is (#1447).
	qualified := qualifierNames(sql, func(name string) (string, bool) { return name, true })
	replacement = aliasTableRef(replacement, sql, end, tableName, true, qualified)

	return sql[:idx] + replacement + sql[end:]
}

// convertSQLToStoragePathsWithHeaderDB converts table references to storage paths using
// the database specified in the x-arc-database header. This is an optimized path that
// skips the database.table regex patterns since all tables use the header-specified database.
// This provides ~50% reduction in regex operations compared to convertSQLToStoragePaths.
func (h *QueryHandler) convertSQLToStoragePathsWithHeaderDB(ctx context.Context, sql string, database string) string {
	// See convertSQLToStoragePaths (#1479).
	ctx = pruning.WithQueryFacts(ctx)
	originalSQL := sql
	sqlLower := strings.ToLower(sql)

	// Phase 0a: Rewrite regex functions to faster string functions BEFORE any other processing
	sql, _ = RewriteRegexToStringFuncs(sql)
	if sql != originalSQL {
		sqlLower = strings.ToLower(sql)
	}

	// FAST PATH: skip all regex machinery for simple single-table queries.
	// Bail when the SQL has a FROM the slow path's mask helper hides: inside
	// EXTRACT/SUBSTRING/TRIM/OVERLAY, or of `IS [NOT] DISTINCT FROM` (#1472).
	// `SELECT EXTRACT(YEAR FROM CURRENT_DATE)` and `SELECT 1 IS DISTINCT FROM
	// 2` slip past isSingleTableQuery with fromCount==1.
	if isSingleTableQuery(sqlLower) && !containsSQLWord(sqlLower, "with") && !sqlutil.ContainsMaskableFromKeyword(sql) {
		features := scanSQLFeatures(sql)
		if !features.hasQuotes && !features.hasDashComment && !features.hasBlockComment {
			// Also need to rewrite time functions if present
			if strings.Contains(sqlLower, "time_bucket") || strings.Contains(sqlLower, "date_trunc") {
				sql = rewriteTimeBucket(sql)
				sql = rewriteDateTrunc(sql)
				sqlLower = strings.ToLower(sql)
			}
			return h.convertSingleTableQuery(ctx, sql, sqlLower, database)
		}
	}

	// Phase 0b: Rewrite time functions to faster epoch-based alternatives BEFORE masking
	sql = rewriteTimeBucket(sql)
	sql = rewriteDateTrunc(sql)

	// Phase 0c: Optimize LIKE patterns by reordering WHERE clause predicates
	sql, _ = OptimizeLikePatterns(sql)

	// Single pass to detect features
	features := scanSQLFeatures(sql)

	// Phase 1: Mask string literals to prevent regex from matching inside them
	sql, masks := sqlutil.MaskStringLiterals(sql, features.hasQuotes)
	if reservedPlaceholderInTransform(ctx, sql) {
		return sql
	}

	// Phase 1b: see convertSQLToStoragePaths.
	sql, fromMasks := sqlutil.MaskFromKeywordsInFunctionBodies(sql)

	// Phase 2: Strip SQL comments
	sql = stripSQLComments(sql, features.hasDashComment || features.hasBlockComment)

	// Compute sqlLower once after all pre-processing mutations
	sqlLower = strings.ToLower(sql)

	// Unconditional, exactly as the RBAC extractor calls it (query.go:1396).
	// extractCTENames applies the WITH predicate itself; gating it again here
	// is what let the two sides disagree about which names are virtual.
	cteNames := extractCTENames(sql)

	// OPTIMIZATION: Skip patternDBTable and patternJoinDBTable entirely
	// since we know all tables use the header-specified database

	// Quoted measurement names arrive as __IDENT_n__ placeholders; resolve
	// and validate exactly as convertSQLToStoragePaths does, so the header-db
	// path and the dotted path agree on what a quoted name means.
	identNames := sqlutil.IdentifierNames(masks)
	resolveIdent := makeIdentResolver(identNames)

	// See convertSQLToStoragePaths (#1447, #1450, #1482).
	qualified, otherAliases := qualifierAndAliasNames(sql, resolveIdent)
	refs := newDeferredRefs(ctx, cteNames, qualified, otherAliases, bareNameCounts(sql, resolveIdent))
	if refs.refuseNUL(sql) {
		return sql
	}

	// Handle tables continuing the FROM list after a cross-join comma (#978);
	// runs first, see convertSQLToStoragePaths. A qualified name is left alone
	// here, as the other passes of this path leave db.table alone:
	// hasCrossDatabaseSyntax rejects it before the transform runs under a
	// header database.
	sql = refs.replaceComma(sql, func(ref commaJoinRef) (deferredRef, bool) {
		if ref.db != "" {
			return deferredRef{}, false
		}
		if cteNames[strings.ToLower(ref.table)] {
			return deferredRef{}, false
		}
		resolved, resolvedOK := resolveIdent(ref.table)
		if cteNames[strings.ToLower(resolved)] {
			return deferredRef{}, false
		}
		if shouldSkipTableConversion(strings.ToLower(resolved)) {
			return deferredRef{}, false
		}
		path := h.getStoragePath(ctx, database, resolved)
		return refs.ref(h.buildReadParquetExpr(ctx, path, originalSQL, ","), sql, ref.end, resolved, resolvedOK, true), true
	})

	// Handle FROM simple_table references - apply header database
	sql = refs.replace(sql, patternSimpleTable, func(parts []string, end int) (deferredRef, bool) {
		if len(parts) < 2 {
			return deferredRef{}, false
		}
		table := strings.ToLower(parts[1])

		// Skip if this is a CTE name
		if cteNames[table] {
			return deferredRef{}, false
		}

		// Resolve-then-check, matching convertSQLToStoragePaths: the CTE and
		// skip checks must see the clean name, never a placeholder token.
		resolved, resolvedOK := resolveIdent(parts[1])
		if cteNames[strings.ToLower(resolved)] {
			return deferredRef{}, false
		}

		// Skip system tables, etc.
		if shouldSkipTableConversion(strings.ToLower(resolved)) {
			return deferredRef{}, false
		}

		// Check if followed by a dot (function call like db.func()) or parenthesis
		if isDotOrCallAt(sql, end) {
			return deferredRef{}, false
		}

		// Use header database instead of "default"
		path := h.getStoragePath(ctx, database, resolved)
		return refs.ref(h.buildReadParquetExpr(ctx, path, originalSQL, "FROM"), sql, end, resolved, resolvedOK, true), true
	})

	// Handle JOIN simple_table references - apply header database
	sql = refs.replace(sql, patternJoinSimpleTable, func(parts []string, end int) (deferredRef, bool) {
		if len(parts) < 3 {
			return deferredRef{}, false
		}
		table := strings.ToLower(parts[2])

		// Skip if this is a CTE name
		if cteNames[table] {
			return deferredRef{}, false
		}

		// Same resolve-then-check ordering as the FROM handler above.
		resolved, resolvedOK := resolveIdent(parts[2])
		if cteNames[strings.ToLower(resolved)] {
			return deferredRef{}, false
		}

		// Skip system tables, etc.
		if shouldSkipTableConversion(strings.ToLower(resolved)) {
			return deferredRef{}, false
		}

		// Check if followed by a dot or parenthesis
		if isDotOrCallAt(sql, end) {
			return deferredRef{}, false
		}

		// Use header database instead of "default"
		path := h.getStoragePath(ctx, database, resolved)
		return refs.ref(h.buildReadParquetExpr(ctx, path, originalSQL, joinKeyword(parts[1])), sql, end, resolved, resolvedOK, true), true
	})

	// See convertSQLToStoragePaths for the order of these.
	if refs.cancelled() {
		return sql
	}
	sql = sqlutil.UnmaskFromKeywordsInFunctionBodies(sql, fromMasks)
	sql = refs.expand(sql)
	sql = sqlutil.UnmaskStringLiterals(sql, masks)

	return sql
}

// convertValue converts database values to JSON-serializable types.
// Type cases are ordered by frequency for time-series workloads:
// 1. Numeric types (float64, int64) - metrics values
// 2. string - tags, labels
// 3. time.Time - timestamps
// 4. sql.Null* types - sparse data
// 5. []byte - binary data (rare)
func (h *QueryHandler) convertValue(v interface{}) interface{} {
	// Fast path for nil (very common in sparse data)
	if v == nil {
		return nil
	}

	// Type switch ordered by frequency for time-series workloads
	switch val := v.(type) {
	// Most common: numeric types are already JSON-serializable
	case float64:
		return val
	case int64:
		return val
	case float32:
		return val
	case int32:
		return val
	case int:
		return val
	case uint64:
		return val
	case uint32:
		return val
	case uint:
		return val
	// Second most common: strings
	case string:
		return val
	// Timestamps need formatting - always normalize to UTC for consistency
	// Data is stored in UTC, so ensure output is always UTC regardless of server timezone
	case time.Time:
		return val.UTC().Format(time.RFC3339Nano)
	// Nullable types for sparse data
	case sql.NullFloat64:
		if val.Valid {
			return val.Float64
		}
		return nil
	case sql.NullInt64:
		if val.Valid {
			return val.Int64
		}
		return nil
	case sql.NullString:
		if val.Valid {
			return val.String
		}
		return nil
	case sql.NullBool:
		if val.Valid {
			return val.Bool
		}
		return nil
	// Binary data (rare)
	case []byte:
		return string(val)
	// Default: already JSON-serializable (bool, etc.)
	default:
		return val
	}
}

// coldDatabaseSource lists the databases tier metadata records, which a
// cold-only database appears in alone; nil without tiering. A test sets
// QueryHandler.coldDatabases.
func (h *QueryHandler) coldDatabaseSource() func(context.Context) ([]string, error) {
	if h.coldDatabases != nil {
		return h.coldDatabases
	}
	if h.tieringManager == nil {
		return nil
	}
	metadata := h.tieringManager.GetMetadata()
	if metadata == nil {
		return nil
	}
	return metadata.GetAllDatabases
}

// handleShowDatabases handles SHOW DATABASES command by scanning storage.
// visible, when non-nil, keeps only the databases the caller may see
// (databaseListingFilter); it is applied before any per-database storage or
// metadata lookup, so a hidden database costs the caller nothing observable.
func (h *QueryHandler) handleShowDatabases(c *fiber.Ctx, start time.Time, visible func(string) bool) error {
	h.logger.Debug().Msg("Handling SHOW DATABASES")

	// Include tier column if tiering is enabled. The types slice is
	// parallel to columns and feeds the "types" field of the msgpack and
	// JSON envelopes — SHOW results are schema-known by construction, so we
	// declare types explicitly rather than infer them from cell
	// content (which is brittle when leading rows are nil).
	var columns []string
	var types []string
	hasTiering := h.tieringManager != nil
	if hasTiering {
		columns = []string{"database", "tier"}
		types = []string{wireTypeUTF8, wireTypeUTF8}
	} else {
		columns = []string{"database"}
		types = []string{wireTypeUTF8}
	}
	data := make([][]interface{}, 0)

	ctx := context.Background()

	// Use DirectoryLister interface if available, otherwise fall back to List
	var databases []string
	var err error

	lister, fromDirectories := h.storage.(storage.DirectoryLister)
	if fromDirectories {
		databases, err = lister.ListDirectories(ctx, "")
	} else {
		// Fall back to List and extract unique top-level directories
		files, listErr := h.storage.List(ctx, "")
		if listErr != nil {
			err = listErr
		} else {
			databases = h.extractTopLevelDirs(files)
		}
	}
	// A store that does not exist yet answers an empty result set, not an
	// error: the bucket appears on the first authenticated write (#945). Only
	// the read paths named in that issue opt in — see storage.ErrStoreNotFound
	// for why a missing store must stay an error everywhere that decides.
	if storage.IsStoreNotFound(err) {
		databases, err = nil, nil
	}
	databases = keepVisible(databases, visible)
	if err == nil && fromDirectories {
		databases = h.dropEmptyDatabaseDirectories(ctx, databases)
	}

	if err != nil {
		h.logger.Error().Err(err).Msg("Failed to list databases")
		return respondError(c, fiber.StatusInternalServerError, "Failed to read storage: "+clientErrText(h.logger, err), time.Now().UTC().Format(time.RFC3339), start)
	}

	// Also get databases from tiering metadata (for cold-only databases)
	if coldSource := h.coldDatabaseSource(); coldSource != nil {
		coldDatabases, coldErr := coldSource(ctx)
		if coldErr != nil {
			h.logger.Warn().Err(coldErr).Msg("Failed to get databases from tiering metadata")
		} else {
			// Merge into a set to deduplicate
			dbSet := make(map[string]bool)
			for _, db := range databases {
				dbSet[db] = true
			}
			for _, db := range keepVisible(coldDatabases, visible) {
				dbSet[db] = true
			}
			// Convert back to slice
			databases = make([]string, 0, len(dbSet))
			for db := range dbSet {
				databases = append(databases, db)
			}
		}
	}

	// Databases in the cluster registry (#1988): created on another node, or
	// with no files yet. The caller's visible filter applies, and the hidden
	// and warehouse filter below.
	if h.databaseRegistry != nil {
		if registered := keepVisible(h.databaseRegistry.RegisteredDatabases(), visible); len(registered) > 0 {
			dbSet := make(map[string]bool, len(databases)+len(registered))
			for _, db := range databases {
				dbSet[db] = true
			}
			for _, db := range registered {
				dbSet[db] = true
			}
			databases = make([]string, 0, len(dbSet))
			for db := range dbSet {
				databases = append(databases, db)
			}
		}
	}

	// Filter out hidden directories, and the Iceberg warehouse's (#1626)
	filtered := make([]string, 0)
	for _, db := range databases {
		if !strings.HasPrefix(db, ".") && !strings.HasPrefix(db, "_") && !h.isWarehouseDir(db) {
			filtered = append(filtered, db)
		}
	}

	// Sort alphabetically
	sort.Strings(filtered)

	for _, db := range filtered {
		if hasTiering {
			// Get tier info for this database
			tierStr := "local" // Default for databases not in tiering metadata
			metadata := h.tieringManager.GetMetadata()
			if metadata != nil {
				tiers, err := metadata.GetTiersForDatabase(ctx, db)
				if err != nil {
					h.logger.Warn().Err(err).Str("database", db).Msg("Failed to get tiers for database")
				} else if len(tiers) > 0 {
					tierStr = strings.Join(tiers, ",")
				}
			}
			data = append(data, []interface{}{db, tierStr})
		} else {
			data = append(data, []interface{}{db})
		}
	}

	executionTime := float64(time.Since(start).Milliseconds())

	h.logger.Info().
		Int("database_count", len(filtered)).
		Float64("execution_time_ms", executionTime).
		Msg("SHOW DATABASES completed")

	return respondSuccessRows(c, columns, types, data, time.Now().UTC().Format(time.RFC3339), start)
}

// dropEmptyDatabaseDirectories drops the directories that hold no database: a
// store that keeps empty prefixes (SeaweedFS) keeps a deleted database's, and
// GET /api/v1/databases/:name answers 404 for it (#1425). A database is shown
// if it holds a hot file, its marker, or (in a cluster) a manifest entry, as
// GET /api/v1/databases lists it (the marker not once the cluster database
// registry decides, #1988); a cold-only or registered database is added
// after this. A failed check keeps the database, as it was
// shown before the check existed. One storage request per database (two for
// one with only its marker), databaseCheckParallelism at a time.
func (h *QueryHandler) dropEmptyDatabaseDirectories(ctx context.Context, dirs []string) []string {
	manifest, _ := h.coordinator.(interface {
		GetFileManifestByDatabase(database string) []*raft.FileEntry
	})
	visible := make([]string, 0, len(dirs))
	for _, db := range dirs {
		// Hidden directories (_schema and the like) are dropped below anyway.
		if !strings.HasPrefix(db, ".") && !strings.HasPrefix(db, "_") {
			visible = append(visible, db)
		}
	}
	// Once the cluster registry decides (#1988), a marker alone is not a
	// database: the registered ones are added by the caller.
	markerCounts := h.databaseRegistry == nil || !h.databaseRegistry.DatabaseRegistryDecides()
	answers := checkDatabases(visible, func(db string) (bool, error) {
		found, err := databaseHasHotFiles(ctx, h.storage, db)
		if err == nil && !found && markerCounts {
			found, err = h.storage.Exists(ctx, db+"/.arc-database")
			if storage.IsStoreNotFound(err) {
				found, err = false, nil
			}
		}
		if err != nil {
			h.logger.Warn().Err(err).Str("database", db).Msg("SHOW DATABASES: failed to check whether a database directory holds anything; showing it")
			return true, nil
		}
		if !found && manifest != nil {
			found = manifestHasDatabasePath(db, manifest.GetFileManifestByDatabase(db))
		}
		return found, nil
	})
	kept := make([]string, 0, len(visible))
	for _, db := range visible {
		if answers[db] {
			kept = append(kept, db)
		}
	}
	return kept
}

// handleShowTables handles SHOW TABLES/MEASUREMENTS command by scanning storage
func (h *QueryHandler) handleShowTables(c *fiber.Ctx, start time.Time, database string) error {
	h.logger.Debug().Str("database", database).Msg("Handling SHOW TABLES")

	columns := []string{"database", "table_name", "storage_path", "file_count", "total_size_mb"}
	// types parallel to columns: SHOW TABLES emits two text columns,
	// a text path, an int file count, and a float size. Declared
	// explicitly rather than inferred from row content.
	types := []string{wireTypeUTF8, wireTypeUTF8, wireTypeUTF8, wireTypeInt64, wireTypeFloat64}
	data := make([][]interface{}, 0)

	ctx := context.Background()

	// Use DirectoryLister interface if available, otherwise fall back to List
	var tables []string
	var err error

	prefix := database + "/"
	if lister, ok := h.storage.(storage.DirectoryLister); ok {
		tables, err = lister.ListDirectories(ctx, prefix)
	} else {
		// Fall back to List and extract table names
		files, listErr := h.storage.List(ctx, prefix)
		if listErr != nil {
			err = listErr
		} else {
			tables = h.extractTableNames(files, database)
		}
	}
	// As in SHOW DATABASES: a store that does not exist yet is an empty
	// result set (#945), and nowhere else.
	if storage.IsStoreNotFound(err) {
		tables, err = nil, nil
	}

	if err != nil {
		h.logger.Error().Err(err).Str("database", database).Msg("Failed to list tables")
		return respondError(c, fiber.StatusInternalServerError, "Failed to read database: "+clientErrText(h.logger, err), time.Now().UTC().Format(time.RFC3339), start)
	}

	// Also get tables from tiering metadata (for cold-only tables)
	if h.tieringManager != nil {
		metadata := h.tieringManager.GetMetadata()
		if metadata != nil {
			coldTables, coldErr := metadata.GetMeasurementsByDatabase(ctx, database)
			if coldErr != nil {
				h.logger.Warn().Err(coldErr).Str("database", database).Msg("Failed to get tables from tiering metadata")
			} else {
				// Merge into a set to deduplicate
				tableSet := make(map[string]bool)
				for _, t := range tables {
					tableSet[t] = true
				}
				for _, t := range coldTables {
					tableSet[t] = true
				}
				// Convert back to slice
				tables = make([]string, 0, len(tableSet))
				for t := range tableSet {
					tables = append(tables, t)
				}
			}
		}
	}

	// Filter out hidden tables. An Iceberg warehouse directory is not a
	// database, so it has no tables, as an unknown database has none; a nested
	// warehouse is not a table of the database it sits in (#1626).
	filtered := make([]string, 0)
	warehouseDB := h.isWarehouseDir(database)
	for _, table := range tables {
		if !warehouseDB && !strings.HasPrefix(table, ".") && !strings.HasPrefix(table, "_") && !h.isWarehouseMeasurement(database, table) {
			filtered = append(filtered, table)
		}
	}

	// Drop the measurements the caller may not read, so SHOW TABLES agrees
	// with GET /api/v1/databases/:name/measurements instead of disclosing
	// names that endpoint filters out. Done before the per-table stat calls,
	// so an unreadable table costs nothing.
	filtered = h.filterReadableMeasurements(c, database, filtered)

	// Sort alphabetically
	sort.Strings(filtered)

	for _, table := range filtered {
		// Get table stats - for S3 use prefix path, for local use filesystem path
		var tablePath string
		if basePath := h.getStorageBasePath(); basePath != "" {
			tablePath = filepath.Join(basePath, database, table)
		} else {
			tablePath = database + "/" + table + "/"
		}
		fileCount, totalSize := h.getTableStats(tablePath)

		// Format storage path for display
		storagePath := h.storagePathForDisplay(database, table)

		data = append(data, []interface{}{
			database,
			table,
			storagePath,
			fileCount,
			float64(totalSize) / (1024 * 1024), // Convert to MB
		})
	}

	executionTime := float64(time.Since(start).Milliseconds())

	h.logger.Info().
		Str("database", database).
		Int("table_count", len(filtered)).
		Float64("execution_time_ms", executionTime).
		Msg("SHOW TABLES completed")

	return respondSuccessRows(c, columns, types, data, time.Now().UTC().Format(time.RFC3339), start)
}

// extractTableNames extracts unique table names from file paths within a database
func (h *QueryHandler) extractTableNames(files []string, database string) []string {
	seen := make(map[string]bool)
	var tables []string
	prefix := database + "/"

	for _, f := range files {
		if !strings.HasPrefix(f, prefix) {
			continue
		}
		// Remove database prefix and get table name
		remaining := strings.TrimPrefix(f, prefix)
		parts := strings.SplitN(remaining, "/", 2)
		if len(parts) > 0 && parts[0] != "" {
			table := parts[0]
			if !seen[table] {
				seen[table] = true
				tables = append(tables, table)
			}
		}
	}

	return tables
}

// getStorageBasePath returns the base path for local storage (empty for cloud backends)
func (h *QueryHandler) getStorageBasePath() string {
	return storage.GetLocalBasePath(h.storage, nil, "", "")
}

// extractTopLevelDirs extracts unique top-level directory names from file paths
func (h *QueryHandler) extractTopLevelDirs(files []string) []string {
	seen := make(map[string]bool)
	var dirs []string

	for _, f := range files {
		parts := strings.SplitN(f, "/", 2)
		if len(parts) > 0 && parts[0] != "" {
			dir := parts[0]
			if !seen[dir] {
				seen[dir] = true
				dirs = append(dirs, dir)
			}
		}
	}

	return dirs
}

// getTableStats returns file count and total size for a table
// Works with both local filesystem and S3 backends
func (h *QueryHandler) getTableStats(tablePath string) (int, int64) {
	var fileCount int
	var totalSize int64

	// For local backend, use filesystem walk
	if basePath := h.getStorageBasePath(); basePath != "" {
		_ = filepath.WalkDir(tablePath, func(path string, d os.DirEntry, err error) error {
			if err != nil {
				return nil // Continue on error
			}
			if !d.IsDir() && strings.HasSuffix(strings.ToLower(d.Name()), ".parquet") {
				fileCount++
				if info, err := d.Info(); err == nil {
					totalSize += info.Size()
				}
			}
			return nil
		})
		return fileCount, totalSize
	}

	// For S3 and other backends, use ObjectLister if available
	if lister, ok := h.storage.(storage.ObjectLister); ok {
		ctx := context.Background()
		objects, err := lister.ListObjects(ctx, tablePath)
		if err != nil {
			h.logger.Warn().Err(err).Str("path", tablePath).Msg("Failed to list objects for stats")
			return 0, 0
		}

		for _, obj := range objects {
			if strings.HasSuffix(strings.ToLower(obj.Path), ".parquet") {
				fileCount++
				totalSize += obj.Size
			}
		}
	}

	return fileCount, totalSize
}

// EstimateResponse represents the response for query estimation
type EstimateResponse struct {
	Success         bool    `json:"success"`
	EstimatedRows   *int64  `json:"estimated_rows"`
	WarningLevel    string  `json:"warning_level"`
	WarningMessage  string  `json:"warning_message,omitempty"`
	ExecutionTimeMs float64 `json:"execution_time_ms"`
	Error           string  `json:"error,omitempty"`
}

// estimateQuery handles POST /api/v1/query/estimate - returns row count estimate
func (h *QueryHandler) estimateQuery(c *fiber.Ctx) error {
	start := time.Now()
	// x-arc-freshness: refused before the forward (#1760, fresh_flush.go).
	if status, msg := h.freshnessRefusal(c); status != 0 {
		return c.Status(status).JSON(EstimateResponse{Success: false, Error: msg, WarningLevel: "error"})
	}
	// x-arc-decimals (#1784): checked as the query routes check it, before the
	// forward. An estimate returns no column values, so exact (and default) is
	// accepted and changes nothing: a client that sends it on every request
	// is not refused here.
	if _, err := requestDecimalMode(c); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(EstimateResponse{Success: false, Error: err.Error(), WarningLevel: "error"})
	}

	// A node that cannot serve queries forwards (before governance, so the
	// request is counted once, on the node that answers it).
	{
		o := h.readForwardOpts(h.router.RouteReadQuery, forwardedQueryDescription(c))
		o.headerBound = h.queryForwardHeaderBound()
		if handled, err := forwardRead(c, h.router, o); handled {
			return err
		}
	}

	// Parse request body
	var req QueryRequest
	if err := c.BodyParser(&req); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(EstimateResponse{
			Success:      false,
			Error:        "Invalid request body: " + err.Error(),
			WarningLevel: "error",
		})
	}

	// Validate SQL (empty, max length, dangerous patterns)
	canonicalSQL, err := ValidateSQLRequest(req.SQL)
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(EstimateResponse{
			Success:      false,
			Error:        err.Error(),
			WarningLevel: "error",
		})
	}
	req.SQL = canonicalSQL

	// Extract x-arc-database header for optimized query path
	headerDB := c.Get("x-arc-database")
	if err := validateHeaderDatabase(headerDB); err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(EstimateResponse{
			Success:      false,
			Error:        "invalid x-arc-database header: " + err.Error(),
			WarningLevel: "error",
		})
	}

	// RBAC-gate SHOW commands — mirror executeQuery's permission checks.
	// SHOW DATABASES / SHOW TABLES extract zero table references, so
	// checkQueryPermissions (which extracts FROM db.table refs) would pass them
	// through without a permission check. Reject them here instead; the estimate
	// endpoint has no legitimate use for metadata commands.
	//
	// Normalize the SQL before matching: strip comments and trim whitespace so
	// that a comment (e.g. /* x */ SHOW DATABASES) cannot hide a SHOW command
	// from the anchored regex. The same normalization is applied by
	// checkQueryPermissions below; without it, the comment bypass would let
	// SHOW reach DuckDB unchecked (the regex would not match the raw string,
	// checkQueryPermissions would find zero table refs, and DuckDB would strip
	// the comment and execute the SHOW).
	normalised := normalizeSQLForShow(req.SQL)

	// SHOW DATABASES is answered only by /api/v1/query, which shows each
	// caller the databases it may see (#1562); the route door has already
	// required read somewhere, so there is nothing left to refuse here.
	if showDatabasesPattern.MatchString(normalised) {
		return c.Status(fiber.StatusBadRequest).JSON(EstimateResponse{
			Success:      false,
			Error:        "SHOW DATABASES is not supported on the estimate endpoint; use /api/v1/query instead",
			WarningLevel: "error",
		})
	}
	if matches := showTablesPattern.FindStringSubmatch(normalised); matches != nil {
		// Resolve the target database the same way the command itself does:
		// an explicit `SHOW TABLES FROM db` wins, otherwise the x-arc-database
		// header is the implicit target, falling back to "default" only when
		// neither is set. Checking a different database than the command targets
		// would either deny a legitimate request or check the wrong scope.
		database := "default"
		if len(matches) > 1 && matches[1] != "" {
			database = matches[1]
		} else if headerDB != "" {
			database = headerDB
		}
		// Validate the resolved database name (defense-in-depth, matching
		// executeQuery): the SHOW regex permits a quoted/dotted token, so reject
		// path-traversal like `SHOW TABLES FROM ..` before any storage access.
		if err := validateIdentifier(database); err != nil {
			metrics.Get().IncQueryErrors()
			return c.Status(fiber.StatusBadRequest).JSON(EstimateResponse{
				Success:      false,
				Error:        "invalid database name: " + err.Error(),
				WarningLevel: "error",
			})
		}
		// A NAMED database's contents require only "some read grant inside this
		// database" (Measurement: ""), not a grant covering every measurement in
		// it (Measurement: "*"). Asking "*" denies every token whose role carries
		// measurement-level grants — the canonical tenant shape, and the whole
		// reason rbac_measurement_permissions exists — because matchPattern("cpu",
		// "*") is false. Listing every database shows only those the caller
		// can read something in (databaseListingFilter, #1562).
		if err := h.checkListingPermission(c, database); err != nil {
			metrics.Get().IncQueryErrors()
			return c.Status(fiber.StatusForbidden).JSON(EstimateResponse{
				Success:      false,
				Error:        fmt.Sprintf("access denied: no read permission for database '%s'", database),
				WarningLevel: "error",
			})
		}
		return c.Status(fiber.StatusBadRequest).JSON(EstimateResponse{
			Success:      false,
			Error:        "SHOW TABLES/MEASUREMENTS is not supported on the estimate endpoint; use /api/v1/query instead",
			WarningLevel: "error",
		})
	}

	// If header is set, reject cross-database syntax (db.table not allowed),
	// matching the validation in executeQuery.
	if headerDB != "" && hasCrossDatabaseSyntax(req.SQL) {
		metrics.Get().IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(EstimateResponse{
			Success:      false,
			Error:        "Cross-database queries (db.table syntax) not allowed when x-arc-database header is set",
			WarningLevel: "error",
		})
	}

	// RBAC permission check for all tables referenced in the query
	if err := h.checkQueryPermissions(c, req.SQL, "read"); err != nil {
		metrics.Get().IncQueryErrors()
		return c.Status(fiber.StatusForbidden).JSON(EstimateResponse{
			Success:      false,
			Error:        err.Error(),
			WarningLevel: "error",
		})
	}

	// Enterprise query governance (#702): the COUNT(*) wrapper below forces
	// full execution of the user's subquery, so this is real scan cost that
	// must be rate-limited, charged against quota, and bounded by the
	// policy timeout like any other user-SQL endpoint. MaxRows is
	// irrelevant here (the response is a single count row). The 429 uses
	// this endpoint's EstimateResponse shape so warning_level stays the
	// severity channel for every error class.
	_, governanceTimeout, governanceRejection := h.checkQueryGovernance(c)
	if governanceRejection != nil {
		return c.Status(fiber.StatusTooManyRequests).JSON(EstimateResponse{
			Success:         false,
			Error:           governanceRejection.reason,
			WarningLevel:    "error",
			ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
		})
	}

	// Create context with timeout if configured; a governance policy's
	// MaxDuration overrides the global timeout (#702). Its deadline bounds
	// the transform and the count query (#1482).
	effectiveTimeout := h.queryTimeout
	if governanceTimeout > 0 {
		effectiveTimeout = governanceTimeout
	}
	deadline := requestDeadline(effectiveTimeout)

	// A read in flight, from before its SQL is built until its statement is
	// bound (internal/readgate): a job that swaps files waits for it.
	entered, leave := h.reads.EnterAt()
	defer leave()
	// Convert SQL to storage paths (with caching)
	transformCtx, cancelTransform := transformContext(c.Context(), deadline)
	convertedSQL, _, emittedRefs, err := h.getTransformedSQLWithRefs(transformCtx, req.SQL, headerDB)
	cancelTransform()
	if err != nil {
		if errors.Is(err, errQueryTimedOut) {
			metrics.Get().IncQueryTimeouts()
			h.logTransformTimeout(req.SQL, effectiveTimeout)
		} else {
			metrics.Get().IncQueryErrors()
		}
		return c.Status(transformErrorStatus(err)).JSON(EstimateResponse{
			Success:         false,
			Error:           err.Error(),
			WarningLevel:    "error",
			ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
		})
	}
	if err := h.checkEmittedQueryPermissions(c, "read", emittedRefs); err != nil {
		metrics.Get().IncQueryErrors()
		return c.Status(fiber.StatusForbidden).JSON(EstimateResponse{
			Success:         false,
			Error:           err.Error(),
			WarningLevel:    "error",
			ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
		})
	}

	// Create a COUNT(*) version of the query
	countSQL := "SELECT COUNT(*) FROM (" + convertedSQL + ") AS t"

	h.logger.Debug().
		Str("original_sql", sqlutil.ForLog(req.SQL)).
		Str("count_sql", sqlutil.ForLog(countSQL)).
		Msg("Estimating query")

	m := metrics.Get()

	ctx := c.UserContext()
	var cancel context.CancelFunc
	if !deadline.IsZero() {
		ctx, cancel = context.WithDeadline(ctx, deadline)
	} else {
		ctx, cancel = context.WithCancel(ctx)
	}
	// Stopped if this node loses its cluster read lease (readgate.Bind).
	defer h.reads.Bind(entered, ctx, cancel)()

	// Execute count query with timeout support
	rows, err := h.db.QueryContext(ctx, countSQL)
	if err != nil {
		// Check if it was a timeout
		if effectiveTimeout > 0 && ctx.Err() == context.DeadlineExceeded {
			m.IncQueryTimeouts()
			h.logger.Error().Err(err).Str("sql", sqlutil.ForLog(countSQL)).Dur("timeout", effectiveTimeout).Msg("Estimate query timed out")
			return c.Status(fiber.StatusGatewayTimeout).JSON(EstimateResponse{
				Success:         false,
				Error:           "Query timed out",
				WarningLevel:    "error",
				ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
			})
		}
		h.logger.Error().Err(err).Str("sql", sqlutil.ForLog(countSQL)).Msg("Estimate query failed")
		return c.JSON(EstimateResponse{
			Success:         false,
			Error:           "Cannot estimate query: " + clientErrText(h.logger, err),
			WarningLevel:    "error",
			ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
		})
	}
	defer rows.Close()

	var estimatedRows int64
	if rows.Next() {
		if err := rows.Scan(&estimatedRows); err != nil {
			h.logger.Error().Err(err).Msg("Failed to scan count result")
			return c.JSON(EstimateResponse{
				Success:         false,
				Error:           "Failed to get row count: " + clientErrText(h.logger, err),
				WarningLevel:    "error",
				ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
			})
		}
	}

	// Determine warning level and message
	var warningLevel, warningMessage string

	switch {
	case estimatedRows > 1000000:
		warningLevel = "high"
		warningMessage = formatRowMessage(estimatedRows, "⚠️ Large query", "This may take several minutes and use significant memory.")
	case estimatedRows > 100000:
		warningLevel = "medium"
		warningMessage = formatRowMessage(estimatedRows, "⚠️ Medium query", "This may take 30-60 seconds.")
	case estimatedRows > 10000:
		warningLevel = "low"
		warningMessage = formatRowMessage(estimatedRows, "📊", "Should complete quickly.")
	default:
		warningLevel = "none"
		warningMessage = formatRowMessage(estimatedRows, "✅ Small query", "")
	}

	executionTime := float64(time.Since(start).Milliseconds())

	h.logger.Info().
		Int64("estimated_rows", estimatedRows).
		Str("warning_level", warningLevel).
		Float64("execution_time_ms", executionTime).
		Msg("Query estimation completed")

	return c.JSON(EstimateResponse{
		Success:         true,
		EstimatedRows:   &estimatedRows,
		WarningLevel:    warningLevel,
		WarningMessage:  warningMessage,
		ExecutionTimeMs: executionTime,
	})
}

// formatRowMessage formats a message with row count
func formatRowMessage(rows int64, prefix, suffix string) string {
	// Format number with commas
	formatted := formatNumber(rows)
	if suffix != "" {
		return prefix + ": " + formatted + " rows. " + suffix
	}
	return prefix + ": " + formatted + " rows."
}

// formatNumber formats a number with comma separators
func formatNumber(n int64) string {
	if n < 0 {
		return "-" + formatNumber(-n)
	}
	if n < 1000 {
		return fmt.Sprintf("%d", n)
	}

	s := fmt.Sprintf("%d", n)
	result := ""
	for i, c := range s {
		if i > 0 && (len(s)-i)%3 == 0 {
			result += ","
		}
		result += string(c)
	}
	return result
}

// MeasurementInfo represents information about a measurement
type MeasurementInfo struct {
	Database    string  `json:"database"`
	Measurement string  `json:"measurement"`
	FileCount   int     `json:"file_count"`
	TotalSizeMB float64 `json:"total_size_mb"`
	StoragePath string  `json:"storage_path"`
}

// listMeasurements handles GET /api/v1/measurements - lists all measurements across all databases
func (h *QueryHandler) listMeasurements(c *fiber.Ctx) error {
	start := time.Now()

	// A node that cannot serve queries forwards the listing: its own
	// storage view is not the readers'.
	{
		o := h.readForwardOpts(h.router.RouteReadQuery, "")
		o.timeout = listingForwardTimeout
		if handled, err := forwardRead(c, h.router, o); handled {
			return err
		}
	}

	// Optional database filter
	dbFilter := c.Query("database", "")

	// Validate the database filter parameter if provided
	if dbFilter != "" {
		if err := validateIdentifier(dbFilter); err != nil {
			metrics.Get().IncQueryErrors()
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{
				"success": false,
				"error":   "invalid database parameter: " + err.Error(),
			})
		}
	}

	// RBAC: scoped to one database, the listing question ("some read grant
	// inside it"; see the note on the SHOW TABLES gate above).
	//
	// Unscoped, the databases are those the caller may see
	// (databaseListingFilter, #1562): all of them with a grant covering
	// everything, otherwise the ones it can read something in. The per-pair
	// filter below then keeps the measurements it can read.
	var permErr error
	var visible func(string) bool
	if dbFilter != "" {
		permErr = h.checkListingPermission(c, dbFilter)
	} else {
		var unavailable bool
		visible, unavailable = databaseListingFilter(c, h.rbacManager)
		if unavailable {
			metrics.Get().IncQueryErrors()
			return c.Status(fiber.StatusServiceUnavailable).JSON(fiber.Map{
				"success": false,
				"error":   "permission store unavailable; retry later",
			})
		}
	}
	if err := permErr; err != nil {
		metrics.Get().IncQueryErrors()
		return c.Status(fiber.StatusForbidden).JSON(fiber.Map{
			"success": false,
			"error":   err.Error(),
		})
	}

	basePath := h.getStorageBasePath()
	if basePath == "" {
		return c.JSON(fiber.Map{
			"success":           true,
			"measurements":      []MeasurementInfo{},
			"count":             0,
			"execution_time_ms": float64(time.Since(start).Milliseconds()),
		})
	}

	measurements := make([]MeasurementInfo, 0)

	// Scan for database directories
	dbEntries, err := os.ReadDir(basePath)
	if err != nil {
		if os.IsNotExist(err) {
			return c.JSON(fiber.Map{
				"success":           true,
				"measurements":      measurements,
				"count":             0,
				"execution_time_ms": float64(time.Since(start).Milliseconds()),
			})
		}
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{
			"success": false,
			"error":   "Failed to read storage: " + clientErrText(h.logger, err),
		})
	}

	for _, dbEntry := range dbEntries {
		if !dbEntry.IsDir() || strings.HasPrefix(dbEntry.Name(), ".") || strings.HasPrefix(dbEntry.Name(), "_") || h.isWarehouseDir(dbEntry.Name()) {
			continue
		}

		dbName := dbEntry.Name()

		// Apply database filter if specified
		if dbFilter != "" && dbName != dbFilter {
			continue
		}
		// Not the correctness guard (the per-pair filter below hides every
		// measurement of a database the caller cannot read): it keeps this
		// listing from walking those databases at all.
		if visible != nil && !visible(dbName) {
			continue
		}

		dbPath := filepath.Join(basePath, dbName)

		// Scan for measurement directories
		measurementEntries, err := os.ReadDir(dbPath)
		if err != nil {
			continue
		}

		for _, measurementEntry := range measurementEntries {
			if !measurementEntry.IsDir() || strings.HasPrefix(measurementEntry.Name(), ".") || strings.HasPrefix(measurementEntry.Name(), "_") || h.isWarehouseMeasurement(dbName, measurementEntry.Name()) {
				continue
			}

			measurementName := measurementEntry.Name()
			measurementPath := filepath.Join(dbPath, measurementName)
			fileCount, totalSize := h.getTableStats(measurementPath)

			measurements = append(measurements, MeasurementInfo{
				Database:    dbName,
				Measurement: measurementName,
				FileCount:   fileCount,
				TotalSizeMB: float64(totalSize) / (1024 * 1024),
				StoragePath: h.storagePathForDisplay(dbName, measurementName),
			})
		}
	}

	// Drop the (database, measurement) pairs the caller may not read. This
	// endpoint can span several databases, so it filters per pair rather than
	// per name. It is the correctness guard for both cases: a scoped call, and
	// an unscoped call by a caller without a grant covering everything
	// (#1562), whose visible databases can still hold measurements it cannot
	// read. Never narrow it to one case.
	measurements = h.filterReadableMeasurementInfos(c, measurements)

	// Sort by database, then measurement
	sort.Slice(measurements, func(i, j int) bool {
		if measurements[i].Database != measurements[j].Database {
			return measurements[i].Database < measurements[j].Database
		}
		return measurements[i].Measurement < measurements[j].Measurement
	})

	executionTime := float64(time.Since(start).Milliseconds())

	h.logger.Info().
		Int("measurement_count", len(measurements)).
		Float64("execution_time_ms", executionTime).
		Msg("List measurements completed")

	return c.JSON(fiber.Map{
		"success":           true,
		"measurements":      measurements,
		"count":             len(measurements),
		"execution_time_ms": executionTime,
	})
}

// governanceRejection describes a request rejected by query governance.
// When it is returned, metrics and logging are already recorded and the
// Retry-After header is already set on the response;
// the caller renders the 429 body in its endpoint's own error shape.
type governanceRejection struct {
	reason string
}

// checkQueryGovernance runs the Enterprise query-governance checks (rate
// limits and quotas, one decision: a refused request is counted against none
// of them, #1524) for the request's token. A non-nil rejection means the
// request must be answered with 429 and the returned reason; otherwise the
// returned policy limits apply to the query: maxRows caps streamed rows and
// timeout overrides the global query timeout (zero values mean no policy
// limit, including when governance is unlicensed, unconfigured, or the
// request carries no token, as on internal paths).
//
// Shared by every user-SQL endpoint (#702): POST /api/v1/query, POST
// /api/v1/query/arrow, POST /api/v1/query/estimate, and GET
// /api/v1/query/:measurement. Call-site placement differs deliberately:
// POST /api/v1/query charges the budget before body parsing (pre-existing
// order, kept for compatibility), the other three charge after their
// validation and RBAC checks, so a malformed or forbidden request does not
// burn a quota slot there.
func (h *QueryHandler) checkQueryGovernance(c *fiber.Ctx) (maxRows int, timeout time.Duration, rejection *governanceRejection) {
	if !queryGovernanceLicensed(h) {
		return 0, 0, nil
	}
	tokenInfo := auth.GetTokenInfo(c)
	if tokenInfo == nil {
		return 0, 0, nil
	}
	m := metrics.Get()
	// One decision over every limit: a refused query is counted against none
	// of them (#1524).
	// The token's stored-hash fingerprint names it to the cluster's policies
	// (#1627): a pre-cluster local token sharing a cluster token's ID gets
	// this node's defaults, not that token's policy.
	result := h.governanceManager.AdmitToken(tokenInfo.ID, tokenInfo.Fingerprint)
	if !result.Allowed {
		c.Set("Retry-After", strconv.Itoa(result.RetryAfterSec))
		m.IncQueryErrors()
		msg := "Query rejected: rate limit exceeded"
		if result.Kind == governance.KindQuota {
			m.IncGovernanceQuotaExhausted()
			msg = "Query rejected: quota exhausted"
		} else {
			m.IncGovernanceRateLimited()
		}
		h.logger.Warn().
			Int64("token_id", tokenInfo.ID).
			Str("token_name", tokenInfo.Name).
			Str("reason", result.Reason).
			Int("retry_after_sec", result.RetryAfterSec).
			Msg(msg)
		return 0, 0, &governanceRejection{reason: result.Reason}
	}
	return result.MaxRows, result.MaxDuration, nil
}

// reachedRowCap returns the governance cap when a result reached it, and 0
// otherwise, so callers can hand it straight to Registry.RecordRowCap without
// branching. It wraps rowCapReached rather than re-deriving the condition, so
// the wire markers, the operator log and the history entry cannot drift apart.
func reachedRowCap(rowCap int, rowCount int64) int {
	if rowCapReached(rowCap, rowCount) {
		return rowCap
	}
	return 0
}

// rowCapReached reports whether a result reached the governance row cap, which
// is the single definition of the #724 signal. It deliberately answers "reached
// the cap", not "rows were dropped": a stream that stops exactly at the cap
// cannot know whether another row was waiting without fetching one, and the one
// design that fetched it turned a complete-at-cap Arrow IPC result into a
// poisoned, undecodable stream whenever the policy timeout fired during the
// extra fetch. "Reached the cap, so this may be incomplete" is always true here
// and is what a client needs in order to stop trusting the result.
//
// The known cost of those semantics: a query whose own LIMIT equals the policy
// cap reaches the cap on every run, so it is marked, logged and counted every
// time without a row ever being dropped. Operators hitting that raise the cap
// above the limit. Distinguishing the two requires fetching a row past the cap,
// which is the fetch described above.
//
// maxRows <= 0 means no policy cap applies, including when governance is
// unlicensed, unconfigured, or the request carries no token.
func rowCapReached(maxRows int, rowCount int64) bool {
	return maxRows > 0 && rowCount >= int64(maxRows)
}

// queryMeasurement handles GET /api/v1/query/:measurement - query a specific measurement
func (h *QueryHandler) queryMeasurement(c *fiber.Ctx) error {
	start := time.Now()
	// x-arc-freshness: refused before the forward (#1760, fresh_flush.go).
	if status, msg := h.freshnessRefusal(c); status != 0 {
		return c.Status(status).JSON(QueryResponse{Success: false, Error: msg, Timestamp: start.UTC().Format(time.RFC3339)})
	}
	m := metrics.Get()
	m.IncQueryRequests()

	// A JSON route, as /api/v1/query: exact decimals are Arrow IPC and
	// Flight SQL only (#1784). Before the forward, as /api/v1/query checks it,
	// so the peer never sees a request this node refuses.
	if decimalMode, err := requestDecimalMode(c); err != nil || decimalMode == decimalModeExact {
		msg := "x-arc-decimals=exact is supported only for Arrow IPC and Flight SQL"
		if err != nil {
			msg = err.Error()
		}
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(QueryResponse{
			Success:   false,
			Error:     msg,
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}

	// A node that cannot serve queries forwards it, as /api/v1/query.
	{
		o := h.readForwardOpts(h.router.RouteReadQuery, forwardedQueryDescription(c))
		o.headerBound = h.queryForwardHeaderBound()
		o.onError = m.IncQueryErrors
		if handled, err := forwardRead(c, h.router, o); handled {
			return err
		}
	}

	measurement := c.Params("measurement")
	if measurement == "" {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(QueryResponse{
			Success:   false,
			Error:     "Measurement name is required",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}

	// Get query parameters
	database := c.Query("database", "default")
	limitStr := c.Query("limit", "100")
	offsetStr := c.Query("offset", "0")
	orderBy := c.Query("order_by", "time DESC")
	where := c.Query("where", "")

	// Validate database and measurement names (prevent SQL injection via identifiers)
	if err := validateIdentifier(database); err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(QueryResponse{
			Success:   false,
			Error:     "Invalid database name: " + err.Error(),
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}
	if err := validateIdentifier(measurement); err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(QueryResponse{
			Success:   false,
			Error:     "Invalid measurement name: " + err.Error(),
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}

	// Validate limit and offset as integers
	limit, err := strconv.Atoi(limitStr)
	if err != nil || limit < 0 || limit > 1000000 {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(QueryResponse{
			Success:   false,
			Error:     "Invalid limit: must be a positive integer up to 1000000",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}
	offset, err := strconv.Atoi(offsetStr)
	if err != nil || offset < 0 {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(QueryResponse{
			Success:   false,
			Error:     "Invalid offset: must be a non-negative integer",
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}

	// Validate ORDER BY clause
	if err := validateOrderByClause(orderBy); err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(QueryResponse{
			Success:   false,
			Error:     "Invalid order_by: " + err.Error(),
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}

	// Validate WHERE clause if provided. Canonical first, as the assembled
	// statement will be (ValidateSQLRequest below), so this check reads the
	// clause DuckDB will.
	if where != "" {
		where = sqlutil.StripUnicodeSpaces(where)
		if err := validateWhereClauseQuery(where); err != nil {
			m.IncQueryErrors()
			return c.Status(fiber.StatusBadRequest).JSON(QueryResponse{
				Success:   false,
				Error:     "Invalid where clause: " + err.Error(),
				Timestamp: time.Now().UTC().Format(time.RFC3339),
			})
		}
	}

	// Check RBAC permissions for this database/measurement
	if err := h.checkMeasurementPermission(c, database, measurement, "read"); err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusForbidden).JSON(QueryResponse{
			Success:   false,
			Error:     err.Error(),
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}

	// Enterprise query governance (#702): rate limits, quotas, row caps, and
	// the per-token timeout apply here the same as on POST /api/v1/query.
	// This endpoint accepts a user-supplied where fragment, so these are
	// real queries with real cost, not point lookups.
	governanceMaxRows, governanceTimeout, governanceRejection := h.checkQueryGovernance(c)
	if governanceRejection != nil {
		return respondError(c, fiber.StatusTooManyRequests, governanceRejection.reason, time.Now().UTC().Format(time.RFC3339), start)
	}

	// Build SQL query with validated parameters
	sql := fmt.Sprintf("SELECT * FROM %s.%s", database, measurement)
	if where != "" {
		sql += " WHERE " + where
	}
	sql += " ORDER BY " + orderBy
	sql += fmt.Sprintf(" LIMIT %d", limit)
	sql += fmt.Sprintf(" OFFSET %d", offset)

	// SECURITY (GHSA-wmjj-g8xc-6hwr): run the SHARED validator over the fully
	// assembled statement.
	//
	// validateWhereClauseQuery above is a blocklist (whole-word keywords and
	// substring punctuation on a literal-masked copy) that blocks neither
	// SELECT nor any DuckDB I/O table function, so a `where` fragment
	// could smuggle a cross-tenant read through a scalar subquery
	// (`time > (SELECT max(v) FROM parquet_scan('/other-tenant/d.parquet'))`).
	// RBAC only inspects the path params, and the DuckDB sandbox allowlists the
	// whole storage root, so nothing downstream caught it. This endpoint was the
	// only user-SQL path that never reached ValidateSQLRequest — which is where
	// the I/O denylist, replacement-scan, and quoted-identifier checks live.
	//
	// Validating the ASSEMBLED statement (rather than bolting the denylist onto
	// the fragment) is deliberate: the fragment blocklist cannot see the
	// replacement-scan class, which has no function name to key on, and keeping
	// one validator means future hardening lands here automatically instead of
	// having to be mirrored into a second code path.
	//
	// Ordering matters: this MUST run before getTransformedSQL, which emits
	// Arc's own read_parquet() and would self-trip the denylist. It is also why
	// the bug was so clean to exploit — an injected read_parquet hits the
	// fast-path at getTransformedSQL and is returned verbatim, untransformed.
	canonicalSQL, err := ValidateSQLRequest(sql)
	if err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusBadRequest).JSON(QueryResponse{
			Success:   false,
			Error:     "Invalid query: " + err.Error(),
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}
	sql = canonicalSQL

	// SECURITY: authorize every table the ASSEMBLED statement references, not
	// just the one named in the path.
	//
	// checkMeasurementPermission above gates `database`/`measurement` from the
	// route and query string. It cannot see the user-supplied `where` fragment,
	// which the transform below rewrites like any other table position — so a
	// subquery in `where` read a second measurement that nothing had
	// authorized. validateWhereClauseQuery is a keyword blocklist and does
	// not stop it: it blocks `;`, comments and DDL/DML, not a nested read.
	// Enumerating read syntaxes does not work either — DuckDB spells the same
	// thing `(SELECT x FROM t)`, `(FROM t)` and `(TABLE t)`, and `FROM` is
	// legal inside EXTRACT/SUBSTRING/TRIM.
	//
	// So authorize what the transform will actually resolve. The extractor and
	// the transform agree on that set, which is the invariant
	// rbac_normalisation_parity_test.go asserts.
	//
	// "" for the default database, matching the empty header handed to
	// getTransformedSQL on the very next line: bare names in `where` resolve
	// to "default" there, so they must be checked as "default" here. Passing
	// the x-arc-database header instead would check <header>/x while the query
	// read default/x.
	if err := h.checkQueryPermissionsForDefaultDB(c, sql, "read", ""); err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusForbidden).JSON(QueryResponse{
			Success:   false,
			Error:     err.Error(),
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}

	// A governance policy's MaxDuration overrides the global timeout (#702),
	// matching the POST handler's effectiveTimeout semantics. Its deadline
	// bounds the transform and the execution (#1482).
	effectiveTimeout := h.queryTimeout
	if governanceTimeout > 0 {
		effectiveTimeout = governanceTimeout
	}
	deadline := requestDeadline(effectiveTimeout)

	// A read in flight, from before its SQL is built until its statement is
	// bound (internal/readgate): a job that swaps files waits for it.
	entered, leave := h.reads.EnterAt()
	defer leave()
	// Convert SQL to storage paths (with caching)
	// Note: This endpoint builds its own db.measurement SQL, so no header optimization
	transformCtx, cancelTransform := transformContext(c.Context(), deadline)
	convertedSQL, _, emittedRefs, err := h.getTransformedSQLWithRefs(transformCtx, sql, "")
	cancelTransform()
	if err != nil {
		m.IncQueryErrors()
		msg := "Invalid query: " + err.Error()
		if errors.Is(err, errColdTierUnavailable) || errors.Is(err, errQueryTimedOut) || errors.Is(err, context.Canceled) {
			msg = err.Error()
		}
		if errors.Is(err, errQueryTimedOut) {
			m.IncQueryTimeouts()
			h.logTransformTimeout(sql, effectiveTimeout)
		}
		return c.Status(transformErrorStatus(err)).JSON(QueryResponse{
			Success:   false,
			Error:     msg,
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}
	if err := h.checkEmittedQueryPermissions(c, "read", emittedRefs); err != nil {
		m.IncQueryErrors()
		return c.Status(fiber.StatusForbidden).JSON(QueryResponse{
			Success:   false,
			Error:     err.Error(),
			Timestamp: time.Now().UTC().Format(time.RFC3339),
		})
	}

	h.logger.Debug().
		Str("measurement", measurement).
		Str("database", database).
		Str("sql", sqlutil.ForLog(convertedSQL)).
		Msg("Querying measurement")

	timestamp := time.Now().UTC().Format(time.RFC3339)

	// Create context with timeout if configured (0 = no timeout).
	// Same pattern as POST /api/v1/query: start from UserContext, watch the
	// client connection for disconnects, then wrap with the request's
	// deadline (#308, #1482).

	// Register with the query registry so this endpoint appears in
	// /api/v1/queries and can be cancelled (#731). The registered statement is
	// the one built above, not the transformed SQL below: the transform
	// resolves storage globs, and /active truncates SQL for display, so the
	// converted form would show as unreadable noise.
	//
	// HEAD is excluded. Fiber routes HEAD to the same GET handler, and
	// fasthttp discards the body while still running the stream writer, so a
	// HEAD would otherwise leave a history entry whose only outcome is a
	// spurious "connection closed" failure.
	baseCtx := c.UserContext()
	var queryID string
	if h.queryRegistry != nil && c.Method() != fiber.MethodHead {
		var queryCtx context.Context
		queryID, queryCtx = h.queryRegistry.Register(
			baseCtx, sql, getTokenID(c), getTokenName(c), c.IP(),
		)
		baseCtx = queryCtx
		c.Set("X-Arc-Query-ID", queryID)
	}

	// A panic in the handler itself unwinds past every disposition below.
	// Fiber's recover middleware keeps the process alive, so without this the
	// entry would sit in "running" forever with nothing to reap it. Dispose
	// and re-panic so the middleware still sees it.
	//
	// streamStarted guards the one case where disposing would be wrong: once
	// an asynchronous writer owns the response, it owns the disposition too,
	// and marking the entry here would overwrite the outcome of a query that
	// is still streaming.
	streamStarted := false
	if queryID != "" {
		defer func() {
			if r := recover(); r != nil {
				if !streamStarted {
					h.queryRegistry.Fail(queryID, "handler panicked")
				}
				panic(r)
			}
		}()
	}

	ctx := baseCtx
	var cancel context.CancelFunc
	if !deadline.IsZero() {
		ctx, cancel = context.WithDeadline(ctx, deadline)
		// cancel is invoked inside the stream writer callback (or on error
		// paths below), not deferred here, because the stream writer runs
		// after this function returns.
	}
	if cancel == nil {
		ctx, cancel = context.WithCancel(ctx)
	}
	// Stopped if this node loses its cluster read lease (readgate.Bind).
	cancel = h.reads.Bind(entered, ctx, cancel)
	recordDisconnect := h.watchQueryClientDisconnect(ctx, c.Context().Conn(), queryID, cancel, metrics.DisconnectPathSQLJSON)

	// Dispositions for the Arrow JSON path, which owns the response once it
	// reports handled=true and streams asynchronously. Passing these rather
	// than nil is what keeps an entry from sitting in "running" forever; the
	// writer fires exactly one of them on every outcome it distinguishes,
	// including its panic path.
	var onComplete func(int)
	var onFail func(string)
	var onTimeout func()
	if queryID != "" {
		onComplete = func(rc int) {
			h.queryRegistry.RecordRowCap(queryID, reachedRowCap(governanceMaxRows, int64(rc)))
			h.queryRegistry.Complete(queryID, rc)
		}
		onFail = func(msg string) { h.queryRegistry.Fail(queryID, msg) }
		onTimeout = func() { h.queryRegistry.TimedOut(queryID) }
	}

	// Arrow-native path: bypasses database/sql row scanning entirely.
	if arrowJSONQueryFunc != nil {
		_, handled := arrowJSONQueryFunc(h, c, ctx, cancel, convertedSQL, false, governanceMaxRows, start, timestamp, onComplete, onFail, onTimeout)
		if handled {
			streamStarted = true
			// Metrics are recorded inside the async stream callback — not here.
			// cancel is owned by executeArrowJSONQuery when handled=true.
			return nil
		}
	}

	// Fallback: database/sql path
	rows, err := h.db.QueryContext(ctx, convertedSQL)
	if err != nil {
		if cancel != nil {
			cancel()
		}
		m.RecordQueryFailure(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
		// A partition or file removed mid-query: retryable, as on the other
		// routes (classifyNoFiles).
		if h.classifyNoFiles(err) == noFilesVanished {
			if onFail != nil {
				onFail(vanishedPartitionMessage)
			}
			c.Set(fiber.HeaderRetryAfter, "1")
			return c.Status(fiber.StatusServiceUnavailable).JSON(QueryResponse{
				Success:         false,
				Error:           vanishedPartitionMessage,
				ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
				Timestamp:       timestamp,
			})
		}
		if effectiveTimeout > 0 && ctx.Err() == context.DeadlineExceeded {
			m.IncQueryTimeouts()
			if onTimeout != nil {
				onTimeout()
			}
			h.logger.Error().Err(err).Str("sql", sqlutil.ForLog(sql)).Dur("timeout", effectiveTimeout).Msg("Measurement query timed out")
			return c.Status(fiber.StatusGatewayTimeout).JSON(QueryResponse{
				Success:         false,
				Error:           "Query timed out",
				ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
				Timestamp:       timestamp,
			})
		}
		if onFail != nil {
			onFail(sqlutil.SanitizeErrText(err.Error()))
		}
		h.logger.Error().Err(err).Str("sql", sqlutil.ForLog(sql)).Msg("Measurement query failed")
		return c.Status(fiber.StatusInternalServerError).JSON(QueryResponse{
			Success:         false,
			Error:           clientErrText(h.logger, err),
			ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
			Timestamp:       timestamp,
		})
	}

	// Get column names
	columns, err := rows.Columns()
	if err != nil {
		rows.Close()
		if cancel != nil {
			cancel()
		}
		m.RecordQueryFailure(metrics.QueryEngineDuckDB, time.Since(start).Microseconds())
		if onFail != nil {
			onFail(sqlutil.SanitizeErrText(err.Error()))
		}
		h.logger.Error().Err(err).Msg("Failed to get column names in measurement query")
		return c.Status(fiber.StatusInternalServerError).JSON(QueryResponse{
			Success:         false,
			Error:           clientErrText(h.logger, err),
			ExecutionTimeMs: float64(time.Since(start).Milliseconds()),
			Timestamp:       timestamp,
		})
	}

	// Get column types for typed JSON serialization
	columnTypes, err := rows.ColumnTypes()
	var colTypes []colType
	if err == nil {
		colTypes = mapColumnTypes(columnTypes)
	} else {
		colTypes = make([]colType, len(columns))
	}

	// Capture token name before async callback (Fiber context not safe in callbacks)
	tokenName := getTokenName(c)
	tokenID := getTokenID(c)

	// Stream typed JSON with the timeout-aware context so per-row cancellation
	// fires inside the streaming callback (#308).
	streamCtx := ctx
	c.Set("Content-Type", "application/json")
	streamStarted = true
	outcome := newQueryStreamOutcome(metrics.QueryEngineDuckDB, start)
	h.setDirectBodyStream(c.Context(), cancel, nil, "query_measurement", func() {
		// A recovered panic skips the dispositions below, which would leave
		// the entry listed as running forever with nothing to reap it (#731,
		// the shape #717 found elsewhere).
		if onFail != nil {
			onFail("stream writer panicked")
		}
	}, func(w *bufio.Writer) {
		defer func() {
			rows.Close()
			if cancel != nil {
				cancel()
			}
		}()
		rowCount, streamErr := streamTypedJSONFunc(streamCtx, w, columns, colTypes, rows, governanceMaxRows, nil, start, timestamp)
		streamErr = firstStreamWriteError(streamErr, w.Flush())

		// Reported before the error branch below: a stream can reach the cap
		// and then fail on the way out, and the envelope marks it capped
		// either way, so the operator-side record has to fire on both paths
		// or it would go missing in the one case where the result is both
		// capped and truncated (#724).
		h.logGovernanceRowCap("json", convertedSQL, tokenID, tokenName, governanceMaxRows, int64(rowCount))

		if streamErr != nil {
			outcome.fail()
			// Per-handler client-disconnect counter (#426). queryMeasurement
			// uses the pure database/sql streaming JSON path same as the
			// other sites above, so it shares the sql_json label.
			if isClientError(streamErr) {
				recordDisconnect()
			}
			// Warn for client-disconnect / context expiry (headers already
			// committed, partial result was delivered). Error for genuine
			// server-side failures.
			h.streamErrEvent(streamErr).Err(streamErr).
				Str("measurement", measurement).
				Int("rows_sent", rowCount).
				Msg("queryMeasurement stream truncated after headers committed")
			// Split timeout from failure so this endpoint reports the same
			// disposition POST /api/v1/query does for the same event.
			if errors.Is(streamErr, context.DeadlineExceeded) {
				if onTimeout != nil {
					onTimeout()
				}
			} else if onFail != nil {
				onFail(sqlutil.SanitizeErrText(streamErr.Error()))
			}
			return
		}

		// Record success metrics
		outcome.succeed(int64(rowCount))

		h.logger.Info().
			Str("measurement", measurement).
			Int("row_count", rowCount).
			Float64("execution_time_ms", float64(time.Since(start).Milliseconds())).
			Msg("Measurement query completed")
		h.logSlowQuery(convertedSQL, start, rowCount, tokenName)
		if onComplete != nil {
			onComplete(rowCount)
		}
	}, outcome.fail)
	return nil
}

// gainedHotTier reports whether a measurement a cached transform read with
// its hot tier left out may have changed tiers since (#1765). It runs on every
// hit of such a transform, under the transform cache's lock, so it reads
// memory only: the measurement's tier version, which moves whenever its tier
// rows may have changed (a recorded file, a migration).
func (h *QueryHandler) gainedHotTier(coldOnly []coldOnlyRef) bool {
	if len(coldOnly) == 0 {
		return false
	}
	view, ok := h.multiTierView().(tierVersionView)
	if !ok {
		return false
	}
	for _, c := range coldOnly {
		if view.TierVersion(c.ref.Database, c.ref.Measurement) != c.version {
			return true
		}
	}
	return false
}

// tierVersionView is a tier view whose per-measurement version can be read
// without I/O.
type tierVersionView interface {
	TierVersion(database, measurement string) uint64
}

func (v tieringTierView) TierVersion(database, measurement string) uint64 {
	if v.m == nil || v.m.GetMetadata() == nil {
		return 0
	}
	return v.m.GetMetadata().TierVersion(database, measurement)
}
