package api

// UNTAGGED on purpose: it runs in plain `go test`, so a go.mod bump of Arc's
// embedded DuckDB that moves a bucket column's name fails CI, not production. The
// router computes the name without DuckDB (arcxrouter's A2 formatter, bn-1b); this
// is the only check of that formatter against DuckDB itself.

import (
	"context"
	"database/sql"
	"slices"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/arcxrouter"
)

func openPinDuckDB(t *testing.T) *sql.DB {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	db.SetMaxOpenConns(1)
	return db
}

// The router's embedded keyword list is duckdb_keywords() on the DuckDB Arc embeds.
func TestEmbeddedDuckDBKeywordsMatchArcsDuckDB(t *testing.T) {
	db := openPinDuckDB(t)
	rows, err := db.QueryContext(context.Background(), "SELECT keyword_name FROM duckdb_keywords() ORDER BY keyword_name")
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	var duck []string
	for rows.Next() {
		var k string
		if err := rows.Scan(&k); err != nil {
			t.Fatal(err)
		}
		duck = append(duck, k)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	embedded := arcxrouter.DuckDBKeywords()
	slices.Sort(embedded)
	if !slices.Equal(duck, embedded) {
		var added, removed []string
		for _, k := range duck {
			if !slices.Contains(embedded, k) {
				added = append(added, k)
			}
		}
		for _, k := range embedded {
			if !slices.Contains(duck, k) {
				removed = append(removed, k)
			}
		}
		t.Fatalf("Arc's DuckDB keyword list moved (%d keywords, embedded %d): new %q, gone %q; update arcxrouter/duckdb_keywords.go and re-run this test",
			len(duck), len(embedded), added, removed)
	}
}

// pinColumns: the bucket column spellings, each as written in the query. A
// keyword-named column (value, year) is quoted in DuckDB's name, case kept.
var pinColumns = []string{
	"time", "TIME", "Time", `"time"`, `"TIME"`, `"Time"`,
	"ts", "Ts", "TS", `"ts"`,
	"value", "VALUE", `"value"`, "created_at", "Year",
}

// bn-1b: the name the router serves an unaliased date_trunc bucket under is the name
// Arc's DuckDB path gives it: DuckDB's column name for Arc's rewrite
// (rewriteDateTrunc) of the query. Over every unit (week, which never routes, aside),
// unit casing, function-name casing, column spelling and both bucket shapes: where the
// query routes, through the recognizer (ExpectedBucketColumnName, the relabel Decide
// carries); where it does not, the formatter alone. Template T1 (Arc's epoch
// arithmetic) for second to day over an unquoted column, T2 (the call) otherwise:
// month and year, or a quoted column.
func TestBucketNameFormatterMatchesEmbeddedDuckDB(t *testing.T) {
	db := openPinDuckDB(t)
	ctx := context.Background()
	if _, err := db.ExecContext(ctx, `CREATE TABLE cpu AS SELECT
 TIMESTAMPTZ '2024-01-01 00:10:00+00' AS time, TIMESTAMPTZ '2024-01-01 00:10:00+00' AS ts,
 TIMESTAMPTZ '2024-01-01 00:10:00+00' AS "value", TIMESTAMPTZ '2024-01-01 00:10:00+00' AS created_at,
 TIMESTAMPTZ '2024-01-01 00:10:00+00' AS "year", 1.0::DOUBLE AS v, 'a' AS host`); err != nil {
		t.Fatal(err)
	}
	const where = ` WHERE time >= '2024-01-01T00:00:00Z'`
	shapes := []struct {
		name string
		sql  func(fn, unit, col string) string
	}{
		{"footer", func(fn, unit, col string) string {
			return "SELECT " + fn + "('" + unit + "', " + col + "), count(*) FROM cpu" + where + " GROUP BY 1"
		}},
		{"grouped", func(fn, unit, col string) string {
			return "SELECT host, " + fn + "('" + unit + "', " + col + "), avg(v) FROM cpu" + where + " GROUP BY 1, 2"
		}},
	}
	checked, routed := 0, map[string]int{}
	for _, unit := range []string{"second", "minute", "hour", "day", "month", "year"} {
		for _, spelled := range []string{unit, strings.ToUpper(unit), strings.ToUpper(unit[:1]) + unit[1:]} {
			for _, fn := range []string{"date_trunc", "DATE_TRUNC"} {
				for _, col := range pinColumns {
					for _, sh := range shapes {
						q := sh.sql(fn, spelled, col)
						rows, err := db.QueryContext(ctx, rewriteDateTrunc(q))
						if err != nil {
							t.Fatalf("%s: DuckDB: %v", q, err)
						}
						cols, err := rows.Columns()
						rows.Close()
						if err != nil {
							t.Fatal(err)
						}
						pos := map[string]int{"footer": 0, "grouped": 1}[sh.name]
						quoted := strings.HasPrefix(col, `"`)
						want := arcxrouter.ArcBucketColumnName(spelled, strings.Trim(col, `"`), quoted)
						if gotPos, name, ok := arcxrouter.ExpectedBucketColumnName(q); ok {
							routed[sh.name]++
							if gotPos != pos || name != cols[pos] {
								t.Errorf("%s: served as column %d %q, Arc's DuckDB path names column %d %q", q, gotPos, name, pos, cols[pos])
							}
						}
						if want != cols[pos] {
							t.Errorf("%s: formatter %q, Arc's DuckDB path %q", q, want, cols[pos])
						}
						checked++
					}
				}
			}
		}
	}
	// The matrix must reach both shapes through the recognizer, or it checks the
	// formatter only.
	if routed["footer"] < 100 || routed["grouped"] < 100 {
		t.Errorf("only %v of %d queries routed; the matrix no longer reaches the recognizer", routed, checked)
	}
	t.Logf("%d names checked, %v routed", checked, routed)
}
