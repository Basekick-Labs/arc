//go:build cgo

package pruning

import (
	"database/sql"
	"regexp"
	"strings"
	"testing"

	_ "github.com/duckdb/duckdb-go/v2"
)

// timeWord is the time column in a grid WHERE (not the ::timestamp cast).
var timeWord = regexp.MustCompile(`\btime\b`)

// The grid's DuckDB results are re-derived with the DuckDB Arc links (the
// v1.5.6 pin), so the frozen table cannot drift from the engine Arc runs. The
// v2.0.0 pin gave the same table when it was recorded.
func TestOffsetLiteralGridOracle(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	// Arc pins its DuckDB to UTC (database/duckdb.go).
	if _, err := db.Exec("SET TimeZone='UTC'"); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(dgridSetup); err != nil {
		t.Fatal(err)
	}
	read := func(where, col string) (string, string) {
		var lo, hi sql.NullString
		q := "SELECT strftime(min(" + col + "), '%Y-%m-%d %H:%M:%S.%f'), strftime(max(" + col + "), '%Y-%m-%d %H:%M:%S.%f') FROM g WHERE " +
			timeWord.ReplaceAllString(where, col)
		if err := db.QueryRow(q).Scan(&lo, &hi); err != nil {
			t.Fatalf("%s: %v", q, err)
		}
		trim := func(s sql.NullString) string {
			if !s.Valid {
				return ""
			}
			return strings.TrimSuffix(s.String, ".000000")
		}
		return trim(lo), trim(hi)
	}
	for _, c := range dgridCases {
		for _, col := range []struct {
			name     string
			min, max string
		}{{"tz", c.tzMin, c.tzMax}, {"nv", c.naiveMin, c.naiveMax}} {
			lo, hi := read(c.where, col.name)
			if lo != col.min || hi != col.max {
				t.Errorf("%s over %s: DuckDB keeps %q..%q, the table says %q..%q", c.where, col.name, lo, hi, col.min, col.max)
			}
		}
	}
}
