//go:build duckdb_arrow

package database

import (
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	duckdb "github.com/duckdb/duckdb-go/v2"
)

// writeDamagedPage writes a Parquet file whose footer is intact and whose
// data is overwritten from byte start, so DuckDB opens it and fails only
// when it reads the damaged page (#1969).
func writeDamagedPage(t *testing.T, db *sql.DB, path, codec string, start int, fill byte) {
	t.Helper()
	if _, err := db.Exec(`COPY (SELECT 'host-' || (range % 97) || '-' || range AS host,
		TIMESTAMP '2026-11-26 00:00:00' + to_seconds(range) AS time FROM range(50000))
		TO '` + path + `' (FORMAT parquet, COMPRESSION ` + codec + `)`); err != nil {
		t.Fatal(err)
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for i := start; i < start+2048; i++ {
		b[i] = fill
	}
	if err := os.WriteFile(path, b, 0o600); err != nil {
		t.Fatal(err)
	}
}

// A data page that no longer decompresses, or whose strings are no longer
// UTF-8, is a damaged file in storage, not the statement's fault: the query
// routes must not answer it 400.
func TestClassifyDuckDBQueryError_DamagedPageIsNotTheStatements(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	for _, tc := range []struct {
		name, codec string
		start       int
		fill        byte
		prefix      string
	}{
		{"decompression", "snappy", 200, 0xFF, `Invalid Input Error: Failed to read file "`},
		{"string encoding", "uncompressed", 40, 0xC3, `Invalid Input Error: Invalid string encoding found in Parquet file "`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), "damaged.parquet")
			writeDamagedPage(t, db, path, tc.codec, tc.start, tc.fill)
			var n int64
			err := db.QueryRow(`SELECT sum(length(host)) FROM read_parquet('` + path + `')`).Scan(&n)
			var de *duckdb.Error
			if !errors.As(err, &de) {
				t.Fatalf("want a DuckDB error reading the damaged page, got %v", err)
			}
			// The fixture's premise: DuckDB reports it as Invalid Input, the type
			// that otherwise blames the statement, with the measured text.
			if de.Type != duckdb.ErrorTypeInvalidInput || !strings.HasPrefix(de.Msg, tc.prefix) {
				t.Fatalf("DuckDB answered type %d %q; the fixture expects Invalid Input starting %q", de.Type, de.Msg, tc.prefix)
			}
			if got := ClassifyDuckDBQueryError(err); got != DuckDBQueryErrorUnknown {
				t.Fatalf("a damaged page classified as %d, want unknown (500)", got)
			}
		})
	}
}
