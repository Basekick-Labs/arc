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

// A column whose type differs across a measurement's files fails while
// reading, as a Conversion error that names the file. It is the stored
// files' conflict, not the statement's; a cast the statement asks for is
// (#1969).
func TestClassifyDuckDBQueryError_ConversionReadingAFileIsNotTheStatements(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	dir := t.TempDir()
	if _, err := db.Exec(`COPY (SELECT 1::BIGINT AS v) TO '` + filepath.Join(dir, "a.parquet") + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`COPY (SELECT '\xAA'::BLOB AS v) TO '` + filepath.Join(dir, "b.parquet") + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name, sql string
		want      DuckDBQueryErrorClass
	}{
		{"stored files conflict", `SELECT count(v) FROM read_parquet('` + dir + `/*.parquet', union_by_name=true)`, DuckDBQueryErrorUnknown},
		{"statement cast", `SELECT CAST('abc' AS BIGINT)`, DuckDBQueryErrorStatement},
		{"statement cast of a column", `SELECT v::BIGINT FROM (SELECT 'abc' AS v)`, DuckDBQueryErrorStatement},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, err := db.Exec(tc.sql)
			var de *duckdb.Error
			if !errors.As(err, &de) || de.Type != duckdb.ErrorTypeConversion {
				t.Fatalf("the fixture expects a Conversion error, got %v", err)
			}
			if got := ClassifyDuckDBQueryError(err); got != tc.want {
				t.Fatalf("classified %d, want %d (%s)", got, tc.want, de.Msg)
			}
		})
	}
}

// An IO error DuckDB ends with "the file might be corrupted." is a damaged
// page (measured: a bitpacked width out of range), which a retry reads
// again: unknown, not storage. Other IO errors stay storage (503).
func TestClassifyDuckDBQueryError_CorruptedIOIsNotRetryable(t *testing.T) {
	for _, tc := range []struct {
		msg  string
		want DuckDBQueryErrorClass
	}{
		{"IO Error: The width (40) of the bitpacked data exceeds the maximum width (32), the file might be corrupted.", DuckDBQueryErrorUnknown},
		{"IO Error: Could not read file: connection reset", DuckDBQueryErrorStorage},
	} {
		if got := ClassifyDuckDBQueryError(&duckdb.Error{Type: duckdb.ErrorTypeIO, Msg: tc.msg}); got != tc.want {
			t.Errorf("%q: classified %d, want %d", tc.msg, got, tc.want)
		}
	}
}
