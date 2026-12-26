package ingest

import (
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/basekick-labs/arc/internal/colname"
	"github.com/basekick-labs/arc/internal/storage"
)

// Field and tag names Arc refuses at ingest (#1342).
//
// A name Arc writes into a Parquet schema must be one it can read back.
// Three kinds cannot:
//
//   - a name that is not valid UTF-8: compaction, SELECT * and pyarrow fail
//     with "Invalid unicode";
//   - a name equal to "time" ignoring ASCII case ("Time", "TIME"): DuckDB
//     binds identifiers case-insensitively, and a file's columns are in map
//     order, so in some files `time` binds to the other column (compaction
//     finds no time column, the DELETE count's cast fails);
//   - two names of one measurement equal ignoring ASCII case ("Temp" and
//     "temp"): in one file DuckDB renames the second (temp_1); across files
//     union_by_name merges them into whichever comes first.
//
// A fourth kind, a name containing a NUL byte, is refused at live ingest
// only. Every name DuckDB hands out crosses a C string, so a result column
// "a\x00b" comes back as "a" and "time\x00x" as a second "time"; SQL cannot
// name it, since Arc refuses NUL in query text. SELECT * and compaction still
// read it, so replay of an entry an older binary acknowledged keeps the column
// (storedColumnNameProblem): dropping acknowledged data a query can still
// return would buy nothing, and every replica replays the entry the same way
// whatever its version. Other control bytes cross C strings intact and are
// accepted.
//
// The folding is ASCII only, as DuckDB's identifier folding and compaction's
// column keys are: "TİME" or "ｔｉｍｅ" are names of their own to both.

// FoldColumnName is name with ASCII letters lower-cased. It allocates only
// when name has an upper-case ASCII letter.
func FoldColumnName(name string) string {
	for i := 0; i < len(name); i++ {
		if c := name[i]; c >= 'A' && c <= 'Z' {
			b := []byte(name)
			for j := i; j < len(b); j++ {
				if c := b[j]; c >= 'A' && c <= 'Z' {
					b[j] = c + ('a' - 'A')
				}
			}
			return string(b)
		}
	}
	return name
}

// isTimeName reports whether name is "time" ignoring ASCII case.
func isTimeName(name string) bool {
	return len(name) == 4 && FoldColumnName(name) == "time"
}

// Reasons a name is refused.
const (
	ColumnNameNotUTF8   = "a tag or field name that is not valid UTF-8"
	ColumnNameTimeAlike = "a tag or field named \"time\" in any letter case (time is the timestamp)"
	ColumnNameCaseTwin  = "a tag or field name that differs only in letter case from another of the measurement"
	ColumnNameNUL       = "a tag or field name containing a NUL byte (query results cut a name at it)"
)

// ColumnNameProblem is why a live write cannot add name as a tag or field
// column, or "". The timestamp column itself is not a tag or field and never
// asked about.
func ColumnNameProblem(name string) string {
	if p := storedColumnNameProblem(name); p != "" {
		return p
	}
	if strings.IndexByte(name, 0) >= 0 {
		return ColumnNameNUL
	}
	return ""
}

// storedColumnNameProblem is why name can never be stored, or "": the rule
// replay applies to columns an older binary accepted. Narrower than
// ColumnNameProblem; see the NUL note at the top of this file.
func storedColumnNameProblem(name string) string {
	if !utf8.ValidString(name) {
		return ColumnNameNotUTF8
	}
	if isTimeName(name) {
		return ColumnNameTimeAlike
	}
	return ""
}

// QuoteColumnName is name for a message or log line: as is when it is valid
// UTF-8 with no control byte, otherwise Go-quoted, so an invalid or control
// byte is shown escaped and never written raw. See colname.Quote.
func QuoteColumnName(name string) string { return colname.Quote(name) }

// maxShownNameBytes bounds a client-sent name echoed in an answer or a log.
const maxShownNameBytes = colname.MaxShownBytes

// TruncateColumnName is name cut to maxShownNameBytes (whole runes when it
// is valid UTF-8), with "…" when cut. See colname.Truncate.
func TruncateColumnName(name string) string { return colname.Truncate(name) }

// KnownColumns returns, for a measurement, the spelling each column name the
// measurement already has is stored under, keyed by its FoldColumnName: the
// names of earlier batches, which a new column must not differ from only in
// letter case. nil when unknown. Must not block on I/O: it is asked on every
// write.
type KnownColumns func(measurement string) map[string]string

// ColumnCaseTwin reports whether a new column name differs only in letter
// case from a name in batch (fold -> spelling, this write's columns) or in
// known (stored columns), and the spelling it collides with.
func ColumnCaseTwin(name string, batch, known map[string]string) (string, bool) {
	f := FoldColumnName(name)
	if other, ok := batch[f]; ok && other != name {
		return other, true
	}
	if other, ok := known[f]; ok && other != name {
		return other, true
	}
	return "", false
}

// dropUnstorableColumns removes from replayed columns (a WAL entry, a claimed
// or republished stream record, written by a binary from before #1342) every
// column storedColumnNameProblem refuses, and returns their names, sorted. The
// rows and their other columns are kept: the data was accepted once, and only
// the column could never be read back. Names differing only in letter case,
// and names with a NUL byte, are left alone here: the one is a choice the
// write that sent them made, the other a column queries still return, and
// replay must write what every replica of the entry writes, on any version.
func dropUnstorableColumns(columns map[string][]interface{}) []string {
	var dropped []string
	for name := range columns {
		if name == "time" {
			continue
		}
		if storedColumnNameProblem(name) != "" {
			dropped = append(dropped, name)
		}
	}
	sort.Strings(dropped)
	for _, name := range dropped {
		delete(columns, name)
	}
	return dropped
}

// quoteColumnNames is names through QuoteColumnName, for a log field.
func quoteColumnNames(names []string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		out[i] = QuoteColumnName(n)
	}
	return out
}

// ErrUnstorableColumnName is returned by the buffer for a column whose name
// ColumnNameProblem refuses that reached it on a live write (#1342): every
// ingest path drops or refuses such names first, so it means a path that does
// not. A replayed write is held to storedColumnNameProblem only, the rule
// dropUnstorableColumns has already applied to it.
var ErrUnstorableColumnName = errors.New("column name cannot be stored")

// ErrUnstorableMeasurementName and ErrUnstorableDatabaseName are returned by
// the buffer for a measurement or database name containing "/" (#1475).
// Buffer and coverage keys are database + "/" + measurement, and ingest
// (splitBufferKey) and cluster code split them at the first "/", which needs
// a database with no "/". Tier-cache keys are the same string used for exact
// lookup only, and storage paths are built the same way; those need a
// measurement with no "/". Every ingest path validates both names first
// (isValidDatabaseName, isValidMeasurementName; MQTT's isValidStorageSegment
// and isValidMeasurementSegment), so either error means a path that does not:
// entry points have missed the database check before (#300, #993, #1010).
// Edge-sync spoke namespaces, whose database does contain "/", reach storage
// as files and never pass through the buffer.
var (
	ErrUnstorableMeasurementName = errors.New("measurement name cannot be stored")
	ErrUnstorableDatabaseName    = errors.New("database name cannot be stored")
)

// unstorableKeyError refuses a database or measurement name the buffer's
// keys cannot hold unambiguously; nil for any other.
func unstorableKeyError(database, measurement string) error {
	if strings.Contains(database, "/") {
		return fmt.Errorf("%w: database %s contains \"/\"", ErrUnstorableDatabaseName, strconv.Quote(database))
	}
	if strings.Contains(measurement, "/") {
		return fmt.Errorf("%w: measurement %s contains \"/\"", ErrUnstorableMeasurementName, strconv.Quote(measurement))
	}
	return nil
}

func unstorableColumnError(measurement, name string, replay bool) error {
	if name == "time" {
		return nil
	}
	problem := ColumnNameProblem
	if replay {
		problem = storedColumnNameProblem
	}
	if p := problem(name); p != "" {
		return fmt.Errorf("%w: measurement %q column %s: %s", ErrUnstorableColumnName, measurement, strconv.Quote(name), p)
	}
	return nil
}

// nameSpellingRefusal refuses a live write to a database or measurement that
// exists in storage under another spelling, on a volume that folds names
// (#1509). It creates the directories of a new name, so the filesystem
// decides which of two racing first spellings exists. It is a content
// refusal: nothing of the measurement has reached the WAL.
//
// Only a spelling conflict refuses. An I/O error from the check (storage not
// writable or readable right now) admits the write as before the guard
// existed: the flush reports the storage failure where it always has, and
// a write that could be buffered is not turned away by the check.
func (b *ArrowBuffer) nameSpellingRefusal(database, measurement string) error {
	g, ok := b.storage.(storage.NameSpellingGuard)
	if !ok {
		return nil
	}
	err := g.AdmitNameSpelling(database, measurement)
	var se *storage.NameSpellingError
	switch {
	case err == nil:
		return nil
	case errors.As(err, &se):
		if se.What == "database" {
			return fmt.Errorf("%w: %v", ErrUnstorableDatabaseName, se)
		}
		return fmt.Errorf("%w: %v", ErrUnstorableMeasurementName, se)
	default:
		b.logger.Debug().Err(err).Str("database", database).Str("measurement", measurement).
			Msg("Could not check the name's spelling in storage; write admitted")
		return nil
	}
}
