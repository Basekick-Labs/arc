package api

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/fieldschema"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
)

// pr-ct: bare SQL time keywords in a DELETE's WHERE. Every fixture's rows are
// compared with ONE DuckDB statement over all of its files with
// union_by_name (the in-process engine, DuckDB 1.5.6): the rows a DELETE
// leaves are the rows that statement does not match.

// ctFile is a fixture file: its key and the SELECT that writes it. Every
// file has an id column, unique across the fixture.
type ctFile struct{ key, sel string }

const ctHour = "db/cpu/2026/03/10/12/"

// ctMixed: the TIMESTAMPTZ current_timestamp column in one file of three.
// Two hours, so a one-file chunk and an hour without the column both exist.
var ctMixed = []ctFile{
	{ctHour + "cpu_a.parquet", `SELECT * FROM (VALUES
		(1, TIMESTAMP '2026-03-10 12:45:00', 'a', TIMESTAMPTZ '2000-01-01 00:00:00+00'),
		(2, TIMESTAMP '2026-03-10 12:46:00', 'b', TIMESTAMPTZ '2100-01-01 00:00:00+00'),
		(3, TIMESTAMP '2026-03-10 12:47:00', 'a', NULL::TIMESTAMPTZ)) v(id, time, host, current_timestamp)`},
	{ctHour + "cpu_b.parquet", `SELECT * FROM (VALUES
		(4, TIMESTAMP '2026-03-10 12:50:00', 'a'),
		(5, TIMESTAMP '2026-03-10 12:51:00', 'b')) v(id, time, host)`},
	{"db/cpu/2026/03/10/13/cpu_c.parquet", `SELECT * FROM (VALUES
		(6, TIMESTAMP '2026-03-10 13:15:00', 'b')) v(id, time, host)`},
}

// ctMixedWheres are the tech-lead's gate fixtures, and the forms.
var ctMixedWheres = []string{
	"time < current_timestamp",
	"time < current_timestamp OR host = 'b'",
	"NOT (time < current_timestamp)",
	"current_timestamp IS NULL",
	"COALESCE(current_timestamp, TIMESTAMPTZ '2050-01-01 00:00:00+00') > time",
	"current_timestamp + INTERVAL 1 HOUR > time OR host = 'b'",
	"time < CURRENT_TIMESTAMP OR host = 'b'",
	`time < "current_timestamp" OR host = 'b'`,
	`time < "CURRENT_TIMESTAMP" OR host = 'b'`,
	"time < cpu.current_timestamp OR host = 'b'",
	"current_timestamp IS NULL AND time >= '2026-03-10 12:00:00' AND time < '2026-03-10 13:00:00'",
}

// ctFamilies: one data-loss fixture per pin family. The column is in one file
// of two; a pin of the DELETE's instant (2026-12-25 00:00 UTC) matches every
// row, the column only id 2 (host b) by the OR.
func ctFamilies() map[string]struct {
	files []ctFile
	where string
} {
	two := func(col, val string) []ctFile {
		return []ctFile{
			{ctHour + "cpu_a.parquet", fmt.Sprintf(`SELECT 1 AS id, TIMESTAMP '2026-03-10 12:45:00' AS time, 'a' AS host, %s AS %s`, val, col)},
			{ctHour + "cpu_b.parquet", `SELECT * FROM (VALUES (2, TIMESTAMP '2026-03-10 12:50:00', 'b'), (3, TIMESTAMP '2026-03-10 12:51:00', 'a')) v(id, time, host)`},
		}
	}
	type fx = struct {
		files []ctFile
		where string
	}
	return map[string]fx{
		"timestamptz": {two("current_timestamp", "TIMESTAMPTZ '2000-01-01 00:00:00+00'"), "time < current_timestamp OR host = 'b'"},
		"timestamp":   {two("localtimestamp", "TIMESTAMP '2000-01-01 00:00:00'"), "time < localtimestamp OR host = 'b'"},
		"date":        {two("current_date", "DATE '2000-01-01'"), "CAST(time AS DATE) < current_date OR host = 'b'"},
		"time":        {two("current_time", "TIME '23:59:59'"), "CAST(time AS TIME) > current_time OR host = 'b'"},
		"localtime":   {two("localtime", "TIME '23:59:59'"), "CAST(time AS TIME) > localtime OR host = 'b'"},
	}
}

func writeCT(t *testing.T, r *coldDeleteRig, files []ctFile) {
	t.Helper()
	for _, f := range files {
		full := filepath.Join(r.root, f.key)
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			t.Fatal(err)
		}
		if _, err := r.db.DB().Exec(fmt.Sprintf("COPY (%s) TO '%s' (FORMAT PARQUET)", f.sel, full)); err != nil {
			t.Fatal(err)
		}
	}
}

// ctIDs reads the ids in the parquet files under dir (relative to root).
func ctIDs(t *testing.T, r *coldDeleteRig, dir string) []int {
	t.Helper()
	var keys []string
	_ = filepath.Walk(filepath.Join(r.root, dir), func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && strings.HasSuffix(p, ".parquet") && isParquet(p) {
			keys = append(keys, sqlutil.QuoteStringLiteral(p))
		}
		return nil
	})
	if len(keys) == 0 {
		return nil
	}
	return queryIDs(t, r, "SELECT id FROM "+sqlutil.ReadParquetList(keys, "union_by_name=true"))
}

// isParquet leaves out the unreadable files a fixture plants (corrupt).
func isParquet(p string) bool {
	b, err := os.ReadFile(p)
	return err == nil && len(b) >= 4 && string(b[:4]) == "PAR1"
}

func queryIDs(t *testing.T, r *coldDeleteRig, q string) []int {
	t.Helper()
	rows, err := r.db.DB().Query(q + " ORDER BY id")
	if err != nil {
		t.Fatalf("%s: %v", q, err)
	}
	defer rows.Close()
	var out []int
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out = append(out, id)
	}
	return out
}

// ctOracle is what one DuckDB statement over every file leaves: the rows
// where is not TRUE for (a DELETE keeps a row it cannot decide). The read is
// aliased by the measurement, so cpu.x means what the caller meant. nil when
// the statement fails (current_time is TIMETZ, which a TIME does not compare
// with; Arc pins it as TIME): those cases state their answer.
func ctOracle(t *testing.T, r *coldDeleteRig, files []ctFile, where string) []int {
	t.Helper()
	keys := make([]string, len(files))
	for i, f := range files {
		keys[i] = sqlutil.QuoteStringLiteral(filepath.Join(r.root, f.key))
	}
	rows, err := r.db.DB().Query(fmt.Sprintf("SELECT id FROM %s AS cpu WHERE (%s) IS NOT TRUE ORDER BY id", sqlutil.ReadParquetList(keys, "union_by_name=true"), where))
	if err != nil {
		return nil
	}
	defer rows.Close()
	out := []int{}
	for rows.Next() {
		var id int
		if err := rows.Scan(&id); err != nil {
			t.Fatal(err)
		}
		out = append(out, id)
	}
	if err := rows.Err(); err != nil {
		t.Fatalf("oracle: %v", err)
	}
	return out
}

// ctMode is one way a DELETE reaches the files.
type ctMode struct {
	name     string
	chunk    int  // deleteScanChunk; 64 is the default (one chunk, per-file recount)
	takeover bool // stream takeover: the DELETE is recorded
}

var ctModes = []ctMode{
	{name: "chunk64-perfile", chunk: 64},
	{name: "chunk1", chunk: 1},
	{name: "chunk2", chunk: 2},
	{name: "takeover", chunk: 64, takeover: true},
	{name: "takeover-chunk1", chunk: 1, takeover: true},
}

// ctDelete runs where through a DELETE on a fresh rig holding files and
// returns the ids left, the response, and the WHERE recorded (takeover).
func ctDelete(t *testing.T, files []ctFile, where string, m ctMode, setup func(r *coldDeleteRig)) ([]int, []int, int, DeleteResponse, string) {
	t.Helper()
	r := windowRig(t)
	old := deleteScanChunk
	deleteScanChunk = m.chunk
	t.Cleanup(func() { deleteScanChunk = old })
	writeCT(t, r, files)
	want := ctOracle(t, r, files, where)
	var events []string
	if m.takeover {
		// The cluster's flag on: every node replays a column record.
		r.h.SetCoordinator(&ctGateCoordinator{recordingCoordinator: recordingCoordinator{active: true, events: &events}})
	}
	if setup != nil {
		setup(r)
	}
	code, out := r.delete(windowBody(where))
	recorded := ""
	for _, e := range events {
		if s, ok := strings.CutPrefix(e, "record db/cpu "); ok {
			recorded = s
		}
	}
	return ctIDs(t, r, "db/cpu"), want, code, out, recorded
}

// ctReplay applies a recorded WHERE to each fixture file alone, as the
// outbox applies a DELETE record to a file that registers after it.
func ctReplay(t *testing.T, files []ctFile, recorded string) []int {
	t.Helper()
	r := windowRig(t)
	writeCT(t, r, files)
	ctx := context.Background()
	for _, f := range files {
		res, err := r.h.RewriteForRecords(ctx, f.key, []string{recorded})
		if err != nil {
			t.Fatalf("replay on %s: %v", f.key, err)
		}
		switch {
		case res.Left == 0:
			_ = os.Remove(filepath.Join(r.root, f.key))
		case res.NewPath != "":
			_ = os.Remove(filepath.Join(r.root, f.key))
		}
	}
	return ctIDs(t, r, "db/cpu")
}

func fixedDeleteNow(t *testing.T, at time.Time) {
	t.Helper()
	deleteNow = func() time.Time { return at }
	t.Cleanup(func() { deleteNow = time.Now })
}

var ctNow = time.Date(2026, 12, 25, 0, 0, 0, 0, time.UTC)

// Bugs D (chunked count), E (per-file recount) and F (replay), and the
// gate: rows the rest of the predicate matches are deleted from files
// without the column, per NULL semantics, never skipped and never by a clock.
func TestDeleteTimeKeywordMatchesOneStatement(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	for _, where := range ctMixedWheres {
		recorded := ""
		var want []int
		for _, m := range ctModes {
			got, w, code, out, rec := ctDelete(t, ctMixed, where, m, nil)
			want = w
			if want == nil || code != 200 || fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("%s [%s]: %d %+v left %v, one statement leaves %v", where, m.name, code, out, got, want)
			}
			if m.takeover && rec != "" {
				recorded = rec
			}
		}
		if recorded == "" {
			t.Errorf("%s: no DELETE record", where)
			continue
		}
		if strings.Contains(strings.ToLower(recorded), "current_timestamp\" ") || strings.Contains(recorded, "TIMESTAMPTZ '2026-12-25") {
			t.Errorf("%s: recorded %q, want the column spelling and no pinned instant", where, recorded)
		}
		if got := ctReplay(t, ctMixed, recorded); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s [replay]: left %v, one statement leaves %v (recorded %q)", where, got, want, recorded)
		}
	}
}

// One data-loss fixture per pin family: the column wins, in every mode.
func TestDeleteTimeKeywordPinFamilies(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	for fam, fx := range ctFamilies() {
		var recorded string
		for _, m := range ctModes {
			got, want, code, out, rec := ctDelete(t, fx.files, fx.where, m, nil)
			if code != 200 || fmt.Sprint(got) != fmt.Sprint(want) || fmt.Sprint(want) != "[1 3]" {
				t.Errorf("%s %s [%s]: %d %+v left %v, one statement leaves %v (want [1 3])", fam, fx.where, m.name, code, out, got, want)
			}
			if rec != "" {
				recorded = rec
			}
		}
		if got := ctReplay(t, fx.files, recorded); fmt.Sprint(got) != "[1 3]" {
			t.Errorf("%s [replay]: left %v, want [1 3] (recorded %q)", fam, got, recorded)
		}
	}
}

// No file has the column: the keyword is the DELETE's pinned instant, in
// every mode, and the record stores the literal.
func TestDeleteTimeKeywordAbsentIsThePinnedInstant(t *testing.T) {
	at := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	fixedDeleteNow(t, at)
	files := []ctFile{
		{ctHour + "cpu_a.parquet", `SELECT * FROM (VALUES (1, TIMESTAMP '2026-12-25 11:00:00', 'a'), (2, TIMESTAMP '2026-12-25 13:00:00', 'a')) v(id, time, host)`},
		{"db/cpu/2026/12/25/11/cpu_b.parquet", `SELECT 3 AS id, TIMESTAMP '2026-12-24 01:00:00' AS time, 'b' AS host`},
	}
	cases := map[string]string{ // where -> ids left
		"time < current_timestamp":                   "[2]",
		`time < "Current_Timestamp"`:                 "[2]",
		"time < localtimestamp":                      "[2]",
		"CAST(time AS DATE) < current_date":          "[1 2]",
		"CAST(time AS TIME) < current_time":          "[2]", // 11:00 and 01:00 are before 12:00
		"CAST(time AS TIME) < localtime AND id <> 3": "[2 3]",
	}
	for where, left := range cases {
		for _, m := range ctModes {
			got, _, code, out, rec := ctDelete(t, files, where, m, nil)
			if code != 200 || fmt.Sprint(got) != left {
				t.Errorf("%s [%s]: %d %+v left %v, want %s", where, m.name, code, out, got, left)
			}
			if m.takeover && (rec == "" || strings.Contains(strings.ToLower(rec), "current_") || strings.Contains(strings.ToLower(rec), "localt")) {
				t.Errorf("%s: recorded %q, want the literal", where, rec)
			}
		}
	}
	// The window keeps its bound at the pinned instant once the keyword is
	// decided to be the time: the scan counts the 11:00 hour only (the window
	// ends an hour past 12:00, exclusive) (the decision itself reads every hour its other
	// conditions allow, since the keyword bounds nothing before it is
	// decided).
	timedFiles := []ctFile{
		{"db/cpu/2026/12/25/11/cpu_a.parquet", "SELECT 1 AS id, TIMESTAMP '2026-12-25 11:00:00' AS time"},
		{"db/cpu/2026/12/25/13/cpu_b.parquet", "SELECT 2 AS id, TIMESTAMP '2026-12-25 13:00:00' AS time"},
		{"db/cpu/2026/12/25/15/cpu_c.parquet", "SELECT 3 AS id, TIMESTAMP '2026-12-25 15:30:00' AS time"},
	}
	counted := 0
	onDeleteCountQuery = func(n int) { counted += n }
	t.Cleanup(func() { onDeleteCountQuery = nil })
	got, _, code, out, _ := ctDelete(t, timedFiles, "time >= '2026-12-25 00:00:00' AND time < current_timestamp", ctMode{name: "window", chunk: 64}, nil)
	if code != 200 || fmt.Sprint(got) != "[2 3]" || counted != 1 {
		t.Fatalf("window: %d %+v left %v, counted %d files; want [2 3] and 1 file", code, out, got, counted)
	}
}

// The forms: a qualified x.current_timestamp is left alone; the
// measurement-qualified one is the column whatever the files hold, and on a
// measurement without it binds nothing (it never reads as the time, and
// never as a NULL that `IS NULL` would match on every row).
func TestDeleteTimeKeywordQualifiedForms(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	lacking := ctMixed[1:]
	for _, where := range []string{"cpu.current_timestamp IS NULL", "time < cpu.current_timestamp", `time < "cpu"."current_timestamp"`, "time < x.current_timestamp", "x.current_timestamp IS NULL"} {
		for _, m := range ctModes {
			got, _, code, out, _ := ctDelete(t, lacking, where, m, nil)
			if code != 200 || fmt.Sprint(got) != "[4 5 6]" {
				t.Errorf("%s [%s]: %d %+v left %v, want every row", where, m.name, code, out, got)
			}
		}
	}
}

func TestFindAndApplyTimeKeywords(t *testing.T) {
	present := map[string]timeKeywordVerdict{"current_timestamp": {present: true, typ: "TIMESTAMPTZ"}}
	absent := map[string]timeKeywordVerdict{}
	col := `COALESCE(read_parquet."current_timestamp", CAST(NULL AS TIMESTAMPTZ))`
	lit := "TIMESTAMPTZ '2026-12-25 00:00:00+00'"
	for in, want := range map[string][2]string{ // in -> {present, absent}
		"time < current_timestamp":                {"time < " + col, "time < " + lit},
		`time < "current_timestamp"`:              {"time < " + col, "time < " + lit},
		`time < "CURRENT_TIMESTAMP"`:              {"time < " + col, "time < " + lit},
		"time < read_parquet.current_timestamp":   {"time < " + col, "time < read_parquet.current_timestamp"},
		`time < read_parquet."current_timestamp"`: {"time < " + col, "time < read_parquet.current_timestamp"},
		"time < x.current_timestamp":              {"time < x.current_timestamp", "time < x.current_timestamp"},
		"time < a.read_parquet.current_timestamp": {"time < a.read_parquet.current_timestamp", "time < a.read_parquet.current_timestamp"},
		"current_timestamp.f = 1":                 {"current_timestamp.f = 1", "current_timestamp.f = 1"},
		"time < current_timestamp()":              {"time < current_timestamp()", "time < current_timestamp()"},
		"msg = 'current_timestamp'":               {"msg = 'current_timestamp'", "msg = 'current_timestamp'"},
		"current_timestamp_col = 1":               {"current_timestamp_col = 1", "current_timestamp_col = 1"},
		"current_localtimestamp = 1":              {"current_localtimestamp = 1", "current_localtimestamp = 1"},
	} {
		if got := applyTimeKeywords(in, present, ctNow, false); got != want[0] {
			t.Errorf("present %q = %q, want %q", in, got, want[0])
		}
		if got := applyTimeKeywords(in, absent, ctNow, false); got != want[1] {
			t.Errorf("absent %q = %q, want %q", in, got, want[1])
		}
	}
	if got := applyTimeKeywords("time < current_timestamp AND d = current_date", absent, ctNow, true); got != "time < now() AND d = DATE '2026-12-25'" {
		t.Errorf("window = %q", got)
	}
	// The measurement qualifier becomes read_parquet in front of a keyword
	// only.
	for in, want := range map[string]string{
		"cpu.current_timestamp < now()": "read_parquet.current_timestamp < now()",
		`"cpu".CURRENT_DATE = 1`:        "read_parquet.CURRENT_DATE = 1",
		"cpu.host = 'a'":                "host = 'a'",
		"cpu.current_localtime = 1":     "current_localtime = 1",
	} {
		if got := unqualifyMeasurement(in, "cpu"); got != want {
			t.Errorf("unqualify(%q) = %q, want %q", in, got, want)
		}
	}
	// The emitted spellings pass the WHERE validator, which a record is
	// checked against again where it is replayed.
	h := &DeleteHandler{}
	for _, w := range []string{"time < " + col + " OR host = 'b'", "time < read_parquet.current_timestamp", "time < " + strings.Replace(col, "TIMESTAMPTZ", "DECIMAL(18,3)", 1)} {
		if _, _, err := h.validateWhereClause(w); err != nil {
			t.Errorf("validateWhereClause(%q): %v", w, err)
		}
	}
}

// Bare current_localtimestamp and current_localtime are not keywords (a
// Binder Error unless a column exists): never pinned. Their call forms are.
func TestPinDeleteTimeLeavesBareKeywordsToTheDecision(t *testing.T) {
	for in, want := range map[string]string{
		"t > current_localtimestamp":    "t > current_localtimestamp",
		"t > current_localtime":         "t > current_localtime",
		"t > current_timestamp":         "t > current_timestamp",
		"t > localtime":                 "t > localtime",
		"t > x.now()":                   "t > x.now()",
		"t > current_localtime()":       "t > TIME '00:00:00'",
		"t > current_timestamp()":       "t > TIMESTAMPTZ '2026-12-25 00:00:00+00'",
		"t > read_parquet.current_date": "t > read_parquet.current_date",
	} {
		if got, err := pinDeleteTime(in, ctNow); err != nil || got != want {
			t.Errorf("pin(%q) = %q, %v; want %q", in, got, err, want)
		}
	}
}

// fakeFieldSchema is the registry's anchor as a DELETE reads it.
type fakeFieldSchema struct {
	fields   []fieldschema.Field
	complete bool
	err      error
	reads    int
}

func (f *fakeFieldSchema) FreshFields(context.Context, string, string) ([]fieldschema.Field, bool, error) {
	f.reads++
	return f.fields, f.complete, f.err
}

// The refusals: the DELETE is not run when the columns cannot all be read.
func TestDeleteTimeKeywordRefusals(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	body := windowBody("time < current_timestamp")
	untouched := func(r *coldDeleteRig) {
		t.Helper()
		if got := ctIDs(t, r, "db/cpu/2026"); fmt.Sprint(got) != "[1 2 3 4 5 6]" {
			t.Fatalf("rows changed: %v", got)
		}
	}
	// allow_unreachable: files left unread could hold the column.
	r := windowRig(t)
	writeCT(t, r, ctMixed)
	if code, out := r.delete(strings.Replace(body, `"confirm":true`, `"confirm":true,"allow_unreachable":true`, 1)); code != 400 || !strings.Contains(out.Error, "allow_unreachable") {
		t.Fatalf("allow_unreachable: %d %+v", code, out)
	}
	untouched(r)
	// A footer that cannot be read, anywhere in the measurement (no anchor).
	r = windowRig(t)
	writeCT(t, r, ctMixed)
	corrupt(t, r.root, "db/cpu/2020/01/01/00/cpu_bad.parquet")
	if code, out := r.delete(windowBody("time >= '2026-03-10 12:00:00' AND time < current_timestamp")); code != 503 || !strings.Contains(out.Error, "could not be decided") {
		t.Fatalf("bad footer: %d %+v", code, out)
	}
	untouched(r)
	// The same under a complete anchor: the anchor never proves a column
	// absent, so every footer is still read.
	r = windowRig(t)
	writeCT(t, r, ctMixed)
	corrupt(t, r.root, "db/cpu/2020/01/01/00/cpu_bad.parquet")
	r.h.SetFieldSchema(&fakeFieldSchema{complete: true, fields: []fieldschema.Field{{Name: "time", Type: "TIMESTAMP"}}})
	if code, out := r.delete(windowBody("time >= '2026-03-10 12:00:00' AND time < current_timestamp")); code != 503 {
		t.Fatalf("complete anchor, corrupt file outside the range: %d %+v", code, out)
	}
	untouched(r)
	// An anchor that cannot be read.
	r = windowRig(t)
	writeCT(t, r, ctMixed)
	r.h.SetFieldSchema(&fakeFieldSchema{err: errors.New("bucket down")})
	if code, out := r.delete(body); code != 503 || !strings.Contains(out.Error, "bucket down") {
		t.Fatalf("anchor: %d %+v", code, out)
	}
	untouched(r)
	// Cold storage that cannot be listed.
	r = windowRig(t)
	writeCT(t, r, ctMixed)
	r.tier.backend = nil
	if code, out := r.delete(body); code != 503 {
		t.Fatalf("cold unusable: %d %+v", code, out)
	}
	untouched(r)
	// A column whose type cannot be written into the clause.
	r = windowRig(t)
	writeCT(t, r, []ctFile{{ctHour + "cpu_a.parquet", "SELECT 1 AS id, TIMESTAMP '2026-03-10 12:45:00' AS time, {'x': 1} AS current_timestamp"}})
	if code, out := r.delete(body); code != 400 || !strings.Contains(out.Error, "cannot be written") {
		t.Fatalf("struct column: %d %+v", code, out)
	}
	// Takeover with files this node lacks and allow_unreachable, and no
	// anchor to settle it: refused before anything is recorded.
	r = windowRig(t)
	writeCT(t, r, ctMixed)
	var events []string
	r.h.SetCoordinator(&recordingCoordinator{active: true, events: &events, missing: []string{"db/cpu/2026/03/10/12/x.parquet"}})
	r.h.SetFlusher(&recordingFlusher{events: &events})
	if code, _ := r.delete(strings.Replace(body, `"confirm":true`, `"confirm":true,"allow_unreachable":true`, 1)); code != 400 || strings.Contains(strings.Join(events, "|"), "record") {
		t.Fatalf("unreachable + allow: %d %v", code, events)
	}
	// Without allow_unreachable they refuse as before (503, unreachable).
	if code, out := r.delete(body); code != 503 || len(out.UnreachableFiles) != 1 {
		t.Fatalf("unreachable: %d %+v", code, out)
	}
	untouched(r)
	// Peers that could not flush: refused with or without the flag.
	r = windowRig(t)
	writeCT(t, r, ctMixed)
	r.h.SetCoordinator(&ctPeerCoordinator{unflushed: []string{"node-2"}})
	if code, out := r.delete(body); code != 503 || len(out.UnflushedNodes) != 1 {
		t.Fatalf("unflushed: %d %+v", code, out)
	}
	if code, _ := r.delete(strings.Replace(body, `"confirm":true`, `"confirm":true,"allow_unreachable":true`, 1)); code != 400 {
		t.Fatalf("unflushed + allow: %d", code)
	}
	untouched(r)
}

// ctPeerCoordinator is a shared-storage primary whose peers cannot flush.
type ctPeerCoordinator struct {
	rewriteManifestCoordinator
	unflushed []string
}

func (c *ctPeerCoordinator) PeerFlushActive() bool { return true }
func (c *ctPeerCoordinator) FlushPeersForDelete(context.Context, string, string) ([]string, error) {
	return c.unflushed, nil
}

// The anchor is part of the columns: a column it lists that no file in the
// range holds is still the column (NULL everywhere), as a query through Arc
// reads it with the anchor in front. Read fresh, on every DELETE.
func TestDeleteTimeKeywordAnchorColumn(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	lacking := ctMixed[1:]
	fs := &fakeFieldSchema{complete: true, fields: []fieldschema.Field{{Name: "Current_Timestamp", Type: "TIMESTAMP WITH TIME ZONE"}}}
	got, _, code, out, _ := ctDelete(t, lacking, "time < current_timestamp OR host = 'b'", ctMode{name: "anchor", chunk: 64}, func(r *coldDeleteRig) { r.h.SetFieldSchema(fs) })
	if code != 200 || fmt.Sprint(got) != "[4]" || fs.reads != 1 {
		t.Fatalf("anchor column: %d %+v left %v reads %d, want [4] and one read", code, out, got, fs.reads)
	}
	// No keyword: the anchor is not read.
	fs.reads = 0
	_, _, _, _, _ = ctDelete(t, lacking, "host = 'b'", ctMode{name: "plain", chunk: 64}, func(r *coldDeleteRig) { r.h.SetFieldSchema(fs) })
	if fs.reads != 0 {
		t.Fatalf("a DELETE without a keyword read the anchor %d times", fs.reads)
	}
}

// Cold storage: a cold file's column decides the keyword for the hot files,
// and a cold file without the column is counted with it as NULL (deleted
// when every row matches).
func TestDeleteTimeKeywordColdTier(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	r := windowRig(t)
	writeCT(t, r, ctMixed[1:]) // hot: no column
	cold := func(key, sel string) {
		full := filepath.Join(r.coldRoot, key)
		if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
			t.Fatal(err)
		}
		if _, err := r.db.DB().Exec(fmt.Sprintf("COPY (%s) TO '%s' (FORMAT PARQUET)", sel, full)); err != nil {
			t.Fatal(err)
		}
	}
	cold("db/cpu/2026/03/09/10/cold_a.parquet", "SELECT 7 AS id, TIMESTAMP '2026-03-09 10:00:00' AS time, 'a' AS host, TIMESTAMPTZ '2000-01-01 00:00:00+00' AS current_timestamp")
	cold("db/cpu/2026/03/09/11/cold_b.parquet", "SELECT 8 AS id, TIMESTAMP '2026-03-09 11:00:00' AS time, 'b' AS host")
	code, out := r.delete(windowBody("time < current_timestamp OR host = 'b'"))
	if code != 200 || out.DeletedCount != 3 {
		t.Fatalf("cold: %d %+v, want hosts b deleted (5, 6, cold 8) and nothing by the clock", code, out)
	}
	if got := ctIDs(t, r, "db/cpu"); fmt.Sprint(got) != "[4]" {
		t.Fatalf("hot left %v, want [4]", got)
	}
	if !r.coldExists("db/cpu/2026/03/09/10/cold_a.parquet") || r.coldExists("db/cpu/2026/03/09/11/cold_b.parquet") {
		t.Fatal("cold files: want cold_a kept (its column is 2000) and cold_b deleted (host b)")
	}
}

// bindKeywordColumns NULLs only Arc's spelling, only for a column the read
// lacks, and reads no footer for a clause without it.
func TestBindKeywordColumns(t *testing.T) {
	r := windowRig(t)
	writeCT(t, r, ctMixed)
	ctx := context.Background()
	src := func(key string) string {
		return sqlutil.ReadParquet(sqlutil.QuoteStringLiteral(filepath.Join(r.root, key)))
	}
	col := keywordColumnSpelling("current_timestamp", "TIMESTAMPTZ")
	if got, err := bindKeywordColumns(ctx, r.db.DB(), src(ctMixed[1].key), "time < "+col+" OR host = 'b'"); err != nil || got != "time < COALESCE(NULL, CAST(NULL AS TIMESTAMPTZ)) OR host = 'b'" {
		t.Fatalf("lacking: %q %v", got, err)
	}
	if got, err := bindKeywordColumns(ctx, r.db.DB(), src(ctMixed[0].key), "time < "+col); err != nil || got != "time < "+col {
		t.Fatalf("having: %q %v", got, err)
	}
	for _, w := range []string{"time < read_parquet.current_timestamp", `COALESCE(read_parquet."host", CAST(NULL AS VARCHAR)) = 'a'`, "msg = '" + strings.ReplaceAll(col, "'", "''") + "'"} {
		if got, err := bindKeywordColumns(ctx, r.db.DB(), src(ctMixed[1].key), w); err != nil || got != w {
			t.Fatalf("%q: %q %v, want unchanged", w, got, err)
		}
	}
	// A source that cannot be read is an error, never "no column".
	if _, err := bindKeywordColumns(ctx, r.db.DB(), src("db/cpu/none.parquet"), "time < "+col); err == nil {
		t.Fatal("an unreadable source bound")
	}
}

func TestUnionTypeOfAKeywordColumn(t *testing.T) {
	r := windowRig(t)
	conn, err := r.db.DB().Conn(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for in, want := range map[string]string{
		"TIMESTAMP WITH TIME ZONE":           "TIMESTAMPTZ",
		"BIGINT|DOUBLE":                      "DOUBLE",
		"TIMESTAMP|TIMESTAMP WITH TIME ZONE": "TIMESTAMPTZ",
		"DECIMAL(18,3)":                      "DECIMAL(18,3)",
	} {
		got, err := unionType(context.Background(), conn, strings.Split(in, "|"))
		if err != nil || got != want {
			t.Errorf("unionType(%s) = %q, %v; want %s", in, got, err, want)
		}
	}
	for _, in := range []string{"STRUCT(x INTEGER)", "NESTED()", "BIGINT|VARCHAR", "TIMESTAMP|VARCHAR", "VARCHAR|BLOB"} {
		if _, err := unionType(context.Background(), conn, strings.Split(in, "|")); err == nil {
			t.Errorf("%s was accepted", in)
		}
	}
}

// The validator's probes (val-prct), kept as regressions.
//
// D: two files with a current_timestamp column (far past) and two without,
// counted two files at a time. One statement binds the column (NULL where
// absent): `time < current_timestamp` matches nothing. Main deleted the two
// rows of the chunk without the column.
func TestDeleteTimeKeywordProbeChunkedCount(t *testing.T) {
	for _, chunk := range []int{64, 2} {
		r := windowRig(t)
		r.h.config.TimePruning = false
		old := deleteScanChunk
		deleteScanChunk = chunk
		for _, f := range []struct {
			key string
			has bool
		}{{"cpu_a1", true}, {"cpu_a2", true}, {"cpu_b1", false}, {"cpu_b2", false}} {
			col := ""
			if f.has {
				col = ", TIMESTAMPTZ '2000-01-01 00:00:00+00' AS current_timestamp"
			}
			writeCT(t, r, []ctFile{{ctHour + f.key + ".parquet", "SELECT TIMESTAMP '2026-03-10 12:45:00' AS time, 'a' AS host" + col}})
		}
		code, out := r.delete(`{"database":"db","measurement":"cpu","where":"time < current_timestamp","confirm":true}`)
		deleteScanChunk = old
		if code != 200 || out.DeletedCount != 0 {
			t.Fatalf("chunk %d: %d deleted %d %v, want 0", chunk, code, out.DeletedCount, out.FilesProcessed)
		}
	}
}

// E: the per-file recount, at the default chunk size and with no takeover.
// File B lacks the column: `time < current_timestamp OR host = 'b'` is
// `host = 'b'` there. Main deleted both of B's rows.
func TestDeleteTimeKeywordProbePerFileRecount(t *testing.T) {
	r := windowRig(t)
	r.h.config.TimePruning = false
	writeCT(t, r, []ctFile{
		{ctHour + "cpu_a.parquet", "SELECT 1 AS id, TIMESTAMP '2026-03-10 12:45:00' AS time, 'a' AS host, TIMESTAMPTZ '2000-01-01 00:00:00+00' AS current_timestamp"},
		{ctHour + "cpu_b.parquet", "SELECT * FROM (VALUES (2, TIMESTAMP '2026-03-10 12:45:00', 'a'), (3, TIMESTAMP '2026-03-10 12:45:00', 'b')) v(id, time, host)"},
	})
	code, out := r.delete(`{"database":"db","measurement":"cpu","where":"time < current_timestamp OR host = 'b'","confirm":true}`)
	if code != 200 || out.DeletedCount != 1 {
		t.Fatalf("%d deleted %d, want 1", code, out.DeletedCount)
	}
	if got := ctIDs(t, r, "db/cpu"); fmt.Sprint(got) != "[1 2]" {
		t.Fatalf("left %v, want [1 2]", got)
	}
}

// F: a record replayed onto a file without the column. The record holds
// the column spelling; the file gets the column as NULL, never the replaying
// node's clock, and the record is not skipped as unbindable.
func TestDeleteTimeKeywordProbeReplay(t *testing.T) {
	r := windowRig(t)
	writeCT(t, r, ctMixed[1:2])
	col := keywordColumnSpelling("current_timestamp", "TIMESTAMPTZ")
	ctx := context.Background()
	for where, want := range map[string][2]int64{ // matched, left
		"time < " + col:                       {0, 2},
		"time < " + col + " OR host = 'b'":    {1, 1},
		col + " IS NULL":                      {2, 0},
		"NOT (time < " + col + ")":            {0, 2},
		col + " + INTERVAL 1 HOUR > time":     {0, 2},
		"COALESCE(" + col + ", now()) > time": {2, 0},
	} {
		res, err := r.h.RewriteForRecords(ctx, ctMixed[1].key, []string{where})
		if err != nil || res.Matched != want[0] || res.Left != want[1] {
			t.Errorf("%s: %+v %v, want matched %d left %d", where, res, err, want[0], want[1])
		}
	}
}

// A dry run previews what the DELETE removes: the same decision, without
// a flush or a record.
func TestDeleteTimeKeywordDryRunPreviewsTheDelete(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	for _, where := range []string{"time < current_timestamp", "time < current_timestamp OR host = 'b'", "current_timestamp IS NULL"} {
		for _, chunk := range []int{64, 1} {
			r := windowRig(t)
			old := deleteScanChunk
			deleteScanChunk = chunk
			writeCT(t, r, ctMixed)
			var events []string
			r.h.SetCoordinator(&ctGateCoordinator{recordingCoordinator: recordingCoordinator{active: true, events: &events}})
			r.h.SetFlusher(&recordingFlusher{events: &events})
			code, dry := r.delete(strings.Replace(windowBody(where), `"confirm":true`, `"dry_run":true`, 1))
			if len(events) != 0 {
				t.Fatalf("%s: the dry run flushed or recorded: %v", where, events)
			}
			code2, real := r.delete(windowBody(where))
			deleteScanChunk = old
			if code != 200 || code2 != 200 || dry.DeletedCount != real.DeletedCount {
				t.Errorf("%s [chunk %d]: dry run %d %d, delete %d %d", where, chunk, code, dry.DeletedCount, code2, real.DeletedCount)
			}
		}
	}
}

// The real registry: a column its stored anchor lists is a column, read on
// every DELETE whatever RefreshTTL says.
func TestDeleteTimeKeywordWithTheRegistry(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	r := windowRig(t)
	reg := fieldschema.New(r.backend, r.db.DB(), fieldschema.Options{Enabled: true, LocalDir: t.TempDir(), RefreshTTL: time.Hour}, zerolog.Nop())
	r.h.SetFieldSchema(reg)
	writeCT(t, r, ctMixed[1:])
	// No anchor yet: every footer is read; no column, so the instant.
	if code, out := r.delete(windowBody("time < current_timestamp AND host = 'a'")); code != 200 || out.DeletedCount != 1 {
		t.Fatalf("no anchor: %d %+v", code, out)
	}
	// Another node publishes an anchor with the column (complete). Read now.
	schema := arrow.NewSchema([]arrow.Field{{Name: "time", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true}, {Name: "current_timestamp", Type: &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, Nullable: true}}, nil)
	data, err := fieldschema.EncodeAnchorComplete(schema, true)
	if err != nil {
		t.Fatal(err)
	}
	if err := r.backend.Write(context.Background(), fieldschema.AnchorKey("db", "cpu"), data); err != nil {
		t.Fatal(err)
	}
	if code, out := r.delete(windowBody("time < current_timestamp OR host = 'b'")); code != 200 || out.DeletedCount != 2 {
		t.Fatalf("anchor with the column: %d %+v, want hosts b only (5, 6)", code, out)
	}
}

// Bare current_localtimestamp is not a keyword: with stream takeover it is
// left to DuckDB, which binds the column (it was pinned before).
func TestDeleteCurrentLocaltimestampIsAColumnUnderTakeover(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	files := []ctFile{{ctHour + "cpu_a.parquet", "SELECT * FROM (VALUES (1, TIMESTAMP '2026-03-10 12:45:00', TIMESTAMP '2000-01-01 00:00:00'), (2, TIMESTAMP '2026-03-10 12:46:00', TIMESTAMP '2100-01-01 00:00:00')) v(id, time, current_localtimestamp)"}}
	for _, m := range []ctMode{{name: "takeover", chunk: 64, takeover: true}, {name: "plain", chunk: 64}} {
		got, want, code, out, rec := ctDelete(t, files, "time < current_localtimestamp", m, nil)
		if code != 200 || fmt.Sprint(got) != "[1]" || fmt.Sprint(want) != "[1]" {
			t.Errorf("[%s]: %d %+v left %v (one statement %v), want [1]; recorded %q", m.name, code, out, got, want, rec)
		}
	}
}
