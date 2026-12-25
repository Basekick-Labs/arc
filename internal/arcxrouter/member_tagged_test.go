// arcX gl-1 end-to-end: an unordered grouped LIMIT / OFFSET is built into engine SQL,
// EXECUTED by the real engine, and verified by membership against DuckDB — and a
// tampered result (a wrong cell, a repeated key, a short count) must not pass.

//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	"github.com/basekick-labs/arc/internal/arcxengine"
)

type memberEnv struct {
	deps Deps
	file string
}

func memberFixture(t *testing.T) memberEnv {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	base := t.TempDir()
	dir := filepath.Join(base, "clickbench", "hits", "2026", "02", "03", "10")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "a.parquet")
	// ~3,000 (UserID, SearchPhrase) groups; NULLs in both keys; '' phrases.
	if _, err := db.Exec(`COPY (SELECT TIMESTAMPTZ '2026-02-03 10:00:00+00' + to_seconds(r % 3600) AS time,
		CASE WHEN r % 89 = 0 THEN NULL ELSE (r * 7919 % 600)::BIGINT * 1000003 END AS UserID,
		CASE WHEN r % 61 = 0 THEN NULL ELSE ['', 'a', 'b', 'B', 'é', 'zz', 'x y'][1 + (r * 31 % 7)] END AS SearchPhrase,
		(r % 1000)::BIGINT AS v
		FROM range(30000) t(r)) TO '` + file + `' (FORMAT parquet, ROW_GROUP_SIZE 4096)`); err != nil {
		t.Fatal(err)
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "clickbench", "hits")
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	return memberEnv{deps: deps, file: file}
}

// run routes q, executes the engine SQL, and returns the decision (with its membership
// base) and arcx's record.
func (e memberEnv) run(t *testing.T, q string) (Decision, arrow.Record) {
	t.Helper()
	d := Decide(q, "clickbench", e.deps)
	if !d.Eligible || !isUnorderedLimit(d) {
		t.Fatalf("should route as an unordered LIMIT: %s", q)
	}
	plan, ok := e.deps.planEngine(context.Background(), d)
	member := memberSQLFor(d, plan)
	if !ok || member == "" {
		t.Fatalf("planEngine: ok=%t memberSQL=%q", ok, member)
	}
	if strings.Contains(member, "LIMIT") || strings.Contains(member, "OFFSET") ||
		!strings.Contains(member, "union_by_name=true") || !strings.Contains(member, plan.pathArray) {
		t.Fatalf("membership base must read the engine's files, every group, with union_by_name: %s", member)
	}
	d.memberSQL = member
	rec, err := arcxengine.Query(plan.sql, d.Ctx)
	if err != nil {
		t.Fatalf("engine did not serve (%v): %s", err, plan.sql)
	}
	return d, rec
}

func (e memberEnv) verify(t *testing.T, q string, d Decision, rec arrow.Record) string {
	t.Helper()
	e.deps.ConvertedSQL = strings.Replace(q, "FROM hits", "FROM read_parquet('"+e.file+"')", 1)
	diff, err := e.deps.compareToOracle(context.Background(), d, rec)
	if err != nil {
		t.Fatalf("oracle: %v\n%s", err, q)
	}
	return diff
}

func TestUnorderedLimitMembershipEndToEnd(t *testing.T) {
	e := memberFixture(t)
	for _, q := range []string{
		"SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase LIMIT 10", // Q18
		"SELECT UserID, SearchPhrase, COUNT(*) AS c, sum(v) FROM hits GROUP BY 1, 2 LIMIT 3 OFFSET 5",
		"SELECT SearchPhrase, count(*) AS c FROM hits GROUP BY SearchPhrase LIMIT 50", // every group, NULL included
		"SELECT SearchPhrase, max(v) AS m FROM hits GROUP BY SearchPhrase OFFSET 2",
		"SELECT UserID, count(*) AS c FROM hits WHERE v > 500 GROUP BY UserID HAVING count(*) > 20 LIMIT 7",
		"SELECT date_trunc('minute', time) AS t, count(*) AS c FROM hits GROUP BY 1 LIMIT 6",
		"SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY 1, 2 LIMIT 5 OFFSET 100000",               // past every group
		"SELECT UserID, SearchPhrase, COUNT(*) FROM hits WHERE v < 0 GROUP BY UserID, SearchPhrase LIMIT 5", // empty
	} {
		d, rec := e.run(t, q)
		diff := e.verify(t, q, d, rec)
		rec.Release()
		if diff != "" {
			t.Fatalf("membership failed: %q\n%s", diff, q)
		}
	}
}

// rebuild returns a copy of rec with its rows taken from idx and, optionally, one
// Int64 cell of column col bumped by one (a wrong aggregate).
func rebuild(t *testing.T, rec arrow.Record, idx []int, bumpCol, bumpRow int) arrow.Record {
	t.Helper()
	cols := make([]arrow.Array, rec.NumCols())
	for c := range cols {
		parts := make([]arrow.Array, 0, len(idx))
		for _, i := range idx {
			parts = append(parts, array.NewSlice(rec.Column(c), int64(i), int64(i+1)))
		}
		cat, err := array.Concatenate(parts, memory.DefaultAllocator)
		for _, p := range parts {
			p.Release()
		}
		if err != nil {
			t.Fatal(err)
		}
		if c == bumpCol {
			src := cat.(*array.Int64)
			b := array.NewInt64Builder(memory.DefaultAllocator)
			for r := 0; r < src.Len(); r++ {
				if src.IsNull(r) && r != bumpRow {
					b.AppendNull()
					continue
				}
				v := src.Value(r)
				if r == bumpRow {
					v++
				}
				b.Append(v)
			}
			cat.Release()
			cat = b.NewArray()
			b.Release()
		}
		cols[c] = cat
	}
	out := array.NewRecord(rec.Schema(), cols, int64(len(idx)))
	for _, c := range cols {
		c.Release()
	}
	return out
}

func TestUnorderedLimitMembershipCatchesWrongAnswers(t *testing.T) {
	e := memberFixture(t)
	q := "SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase LIMIT 10"
	d, rec := e.run(t, q)
	defer rec.Release()
	all := []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 9}

	wrongCell := rebuild(t, rec, all, 2, 4)
	if diff := e.verify(t, q, d, wrongCell); !strings.HasPrefix(diff, "unordered LIMIT membership: ") {
		t.Fatalf("a wrong count must be a membership mismatch, got %q", diff)
	}
	wrongCell.Release()

	dup := rebuild(t, rec, []int{0, 1, 2, 3, 4, 5, 6, 7, 8, 0}, -1, -1)
	if diff := e.verify(t, q, d, dup); !strings.HasPrefix(diff, "unordered LIMIT membership: ") {
		t.Fatalf("a repeated key must be a membership mismatch, got %q", diff)
	}
	dup.Release()

	short := rebuild(t, rec, all[:9], -1, -1)
	if diff := e.verify(t, q, d, short); !strings.Contains(diff, "arcx returned 9 groups, DuckDB 10") {
		t.Fatalf("a short answer must be a count mismatch, got %q", diff)
	}
	short.Release()

	// A key that is no group at all ("every group is real"): UserIDs are multiples of
	// 1000003 in the fixture, so +1 exists nowhere. Pick a row whose UserID is not NULL.
	row := -1
	for i := 0; i < int(rec.NumRows()); i++ {
		if !rec.Column(0).IsNull(i) {
			row = i
			break
		}
	}
	ghost := rebuild(t, rec, all, 0, row)
	if diff := e.verify(t, q, d, ghost); !strings.HasPrefix(diff, "unordered LIMIT membership: ") {
		t.Fatalf("a key that is no group must be a membership mismatch, got %q", diff)
	}
	ghost.Release()
}

// Above memberVerifyMaxKeys a stride sample of rows is verified (arcx's and DuckDB's),
// the full count and every key's uniqueness are still checked, and a clean result is a
// skip_cap: a wrong cell on a sampled row, a short answer or a repeated key is caught.
func TestUnorderedLimitMembershipAboveTheKeyCap(t *testing.T) {
	e := memberFixture(t)
	q := "SELECT UserID, SearchPhrase, COUNT(*) FROM hits GROUP BY UserID, SearchPhrase LIMIT 2000"
	d, rec := e.run(t, q)
	defer rec.Release()
	n := int(rec.NumRows())
	if n <= memberVerifyMaxKeys {
		t.Fatalf("fixture too small: %d rows", n)
	}
	if diff := e.verify(t, q, d, rec); !strings.HasPrefix(diff, skipCapPrefix) || !strings.Contains(diff, "stride sample") {
		t.Fatalf("a correct large window is verified on a sample: a skip_cap, never a match; got %q", diff)
	}
	idx := make([]int, n)
	for i := range idx {
		idx[i] = i
	}
	// A wrong cell on a sampled row (stride sampling picks row 0 first).
	wrong := rebuild(t, rec, idx, 2, 0)
	if diff := e.verify(t, q, d, wrong); !strings.HasPrefix(diff, "unordered LIMIT membership: ") {
		t.Fatalf("a wrong cell among the verified rows must mismatch, got %q", diff)
	}
	wrong.Release()
	short := rebuild(t, rec, idx[:n-1], -1, -1)
	if diff := e.verify(t, q, d, short); !strings.Contains(diff, "arcx returned") {
		t.Fatalf("a short large answer must be a count mismatch, got %q", diff)
	}
	short.Release()
	// A repeated key far from the sample still alarms: uniqueness is checked over every
	// row. Row n-1 duplicates row 1 (the count is unchanged).
	dupIdx := append(append([]int{}, idx[:n-1]...), 1)
	dup := rebuild(t, rec, dupIdx, -1, -1)
	if diff := e.verify(t, q, d, dup); !strings.Contains(diff, "repeats") {
		t.Fatalf("a repeated key outside the sample must mismatch, got %q", diff)
	}
	dup.Release()
}

// faultFixture: two files sharing a small key domain (7 SearchEngineID groups, each in
// both files) and a column a WHERE can filter on, so a router fault — a dropped WHERE, a
// missing file — changes the aggregates of the groups DuckDB picks.
func faultFixture(t *testing.T) (Deps, [2]string) {
	t.Helper()
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	base := t.TempDir()
	var files [2]string
	for i := range files {
		dir := filepath.Join(base, "clickbench", "hits", "2026", "02", "03", fmt.Sprintf("1%d", i))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		files[i] = filepath.Join(dir, "a.parquet")
		if _, err := db.Exec(fmt.Sprintf(`COPY (SELECT TIMESTAMPTZ '2026-02-03 1%d:00:00+00' + to_seconds(r %% 3600) AS time,
			(r %% 7)::SMALLINT AS SearchEngineID, ((r * 37 + %d) %% 1000)::BIGINT AS v
			FROM range(5000) t(r)) TO '%s' (FORMAT parquet)`, i, i*11, files[i])); err != nil {
			t.Fatal(err)
		}
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "clickbench", "hits")
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	return deps, files
}

// faultVerdict runs the engine SQL of `faulty` (a decision as a faulty router would
// build it) over `pathArray`, builds the membership base the same faulty way, and
// verifies against DuckDB running the USER's correct query over both files.
func faultVerdict(t *testing.T, deps Deps, files [2]string, faulty Decision, pathArray, userSQL string) string {
	t.Helper()
	engineSQL, ok := engineSQLFor(faulty, pathArray)
	if !ok {
		t.Fatalf("engineSQLFor declined: %+v", faulty)
	}
	rec, err := arcxengine.Query(engineSQL, faulty.Ctx)
	if err != nil {
		t.Fatalf("engine: %v\n%s", err, engineSQL)
	}
	defer rec.Release()
	faulty.memberSQL = memberSQLFor(faulty, enginePlan{sql: engineSQL, pathArray: pathArray})
	deps.ConvertedSQL = strings.Replace(userSQL, "FROM hits",
		"FROM read_parquet(['"+files[0]+"', '"+files[1]+"'], union_by_name=true)", 1)
	diff, err := deps.compareToOracle(context.Background(), faulty, rec)
	if err != nil {
		t.Fatalf("oracle: %v", err)
	}
	return diff
}

// Arc deep review H1, kept as a permanent negative test: the membership check must not
// re-check arcx only against arcx's own (router-built) input. A router that dropped the
// WHERE builds both the engine SQL and the membership base without it; DuckDB's own
// answer to the user's query must expose that — in the window case (LIMIT below the group
// count) and the full-set case (LIMIT above it) alike.
func TestMembershipCatchesARouterThatDropsTheWhere(t *testing.T) {
	deps, files := faultFixture(t)
	for _, limit := range []int{3, 30} {
		q := fmt.Sprintf("SELECT SearchEngineID, count(*) AS c, sum(v) AS s FROM hits WHERE v > 500 GROUP BY SearchEngineID LIMIT %d", limit)
		d := Decide(q, "clickbench", deps)
		if !d.Eligible || !isUnorderedLimit(d) || d.WhereText == "" {
			t.Fatalf("should route with a WHERE: %s", q)
		}
		plan, ok := deps.planEngine(context.Background(), d)
		if !ok {
			t.Fatal("planEngine declined")
		}
		// Sanity: the correct router verifies.
		if v := faultVerdict(t, deps, files, d, plan.pathArray, q); v != "" {
			t.Fatalf("LIMIT %d: the correct router must verify, got %q", limit, v)
		}
		faulty := d
		faulty.WhereText = ""
		v := faultVerdict(t, deps, files, faulty, plan.pathArray, q)
		if v == "" || strings.HasPrefix(v, skipPrefix) {
			t.Fatalf("LIMIT %d: a dropped WHERE must be a mismatch, got %q", limit, v)
		}
	}
}

// The same for a router that reads one file too few: the engine SQL and the membership
// base both miss it; DuckDB's own answer (over every file) must expose that.
func TestMembershipCatchesARouterThatDropsAFile(t *testing.T) {
	deps, files := faultFixture(t)
	oneFile := "[" + quotePath(files[0]) + "]"
	for _, limit := range []int{3, 30} {
		q := fmt.Sprintf("SELECT SearchEngineID, count(*) AS c FROM hits GROUP BY SearchEngineID LIMIT %d", limit)
		d := Decide(q, "clickbench", deps)
		if !d.Eligible || !isUnorderedLimit(d) {
			t.Fatalf("should route: %s", q)
		}
		plan, ok := deps.planEngine(context.Background(), d)
		if !ok || !strings.Contains(plan.pathArray, files[1]) {
			t.Fatalf("planEngine must list both files: %q", plan.pathArray)
		}
		if v := faultVerdict(t, deps, files, d, plan.pathArray, q); v != "" {
			t.Fatalf("LIMIT %d: the correct router must verify, got %q", limit, v)
		}
		v := faultVerdict(t, deps, files, d, oneFile, q)
		if v == "" || strings.HasPrefix(v, skipPrefix) {
			t.Fatalf("LIMIT %d: a dropped file must be a mismatch, got %q", limit, v)
		}
	}
}
