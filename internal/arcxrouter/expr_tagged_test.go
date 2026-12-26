// arcX ex-1 end-to-end: the seven ClickBench shapes with computed group keys and
// computed aggregate arguments (Q19, Q28, Q30, Q35, Q36, Q40, Q43) are recognized,
// built into engine SQL, EXECUTED by the real engine and shadow-compared against
// DuckDB on the same parquet, with the official ClickBench column types.

//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/arcxengine"
	"github.com/basekick-labs/arc/internal/metrics"
)

func TestEx1ClickBenchCensusEligible(t *testing.T) {
	for _, c := range clickBenchEx1 {
		if got, _ := CensusClassify(c.sql, "clickbench"); got != "eligible" {
			t.Fatalf("Q%d census = %q, want eligible", c.q, got)
		}
	}
}

func ex1Decision(t *testing.T, q string) Decision {
	t.Helper()
	d := Decide(q, "clickbench", Deps{Mode: ModeShadow})
	if !d.Eligible {
		t.Fatalf("not routed: %s", q)
	}
	return d
}

// The engine SQL: computed keys and arguments re-emitted from their validated
// parts, GROUP BY / ORDER BY by position, and the shadow tie oracle's key suffix
// naming the computed keys by position too.
func TestEx1BuildEngineSQL(t *testing.T) {
	paths := "['/p.parquet']"
	where40 := " WHERE CounterID = 62 AND EventDate >= 15888 AND EventDate <= 15917 AND IsRefresh = 0"
	want := map[int]string{
		19: "SELECT UserID, (EventTime // 60) % 60 AS m, SearchPhrase, count(*) FROM read_parquet(['/p.parquet']) GROUP BY 1, 2, 3 ORDER BY 4 DESC NULLS LAST LIMIT 10",
		28: "SELECT CounterID, avg(strlen(URL)) AS l, count(*) AS c FROM read_parquet(['/p.parquet']) WHERE URL != '' GROUP BY 1 HAVING count(*) > 100000 ORDER BY 2 DESC NULLS LAST LIMIT 25",
		30: "SELECT " + strings.Join(q30Items(), ", ") + " FROM read_parquet(['/p.parquet'])",
		35: "SELECT 1, URL, count(*) AS c FROM read_parquet(['/p.parquet']) GROUP BY 1, 2 ORDER BY 3 DESC NULLS LAST LIMIT 10",
		36: "SELECT ClientIP, ClientIP - 1, ClientIP - 2, ClientIP - 3, count(*) AS c FROM read_parquet(['/p.parquet']) GROUP BY 1, 2, 3, 4 ORDER BY 5 DESC NULLS LAST LIMIT 10",
		40: "SELECT TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, URL AS Dst, count(*) AS PageViews FROM read_parquet(['/p.parquet'])" +
			where40 + " GROUP BY 1, 2, 3, 4, 5 ORDER BY 6 DESC NULLS LAST LIMIT 10 OFFSET 1000",
		43: "SELECT (EventTime // 60) * 60 AS M, count(*) AS PageViews FROM read_parquet(['/p.parquet'])" +
			where40 + " AND DontCountHits = 0 GROUP BY 1 ORDER BY 1 ASC NULLS LAST LIMIT 10 OFFSET 1000",
	}
	for _, c := range clickBenchEx1 {
		got, ok := engineSQLFor(ex1Decision(t, c.sql), paths)
		if !ok || got != want[c.q] {
			t.Errorf("Q%d\n got (%q, %t)\nwant %q", c.q, got, ok, want[c.q])
		}
	}
	d := ex1Decision(t, clickBenchEx1[5].sql) // Q40
	d.tieBreakOracle = true
	tie := "SELECT TraficSourceID, SearchEngineID, AdvEngineID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, URL AS Dst, count(*) AS PageViews FROM read_parquet(['/p.parquet'], union_by_name=true)" +
		where40 + " GROUP BY 1, 2, 3, 4, 5 ORDER BY 6 DESC NULLS LAST, 1 ASC NULLS LAST, 2 ASC NULLS LAST, 3 ASC NULLS LAST, 4 ASC NULLS LAST, 5 ASC NULLS LAST LIMIT 10 OFFSET 1000"
	if got, ok := buildGroupedSQL(d, paths); !ok || got != tie {
		t.Errorf("Q40 tie oracle\n got (%q, %t)\nwant %q", got, ok, tie)
	}
}

// Defense in depth: the builders re-validate what a hand-built Decision carries.
func TestEx1BuildRejects(t *testing.T) {
	paths := "['/p.parquet']"
	nine := []string{"a"}
	for i := 1; i <= 8; i++ {
		nine = append(nine, "x + "+string(rune('0'+i)))
	}
	nine = append(nine, "count(*)")
	for _, d := range []Decision{
		{AggItems: []string{"x + 1; DROP TABLE t", "count(*)"}},                                                                                         // unsafe key text
		{AggItems: []string{"x + 1", "count(*)"}, AggAliases: []string{"k; DROP", ""}},                                                                  // unsafe alias
		{AggItems: []string{"CASE WHEN a = 0 THEN r ELSE '' END", "count(*)"}},                                                                          // CASE without alias
		{AggItems: []string{"1 + x", "count(*)"}},                                                                                                       // lit + col as a key
		{AggItems: []string{"host", "count(*)"}, TagKeys: []string{"host"}, AggAliases: []string{"h", ""}},                                              // alias on a tag key
		{AggItems: []string{"host", "host", "count(*)"}, TagKeys: []string{"host"}, AggAliases: []string{"", "h", ""}},                                  // tag and aliased bare key on one column
		{AggItems: []string{"x + 1", "x + 1", "count(*)"}},                                                                                              // repeated expression key
		{AggItems: []string{"date_trunc('hour', time)", "x + 1", "count(*)"}, BucketUnit: "hour", BucketCol: "time"},                                    // bucket + expression key
		{AggItems: []string{"x + 1", "count(DISTINCT y)"}},                                                                                              // ex-1c
		{AggItems: []string{"h", "avg(x + 1)"}, TagKeys: []string{"h"}},                                                                                 // ex-1b argument
		{AggItems: nine, TagKeys: []string{"a"}},                                                                                                        // nine keys
		{AggItems: []string{"a", "b", "c", "d", "e", "count(*)"}, TagKeys: []string{"a", "b", "c", "d"}, AggAliases: []string{"", "", "", "", "E", ""}}, // five bare keys
	} {
		d.Shape = ShapeScanAggGrouped
		if got, ok := engineSQLFor(d, paths); ok {
			t.Errorf("must reject %+v, built %q", d, got)
		}
	}
	over := make([]string, maxScanAggItems+1)
	for i := range over {
		over[i] = "count(*)"
	}
	for _, d := range []Decision{
		{AggItems: over},
		{AggItems: []string{"avg(x + 1)"}},
		{AggItems: []string{"sum(x+1)"}},
	} {
		d.Shape = ShapeScanAgg
		if got, ok := engineSQLFor(d, paths); ok {
			t.Errorf("must reject %+v, built %q", d, got)
		}
	}
	// agg-stream lifted the materialized-expression cap: nine computed arguments build.
	nineSubs := []string{}
	for i := 1; i <= 9; i++ {
		nineSubs = append(nineSubs, "sum(x - "+string(rune('0'+i))+")")
	}
	if _, ok := engineSQLFor(Decision{Shape: ShapeScanAgg, AggItems: nineSubs}, paths); !ok {
		t.Error("nine computed arguments must build")
	}
	// ex-1c, ungrouped: a hand-built count(DISTINCT) beside a computed argument is refused.
	if got, ok := engineSQLFor(Decision{Shape: ShapeScanAgg, AggItems: []string{"sum(x - 1)", "count(DISTINCT y)"}}, paths); ok {
		t.Errorf("must reject an ungrouped count(DISTINCT) beside an expression, built %q", got)
	}
}

// ex1Fixture writes clickbench/hits/.../a.parquet sized so that every ClickBench
// window is non-empty: Q40/Q43's OFFSET 1000 lands past a thousand groups behind
// their filters, and Q40's cut falls inside a PageViews tie (so the tie
// verification runs). NULLs in every column, multi-byte URLs (strlen counts
// bytes), the SMALLINT ceiling in ResolutionWidth (Q30's ungrouped rewrite never
// raises), the INTEGER floor + 3 in ClientIP (Q36's `- 3` just fits), and
// negative EventTime values (`//` truncates toward zero).
func ex1Fixture(t *testing.T) (Deps, string) {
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
	if _, err := db.Exec(`COPY (
		SELECT TIMESTAMPTZ '2026-02-03 10:00:00+00' + to_seconds(r) AS time,
		       CASE WHEN r % 61 = 0 THEN NULL ELSE [1, -7, 4611686018427387904, 42, 99][1 + (r * 7) % 5] END::BIGINT AS UserID,
		       CASE WHEN r % 89 = 0 THEN NULL WHEN r % 97 = 0 THEN -(r * 13) ELSE 1380000000 + r * 37 END::BIGINT AS EventTime,
		       CASE WHEN r % 29 = 1 THEN NULL ELSE ['', 'a', 'b', 'ab', 'é'][1 + (r * 3) % 5] END AS SearchPhrase,
		       CASE WHEN r % 4 = 0 THEN 62 ELSE r % 9 END::INTEGER AS CounterID,
		       CASE WHEN r % 53 = 6 THEN NULL WHEN r % 17 = 0 THEN ''
		            ELSE 'http://e.com/' || ((r * 31) % 2500) || CASE WHEN r % 5 = 0 THEN '/😀' ELSE 'é' END END AS URL,
		       CASE WHEN r % 59 = 7 THEN NULL WHEN r % 101 = 0 THEN 32767 ELSE (r * 29) % 2000 END::SMALLINT AS ResolutionWidth,
		       CASE WHEN r % 41 = 3 THEN NULL ELSE [5, -5, -2147483645, 2147483647, 0, 77][1 + (r * 13) % 6] END::INTEGER AS ClientIP,
		       CASE WHEN r % 43 = 0 THEN NULL ELSE r % 5 - 1 END::SMALLINT AS TraficSourceID,
		       (r // 3 % 3)::SMALLINT AS SearchEngineID,
		       (r // 5 % 2)::SMALLINT AS AdvEngineID,
		       CASE WHEN r % 47 = 0 THEN NULL ELSE 'ref' || ((r * 11) % 40) END AS Referer,
		       (15888 + r % 40)::USMALLINT AS EventDate,
		       (CASE WHEN r % 7 = 0 THEN 1 ELSE 0 END)::SMALLINT AS IsRefresh,
		       (CASE WHEN r % 11 = 0 THEN 1 ELSE 0 END)::SMALLINT AS DontCountHits
		FROM range(20000) t(r)
		) TO '` + file + `' (FORMAT parquet, ROW_GROUP_SIZE 3000)`); err != nil {
		t.Fatal(err)
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "clickbench", "hits")
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	return deps, file
}

// runEx1 takes a query through Decide → planEngine → the engine, then compares the
// result to DuckDB's answer to the same query over the same file.
func runEx1(t *testing.T, deps Deps, file, q string) (diff string, rows int64) {
	t.Helper()
	ctx := context.Background()
	d := Decide(q, "clickbench", deps)
	if !d.Eligible {
		t.Fatalf("not routed: %s", q)
	}
	plan, ok := deps.planEngine(ctx, d)
	if !ok {
		t.Fatalf("planEngine declined: %s", q)
	}
	reader, err := arcxengine.QueryStream(plan.sql, d.Ctx)
	if err != nil {
		t.Fatalf("engine did not serve a routed ex-1 shape (%v):\n user %s\n engine %s", err, q, plan.sql)
	}
	rec, err := drainReaderToRecord(reader, ShadowMaxRows)
	reader.Release()
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	// gl-1: the membership base, as runShadowAsync builds it over the engine's files.
	d.memberSQL = memberSQLFor(d, plan)
	oracle := deps
	oracle.ConvertedSQL = strings.Replace(q, "FROM hits", "FROM read_parquet('"+file+"')", 1)
	diff, err = oracle.compareToOracle(ctx, d, rec)
	if err != nil {
		t.Fatalf("oracle: %v\n%s", err, q)
	}
	return diff, rec.NumRows()
}

// resSubs lists `SUM(ResolutionWidth - k)` for k = 1..n: distinct materialized
// arguments (subtraction is never DuckDB's ungrouped sum rewrite).
func resSubs(n int) string {
	parts := make([]string, 0, n)
	for k := 1; k <= n; k++ {
		parts = append(parts, "SUM(ResolutionWidth - "+strconv.Itoa(k)+")")
	}
	return strings.Join(parts, ", ")
}

func TestEx1EndToEnd(t *testing.T) {
	deps, file := ex1Fixture(t)
	type query struct {
		sql     string
		minRows int64 // the window must not be vacuous
		tie     bool  // a tie at the cut is expected: the verified tiediff is the pass
	}
	queries := []query{}
	for _, c := range clickBenchEx1 {
		q := query{sql: c.sql, minRows: 1}
		switch c.q {
		case 28:
			q.minRows = 0 // HAVING COUNT(*) > 100000: empty here; the variant below cuts
		case 19, 35, 40:
			q.tie = true
		}
		queries = append(queries, q)
	}
	queries = append(queries,
		// Q28 with a HAVING the fixture's groups straddle.
		query{"SELECT CounterID, AVG(STRLEN(URL)) AS l, COUNT(*) AS c FROM hits WHERE URL <> '' GROUP BY CounterID HAVING COUNT(*) > 1500 ORDER BY l DESC LIMIT 25", 5, false},
		// Q43 / Q40 resolved by alias and by position.
		query{"SELECT (EventTime // 60) * 60 AS M, COUNT(*) AS PageViews FROM hits WHERE CounterID = 62 GROUP BY M ORDER BY M DESC LIMIT 10 OFFSET 5", 10, false},
		query{"SELECT TraficSourceID, CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, COUNT(*) AS c FROM hits GROUP BY 1, 2 ORDER BY c DESC, Src LIMIT 7", 7, true},
		// Unordered computed keys (the multiset comparator), with NULL keys.
		query{"SELECT (EventTime // 60) % 60 AS m, COUNT(*) FROM hits GROUP BY m", 50, false},
		query{"SELECT ClientIP - 1 AS k, SearchPhrase, COUNT(*) AS c, SUM(ResolutionWidth - 1) FROM hits GROUP BY k, SearchPhrase", 20, false},
		// A zero divisor: NULL on DuckDB 1.5.6 and in arcx (the tech-lead policy).
		query{"SELECT (EventTime // 0) % 60 AS z, COUNT(*) FROM hits GROUP BY z", 1, false},
		// The constant key alone stays grouped; a constant beside a HAVING.
		query{"SELECT 1 AS one, COUNT(*) FROM hits GROUP BY one", 1, false},
		query{"SELECT 1, CounterID, COUNT(*) AS c FROM hits GROUP BY 1, 2 HAVING COUNT(*) > 100 ORDER BY 2", 5, false},
		// Computed arguments grouped (materialized, no rewrite) and over strlen.
		query{"SELECT CounterID, SUM(ResolutionWidth - 7), MIN(STRLEN(URL)), MAX(STRLEN(URL)), COUNT(STRLEN(URL)), SUM(STRLEN(URL)) FROM hits GROUP BY CounterID ORDER BY 1", 10, false},
		// Ungrouped: the rewrite (+), subtraction (materialized), strlen, a WHERE.
		query{"SELECT SUM(ResolutionWidth + 89), SUM(89 + ResolutionWidth), SUM(ResolutionWidth - 3), AVG(STRLEN(URL)), MAX(STRLEN(Referer)) FROM hits WHERE CounterID = 62", 1, false},
		// HAVING beside computed keys, and over a computed argument's alias (the HAVING
		// emits the item text, which the engine resolves structurally).
		query{"SELECT ClientIP - 1 AS k, COUNT(*) AS c FROM hits GROUP BY k HAVING COUNT(*) > 100 ORDER BY k", 3, false},
		query{"SELECT SearchPhrase, AVG(STRLEN(URL)) AS l FROM hits GROUP BY SearchPhrase HAVING l > 18 ORDER BY 1", 1, false},
		query{"SELECT (EventTime // 60) % 60 AS m, SUM(ResolutionWidth - 1) AS s FROM hits GROUP BY m HAVING s > 100 ORDER BY s DESC LIMIT 5", 5, false},
		// An aliased bare key ordered by its column, and an aggregate-expression ORDER BY.
		query{"SELECT URL AS Dst, COUNT(*) AS c FROM hits GROUP BY Dst ORDER BY URL LIMIT 10", 10, false},
		query{"SELECT SearchPhrase, AVG(STRLEN(URL)) FROM hits GROUP BY SearchPhrase ORDER BY AVG(STRLEN(URL)) DESC", 5, false},
		// gl-1: an unordered LIMIT over computed keys checks membership by value
		// (an integer and a CASE string key bind as themselves, never as a bucket).
		query{"SELECT ClientIP - 2 AS k, COUNT(*) FROM hits GROUP BY k LIMIT 3", 3, false},
		query{"SELECT CASE WHEN (SearchEngineID = 0 AND AdvEngineID = 0) THEN Referer ELSE '' END AS Src, COUNT(*) FROM hits GROUP BY Src LIMIT 4", 4, false},
		// arcX agg-stream lifted the 8-expression cap: 9 and 20 materialized arguments,
		// ungrouped and grouped, served by the engine and matched against DuckDB.
		query{"SELECT " + resSubs(9) + " FROM hits", 1, false},
		query{"SELECT " + resSubs(20) + " FROM hits WHERE CounterID = 62", 1, false},
		query{"SELECT CounterID, " + resSubs(9) + " FROM hits GROUP BY CounterID ORDER BY 1", 9, false},
		query{"SELECT ClientIP - 1 AS k, " + resSubs(20) + " FROM hits GROUP BY k ORDER BY k LIMIT 5", 5, false},
	)
	for _, q := range queries {
		diff, rows := runEx1(t, deps, file, q.sql)
		t.Logf("%d rows, diff %q: %.60s", rows, diff, q.sql)
		if rows < q.minRows {
			t.Fatalf("%d rows, want at least %d (a vacuous window): %s", rows, q.minRows, q.sql)
		}
		switch {
		case diff == "":
		case strings.HasPrefix(diff, "tiediff:") && q.tie:
			// verifyTopNTie re-ran DuckDB with the engine's tie-break (computed keys
			// included, by position) and matched row for row.
		default:
			t.Fatalf("shadow diff %q\n user %s", diff, q.sql)
		}
	}
}

// shadowRecorder counts runShadow's outcome buckets; any other metric panics on the
// nil embedded Metrics.
type shadowRecorder struct {
	Metrics
	got []string
}

func (r *shadowRecorder) ArcxShadowMatch(string)    { r.got = append(r.got, metrics.ShadowMatch) }
func (r *shadowRecorder) ArcxShadowMismatch(string) { r.got = append(r.got, metrics.ShadowMismatch) }
func (r *shadowRecorder) ArcxShadowError(string)    { r.got = append(r.got, metrics.ShadowError) }
func (r *shadowRecorder) ArcxShadowOracleError(string) {
	r.got = append(r.got, metrics.ShadowOracleError)
}
func (r *shadowRecorder) ArcxShadowErrorAgree(string) {
	r.got = append(r.got, metrics.ShadowErrorAgree)
}
func (r *shadowRecorder) ArcxDecline(_, mode, _ string) {
	if mode != metrics.DeclineModeShadow {
		r.got = append(r.got, mode+"/"+metrics.ShadowDeclined) // a wiring bug: never expected
		return
	}
	r.got = append(r.got, metrics.ShadowDeclined)
}
func (r *shadowRecorder) ArcxShadowTieDivergence(string) {
	r.got = append(r.got, metrics.ShadowTieDiff)
}
func (r *shadowRecorder) ArcxShadowSkipped(_, reason string) { r.got = append(r.got, reason) }
func (r *shadowRecorder) ArcxLatency(string, string, int64)  {}

// An overflow is an ERROR on both engines (arcx raises DuckDB's typed error at the
// same point: `ClientIP - 1` at INT32's floor; a GROUPED `sum(x + 1)` at SMALLINT's
// ceiling, where DuckDB's sum rewrite does not apply). The shadow files a pair of the
// SAME DuckDB error class as error_agree, never the engine-error or mismatch alarm.
// It still alarms (`error`) when DuckDB fails for an unrelated reason (a different
// class: a missing file), when DuckDB answers what arcx refused, and — hs-1 — for a
// BIGINT sum past int64, whose raw HUGEINT the database/sql re-run returns fine.
func TestEx1OverflowErrorAgreement(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	base := t.TempDir()
	dir := filepath.Join(base, "clickbench", "hits", "2026", "02", "03", "10")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "a.parquet")
	if _, err := db.Exec(`COPY (SELECT TIMESTAMPTZ '2026-02-03 10:00:00+00' + to_seconds(r) AS time,
		(CASE WHEN r = 3 THEN -2147483648 ELSE r END)::INTEGER AS ClientIP,
		(CASE WHEN r = 5 THEN 32767 ELSE r END)::SMALLINT AS ResolutionWidth,
		(r % 3)::INTEGER AS CounterID,
		(9223372036854775000 + r)::BIGINT AS Big
		FROM range(100) t(r)) TO '` + file + `' (FORMAT parquet)`); err != nil {
		t.Fatal(err)
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "clickbench", "hits")
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	ctx := context.Background()
	for _, c := range []struct {
		q, oracle, want string
	}{
		{"SELECT ClientIP, ClientIP - 1, COUNT(*) AS c FROM hits GROUP BY ClientIP, ClientIP - 1", "", metrics.ShadowErrorAgree},
		{"SELECT CounterID, SUM(ResolutionWidth + 1) FROM hits GROUP BY CounterID", "", metrics.ShadowErrorAgree},
		// DuckDB fails for an unrelated reason (IO Error vs Out of Range Error).
		{"SELECT ClientIP, ClientIP - 1, COUNT(*) AS c FROM hits GROUP BY ClientIP, ClientIP - 1", "SELECT * FROM read_parquet('" + filepath.Join(base, "missing.parquet") + "')", metrics.ShadowError},
		// DuckDB answers (a stand-in oracle query): arcx's error stands.
		{"SELECT ClientIP, ClientIP - 1, COUNT(*) AS c FROM hits GROUP BY ClientIP, ClientIP - 1", "SELECT 1", metrics.ShadowError},
		// hs-1: arcx's "integer sum overflows BIGINT" (Arc's int64 contract) has no
		// DuckDB class, and database/sql reads DuckDB's HUGEINT without error.
		{"SELECT SUM(Big) FROM hits", "", metrics.ShadowError},
		// The ungrouped `sum(x + C)` is DuckDB's rewrite: no error anywhere.
		{"SELECT SUM(ResolutionWidth + 1) FROM hits", "", metrics.ShadowMatch},
	} {
		d := Decide(c.q, "clickbench", deps)
		if !d.Eligible {
			t.Fatalf("not routed: %s", c.q)
		}
		plan, ok := deps.planEngine(ctx, d)
		if !ok {
			t.Fatalf("planEngine declined: %s", c.q)
		}
		rec := &shadowRecorder{}
		sd := deps
		sd.Metrics = rec
		sd.ConvertedSQL = strings.Replace(c.q, "FROM hits", "FROM read_parquet('"+file+"')", 1)
		if c.oracle != "" {
			sd.ConvertedSQL = c.oracle
		}
		sd.runShadow(ctx, d, plan.sql)
		if len(rec.got) != 1 || rec.got[0] != c.want {
			t.Fatalf("%s: shadow outcomes %v, want [%s]", c.q, rec.got, c.want)
		}
	}
}

// The error class is the text before the first ':' when it names a DuckDB class,
// after the arcx bridge's prefix; arcx's own wording carries none.
func TestEx1ErrorClass(t *testing.T) {
	for _, c := range []struct{ msg, want string }{
		{"arcx: Out of Range Error: Overflow in addition of INT16 (32767 + 1)!", "Out of Range Error"},
		{"Out of Range Error: Overflow in addition of INT16 (32767 + 1)!", "Out of Range Error"},
		{"IO Error: No files found that match the pattern \"x\"", "IO Error"},
		{"arcx: integer sum overflows BIGINT (DuckDB widens to HUGEINT; Arc's client contract is int64, which errors there too)", ""},
		{"arcx: importing arrow stream: x: y", ""},
		{"", ""},
	} {
		if got := errorClass(c.msg); got != c.want {
			t.Fatalf("errorClass(%q) = %q, want %q", c.msg, got, c.want)
		}
	}
}

// A select alias that shadows a data column: DuckDB binds GROUP BY <name> to the
// COLUMN, while the router emits GROUP BY by position, which would group by the
// alias's expression (`SELECT 1 AS m … GROUP BY m` with a column m: one group instead
// of one per m). The engine's bind refuses every such alias (bind.rs), the only guard;
// this pins that it declines (a counted decline, never a served wrong answer).
func TestEx1AliasShadowingAColumnDeclines(t *testing.T) {
	deps, _ := ex1Fixture(t)
	ctx := context.Background()
	for _, q := range []string{
		"SELECT 1 AS CounterID, COUNT(*) FROM hits GROUP BY CounterID",
		"SELECT (EventTime // 60) % 60 AS EventTime, COUNT(*) FROM hits GROUP BY EventTime",
		"SELECT URL AS Referer, COUNT(*) FROM hits GROUP BY Referer",
		"SELECT CASE WHEN (SearchEngineID = 0) THEN Referer ELSE '' END AS url, COUNT(*) FROM hits GROUP BY url",
	} {
		d := Decide(q, "clickbench", deps)
		if !d.Eligible {
			t.Fatalf("the router cannot see columns, so this routes: %s", q)
		}
		plan, ok := deps.planEngine(ctx, d)
		if !ok {
			t.Fatalf("planEngine declined: %s", q)
		}
		_, err := arcxengine.QueryStream(plan.sql, d.Ctx)
		if _, unsupported := err.(arcxengine.ErrUnsupported); !unsupported {
			t.Fatalf("the engine must decline an alias that shadows a column (got %v):\n user %s\n engine %s", err, q, plan.sql)
		}
	}
}
