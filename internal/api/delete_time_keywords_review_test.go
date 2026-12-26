package api

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/pruning"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/tiering"
)

// pr-ct deep review: regressions for its findings (deep-prct probes).

// ctMatchesEverywhere runs where through every mode and the replay of its
// record, and requires 200 and one statement's answer in each.
func ctMatchesEverywhere(t *testing.T, name string, files []ctFile, where string, setup func(r *coldDeleteRig)) {
	t.Helper()
	var recorded string
	var want []int
	for _, m := range ctModes {
		got, w, code, out, rec := ctDelete(t, files, where, m, setup)
		want = w
		if w == nil || code != 200 || fmt.Sprint(got) != fmt.Sprint(w) {
			t.Errorf("%s | %s [%s]: %d %q left %v, one statement leaves %v", name, where, m.name, code, out.Error, got, w)
		}
		if rec != "" {
			recorded = rec
		}
	}
	if recorded == "" {
		t.Errorf("%s | %s: no record", name, where)
		return
	}
	if got := ctReplay(t, files, recorded); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Errorf("%s | %s [replay]: left %v, one statement leaves %v (recorded %q)", name, where, got, want, recorded)
	}
}

const dpH = "db/cpu/2026/03/10/12/"

var dpNone = ctFile{"db/cpu/2026/03/10/13/d_none.parquet", `SELECT * FROM (VALUES (4, TIMESTAMP '2026-03-10 13:04:00', 'd'), (5, TIMESTAMP '2026-03-10 13:05:00', 'b')) v(id, time, host)`}

// HIGH 1: files holding the column as types COALESCE cannot combine (a
// VARCHAR beside timestamps) are refused, in every mode, before anything is
// recorded: the spelling would fail the narrower files' rewrite and skip
// them on replay.
func TestDeleteTimeKeywordMixedTypesThatDoNotCombineAreRefused(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	files := []ctFile{
		{dpH + "a_ts.parquet", `SELECT 1 AS id, TIMESTAMP '2026-03-10 12:01:00' AS time, 'a' AS host, TIMESTAMP '2000-01-01 00:00:00' AS current_timestamp`},
		{dpH + "b_tz.parquet", `SELECT 2 AS id, TIMESTAMP '2026-03-10 12:02:00' AS time, 'b' AS host, TIMESTAMPTZ '2100-01-01 00:00:00+00' AS current_timestamp`},
		{dpH + "c_vc.parquet", `SELECT 3 AS id, TIMESTAMP '2026-03-10 12:03:00' AS time, 'c' AS host, '2050-06-01 00:00:00' AS current_timestamp`},
		dpNone,
	}
	for _, where := range []string{"time < current_timestamp OR host = 'b'", "current_timestamp = '2000-01-01 00:00:00'", "NOT (current_timestamp < '2060')"} {
		for _, m := range ctModes {
			got, _, code, out, rec := ctDelete(t, files, where, m, nil)
			if code != 400 || !strings.Contains(out.Error, "do not combine") || rec != "" || fmt.Sprint(got) != "[1 2 3 4 5]" {
				t.Errorf("%s [%s]: %d %q recorded %q left %v; want 400, nothing recorded or deleted", where, m.name, code, out.Error, rec, got)
			}
		}
	}
	// VARCHAR and BLOB likewise.
	blob := []ctFile{
		{dpH + "a_vc.parquet", `SELECT 1 AS id, TIMESTAMP '2026-03-10 12:01:00' AS time, 'x' AS current_date`},
		{dpH + "b_bl.parquet", `SELECT 2 AS id, TIMESTAMP '2026-03-10 12:02:00' AS time, 'x'::BLOB AS current_date`},
	}
	if _, _, code, out, _ := ctDelete(t, blob, "current_date IS NULL", ctModes[0], nil); code != 400 {
		t.Errorf("VARCHAR+BLOB: %d %q, want 400", code, out.Error)
	}
}

// Types that do combine still serve, and match one statement everywhere.
func TestDeleteTimeKeywordMixedTypesThatCombineServe(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	two := func(col, a, b string) []ctFile {
		return []ctFile{
			{dpH + "a.parquet", fmt.Sprintf(`SELECT 1 AS id, TIMESTAMP '2026-03-10 12:01:00' AS time, 'a' AS host, %s AS %s`, a, col)},
			{dpH + "b.parquet", fmt.Sprintf(`SELECT 2 AS id, TIMESTAMP '2026-03-10 12:02:00' AS time, 'b' AS host, %s AS %s`, b, col)},
			dpNone,
		}
	}
	for name, fx := range map[string]struct {
		files []ctFile
		where []string
	}{
		"bigint+double":  {two("current_date", "5::BIGINT", "7.5::DOUBLE"), []string{"current_date > 6 OR host = 'd'", "current_date IS NULL"}},
		"integer+bigint": {two("current_date", "5::INTEGER", "9::BIGINT"), []string{"current_date > 6 OR host = 'd'", "current_date + 1 > 6"}},
		"ts+ns":          {two("current_timestamp", "TIMESTAMP '2000-01-01 00:00:00'", "'2000-01-01 00:00:00.000000789'::TIMESTAMP_NS"), []string{"current_timestamp = TIMESTAMP '2000-01-01 00:00:00'", "current_timestamp > TIMESTAMP '2000-01-01 00:00:00' OR host = 'd'"}},
		"ts+tz":          {two("current_timestamp", "TIMESTAMP '2000-01-01 00:00:00'", "TIMESTAMPTZ '2100-01-01 00:00:00+00'"), []string{"time < current_timestamp OR host = 'b'", "epoch(current_timestamp) < 1000000000 OR host = 'd'", "date_trunc('day', current_timestamp) < TIMESTAMPTZ '2001-01-01 00:00:00+00' OR host = 'd'"}},
	} {
		for _, w := range fx.where {
			ctMatchesEverywhere(t, name, fx.files, w, nil)
		}
	}
	// The anchor names the ns column TIMESTAMP: two type strings.
	ns := two("current_timestamp", "TIMESTAMP '2000-01-01 00:00:00'", "'2000-01-01 00:00:00.000000789'::TIMESTAMP_NS")
	fs := &fakeFieldSchema{complete: true, fields: []fieldschema.Field{{Name: "current_timestamp", Type: "TIMESTAMP"}}}
	ctMatchesEverywhere(t, "ns-anchor", ns, "current_timestamp = TIMESTAMP '2000-01-01 00:00:00'", func(r *coldDeleteRig) { r.h.SetFieldSchema(fs) })
}

// HIGH 2: the decision holds one connection for all its queries. The rig's
// pool has one: two type strings (anchor TIMESTAMP, footer TIMESTAMP_NS)
// made it ask for a second and wait for ever.
func TestDeleteTimeKeywordDecisionOnAPoolOfOne(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	r := windowRig(t)
	writeCT(t, r, []ctFile{{dpH + "a.parquet", `SELECT 1 AS id, TIMESTAMP '2026-03-10 12:01:00' AS time, '2000-01-01 00:00:00.000000789'::TIMESTAMP_NS AS current_timestamp`}, dpNone})
	r.h.SetFieldSchema(&fakeFieldSchema{complete: true, fields: []fieldschema.Field{{Name: "current_timestamp", Type: "TIMESTAMP"}}})
	type result struct {
		code int
		out  DeleteResponse
	}
	done := make(chan result, 1)
	go func() {
		code, out := r.delete(windowBody("time < current_timestamp OR host = 'b'"))
		done <- result{code, out}
	}()
	select {
	case res := <-done:
		if res.code != 200 || res.out.DeletedCount != 1 {
			t.Fatalf("%d %+v, want 200 and host b deleted", res.code, res.out)
		}
	case <-time.After(30 * time.Second):
		t.Fatal("the DELETE did not finish: the decision waits for a second connection")
	}
}

// Follow-up ruling: the anchor never proves a keyword absent. Even under a
// complete anchor without the column, every footer is read (hot and cold),
// and the decision's refusals apply. A DELETE without a keyword reads none:
// it is unchanged.
func TestDeleteTimeKeywordAlwaysReadsEveryFooter(t *testing.T) {
	now := time.Now().UTC()
	recent, older := now.Add(-30*time.Minute), now.Add(-5*time.Hour)
	anchor := &fakeFieldSchema{complete: true, fields: []fieldschema.Field{{Name: "time", Type: "TIMESTAMP"}, {Name: "host", Type: "VARCHAR"}, {Name: "id", Type: "INTEGER"}}}
	key := func(at time.Time, f string) string { return "db/cpu/" + at.Format("2006/01/02/15") + "/" + f }
	files := []ctFile{
		{key(recent, "a.parquet"), fmt.Sprintf("SELECT 1 AS id, TIMESTAMP '%s' AS time, 'a' AS host", recent.Format("2006-01-02 15:04:05"))},
		{key(older, "b.parquet"), fmt.Sprintf("SELECT 2 AS id, TIMESTAMP '%s' AS time, 'a' AS host", older.Format("2006-01-02 15:04:05"))},
	}
	footers := 0
	onKeywordFooterRead = func(n int) { footers += n }
	t.Cleanup(func() { onKeywordFooterRead = nil })
	run := func(where string, setup func(r *coldDeleteRig), allow bool) (int, DeleteResponse, int) {
		footers = 0
		r := windowRig(t)
		writeCT(t, r, files)
		r.h.SetFieldSchema(anchor)
		if setup != nil {
			setup(r)
		}
		body := windowBody(where)
		if allow {
			body = strings.Replace(body, `"confirm":true`, `"confirm":true,"allow_unreachable":true`, 1)
		}
		code, out := r.delete(body)
		return code, out, footers
	}
	kw, nw := "time > current_timestamp - INTERVAL 1 HOUR", "time > now() - INTERVAL 1 HOUR"
	if code, out, f := run(kw, nil, false); code != 200 || out.DeletedCount != 1 || f != 2 {
		t.Errorf("keyword: %d %q deleted %d, %d footers; want 200, 1, both files read", code, out.Error, out.DeletedCount, f)
	}
	if code, out, f := run(nw, nil, false); code != 200 || out.DeletedCount != 1 || f != 0 {
		t.Errorf("now(): %d %q deleted %d, %d footers; want 200, 1, none read", code, out.Error, out.DeletedCount, f)
	}
	corruptOld := func(r *coldDeleteRig) { corrupt(t, r.root, "db/cpu/2020/01/01/00/cpu_bad.parquet") }
	if code, _, _ := run(kw, corruptOld, false); code != 503 {
		t.Errorf("keyword, corrupt footer outside the range: %d, want 503", code)
	}
	if code, _, _ := run(nw, corruptOld, false); code != 200 {
		t.Errorf("now(), corrupt footer outside the range: %d, want 200", code)
	}
	if code, _, _ := run(kw, nil, true); code != 400 {
		t.Errorf("keyword, allow_unreachable: %d, want 400", code)
	}
	if code, _, _ := run(nw, nil, true); code != 200 {
		t.Errorf("now(), allow_unreachable: %d, want 200", code)
	}
	noCold := func(r *coldDeleteRig) { r.tier.backend = nil }
	if code, _, _ := run(kw, noCold, false); code != 503 {
		t.Errorf("keyword, unusable cold tier: %d, want 503", code)
	}
}

// BLOCKER: a record holding the column spelling runs only once the
// cluster's one-way flag is on; a pinned literal any build reads.
type ctGateCoordinator struct {
	recordingCoordinator
	blockers []string
}

func (c *ctGateCoordinator) DeleteKeywordColumnBlockers() []string { return c.blockers }

func TestDeleteTimeKeywordColumnRecordNeedsEveryNode(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	where := "time < current_timestamp OR host = 'b'"
	gate := func(active bool, blockers []string) func(r *coldDeleteRig) {
		return func(r *coldDeleteRig) {
			var ev []string
			r.h.SetCoordinator(&ctGateCoordinator{recordingCoordinator: recordingCoordinator{active: active, events: &ev}, blockers: blockers})
		}
	}
	// An older node (the flag off): refused, nothing recorded or deleted.
	got, _, code, out, rec := ctDelete(t, ctMixed, where, ctMode{name: "old", chunk: 64}, gate(true, []string{"node-old"}))
	if code != 409 || !strings.Contains(out.Error, "upgrade all nodes first") || !strings.Contains(out.Error, "node-old") || rec != "" || fmt.Sprint(got) != "[1 2 3 4 5 6]" {
		t.Fatalf("old node: %d %q recorded %q left %v", code, out.Error, rec, got)
	}
	// The flag on: runs.
	got, want, code, out, _ := ctDelete(t, ctMixed, where, ctMode{name: "new", chunk: 64}, gate(true, nil))
	if code != 200 || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("all new: %d %q left %v, want %v", code, out.Error, got, want)
	}
	// Absent (literals): any build applies it.
	got, _, code, out, _ = ctDelete(t, ctMixed[1:], "time < current_timestamp AND host = 'a'", ctMode{name: "absent", chunk: 64}, gate(true, []string{"node-old"}))
	if code != 200 || fmt.Sprint(got) != "[5 6]" {
		t.Fatalf("absent with an old node: %d %q left %v", code, out.Error, got)
	}
	// Takeover off: nothing is recorded, nothing to gate.
	got, want, code, out, _ = ctDelete(t, ctMixed, where, ctMode{name: "no takeover", chunk: 64}, gate(false, []string{"node-old"}))
	if code != 200 || fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("takeover off: %d %q left %v, want %v", code, out.Error, got, want)
	}
	// A recorder that cannot tell: fails closed.
	got, _, code, out, rec = ctDelete(t, ctMixed, where, ctMode{name: "cannot tell", chunk: 64}, func(r *coldDeleteRig) {
		var ev []string
		r.h.SetCoordinator(&recordingCoordinator{active: true, events: &ev})
	})
	if code != 409 || rec != "" || fmt.Sprint(got) != "[1 2 3 4 5 6]" {
		t.Fatalf("recorder without the check: %d %q recorded %q left %v; want 409", code, out.Error, rec, got)
	}
}

// F4: a refused keyword DELETE does not hand the pool a connection with
// DuckDB's Parquet metadata cache turned off.
func TestDeleteTimeKeywordRefusalKeepsThePoolSettings(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	setting := func(r *coldDeleteRig) string {
		var s string
		if err := r.db.DB().QueryRow("SELECT current_setting('parquet_metadata_cache')::VARCHAR").Scan(&s); err != nil {
			t.Fatal(err)
		}
		return s
	}
	// 409: the gate.
	r := windowRig(t)
	writeCT(t, r, ctMixed)
	var ev []string
	r.h.SetCoordinator(&ctGateCoordinator{recordingCoordinator: recordingCoordinator{active: true, events: &ev}, blockers: []string{"old"}})
	before := setting(r)
	if code, _ := r.delete(windowBody("time < current_timestamp OR host = 'b'")); code != 409 {
		t.Fatalf("gate: %d", code)
	}
	if after := setting(r); before != "true" || after != before {
		t.Fatalf("409: parquet_metadata_cache %s before, %s after", before, after)
	}
	// 400: types that do not combine.
	r = windowRig(t)
	writeCT(t, r, []ctFile{
		{dpH + "a_ts.parquet", `SELECT 1 AS id, TIMESTAMP '2026-03-10 12:01:00' AS time, TIMESTAMP '2000-01-01 00:00:00' AS current_timestamp`},
		{dpH + "c_vc.parquet", `SELECT 3 AS id, TIMESTAMP '2026-03-10 12:03:00' AS time, '2050-06-01 00:00:00' AS current_timestamp`},
	})
	if code, _ := r.delete(windowBody("time < current_timestamp")); code != 400 {
		t.Fatalf("types: %d", code)
	}
	if after := setting(r); after != "true" {
		t.Fatalf("400: parquet_metadata_cache %s after", after)
	}
}

// The anchor's TIME column is read as DuckDB reads it (EngineType), while
// the schema API keeps its own rendering.
func TestDeleteTimeKeywordAnchorTimeType(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	if typ := fieldschema.EngineTypeName(arrow.FixedWidthTypes.Time64us); typ != "TIME" {
		t.Fatalf("TIME is named %q", typ)
	}
	files := []ctFile{
		{dpH + "a.parquet", `SELECT 1 AS id, TIMESTAMP '2026-03-10 12:45:00' AS time, 'a' AS host, TIME '23:59:59' AS current_time`},
		{dpH + "b.parquet", `SELECT * FROM (VALUES (2, TIMESTAMP '2026-03-10 12:50:00', 'b'), (3, TIMESTAMP '2026-03-10 12:51:00', 'a')) v(id, time, host)`},
	}
	fs := &fakeFieldSchema{complete: true, fields: []fieldschema.Field{{Name: "current_time", Type: fieldschema.DuckDBTypeName(arrow.FixedWidthTypes.Time64us), EngineType: fieldschema.EngineTypeName(arrow.FixedWidthTypes.Time64us)}}}
	ctMatchesEverywhere(t, "time-anchor", files, "CAST(time AS TIME) > current_time OR host = 'b'", func(r *coldDeleteRig) { r.h.SetFieldSchema(fs) })
}

// A tiered read never prunes by a bare current_timestamp, column or not;
// now() still prunes.
func TestTieredReadNeverPrunesByCurrentTimestamp(t *testing.T) {
	now := time.Now().UTC()
	old, recent := now.Add(-30*time.Hour), now.Add(-5*time.Minute)
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	view := fakeTierView{tiers: map[tiering.Tier]bool{tiering.TierHot: true, tiering.TierCold: true}, cold: emptyCold(t, e)}
	e.h.tierView = view
	e.write("sch", "plain", old, map[string]interface{}{"v": []int64{1}})
	e.write("sch", "plain", recent, map[string]interface{}{"v": []int64{2}})
	read := func(sql string) string {
		paths := map[tiering.Tier]string{
			tiering.TierHot:  e.h.getStoragePath(context.Background(), "sch", "plain"),
			tiering.TierCold: e.h.storagePathForBackend(context.Background(), view.cold, "sch", "plain"),
		}
		return e.h.buildMultiTierReadParquet(pruning.WithQueryFacts(context.Background()), "sch", "plain", sql, paths, "FROM")
	}
	readsOld := func(tr string) bool {
		return strings.Contains(tr, old.Format("2006/01/02/15")) || strings.Contains(tr, "/**/")
	}
	if tr := read("SELECT * FROM sch.plain WHERE time > current_timestamp - INTERVAL '1 hour'"); !readsOld(tr) {
		t.Fatalf("pruned by a bare current_timestamp: %s", tr)
	}
	if tr := read("SELECT * FROM sch.plain WHERE time > now() - INTERVAL '1 hour'"); readsOld(tr) {
		t.Fatalf("now() did not prune: %s", tr)
	}
}

// ctAllIDs is the ids left in hot and cold storage.
func ctAllIDs(t *testing.T, r *coldDeleteRig) []int {
	t.Helper()
	ids := append(ctIDs(t, r, "db/cpu"), ctIDsUnder(t, r, r.coldRoot)...)
	sort.Ints(ids)
	return ids
}

func ctIDsUnder(t *testing.T, r *coldDeleteRig, root string) []int {
	t.Helper()
	var keys []string
	_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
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

// oneStatement is what one union_by_name statement over every file, hot and
// cold, leaves.
func oneStatement(t *testing.T, r *coldDeleteRig, where string) []int {
	t.Helper()
	var keys []string
	for _, root := range []string{filepath.Join(r.root, "db"), r.coldRoot} {
		_ = filepath.Walk(root, func(p string, info os.FileInfo, err error) error {
			if err == nil && !info.IsDir() && strings.HasSuffix(p, ".parquet") && isParquet(p) {
				keys = append(keys, sqlutil.QuoteStringLiteral(p))
			}
			return nil
		})
	}
	return queryIDs(t, r, fmt.Sprintf("SELECT id FROM %s AS cpu WHERE (%s) IS NOT TRUE", sqlutil.ReadParquetList(keys, "union_by_name=true"), where))
}

func coldWrite(t *testing.T, r *coldDeleteRig, key, sel string) {
	t.Helper()
	full := filepath.Join(r.coldRoot, key)
	if err := os.MkdirAll(filepath.Dir(full), 0o700); err != nil {
		t.Fatal(err)
	}
	if _, err := r.db.DB().Exec(fmt.Sprintf("COPY (%s) TO '%s' (FORMAT PARQUET)", sel, full)); err != nil {
		t.Fatal(err)
	}
}

var ctHotSchema = arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int32}, {Name: "time", Type: &arrow.TimestampType{Unit: arrow.Microsecond}}, {Name: "host", Type: arrow.BinaryTypes.String}}, nil)

const ctColdA = "SELECT 7 AS id, TIMESTAMP '2026-03-09 10:00:00' AS time, 'a' AS host, TIMESTAMPTZ '2000-01-01 00:00:00+00' AS current_timestamp"

// P5: the column is only in a cold file; the next ingest makes the anchor
// complete from the hot listing alone (it lacks the column). The DELETE
// still reads the cold footer: the rows left are one statement's.
func TestDeleteTimeKeywordColdOnlyColumnUnderACompleteAnchor(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	r := windowRig(t)
	coldWrite(t, r, "db/cpu/2026/03/09/10/cold_a.parquet", ctColdA)
	writeCT(t, r, ctMixed[1:2])
	reg := fieldschema.New(r.backend, r.db.DB(), fieldschema.Options{Enabled: true, LocalDir: t.TempDir()}, zerolog.Nop())
	if err := reg.EnsureFile(context.Background(), "db", "cpu", ctHotSchema, nil, ctMixed[1].key); err != nil {
		t.Fatal(err)
	}
	if _, complete, _ := reg.FreshFields(context.Background(), "db", "cpu"); !complete {
		t.Fatal("fixture: the anchor should be complete (hot listing only)")
	}
	r.h.SetFieldSchema(reg)
	where := "time < current_timestamp OR host = 'b'"
	want := oneStatement(t, r, where)
	code, out := r.delete(windowBody(where))
	if got := ctAllIDs(t, r); code != 200 || fmt.Sprint(got) != fmt.Sprint(want) || fmt.Sprint(want) != "[4 7]" {
		t.Fatalf("%d %q left %v, one statement leaves %v", code, out.Error, got, want)
	}
}

// P5b: the same anchor built by bootstrap (an upgrade, or POST
// …/schema/rebuild), which lists the hot tier only.
func TestDeleteTimeKeywordColdOnlyColumnUnderABootstrappedAnchor(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	r := windowRig(t)
	coldWrite(t, r, "db/cpu/2026/03/09/10/cold_a.parquet", ctColdA)
	writeCT(t, r, ctMixed[1:])
	reg := fieldschema.New(r.backend, r.db.DB(), fieldschema.Options{Enabled: true, Bootstrap: true, LocalDir: t.TempDir()}, zerolog.Nop())
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	reg.Start(ctx)
	defer reg.Stop()
	reg.Rebuild("db", "cpu")
	complete := false
	for i := 0; i < 200 && !complete; i++ {
		time.Sleep(25 * time.Millisecond)
		_, complete, _ = reg.FreshFields(context.Background(), "db", "cpu")
	}
	if !complete {
		t.Fatal("fixture: the bootstrapped anchor should be complete")
	}
	r.h.SetFieldSchema(reg)
	where := "time < current_timestamp OR host = 'b'"
	want := oneStatement(t, r, where)
	code, out := r.delete(windowBody(where))
	if got := ctAllIDs(t, r); code != 200 || fmt.Sprint(got) != fmt.Sprint(want) || fmt.Sprint(want) != "[4 7]" {
		t.Fatalf("%d %q left %v, one statement leaves %v", code, out.Error, got, want)
	}
}

// P2: a local-storage cluster. The anchor is complete from this node's own
// file; files pulled from a peer, one with the column, never pass through
// this node's registry. The rows left are one statement's.
func TestDeleteTimeKeywordPeerPulledFileUnderACompleteAnchor(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	for _, where := range []string{"time < current_timestamp OR host = 'b'", "current_timestamp IS NULL"} {
		r := windowRig(t)
		writeCT(t, r, ctMixed[1:2])
		reg := fieldschema.New(r.backend, r.db.DB(), fieldschema.Options{Enabled: true, LocalDir: t.TempDir()}, zerolog.Nop())
		if err := reg.EnsureFile(context.Background(), "db", "cpu", ctHotSchema, nil, ctMixed[1].key); err != nil {
			t.Fatal(err)
		}
		writeCT(t, r, []ctFile{ctMixed[0], ctMixed[2]}) // pulled from a peer
		if _, complete, _ := reg.FreshFields(context.Background(), "db", "cpu"); !complete {
			t.Fatal("fixture: the anchor should be complete")
		}
		r.h.SetFieldSchema(reg)
		want := oneStatement(t, r, where)
		code, out := r.delete(windowBody(where))
		if got := ctAllIDs(t, r); code != 200 || fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("%s: %d %q left %v, one statement leaves %v", where, code, out.Error, got, want)
		}
	}
}

// ctArrivingCoordinator is a takeover primary whose manifest lists a file
// not on this node yet: waited for over the whole measurement (keep nil), it
// arrives; a wait over a time range that leaves it out never brings it.
type ctArrivingCoordinator struct {
	ctGateCoordinator
	arrive func()
	never  string
}

func (c *ctArrivingCoordinator) WaitLocalFiles(_ context.Context, db, m string, _ time.Duration, keep func(string) bool) ([]string, error) {
	*c.events = append(*c.events, "wait "+db+"/"+m)
	if c.never != "" && (keep == nil || keep(c.never)) {
		return []string{c.never}, nil
	}
	if keep == nil && c.arrive != nil {
		c.arrive()
		c.arrive = nil
	}
	return nil, nil
}

// P6 (final review): with stream takeover, a manifest-listed file outside the
// WHERE's other bounds, not on this node yet, holds the column. The keyword
// DELETE waits for the whole measurement, so the file is decided with: the
// rows left are one statement's. A file that cannot arrive refuses it.
func TestDeleteTimeKeywordTakeoverWaitsForTheWholeMeasurement(t *testing.T) {
	now := time.Now().UTC()
	fixedDeleteNow(t, now)
	recent := now.Add(-10 * time.Minute)
	local := ctFile{"db/cpu/" + recent.Format("2006/01/02/15") + "/a.parquet", fmt.Sprintf("SELECT 1 AS id, TIMESTAMP '%s' AS time, 'a' AS host", recent.Format("2006-01-02 15:04:05"))}
	peer := ctFile{"db/cpu/2020/01/01/00/peer.parquet", "SELECT 9 AS id, TIMESTAMP '2020-01-01 00:00:00' AS time, 'p' AS host, TIMESTAMPTZ '2000-01-01 00:00:00+00' AS current_timestamp"}
	where := "time > now() - INTERVAL 1 HOUR AND time < current_timestamp"

	r := windowRig(t)
	writeCT(t, r, []ctFile{local})
	var ev []string
	c := &ctArrivingCoordinator{ctGateCoordinator: ctGateCoordinator{recordingCoordinator: recordingCoordinator{active: true, events: &ev}}}
	c.arrive = func() { writeCT(t, r, []ctFile{peer}) }
	r.h.SetCoordinator(c)
	code, out := r.delete(windowBody(where))
	// One statement over both files (the peer file is on disk by now; its row
	// is 2020, outside the DELETE's range, and the local row is before a NULL).
	want := oneStatement(t, r, where)
	if got := ctAllIDs(t, r); code != 200 || fmt.Sprint(got) != fmt.Sprint(want) || fmt.Sprint(want) != "[1 9]" {
		t.Fatalf("arrives: %d %q left %v, one statement leaves %v", code, out.Error, got, want)
	}

	// It never arrives: 503, nothing recorded or deleted.
	r = windowRig(t)
	writeCT(t, r, []ctFile{local})
	ev = nil
	r.h.SetCoordinator(&ctArrivingCoordinator{ctGateCoordinator: ctGateCoordinator{recordingCoordinator: recordingCoordinator{active: true, events: &ev}}, never: peer.key})
	code, out = r.delete(windowBody(where))
	if code != 503 || len(out.UnreachableFiles) != 1 || strings.Contains(strings.Join(ev, "|"), "record") || fmt.Sprint(ctIDs(t, r, "db/cpu")) != "[1]" {
		t.Fatalf("never arrives: %d %+v events %v", code, out, ev)
	}
}

// F3 (final review): a walk that sees the measurement change is redone once;
// a second such walk refuses the DELETE (503), nothing recorded or deleted.
// A vanished directory is never read as "fewer files".
func TestDeleteTimeKeywordWalkThatSeesAChange(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	where := "time < current_timestamp OR host = 'b'"
	for _, n := range []int{1, 2} {
		r := windowRig(t)
		writeCT(t, r, ctMixed)
		want := ctOracle(t, r, ctMixed, where)
		left := n
		old := keywordHotList
		keywordHotList = func(ctx context.Context, b storage.Backend, prefix string) ([]string, error) {
			// As a vanished directory does: an error only to a strict
			// listing, which the decision must ask for.
			if left > 0 && storage.IsStrictListing(ctx) {
				left--
				return nil, fmt.Errorf("failed to list files: %w", storage.ErrListingChanged)
			}
			return old(ctx, b, prefix)
		}
		t.Cleanup(func() { keywordHotList = old })
		var ev []string
		r.h.SetCoordinator(&ctGateCoordinator{recordingCoordinator: recordingCoordinator{active: true, events: &ev}})
		code, out := r.delete(windowBody(where))
		got := ctIDs(t, r, "db/cpu")
		switch n {
		case 1:
			if code != 200 || fmt.Sprint(got) != fmt.Sprint(want) {
				t.Errorf("once: %d %q left %v, one statement leaves %v", code, out.Error, got, want)
			}
		case 2:
			if code != 503 || !strings.Contains(out.Error, "measurement changed during the delete; retry") || strings.Contains(strings.Join(ev, "|"), "record") || fmt.Sprint(got) != "[1 2 3 4 5 6]" {
				t.Errorf("twice: %d %q events %v left %v; want 503, nothing recorded or deleted", code, out.Error, ev, got)
			}
		}
	}
}

// ctNoSQL fails the test if anything is asked of DuckDB.
type ctNoSQL struct{ t *testing.T }

func (q ctNoSQL) QueryRowContext(_ context.Context, query string, _ ...any) *sql.Row {
	q.t.Fatalf("SQL executed for a refused type: %s", query)
	return nil
}

// CodeQL go/sql-injection: a type read from a footer reaches SQL only as an
// engine-owned constant. Hostile spellings refuse before any SQL runs, alone
// or beside a valid type; valid ones come back as the table's constant.
func TestKeywordColumnTypeNamesAreConstants(t *testing.T) {
	hostile := []string{
		"VARCHAR'", `VARCHAR"`, "VARCHAR)", "VARCHAR;", "VARCHAR--", "VARCHAR/*",
		"VARCHAR AS c FROM t", "VARCHAR) AS c FROM t --", "TIMESTAMP\nDROP", "VARCHAR\x00",
		"ＶＡＲＣＨＡＲ", "TIMEЅTAMP", "TIMESTАMP", "TIME​STAMP", "VAR​CHAR",
		"DECIMAL(999,2)", "DECIMAL(10,-2)", "DECIMAL(-1,0)", "DECIMAL(0,0)", "DECIMAL(10,11)",
		"DECIMAL(10,2) OR 1=1", "DECIMAL(10, 2)", "DECIMAL(010,2)x", "DECIMAL(1e1,2)",
		"STRUCT(x INTEGER)", "NESTED()", "ENUM('a')", "INTEGER[]", "MAP(VARCHAR, INTEGER)",
		"time64[us]", "", " ", "TIMESTAMP WITH TIME ZONE; DROP TABLE x",
	}
	for _, h := range hostile {
		if c, ok := canonicalType(h); ok {
			t.Errorf("canonicalType(%q) = %q, accepted", h, c)
		}
		if _, err := unionType(context.Background(), ctNoSQL{t}, []string{"TIMESTAMP", h}); err == nil {
			t.Errorf("unionType accepted %q", h)
		}
		if got := keywordColumnSpelling("current_timestamp", h); strings.Contains(got, h) && strings.TrimSpace(h) != "" {
			t.Errorf("keywordColumnSpelling wrote %q into %q", h, got)
		}
	}
	if got := keywordColumnSpelling("current_timestamp) OR (1", "VARCHAR"); strings.Contains(got, "OR") {
		t.Errorf("a name outside the keyword table reached the clause: %q", got)
	}
	for in, want := range map[string]string{
		"timestamp with time zone": "TIMESTAMPTZ", " TIME WITH TIME ZONE ": "TIMETZ", "uuid": "UUID",
		"DECIMAL(18,3)": "DECIMAL(18,3)", "decimal(38,38)": "DECIMAL(38,38)", "DECIMAL(1,0)": "DECIMAL(1,0)",
		"TIMESTAMP_NS": "TIMESTAMP_NS", "UBIGINT": "UBIGINT", "INTERVAL": "INTERVAL",
	} {
		if got, ok := canonicalType(in); !ok || got != want {
			t.Errorf("canonicalType(%q) = %q %v, want %q", in, got, ok, want)
		}
	}
	// One valid type asks nothing of DuckDB either.
	if got, err := unionType(context.Background(), ctNoSQL{t}, []string{"timestamp with time zone"}); err != nil || got != "TIMESTAMPTZ" {
		t.Errorf("single type: %q %v", got, err)
	}
}
