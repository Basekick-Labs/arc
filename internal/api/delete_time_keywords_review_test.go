package api

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/pruning"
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

// MEDIUM 1 and 2: a complete anchor without the keyword decides it the time
// with no footer read, and the DELETE then behaves exactly as with now():
// the same files counted, and none of the decision's refusals.
func TestDeleteTimeKeywordCompleteAnchorWithoutTheColumnReadsNoFooter(t *testing.T) {
	now := time.Now().UTC()
	recent, older := now.Add(-30*time.Minute), now.Add(-5*time.Hour)
	anchor := &fakeFieldSchema{complete: true, fields: []fieldschema.Field{{Name: "time", Type: "TIMESTAMP"}, {Name: "host", Type: "VARCHAR"}, {Name: "id", Type: "INTEGER"}}}
	key := func(at time.Time, f string) string { return "db/cpu/" + at.Format("2006/01/02/15") + "/" + f }
	files := []ctFile{
		{key(recent, "a.parquet"), fmt.Sprintf("SELECT 1 AS id, TIMESTAMP '%s' AS time, 'a' AS host", recent.Format("2006-01-02 15:04:05"))},
		{key(older, "b.parquet"), fmt.Sprintf("SELECT 2 AS id, TIMESTAMP '%s' AS time, 'a' AS host", older.Format("2006-01-02 15:04:05"))},
	}
	footers, counted := 0, 0
	onKeywordFooterRead = func(n int) { footers += n }
	onDeleteCountQuery = func(n int) { counted += n }
	t.Cleanup(func() { onKeywordFooterRead, onDeleteCountQuery = nil, nil })
	type variant struct {
		name  string
		setup func(r *coldDeleteRig)
		body  func(where string) string
	}
	allow := func(w string) string {
		return strings.Replace(windowBody(w), `"confirm":true`, `"confirm":true,"allow_unreachable":true`, 1)
	}
	for _, v := range []variant{
		{"corrupt footer outside the range", func(r *coldDeleteRig) { corrupt(t, r.root, "db/cpu/2020/01/01/00/cpu_bad.parquet") }, windowBody},
		{"allow_unreachable", nil, allow},
		{"takeover, a missing file, allow_unreachable", func(r *coldDeleteRig) {
			var ev []string
			r.h.SetCoordinator(&recordingCoordinator{active: true, events: &ev, missing: []string{key(recent, "x.parquet")}})
		}, allow},
		{"unusable cold tier", func(r *coldDeleteRig) { r.tier.backend = nil }, windowBody},
	} {
		run := func(where string) (int, DeleteResponse, int, int) {
			footers, counted = 0, 0
			r := windowRig(t)
			writeCT(t, r, files)
			r.h.SetFieldSchema(anchor)
			if v.setup != nil {
				v.setup(r)
			}
			code, out := r.delete(v.body(where))
			return code, out, footers, counted
		}
		kc, ko, kf, kn := run("time > current_timestamp - INTERVAL 1 HOUR")
		nc, no, _, nn := run("time > now() - INTERVAL 1 HOUR")
		if kf != 0 || kc != nc || ko.DeletedCount != no.DeletedCount || kn != nn || ko.DeletedCount != 1 {
			t.Errorf("%s: keyword %d %q deleted %d, %d footers, %d counted; now() %d %q deleted %d, %d counted", v.name, kc, ko.Error, ko.DeletedCount, kf, kn, nc, no.Error, no.DeletedCount, nn)
		}
	}
}

// BLOCKER: a record holding the column spelling runs only while every node
// can apply it; a pinned literal any build reads.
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
	// An older node: refused, nothing recorded or deleted.
	got, _, code, out, rec := ctDelete(t, ctMixed, where, ctMode{name: "old", chunk: 64}, gate(true, []string{"node-old"}))
	if code != 409 || !strings.Contains(out.Error, "upgrade all nodes first") || !strings.Contains(out.Error, "node-old") || rec != "" || fmt.Sprint(got) != "[1 2 3 4 5 6]" {
		t.Fatalf("old node: %d %q recorded %q left %v", code, out.Error, rec, got)
	}
	// Every node can: runs.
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
}

// LOW: the registry names a TIME column TIME (it was time64[us], refused).
func TestDeleteTimeKeywordAnchorTimeType(t *testing.T) {
	fixedDeleteNow(t, ctNow)
	typ := fieldschema.DuckDBTypeName(arrow.FixedWidthTypes.Time64us)
	if typ != "TIME" {
		t.Fatalf("TIME is named %q", typ)
	}
	files := []ctFile{
		{dpH + "a.parquet", `SELECT 1 AS id, TIMESTAMP '2026-03-10 12:45:00' AS time, 'a' AS host, TIME '23:59:59' AS current_time`},
		{dpH + "b.parquet", `SELECT * FROM (VALUES (2, TIMESTAMP '2026-03-10 12:50:00', 'b'), (3, TIMESTAMP '2026-03-10 12:51:00', 'a')) v(id, time, host)`},
	}
	fs := &fakeFieldSchema{complete: true, fields: []fieldschema.Field{{Name: "current_time", Type: typ}}}
	ctMatchesEverywhere(t, "time-anchor", files, "CAST(time AS TIME) > current_time OR host = 'b'", func(r *coldDeleteRig) { r.h.SetFieldSchema(fs) })
}

// MEDIUM 3: a tiered read prunes by a bare current_timestamp under the same
// condition as a hot-only one.
func TestTieredReadPrunesByCurrentTimestampWithoutTheColumn(t *testing.T) {
	now := time.Now().UTC()
	old, recent := now.Add(-30*time.Hour), now.Add(-5*time.Minute)
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	view := fakeTierView{tiers: map[tiering.Tier]bool{tiering.TierHot: true, tiering.TierCold: true}, cold: emptyCold(t, e)}
	e.h.tierView = view
	for _, m := range []string{"plain", "col"} {
		cols := map[string]interface{}{"v": []int64{1}}
		if m == "col" {
			cols = map[string]interface{}{"current_timestamp": []int64{1}}
		}
		e.write("sch", m, old, cols)
		e.write("sch", m, recent, map[string]interface{}{"v": []int64{2}})
	}
	read := func(m, sql string) string {
		paths := map[tiering.Tier]string{
			tiering.TierHot:  e.h.getStoragePath(context.Background(), "sch", m),
			tiering.TierCold: e.h.storagePathForBackend(context.Background(), view.cold, "sch", m),
		}
		return e.h.buildMultiTierReadParquet(pruning.WithQueryFacts(context.Background()), "sch", m, sql, paths, "FROM")
	}
	readsOld := func(tr string) bool {
		return strings.Contains(tr, old.Format("2006/01/02/15")) || strings.Contains(tr, "/**/")
	}
	if tr := read("plain", "SELECT * FROM sch.plain WHERE time > current_timestamp - INTERVAL '1 hour'"); readsOld(tr) {
		t.Fatalf("anchor without the column, tiered: %s", tr)
	}
	if tr := read("plain", "SELECT * FROM sch.plain WHERE time > now() - INTERVAL '1 hour'"); readsOld(tr) {
		t.Fatalf("now(), tiered: %s", tr)
	}
	if tr := read("col", "SELECT * FROM sch.col WHERE time > current_timestamp - INTERVAL '1 hour'"); !readsOld(tr) {
		t.Fatalf("anchor with the column, tiered, was pruned: %s", tr)
	}
}
