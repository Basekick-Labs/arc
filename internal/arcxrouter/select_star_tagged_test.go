//go:build cgo && arcx_engine

package arcxrouter

import (
	"strings"
	"testing"
)

func TestBuildScanSQLStar(t *testing.T) {
	d := Decision{
		Shape:   ShapeScan,
		Cols:    []string{starProjection},
		Preds:   []scanPred{{col: "host", op: "=", isStr: true, str: "a"}},
		OrderBy: []scanOrderKey{{col: "time", desc: true}},
		Limit:   3,
	}
	got, ok := buildScanSQL(d, "['/a/anchor.parquet', '/a/x.parquet']")
	want := "SELECT * FROM read_parquet(['/a/anchor.parquet', '/a/x.parquet']) WHERE host = 'a' ORDER BY time DESC LIMIT 3"
	if !ok || got != want {
		t.Fatalf("got %q ok=%v\nwant %q", got, ok, want)
	}
	// `*` beside anything else never reaches the builder as a star.
	d.Cols = []string{starProjection, "host"}
	if _, ok := buildScanSQL(d, "['/a/x.parquet']"); ok {
		t.Fatal("a star mixed with columns must not build")
	}
}

// tier-guard plus sel-1's anchor: what ConvertedSQL must look like for the engine's
// local list to answer, and for `*` to have its anchor.
// The arcx_plan reason each refusal detail maps to.
var reasonFor = map[string]string{
	"no schema anchor first": planStarNoAnchor,
	"does not parse":         planReadUnparsed,
	"no local data file":     planNoLocalData,
	"open-compaction":        planOpenCompactionSQL,
	"outside":                planOutsideLocal,
	"exactly one":            planNotOneRead,
	"not canonical":          planNotCanonical,
}

func TestTierGuardAndStarAnchor(t *testing.T) {
	const hot = "/data/db/m/"
	isAnchor := func(p string) bool { return p == "/up/schema/abc.parquet" || p == "/up/schema/o'k.parquet" }
	for _, c := range []struct {
		name, sql, anchor, reason string
	}{
		{"anchor first, hot partitions", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/2026/01/01/00/*.parquet'], hive_partitioning=false, union_by_name=true) WHERE x = 1", "/up/schema/abc.parquet", ""},
		{"bare hot glob, no anchor", "SELECT count(*) FROM read_parquet('/data/db/m/**/*.parquet', hive_partitioning=false)", "", "no schema anchor first"},
		{"quote in a path", "SELECT * FROM read_parquet(['/up/schema/o''k.parquet', '/data/db/m/a''b.parquet'], hive_partitioning=false)", "/up/schema/o'k.parquet", ""},
		{"literal mentioning read_parquet is not a call", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/a.parquet']) WHERE msg = 'read_parquet(''/etc/x'')'", "/up/schema/abc.parquet", ""},
		{"case variant is a call", "SELECT * FROM READ_PARQUET(['/up/schema/abc.parquet', '/data/db/m/a.parquet'])", "/up/schema/abc.parquet", ""},
		{"anchor alone (#928, or cold-only noTierRead)", "SELECT * FROM read_parquet('/up/schema/abc.parquet', hive_partitioning=false, union_by_name=true)", "", "no local data file"},
		{"anchor alone in a list", "SELECT * FROM read_parquet(['/up/schema/abc.parquet'], hive_partitioning=false)", "", "no local data file"},
		{"open-compaction exclusion", "SELECT * FROM (SELECT * EXCLUDE (__arc_file) FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/a.parquet'], filename='__arc_file') WHERE __arc_file NOT IN ('/data/db/m/b.parquet'))", "", "open-compaction"},
		{"cold tier", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/a.parquet', 's3://cold/db/m/2025/01/01/x.parquet'], hive_partitioning=false)", "", "outside"},
		{"cold only", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', 'azure://c/db/m/**/*.parquet'])", "", "outside"},
		{"local cold directory", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/coldstore/db/m/x.parquet'])", "", "outside"},
		{"sibling measurement prefix", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m2/a.parquet'])", "", "outside"},
		{"another measurement's anchor", "SELECT * FROM read_parquet(['/up/schema/zzz.parquet', '/data/db/m/a.parquet'])", "", "outside"},
		{"anchor not first", "SELECT * FROM read_parquet(['/data/db/m/a.parquet', '/up/schema/abc.parquet'])", "", "no schema anchor first"},
		{"two reads", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/a.parquet']) UNION ALL SELECT * FROM read_parquet(['/data/db/m/b.parquet'])", "", "exactly one"},
		{"unterminated", "SELECT * FROM read_parquet(['/up/schema/abc.parquet", "", "does not parse"},
		{"unclosed list", "SELECT * FROM read_parquet(['/up/schema/abc.parquet' '/data/db/m/a.parquet'])", "", "does not parse"},
		{"no read", "SELECT 1", "", "does not parse"},
		{"path expression", "SELECT * FROM read_parquet('/data/db/m/' || 'a.parquet')", "", "does not parse"},
		{"quoted call", "SELECT * FROM \"read_parquet\"(['/up/schema/abc.parquet', '/data/db/m/a.parquet'])", "", "does not parse"},
		{"parquet_scan", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/a.parquet']) UNION ALL SELECT * FROM parquet_scan('/x.parquet')", "", "does not parse"},
		{"dot-dot", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/../other/a.parquet'])", "", "not canonical"},
		{"brace set", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/{a,b}/x.parquet'])", "", "not canonical"},
		{"column named like the wrapper's", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/a.parquet']) WHERE host = '__arc_file'", "/up/schema/abc.parquet", ""},
		{"empty", "", "", "does not parse"},
	} {
		reads, why := tierGuard(c.sql, hot, isAnchor)
		anchor := ""
		if !why.refused() {
			anchor, why = starAnchor(reads, isAnchor)
		}
		if anchor != c.anchor || (c.reason == "") != !why.refused() || !strings.Contains(why.detail, c.reason) {
			t.Errorf("%s: got %q reason %+v, want %q reason ~%q", c.name, anchor, why, c.anchor, c.reason)
		}
		if want := reasonFor[c.reason]; c.reason != "" && why.reason != want {
			t.Errorf("%s: arcx_plan reason %q, want %q", c.name, why.reason, want)
		}
	}
	if _, why := starAnchor([][]string{{"/up/schema/abc.parquet", "/data/db/m/a.parquet"}}, nil); why.reason != planStarNoAnchor {
		t.Error("no registry predicate: no anchor")
	}
}
