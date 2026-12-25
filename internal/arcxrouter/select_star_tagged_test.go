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

func TestStarAnchor(t *testing.T) {
	isAnchor := func(p string) bool { return strings.HasPrefix(p, "/up/schema/") }
	for _, c := range []struct {
		name, sql, want, reason string
	}{
		{"listed first", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/2026/01/01/00/a.parquet'], hive_partitioning=false, union_by_name=true) WHERE x = 1", "/up/schema/abc.parquet", ""},
		{"alone (#928 empty range)", "SELECT * FROM read_parquet('/up/schema/abc.parquet', hive_partitioning=false, union_by_name=true)", "/up/schema/abc.parquet", ""},
		{"quote in the path", "SELECT * FROM read_parquet(['/up/schema/o''k.parquet', '/d/a''b.parquet'], hive_partitioning=false)", "/up/schema/o'k.parquet", ""},
		{"open-compaction exclusion", "SELECT * FROM (SELECT * EXCLUDE (__arc_file) FROM read_parquet(['/up/schema/abc.parquet', '/d/a.parquet'], filename='__arc_file') WHERE __arc_file NOT IN ('/d/b.parquet'))", "", "open-compaction"},
		{"cold tier", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/d/a.parquet', 's3://cold/db/m/2025/01/01/x.parquet'], hive_partitioning=false)", "", "remote"},
		{"no anchor", "SELECT * FROM read_parquet(['/data/db/m/a.parquet', '/data/db/m/b.parquet'], hive_partitioning=false)", "", "no schema anchor first"},
		{"bare data path", "SELECT * FROM read_parquet('/data/db/m/**/*.parquet', hive_partitioning=false)", "", "no schema anchor first"},
		{"anchor not first", "SELECT * FROM read_parquet(['/data/a.parquet', '/up/schema/abc.parquet'])", "", "no schema anchor first"},
		{"two reads", "SELECT * FROM read_parquet(['/up/schema/abc.parquet']) UNION ALL SELECT * FROM read_parquet(['/up/schema/abc.parquet'])", "", "exactly one"},
		{"unterminated", "SELECT * FROM read_parquet(['/up/schema/abc.parquet", "", "does not parse"},
		{"unclosed list", "SELECT * FROM read_parquet(['/up/schema/abc.parquet' '/d/a.parquet'])", "", "does not parse"},
		{"empty", "", "", "exactly one"},
	} {
		got, reason := starAnchor(c.sql, isAnchor)
		if got != c.want || (c.reason == "") != (reason == "") || !strings.Contains(reason, c.reason) {
			t.Errorf("%s: got %q reason %q, want %q reason ~%q", c.name, got, reason, c.want, c.reason)
		}
	}
	if _, reason := starAnchor("SELECT * FROM read_parquet(['/up/schema/abc.parquet'])", nil); reason == "" {
		t.Error("no registry predicate: no anchor")
	}
}
