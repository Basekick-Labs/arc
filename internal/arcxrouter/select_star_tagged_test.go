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

func TestAnchorFromConvertedSQL(t *testing.T) {
	isAnchor := func(p string) bool { return strings.HasPrefix(p, "/up/schema/") }
	for _, c := range []struct {
		name, sql, want string
		ok              bool
	}{
		{"listed first", "SELECT * FROM read_parquet(['/up/schema/abc.parquet', '/data/db/m/2026/01/01/00/a.parquet'], hive_partitioning=false, union_by_name=true) WHERE x = 1", "/up/schema/abc.parquet", true},
		{"alone (#928 empty range)", "SELECT * FROM read_parquet('/up/schema/abc.parquet', hive_partitioning=false, union_by_name=true)", "/up/schema/abc.parquet", true},
		{"quote in the path", "SELECT * FROM read_parquet(['/up/schema/o''k.parquet', '/d/a.parquet'], hive_partitioning=false)", "/up/schema/o'k.parquet", true},
		{"excluded files wrapper", "SELECT * FROM (SELECT * EXCLUDE (_f) FROM read_parquet(['/up/schema/abc.parquet', '/d/a.parquet'], filename='_f') WHERE _f NOT IN ('/d/b.parquet'))", "/up/schema/abc.parquet", true},
		{"no anchor", "SELECT * FROM read_parquet(['/data/db/m/a.parquet', '/data/db/m/b.parquet'], hive_partitioning=false)", "", false},
		{"bare data path", "SELECT * FROM read_parquet('/data/db/m/**/*.parquet', hive_partitioning=false)", "", false},
		{"anchor not first", "SELECT * FROM read_parquet(['/data/a.parquet', '/up/schema/abc.parquet'])", "", false},
		{"two reads (tiering)", "SELECT * FROM read_parquet(['/up/schema/abc.parquet']) UNION ALL SELECT * FROM read_parquet(['/up/schema/abc.parquet'])", "", false},
		{"unterminated", "SELECT * FROM read_parquet(['/up/schema/abc.parquet", "", false},
		{"empty", "", "", false},
	} {
		got, ok := anchorFromConvertedSQL(c.sql, isAnchor)
		if ok != c.ok || got != c.want {
			t.Errorf("%s: got %q ok=%v, want %q ok=%v", c.name, got, ok, c.want, c.ok)
		}
	}
	if _, ok := anchorFromConvertedSQL("SELECT * FROM read_parquet(['/up/schema/abc.parquet'])", nil); ok {
		t.Error("no registry predicate: no anchor")
	}
}
