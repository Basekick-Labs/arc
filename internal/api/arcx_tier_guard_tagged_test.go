//go:build cgo && arcx_engine

package api

import (
	"context"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/arcxrouter"
	"github.com/basekick-labs/arc/internal/fieldschema"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/tiering"
)

// tier-guard against the reads Arc's own rewriter builds: arcx plans only when DuckDB's
// read is files the engine's local list answers for. Cold-tier and remote paths, a
// cold-only measurement's anchor-only read (with stale local files left behind) and an
// open-compaction exclusion are refused; hot reads, a tiered measurement's hot range
// whose cold side is pruned away included, are not.
func TestArcxTierGuardOnRewriterReads(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	for h := 0; h < 3; h++ {
		e.write("sch", "m", time.Date(2026, 1, 1, h, 0, 0, 0, time.UTC), map[string]interface{}{"host": []string{"a"}, "v": []int64{int64(h)}})
	}
	e.mustRows("SELECT count(*) FROM sch.m") // builds the anchor
	ctx := context.Background()
	hotGlob, err := storage.GetStoragePath(e.backend, "sch", "m")
	if err != nil {
		t.Fatal(err)
	}
	hot := filepath.ToSlash(strings.TrimSuffix(hotGlob, "**/*.parquet"))
	isAnchor := func(p string) bool { return e.reg.IsLocalAnchorFor(p, "sch", "m") }
	guard := func(sql string) string { return arcxrouter.TierGuardReason(sql, hot, isAnchor) }

	// Untiered reads the router plans today.
	for _, q := range []string{
		"SELECT count(*) FROM sch.m",
		"SELECT count(*) FROM sch.m WHERE time >= '2026-01-01T00:00:00Z' AND time < '2026-01-01T02:00:00Z'",
		"SELECT avg(v) FROM sch.m WHERE time >= '2026-01-01T01:00:00Z'",
		"SELECT host, avg(v) FROM sch.m GROUP BY host ORDER BY 2 DESC LIMIT 3",
		"SELECT * FROM sch.m WHERE time >= '2026-01-01T00:00:00Z' AND time < '2026-01-01T02:00:00Z' ORDER BY time LIMIT 10",
		"SELECT date_trunc('hour', time) AS b, count(*) FROM sch.m GROUP BY b",
	} {
		if r := guard(e.h.convertSQLToStoragePaths(ctx, q)); r != "" {
			t.Errorf("%s: refused (%s)", q, r)
		}
	}

	// The exclusion wrapper the open-compaction path adds.
	expr := readParquetExpr("FROM", "", []string{hotGlob}, buildReadParquetOptions())
	uri, _ := storage.ObjectURI(e.backend, "sch/m/2026/01/01/00/x.parquet")
	wrapped := "SELECT count(*) " + sqlutil.ExcludeFiles(expr, openCompactionFileColumn, []string{sqlutil.QuoteStringLiteral(uri)})
	if r := guard(wrapped); !strings.Contains(r, "open-compaction") {
		t.Errorf("exclusion wrapper: %q", r)
	}

	// Tiered reads.
	cold := emptyCold(t, e)
	read := func(tiers map[tiering.Tier]bool, sql string) string {
		e.h.tierView = fakeTierView{tiers: tiers, cold: cold}
		e.h.InvalidateCaches()
		paths := map[tiering.Tier]string{
			tiering.TierHot:  e.h.getStoragePath(ctx, "sch", "m"),
			tiering.TierCold: e.h.storagePathForBackend(ctx, cold, "sch", "m"),
		}
		return e.h.buildMultiTierReadParquet(ctx, "sch", "m", sql, paths, "FROM")
	}
	both := map[tiering.Tier]bool{tiering.TierHot: true, tiering.TierCold: true}
	jan1 := "SELECT count(*) FROM sch.m WHERE time >= '2026-01-01T00:00:00Z' AND time < '2026-01-01T02:00:00Z'"
	src, _ := e.backend.List(ctx, "sch/m/")
	data, _ := e.backend.Read(ctx, src[0])
	if err := cold.Write(ctx, "sch/m/2025/12/01/00/c.parquet", data); err != nil {
		t.Fatal(err)
	}
	for _, c := range []struct {
		name  string
		tiers map[tiering.Tier]bool
		sql   string
		want  string // "" plans; else a fragment of the reason
	}{
		{"cold has data, unbounded", both, "SELECT count(*) FROM sch.m", "outside"},
		{"cold has data, range reaching it", both, "SELECT count(*) FROM sch.m WHERE time >= '2025-12-01T00:00:00Z' AND time < '2026-01-01T02:00:00Z'", "outside"},
		{"hot range, cold pruned away", both, jan1, ""},
		{"hot only rows", map[tiering.Tier]bool{tiering.TierHot: true}, jan1, ""},
	} {
		from := read(c.tiers, c.sql)
		r := guard("SELECT count(*) " + from)
		if (c.want == "") != (r == "") || !strings.Contains(r, c.want) {
			t.Errorf("%s: reason %q, want ~%q\n  read: %s", c.name, r, c.want, from)
		}
	}
}

// A cold-only measurement whose cold side holds nothing: the rewriter answers from the
// anchor alone and deliberately leaves the stale local files out (#1364). The engine's
// local list would read them, so the read is refused.
func TestArcxTierGuardColdOnlyWithStaleLocalFiles(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	e.write("sch", "stale", time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC), map[string]interface{}{"v": []int64{1, 2}})
	e.mustRows("SELECT count(*) FROM sch.stale")
	from := multiTierRead(t, e, fakeTierView{tiers: map[tiering.Tier]bool{tiering.TierCold: true}, cold: emptyCold(t, e)}, "stale")
	local, _ := e.backend.List(context.Background(), "sch/stale/")
	if len(local) == 0 {
		t.Fatal("the fixture needs stale local files")
	}
	hotGlob, _ := storage.GetStoragePath(e.backend, "sch", "stale")
	hot := filepath.ToSlash(strings.TrimSuffix(hotGlob, "**/*.parquet"))
	r := arcxrouter.TierGuardReason("SELECT count(*) "+from, hot, func(p string) bool { return e.reg.IsLocalAnchorFor(p, "sch", "stale") })
	if !strings.Contains(r, "no local data file") {
		t.Fatalf("reason %q\n  read: %s", r, from)
	}
}
