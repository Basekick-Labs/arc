//go:build cgo && arcx_engine

package api

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/storage"
)

// entries-parity decides "DuckDB reads the whole tree" by finding the measurement's
// `**` glob, spelled as storage.GetStoragePath spells it, in the read. Pin that the
// rewriter's unpruned read carries exactly that string and a pruned one does not.
func TestArcxEntriesParityUnprunedReadSpelling(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	for h := 0; h < 2; h++ {
		e.write("sch", "m", time.Date(2026, 1, 1, h, 0, 0, 0, time.UTC), map[string]interface{}{"v": []int64{int64(h)}})
	}
	glob, err := storage.GetStoragePath(e.backend, "sch", "m")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if tr := e.h.convertSQLToStoragePaths(ctx, "SELECT count(*) FROM sch.m"); !strings.Contains(tr, "'"+glob+"'") {
		t.Fatalf("unpruned read lacks the glob %q:\n%s", glob, tr)
	}
	bounded := "SELECT count(*) FROM sch.m WHERE time >= '2026-01-01T00:00:00Z' AND time < '2026-01-01T01:00:00Z'"
	if tr := e.h.convertSQLToStoragePaths(ctx, bounded); strings.Contains(tr, "'"+glob+"'") {
		t.Fatalf("a pruned read must not be the whole glob:\n%s", tr)
	}
}

// Edge-sync hub: a spoke's files land at {spoke}/{db}/{m}/Y/M/D/H, so relative to the
// routed measurement (database = spoke, measurement = its db) they sit one level off
// Arc's layout. entries-parity serves them only because the rewriter's read there is
// always the whole `**` glob (the pruner's patterns are one level too shallow, so it
// falls back): the engine's full listing then equals DuckDB's read. Pin that coupling.
func TestArcxEntriesParitySpokeNamespaceReadIsUnpruned(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	for h := 8; h < 12; h++ {
		e.write("tmp", "cpu", time.Date(2026, 2, 3, h, 0, 0, 0, time.UTC), map[string]interface{}{"v": []float64{float64(h)}})
	}
	ctx := context.Background()
	keys, err := e.backend.List(ctx, "tmp/cpu/")
	if err != nil || len(keys) == 0 {
		t.Fatalf("fixture: %v %v", keys, err)
	}
	for _, k := range keys {
		data, err := e.backend.Read(ctx, k)
		if err != nil {
			t.Fatal(err)
		}
		if err := e.backend.Write(ctx, "spoke1/prod/"+strings.TrimPrefix(k, "tmp/"), data); err != nil {
			t.Fatal(err)
		}
	}
	glob, err := storage.GetStoragePath(e.backend, "spoke1", "prod")
	if err != nil {
		t.Fatal(err)
	}
	for _, q := range []string{
		`SELECT count(*) FROM "spoke1".prod`,
		`SELECT count(*) FROM "spoke1".prod WHERE time >= '2026-02-03T09:00:00Z' AND time < '2026-02-03T11:00:00Z'`,
		`SELECT avg(v) FROM "spoke1".prod WHERE time >= '2026-02-03T09:00:00Z'`,
	} {
		tr := e.h.convertSQLToStoragePaths(ctx, q)
		if !strings.Contains(tr, "'"+glob+"'") {
			t.Fatalf("%s: the spoke read must be the whole glob %q:\n%s", q, glob, tr)
		}
	}
}
