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
