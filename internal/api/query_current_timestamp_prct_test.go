//go:build duckdb_arrow

package api

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/stretchr/testify/require"
)

// pr-ct: a bare current_timestamp never prunes partitions: DuckDB may bind a
// column of that name, and no schema signal proves it absent across tiers and
// peers. Even a complete anchor without the column reads every partition the
// rest of the WHERE allows; now() prunes, and the answers agree.
func TestQueryCurrentTimestampNeverPrunes(t *testing.T) {
	now := time.Now().UTC()
	old, recent := now.Add(-30*time.Hour), now.Add(-5*time.Minute)
	readsOld := func(tr string) bool {
		return strings.Contains(tr, old.Format("2006/01/02/15")) || strings.Contains(tr, "/**/")
	}
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	e.write("sch", "plain", old, map[string]interface{}{"v": []int64{1}})
	e.write("sch", "plain", recent, map[string]interface{}{"v": []int64{2}})
	require.True(t, e.reg.IsComplete("sch", "plain"))
	ct := "SELECT * FROM sch.plain WHERE time > current_timestamp - INTERVAL '1 hour'"
	nw := "SELECT * FROM sch.plain WHERE time > now() - INTERVAL '1 hour'"
	tr := e.h.convertSQLToStoragePaths(context.Background(), ct)
	require.True(t, readsOld(tr), tr)
	require.False(t, readsOld(e.h.convertSQLToStoragePaths(context.Background(), nw)))
	require.Equal(t, 1, e.mustRows(ct).RowCount)
	require.Equal(t, 1, e.mustRows(nw).RowCount)

	e.write("sch", "col", old, map[string]interface{}{"current_timestamp": []int64{1}})
	e.write("sch", "col", recent, map[string]interface{}{"v": []int64{2}})
	require.True(t, readsOld(e.h.convertSQLToStoragePaths(context.Background(), strings.Replace(ct, "plain", "col", 1))))
}
