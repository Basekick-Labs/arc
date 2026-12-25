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

// pr-ct: a bare current_timestamp prunes partitions only when the
// measurement's complete schema anchor shows no column of that name
// (pruneWithAnchor sets the flag); otherwise DuckDB may bind the column, and
// every partition the rest of the WHERE allows is read.
func TestQueryCurrentTimestampPrunesOnlyWithoutTheColumn(t *testing.T) {
	now := time.Now().UTC()
	old, recent := now.Add(-30*time.Hour), now.Add(-5*time.Minute)
	// The old partition, or the unpruned glob that holds it.
	readsOld := func(tr string) bool {
		return strings.Contains(tr, old.Format("2006/01/02/15")) || strings.Contains(tr, "/**/")
	}
	sql := func(m string) string {
		return "SELECT * FROM sch." + m + " WHERE time > current_timestamp - INTERVAL '1 hour'"
	}

	// Complete anchor without the column: pruned to the last hour, as now().
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	e.write("sch", "plain", old, map[string]interface{}{"v": []int64{1}})
	e.write("sch", "plain", recent, map[string]interface{}{"v": []int64{2}})
	require.True(t, e.reg.IsComplete("sch", "plain"))
	tr := e.h.convertSQLToStoragePaths(context.Background(), sql("plain"))
	require.False(t, readsOld(tr), tr)
	require.Equal(t, 1, e.mustRows(sql("plain")).RowCount)
	nowTr := e.h.convertSQLToStoragePaths(context.Background(), "SELECT * FROM sch.plain WHERE time > now() - INTERVAL '1 hour'")
	require.False(t, readsOld(nowTr), nowTr)

	// Complete anchor with the column: no bound from it.
	e.write("sch", "col", old, map[string]interface{}{"current_timestamp": []int64{1}})
	e.write("sch", "col", recent, map[string]interface{}{"v": []int64{2}})
	require.True(t, e.reg.IsComplete("sch", "col"))
	tr = e.h.convertSQLToStoragePaths(context.Background(), sql("col"))
	require.True(t, readsOld(tr), tr)

	// An anchor not known to be complete: no bound either.
	inc := newFieldSchemaEnv(t, fieldschema.Options{}, false)
	inc.write("sch", "legacy", old, map[string]interface{}{"v": []int64{1}})
	inc.buf.SetFieldSchema(inc.reg)
	inc.write("sch", "legacy", recent, map[string]interface{}{"v": []int64{2}})
	require.False(t, inc.reg.IsComplete("sch", "legacy"))
	tr = inc.h.convertSQLToStoragePaths(context.Background(), sql("legacy"))
	require.True(t, readsOld(tr), tr)
	require.Equal(t, 1, inc.mustRows(sql("legacy")).RowCount)
}
