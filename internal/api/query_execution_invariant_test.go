//go:build duckdb_arrow

package api

import (
	"context"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/gofiber/fiber/v2"
	"github.com/stretchr/testify/require"
	"testing"
	"time"
)

// Each request that reaches DuckDB contributes exactly one engine outcome.
// The rig removes a real Parquet file during a scan; no engine is mocked.
func TestQueryExecutionOutcomeInvariant(t *testing.T) {
	for _, tc := range []struct {
		name, route string
		plain       bool
	}{
		{"plain_json", "/api/v1/query", true}, {"arrow_json", "/api/v1/query", false},
		{"arrow_ipc", "/api/v1/query/arrow", false}, {"msgpack", "/api/v1/query/msgpack", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			original := arrowJSONQueryFunc
			if tc.plain {
				arrowJSONQueryFunc = nil
			}
			t.Cleanup(func() { arrowJSONQueryFunc = original })
			r, h, arm := newVanishedFileRig(t)
			counts := func() (int64, int64, int64, int64) {
				s := metrics.Get().Snapshot()
				e := s["query_engine_executions"].(map[string]map[string]int64)[metrics.QueryEngineDuckDB]
				return e["success"], e["error"], s["query_success_total"].(int64), s["query_errors_total"].(int64)
			}
			check := func(sql string, status int, success bool) {
				t.Helper()
				a, b, c, d := counts()
				got, _, _, msg, _ := r.query(tc.route, sql)
				require.Equal(t, status, got, msg)
				aa, bb, cc, dd := counts()
				if success {
					require.Equal(t, a+1, aa)
					require.Equal(t, b, bb)
					require.Equal(t, c+1, cc)
					require.Equal(t, d, dd)
				} else {
					require.Equal(t, a, aa)
					require.Equal(t, b+1, bb)
					require.Equal(t, c, cc)
					require.Equal(t, d+1, dd)
				}
			}
			check("SELECT 1", 200, true)
			// A statement DuckDB rejects is the caller's (#1969): 400 on the Arrow
			// paths. The plain database/sql path, used only without the Arrow
			// query function, does not classify and keeps 500.
			statementStatus := 400
			if tc.plain {
				statementStatus = 500
			}
			check("SELECT missing_column FROM range(1)", statementStatus, false)
			const q = "SELECT COUNT(*) FROM db1.cpu WHERE time >= '2026-10-20 08:00:00' AND time < '2026-10-20 12:00:00' AND arc_test_remove_once(v)"
			check(q, 200, true)
			arm("11")
			check(q, 503, false)
			if tc.name == "arrow_json" || tc.name == "msgpack" || tc.name == "plain_json" {
				before := queryMetricInt(t, "query_latency_count")
				check("SELECT COUNT(*) FROM db1.nothing_here", 200, true)
				require.Equal(t, before+1, queryMetricInt(t, "query_latency_count"))
			}
			if tc.name == "arrow_ipc" {
				// The shared deadline now bounds SQL transformation too. A
				// timeout there never reaches an engine, so only aggregate
				// error and timeout counters advance.
				h.queryTimeout = time.Nanosecond
				a, b, c, d := counts()
				before := queryMetricInt(t, "query_timeouts_total")
				// An uncached FROM query avoids both transform-cache and
				// no-transform fast paths, which skip the deadline check.
				got, _, _, msg, _ := r.query(tc.route, "SELECT sum(i) FROM range(100000000) t(i)")
				require.Equal(t, 504, got, msg)
				aa, bb, cc, dd := counts()
				require.Equal(t, a, aa)
				require.Equal(t, b, bb)
				require.Equal(t, c, cc)
				require.Equal(t, d+1, dd)
				require.Equal(t, before+1, queryMetricInt(t, "query_timeouts_total"))

				// Let transformation finish, then expire the context at the
				// existing dispatch seam before falling through to DuckDB.
				// This exercises execution-timeout accounting deterministically.
				originalDispatch := arcxArrowDispatch
				t.Cleanup(func() { arcxArrowDispatch = originalDispatch })
				h.queryTimeout = time.Second
				arcxArrowDispatch = func(_ *QueryHandler, _ *fiber.Ctx, ctx context.Context,
					_ context.CancelFunc, _ time.Time, _, _, _ string, _ int,
					_ func(int64), _ func(), _ func(int), _ func(string)) bool {
					<-ctx.Done()
					return false
				}
				before = queryMetricInt(t, "query_timeouts_total")
				check("SELECT 1", 504, false)
				require.Equal(t, before+1, queryMetricInt(t, "query_timeouts_total"))
			}
		})
	}
}
