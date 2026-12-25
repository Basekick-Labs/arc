//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/arcxengine"
)

// rt-2 end to end: columns whose names only CONTAIN a session-setting token — the
// motivating `ClientTimeZone`, an IoT `device_timezone` tag, columns named exactly
// `timezone` or `null_order`, `collated_at`, `default_ordering`, a map key
// `tags['timezone']` — route, are served by the engine, and match DuckDB. Before rt-2 each declined as `tz_setting` / `collation` / `null_order`.
func TestRT2NamesContainingATokenAreServed(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { db.Close() })
	base := t.TempDir()
	dir := filepath.Join(base, "iot", "sensors", "2026", "02", "03", "10")
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(dir, "a.parquet")
	if _, err := db.Exec(`COPY (
		SELECT TIMESTAMPTZ '2026-02-03 10:00:00+00' + to_seconds(r) AS time,
		       'h' || (r % 7) AS host,
		       ['America/New_York', 'Europe/Berlin', 'UTC', NULL][1 + r % 4] AS device_timezone,
		       ((r % 25) - 12)::SMALLINT AS ClientTimeZone,
		       ['utc', 'cet', 'pst'][1 + r % 3] AS timezone,
		       (1700000000 + r * 13)::BIGINT AS collated_at,
		       (r % 5)::INTEGER AS default_ordering,
		       (r % 3)::INTEGER AS null_order,
		       MAP {'timezone': ['utc', 'cet'][1 + r % 2], 'site': 's' || (r % 3)} AS tags,
		       (r * 0.25)::DOUBLE AS value
		FROM range(6000) t(r)
		) TO '` + file + `' (FORMAT parquet, ROW_GROUP_SIZE 1000)`); err != nil {
		t.Fatal(err)
	}
	deps := withLocalRead(t, newLocalDeps(t, base), "iot", "sensors")
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}

	for _, q := range []string{
		"SELECT avg(ClientTimeZone), count(*) FROM sensors",
		"SELECT device_timezone, count(*), avg(value) FROM sensors GROUP BY device_timezone",
		"SELECT timezone, sum(value) FROM sensors GROUP BY timezone",
		"SELECT min(collated_at), max(collated_at) FROM sensors",
		"SELECT default_ordering, count(*) FROM sensors GROUP BY default_ordering",
		"SELECT count(*) FROM sensors WHERE device_timezone = 'Europe/Berlin'",
		"SELECT host, avg(ClientTimeZone) FROM sensors WHERE timezone = 'cet' GROUP BY host",
		"SELECT null_order, count(*) FROM sensors GROUP BY null_order",
		// A map key named like a setting is data (tech-lead decision).
		"SELECT count(DISTINCT tags['timezone']) FROM sensors",
		"SELECT count(*) FROM sensors WHERE tags['timezone'] = 'cet'",
	} {
		ctx := context.Background()
		d := Decide(q, "iot", deps)
		if !d.Eligible {
			t.Fatalf("not routed: %s", q)
		}
		plan, ok := deps.planEngine(ctx, d)
		if !ok {
			t.Fatalf("planEngine declined: %s", q)
		}
		reader, err := arcxengine.QueryStream(plan.sql, d.Ctx)
		if err != nil {
			t.Fatalf("engine did not serve (%v):\n user %s\n engine %s", err, q, plan.sql)
		}
		rec, err := drainReaderToRecord(reader, ShadowMaxRows)
		reader.Release()
		if err != nil {
			t.Fatal(err)
		}
		d.memberSQL = memberSQLFor(d, plan)
		oracle := deps
		oracle.ConvertedSQL = strings.Replace(q, "FROM sensors", "FROM read_parquet('"+file+"')", 1)
		diff, err := oracle.compareToOracle(ctx, d, rec)
		rows := rec.NumRows()
		rec.Release()
		if err != nil {
			t.Fatalf("oracle: %v\n%s", err, q)
		}
		if diff != "" {
			t.Fatalf("shadow diff %q\n%s", diff, q)
		}
		if rows == 0 {
			t.Fatalf("vacuous: 0 rows\n%s", q)
		}
	}
}
