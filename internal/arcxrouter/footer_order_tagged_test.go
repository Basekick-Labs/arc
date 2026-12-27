//go:build cgo && arcx_engine

package arcxrouter

import (
	"context"
	"database/sql"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"

	"github.com/basekick-labs/arc/internal/storage"
)

// engineStderr runs fn with the process's stderr captured: the engine reports which
// path answered there ("arcx scan cost" for a row scan, "arcx filtered footer-agg"
// for a footer answer with a time filter, nothing for an unfiltered footer answer).
// Not for parallel tests.
func engineStderr(t *testing.T, fn func()) string {
	t.Helper()
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	saved, err := syscall.Dup(2)
	if err != nil {
		t.Fatal(err)
	}
	if err := syscall.Dup2(int(w.Fd()), 2); err != nil {
		t.Fatal(err)
	}
	done := make(chan string)
	go func() {
		b, _ := io.ReadAll(r)
		done <- string(b)
	}()
	fn()
	if err := syscall.Dup2(saved, 2); err != nil {
		t.Fatal(err)
	}
	syscall.Close(saved)
	w.Close()
	return <-done
}

// bn-1b deep review LOW-2: a footer query's ORDER BY 1 is sent to the engine, so the
// served order is asked for, not read off the engine's bucket map. The engine still
// answers it from footers, and its order matches DuckDB's ORDER BY 1 (the NULL bucket
// last) over files written out of order, each with NULL times and its rows in
// reverse time order.
func TestFooterOrderByBucketIsSentAndServedFromFooters(t *testing.T) {
	db, err := sql.Open("duckdb", "")
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	db.SetMaxOpenConns(1)
	if _, err := db.Exec("SET GLOBAL TimeZone='UTC'"); err != nil {
		t.Fatal(err)
	}
	base := t.TempDir()
	for _, h := range []int{5, 1, 3, 0, 4, 2} {
		dir := filepath.Join(base, "prod", "cpu", "2024", "01", "01", fmt.Sprintf("%02d", h))
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		q := fmt.Sprintf(`COPY (SELECT CASE WHEN g %% 5 = 2 THEN NULL ELSE TIMESTAMPTZ '2024-01-01 %02d:00:00+00' + INTERVAL ((9-g)*6) MINUTE END AS time,
 (g*1.0)::DOUBLE AS v FROM range(10) r(g)) TO '%s' (FORMAT parquet)`, h, filepath.Join(dir, "f.parquet"))
		if _, err := db.Exec(q); err != nil {
			t.Fatal(err)
		}
	}
	deps := newLocalDeps(t, base)
	deps.DB = db
	deps.AllowedDirs = []string{base + "/"}
	deps.Metrics = &serveRecorder{}
	glob, err := storage.GetStoragePath(deps.Storage, "prod", "cpu")
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	const w = ` WHERE time >= '2024-01-01T01:00:00Z' AND time < '2024-01-01T04:00:00Z'`
	for _, c := range []struct {
		q        string
		filtered bool
	}{
		{"SELECT date_trunc('hour', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1", false},
		{"SELECT date_trunc('day', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1", false},
		{"SELECT date_trunc('month', time), count(*) FROM cpu GROUP BY 1 ORDER BY 1", false},
		{"SELECT date_trunc('hour', time), count(*) FROM cpu" + w + " GROUP BY 1 ORDER BY 1", true},
		{"SELECT date_trunc('minute', time), count(*) FROM cpu" + w + " GROUP BY 1 ORDER BY 1", true},
	} {
		read := "FROM read_parquet(" + quotePath(glob) + ", hive_partitioning=false)"
		oracle := strings.Replace(c.q, "FROM cpu", read, 1)
		deps.ConvertedSQL = oracle
		d := Decide(c.q, "prod", deps)
		if !d.Eligible || d.Shape != ShapeDateTruncCent || !d.OrderByBucket {
			t.Fatalf("%s: not routed as an ordered footer query (%v, %s, %v)", c.q, d.Eligible, d.Shape, d.OrderByBucket)
		}
		plan, ok := deps.planEngine(ctx, d)
		if !ok {
			t.Fatalf("%s: planEngine declined", c.q)
		}
		if !strings.HasSuffix(plan.sql, " GROUP BY 1 ORDER BY 1") {
			t.Fatalf("%s: the engine SQL does not carry ORDER BY 1: %s", c.q, plan.sql)
		}
		var rec interface{ Release() }
		var diff string
		log := engineStderr(t, func() {
			r, refused := deps.serveQuery(d, plan, "bn-1b test")
			ok := r != nil && refused == nil
			if !ok {
				t.Errorf("%s: not served", c.q)
				return
			}
			got, err := drainReaderToRecord(r, ShadowMaxRows)
			r.Release()
			if err != nil {
				t.Errorf("%s: %v", c.q, err)
				return
			}
			rec = got
			rows, err := db.QueryContext(ctx, oracle)
			if err != nil {
				t.Errorf("%s: DuckDB: %v", c.q, err)
				return
			}
			duck, err := canonicalFromRows(rows)
			rows.Close()
			if err != nil {
				t.Errorf("%s: DuckDB rows: %v", c.q, err)
				return
			}
			nulls := 0
			for _, row := range duck.rows {
				if row.bucketNull {
					nulls++
				}
			}
			if !c.filtered && (nulls != 1 || !duck.rows[len(duck.rows)-1].bucketNull) {
				t.Errorf("%s: DuckDB's NULL bucket is not the last row; the fixture is vacuous", c.q)
			}
			diff = compareResults(got, duck, true)
		})
		if rec != nil {
			rec.Release()
		}
		if diff != "" {
			t.Errorf("%s: %s", c.q, diff)
		}
		if strings.Contains(log, "arcx scan cost") {
			t.Errorf("%s: answered by a row scan, not from footers:\n%s", c.q, log)
		}
		if c.filtered && !strings.Contains(log, "arcx filtered footer-agg") {
			t.Errorf("%s: no footer answer reported:\n%s", c.q, log)
		}
	}
	// Without ORDER BY 1 the engine SQL carries none.
	q := "SELECT date_trunc('hour', time), count(*) FROM cpu GROUP BY 1"
	d := Decide(q, "prod", Deps{Mode: ModeShadow})
	if sql, ok := engineSQLFor(d, "['/p.parquet']"); !ok || strings.Contains(sql, "ORDER BY") {
		t.Fatalf("%s: engine SQL %q", q, sql)
	}
}
