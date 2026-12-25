//go:build cgo && arcx_engine

package api

import (
	"context"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/arcxrouter"
	"github.com/basekick-labs/arc/internal/fieldschema"
	"github.com/basekick-labs/arc/internal/storage"
)

// read-expansion through Arc's real rewriter: for every routed shape family and range
// form, the engine's file list equals the files DuckDB's read opens (DuckDB's own
// `filename` column is the oracle). That includes a copy misfiled into a VALID but
// wrong hour (a pruned read skips it on both sides) and a future-stamped partition a
// start-only range keeps through the rewriter's open-end discovery (#661).
func TestArcxReadExpansionEqualsDuckDBsRead(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	now := time.Now().UTC().Truncate(time.Hour)
	for h := 1; h <= 4; h++ {
		e.write("sch", "m", now.Add(-time.Duration(h)*time.Hour), map[string]interface{}{"host": []string{"a", "b"}, "v": []float64{float64(h), 1}})
	}
	e.write("sch", "m", now.Add(72*time.Hour), map[string]interface{}{"host": []string{"f"}, "v": []float64{9}})
	ctx := context.Background()
	// A copy of an hour's file misfiled into another valid hour.
	keys, err := e.backend.List(ctx, "sch/m/")
	if err != nil || len(keys) == 0 {
		t.Fatalf("fixture: %v %v", keys, err)
	}
	data, _ := e.backend.Read(ctx, keys[0])
	misfiled := "sch/m/" + now.Add(-10*time.Hour).Format("2006/01/02/15") + "/misfiled.parquet"
	if err := e.backend.Write(ctx, misfiled, data); err != nil {
		t.Fatal(err)
	}
	local := e.backend.(*storage.LocalBackend)
	isAnchor := func(p string) bool { return e.reg.IsLocalAnchorFor(p, "sch", "m") }
	start := now.Add(-3 * time.Hour).Format(time.RFC3339)
	end := now.Add(-1 * time.Hour).Format(time.RFC3339)
	bounded := " WHERE time >= '" + start + "' AND time < '" + end + "'"
	startOnly := " WHERE time >= '" + start + "'"
	for _, body := range []string{
		"SELECT count(*) FROM sch.m",
		"SELECT avg(v) FROM sch.m",
		"SELECT host, count(*) FROM sch.m",
		"SELECT host, v FROM sch.m",
		"SELECT * FROM sch.m",
	} {
		for _, where := range []string{"", bounded, startOnly} {
			q := body + where
			if strings.HasPrefix(body, "SELECT host, count(*)") {
				q += " GROUP BY host"
			}
			tr := e.h.convertSQLToStoragePaths(ctx, q)
			got, reason, err := arcxrouter.EngineFiles(ctx, local, "sch", "m", tr, isAnchor)
			if err != nil || reason != "" {
				t.Fatalf("%s: not planned (%s, %v)\n%s", q, reason, err, tr)
			}
			want := duckReadFiles(t, e, tr, isAnchor, local.GetBasePath())
			if !reflect.DeepEqual(got, want) {
				t.Errorf("%s:\n engine %v\n duckdb %v\n read: %s", q, got, want, tr)
			}
			if where == "" && !containsSuffix(got, "misfiled.parquet") {
				t.Errorf("%s: the whole-tree read reads the misfiled copy on both sides", q)
			}
			if where == bounded && strings.Contains(tr, "**") {
				t.Fatalf("%s: the fixture needs a pruned read: %s", q, tr)
			}
			if where == bounded {
				for _, k := range got {
					if k == misfiled {
						t.Errorf("%s: a pruned read must skip the misfiled copy", q)
					}
				}
			}
			if where == startOnly && !containsSuffix(got, now.Add(72*time.Hour).Format("2006/01/02/15")) {
				t.Errorf("%s: a start-only read keeps the future-stamped partition (open end)", q)
			}
		}
	}
}

// duckReadFiles is the set of data files DuckDB's read in tr opens, as backend keys.
func duckReadFiles(t *testing.T, e *fieldSchemaEnv, tr string, isAnchor func(string) bool, base string) []string {
	t.Helper()
	i := strings.Index(tr, "read_parquet(")
	j := strings.Index(tr[i:], "hive_partitioning")
	if i < 0 || j < 0 {
		t.Fatalf("unexpected read: %s", tr)
	}
	arg := strings.TrimSpace(strings.TrimSuffix(strings.TrimSpace(tr[i+len("read_parquet("):i+j]), ","))
	rows, err := e.duck.DB().Query("SELECT DISTINCT filename FROM read_parquet(" + arg + ", filename=true, union_by_name=true)")
	if err != nil {
		t.Fatalf("oracle: %v\n%s", err, arg)
	}
	defer rows.Close()
	var out []string
	for rows.Next() {
		var f string
		if err := rows.Scan(&f); err != nil {
			t.Fatal(err)
		}
		if isAnchor(f) {
			continue
		}
		rel, err := filepath.Rel(base, f)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, filepath.ToSlash(rel))
	}
	sort.Strings(out)
	return out
}

func containsSuffix(keys []string, part string) bool {
	for _, k := range keys {
		if strings.Contains(k, part) {
			return true
		}
	}
	return false
}
