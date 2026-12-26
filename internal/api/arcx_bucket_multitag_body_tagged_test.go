//go:build cgo && arcx_engine

package api

import (
	"bytes"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/arcxrouter"
	"github.com/basekick-labs/arc/internal/fieldschema"
)

// mt-1: a time bucket beside two to four tags is served by arcx and the response
// is the router-off body: JSON byte for byte (but the elapsed time and the
// response timestamp), msgpack decoded alike, Arrow IPC byte for byte. Under
// ORDER BY 1 alone DuckDB leaves a bucket's rows in no particular order, so a body
// compare needs a total order: RAW01 verbatim runs over a measurement with one
// group per bucket, and the multi-group buckets are ordered by every key. Written
// by Arc's own ingest; no NULLs (Arrow leaves the bytes under a NULL undefined).
func TestArcxBucketMultiTagBodiesEqualTheDuckDBPath(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	day := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	hosts := [][]string{{"a"}, {"b"}, {"c"}}
	regions := [][]string{{"eu"}, {"us"}, {"eu"}}
	for h := 0; h < 3; h++ {
		at := day.Add(time.Duration(h) * time.Hour)
		e.write("mydb", "solo", at, map[string]interface{}{
			"host": hosts[h], "region": regions[h], "usage_idle": []float64{float64(h) + 0.5},
		})
		e.write("mydb", "cpu", at, map[string]interface{}{
			"host":       []string{"a", "b", "a", "b", "a"},
			"region":     []string{"eu", "eu", "us", "us", "eu"},
			"zone":       []string{"z1", "z2", "z1", "z2", "z2"},
			"note":       []string{"n1", "n1", "n2", "n2", "n1"},
			"usage_idle": []float64{2, float64(h), 0.5, 7, 4},
		})
	}
	const w = `(time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-01T03:00:00Z'`
	const b = `to_timestamp((epoch_ns(time) // 1000000000 // 300) * 300) AS "time"`
	for _, q := range []string{
		`SELECT ` + b + `, "host", "region", max("usage_idle") AS "max" FROM "solo" WHERE ` + w + ` GROUP BY 1, 2, 3 ORDER BY 1`,
		`SELECT ` + b + `, "host", "region", max("usage_idle") AS "max" FROM "cpu" WHERE ` + w + ` GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`,
		`SELECT ` + b + `, "host", "region", "zone", min("usage_idle") AS "min", count(*) AS "n" FROM "cpu" WHERE ` + w + ` GROUP BY 1, 2, 3, 4 ORDER BY 1 DESC, 2, 3, 4`,
		`SELECT ` + b + `, "host", "region", "zone", "note", max("usage_idle") AS "max" FROM "cpu" WHERE ` + w + ` GROUP BY 1, 2, 3, 4, 5 ORDER BY 1, 2, 3, 4 LIMIT 6`,
		`SELECT date_trunc('hour', time), host, region, count(*) FROM cpu WHERE ` + w + ` GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`,
		`SELECT date_trunc('hour', time) AS "time", "host", "region", sum("usage_idle") AS "sum" FROM "cpu" WHERE ` + w + ` GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`,
	} {
		if d := arcxrouter.Decide(q, "mydb", arcxrouter.Deps{Mode: arcxrouter.ModeServe}); !d.Eligible || len(d.TagKeys) < 2 {
			t.Fatalf("%s: not routed as a bucket with tags", q)
		}
		bodies := map[arcxrouter.Mode][3][]byte{}
		for _, mode := range []arcxrouter.Mode{arcxrouter.ModeOff, arcxrouter.ModeServe} {
			setArcxModeForTest(t, mode)
			before := arcxServedCount()
			js, jb := e.postBody("/api/v1/query", q, "mydb")
			as, ab := e.postBody("/api/v1/query/arrow", q, "mydb")
			ms, mb := e.postBody("/api/v1/query/msgpack", q, "mydb")
			if js != 200 || as != 200 || ms != 200 {
				t.Fatalf("%s (%v): status json %d arrow %d msgpack %d: %s", q, mode, js, as, ms, jb)
			}
			served := arcxServedCount() - before
			if want := map[arcxrouter.Mode]int64{arcxrouter.ModeOff: 0, arcxrouter.ModeServe: 3}[mode]; served != want {
				t.Fatalf("%s (%v): arcx served %d of the three requests, want %d", q, mode, served, want)
			}
			bodies[mode] = [3][]byte{volatileJSON.ReplaceAll(jb, nil), ab, stableMsgPack(t, mb)}
		}
		off, on := bodies[arcxrouter.ModeOff], bodies[arcxrouter.ModeServe]
		if !bytes.Contains(off[0], []byte(`"row_count":`)) || bytes.Contains(off[0], []byte(`"row_count":0`)) {
			t.Errorf("%s: no rows; the fixture is vacuous: %s", q, off[0])
		}
		if !bytes.Equal(off[0], on[0]) {
			t.Errorf("%s: JSON bodies differ\n off   %s\n serve %s", q, off[0], on[0])
		}
		if !bytes.Equal(off[2], on[2]) {
			t.Errorf("%s: msgpack bodies differ\n off   %s\n serve %s", q, off[2], on[2])
		}
		if !bytes.Equal(off[1], on[1]) {
			t.Errorf("%s: Arrow IPC bodies differ (%d and %d bytes)\n off   %s\n serve %s", q, len(off[1]), len(on[1]), ipcSummary(t, off[1]), ipcSummary(t, on[1]))
		}
	}
}
