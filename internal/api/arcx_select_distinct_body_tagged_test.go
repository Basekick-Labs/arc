//go:build cgo && arcx_engine

package api

import (
	"bytes"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/arcxrouter"
	"github.com/basekick-labs/arc/internal/fieldschema"
)

// dt-1: SELECT DISTINCT and the aggregate-free GROUP BY over tag keys are served by
// arcx and the response is the router-off body: JSON byte for byte (but the elapsed
// time and the response timestamp), msgpack decoded alike, Arrow IPC byte for byte.
// The measurement has a `value` field, so RAW08's `AS "value"` shadows a column (the
// plan's HIGH finding). Every query is ordered by all its keys (no tie leaves DuckDB
// a choice). Written by Arc's own ingest; no NULLs (Arrow leaves the bytes under a
// NULL undefined).
func TestArcxSelectDistinctBodiesEqualTheDuckDBPath(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	day := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	for h := 0; h < 3; h++ {
		at := day.Add(time.Duration(h) * time.Hour)
		e.write("mydb", "cpu", at, map[string]interface{}{
			"host":   []string{"a", "b", "B", "a", "c", []string{"d", "e", "a"}[h]},
			"region": []string{"eu", "eu", "us", "us", "eu", "eu"},
			"zone":   []string{"z1", "z2", "z1", "Z0", "z2", "z1"},
			"value":  []float64{2, float64(h), 0.5, 7, 4, 9},
		})
	}
	const w = `(time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-01T03:00:00Z'`
	for _, c := range []struct {
		q    string
		keys int
	}{
		// RAW08 verbatim.
		{`SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE ` + w + ` AND "region" = 'eu' ORDER BY 1 LIMIT 101`, 1},
		{`SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE ` + w + ` AND "value" > 1 ORDER BY "value" DESC LIMIT 3`, 1},
		{`SELECT DISTINCT "zone" AS "value" FROM "cpu" WHERE ` + w + ` ORDER BY 1 LIMIT 101`, 1},
		{`SELECT DISTINCT "host", "region" FROM "cpu" WHERE ` + w + ` ORDER BY 1, 2`, 2},
		{`SELECT DISTINCT region AS r, host, zone FROM cpu WHERE ` + w + ` ORDER BY host DESC, r, 3 LIMIT 5 OFFSET 1`, 3},
		{`SELECT "host", "region" FROM "cpu" WHERE ` + w + ` GROUP BY 1, 2 ORDER BY 2, 1`, 2},
		{`SELECT host AS value FROM cpu WHERE ` + w + ` GROUP BY host ORDER BY value`, 1},
	} {
		q := c.q
		if d := arcxrouter.Decide(q, "mydb", arcxrouter.Deps{Mode: arcxrouter.ModeServe}); !d.Eligible || len(d.AggItems) != c.keys {
			t.Fatalf("%s: not routed as a keys-only query", q)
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
		if !bytes.Contains(off[0], []byte(`"row_count":`)) || bytes.Contains(off[0], []byte(`"row_count":0`)) ||
			bytes.Contains(off[0], []byte(`"row_count":1,`)) {
			t.Errorf("%s: fewer than two rows; the fixture is vacuous: %s", q, off[0])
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

// The same with NULL keys: Arc's ingest writes files that lack a tag (drift), so
// union_by_name null-fills it, and a ” tag beside them. JSON and msgpack stay byte
// for byte; Arrow IPC is compared decoded (ipcLogicalDiff), as the bytes under a
// NULL slot are undefined and legitimately differ between the two writers.
func TestArcxSelectDistinctBodiesWithNullKeysEqualTheDuckDBPath(t *testing.T) {
	e := newFieldSchemaEnv(t, fieldschema.Options{}, true)
	day := time.Date(2024, 1, 1, 0, 0, 0, 0, time.UTC)
	e.write("mydb", "cpu", day, map[string]interface{}{
		"host":   []string{"a", "b", "", "a"},
		"region": []string{"eu", "us", "eu", "us"},
		"zone":   []string{"z1", "z2", "z1", "z2"},
		"value":  []float64{1, 2, 3, 4},
	})
	// No region: every row's region is NULL.
	e.write("mydb", "cpu", day.Add(time.Hour), map[string]interface{}{
		"host":  []string{"a", "c", "B"},
		"zone":  []string{"z1", "z1", "z2"},
		"value": []float64{5, 6, 7},
	})
	// No host and no zone.
	e.write("mydb", "cpu", day.Add(2*time.Hour), map[string]interface{}{
		"region": []string{"eu", "ap"},
		"value":  []float64{8, 9},
	})
	const w = `(time) >= '2024-01-01T00:00:00Z' AND (time) < '2024-01-01T03:00:00Z'`
	sawEmpty, ipcBytesDiffer := false, false
	for _, q := range []string{
		`SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE ` + w + ` ORDER BY 1 LIMIT 101`,
		`SELECT DISTINCT "host" AS "value" FROM "cpu" WHERE ` + w + ` ORDER BY 1 DESC NULLS FIRST LIMIT 101`,
		`SELECT DISTINCT "region" AS "value" FROM "cpu" WHERE ` + w + ` AND "value" > 2 ORDER BY 1`,
		`SELECT DISTINCT "host", "region", "zone" FROM "cpu" WHERE ` + w + ` ORDER BY 1, 2, 3`,
		`SELECT DISTINCT region, host FROM cpu WHERE ` + w + ` ORDER BY 1 NULLS FIRST, 2 DESC LIMIT 4 OFFSET 1`,
		`SELECT "zone", "host" FROM "cpu" WHERE ` + w + ` GROUP BY 1, 2 ORDER BY 1, 2`,
	} {
		if d := arcxrouter.Decide(q, "mydb", arcxrouter.Deps{Mode: arcxrouter.ModeServe}); !d.Eligible {
			t.Fatalf("%s: not routed", q)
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
		if !bytes.Contains(off[0], []byte("null")) {
			t.Errorf("%s: no NULL key in the result; the fixture is vacuous: %s", q, off[0])
		}
		if !bytes.Equal(off[0], on[0]) {
			t.Errorf("%s: JSON bodies differ\n off   %s\n serve %s", q, off[0], on[0])
		}
		if !bytes.Equal(off[2], on[2]) {
			t.Errorf("%s: msgpack bodies differ\n off   %s\n serve %s", q, off[2], on[2])
		}
		if diff := ipcLogicalDiff(off[1], on[1]); diff != "" {
			t.Errorf("%s: Arrow IPC bodies differ logically (%s)\n off   %s\n serve %s", q, diff, ipcSummary(t, off[1]), ipcSummary(t, on[1]))
		}
		sawEmpty = sawEmpty || bytes.Contains(off[0], []byte(`""`))
		ipcBytesDiffer = ipcBytesDiffer || !bytes.Equal(off[1], on[1])
	}
	if !sawEmpty {
		t.Error("no '' key in any result: the fixture is vacuous")
	}
	t.Logf("Arrow IPC bytes differ under NULL slots on at least one query: %v", ipcBytesDiffer)
}
