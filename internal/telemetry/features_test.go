package telemetry

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
)

func payloadJSON(t *testing.T, c *Collector) string {
	t.Helper()
	b, err := json.Marshal(c.collectPayload())
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// A report always carries features, from 27.01.1: a report without them is
// an older Arc, not a node with the features off.
func TestCollectPayloadReportsFeatures(t *testing.T) {
	c := newTestCollector(t)
	got := payloadJSON(t, c)
	want := `"features":{"iceberg":{"configured":false,"export_started":false,"glue":false,"rest_catalog":false,"cluster_node":false}}`
	if !strings.Contains(got, want) {
		t.Fatalf("payload %s\nwant it to contain %s", got, want)
	}

	c.SetFeatures(FeaturesInfo{Iceberg: IcebergInfo{
		Configured: true, ExportStarted: true, Glue: true, RESTCatalog: true, Layout: "colocated", ClusterNode: true,
	}})
	got = payloadJSON(t, c)
	want = `"features":{"iceberg":{"configured":true,"export_started":true,"glue":true,"rest_catalog":true,"layout":"colocated","cluster_node":true}}`
	if !strings.Contains(got, want) {
		t.Fatalf("payload %s\nwant it to contain %s", got, want)
	}
}

// SetFeatures may run while a report is collected (go test -race).
func TestSetFeaturesWhileCollecting(t *testing.T) {
	c := newTestCollector(t)
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			c.SetFeatures(FeaturesInfo{Iceberg: IcebergInfo{Configured: i%2 == 0}})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 200; i++ {
			_ = c.collectPayload()
		}
	}()
	wg.Wait()
}
