package ingest

import (
	"context"
	"math"
	"path/filepath"
	"testing"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// A value of a column ingest.decimal_columns declares that is a string
// infinity ("inf", "-Infinity") or NaN, as a string or a float, refuses the
// write (#2013). decimal128.FromString panicked on a string infinity, and
// MQTT writes run on the client library's goroutine with no recover, so one
// published message took the whole process down; a float NaN was stored as a
// garbage value. Over a plain Write, as the MQTT subscriber and the HTTP
// handlers call it.
func TestDecimalColumnRefusesInfinityAndNaN2013(t *testing.T) {
	backend, err := storage.NewLocalBackend(filepath.Join(t.TempDir(), "data"), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	buf := NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 1, FlushQueueSize: 4, ShardCount: 1, DataPageVersion: "2.0",
		DecimalColumns: []string{"dc:price=15,2"},
	}, backend, zerolog.Nop())
	defer buf.Close()
	for name, v := range map[string]interface{}{
		"string inf": "inf", "string -Infinity": "-Infinity", "string NaN": "NaN",
		"float NaN": math.NaN(), "float +Inf": math.Inf(1),
	} {
		t.Run(name, func(t *testing.T) {
			cols := map[string][]interface{}{"time": {int64(1767225600000000)}, "price": {v}}
			err := buf.WriteColumnarDirect(context.Background(), "d", "dc", cols)
			if err == nil {
				t.Fatalf("%v: write accepted, want a refusal", v)
			}
		})
	}
	// A valid value still writes.
	cols := map[string][]interface{}{"time": {int64(1767225600000000)}, "price": {"12.5"}}
	if err := buf.WriteColumnarDirect(context.Background(), "d", "dc", cols); err != nil {
		t.Fatal(err)
	}
}
