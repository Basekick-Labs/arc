package ingest

import (
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/pkg/models"
	"github.com/rs/zerolog"
)

func newDecimalTestBuffer(t *testing.T) (*ArrowBuffer, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	backend, err := storage.NewLocalBackend(dir, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	buf := NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 1, FlushQueueSize: 4, ShardCount: 1, DataPageVersion: "2.0",
		DecimalColumns: []string{"dc:price=15,2"},
	}, backend, zerolog.Nop())
	t.Cleanup(func() { buf.Close() })
	return buf, dir
}

// A live write of a value of a column ingest.decimal_columns declares that is
// an infinity or NaN refuses the write (#2013). The regression cases failed
// before: decimal128.FromString panicked on "inf", "-inf" and "Inf" (a nil
// big.Int), and nothing recovers an MQTT write, so one message stopped the
// process; a float NaN was stored as a garbage decimal. The guard cases were
// already refused and must stay so. Through WriteColumnarDirect, the columnar
// write line protocol makes.
func TestDecimalColumnRefusesInfinityAndNaN2013(t *testing.T) {
	buf, _ := newDecimalTestBuffer(t)
	cases := []struct {
		name       string
		v          interface{}
		regression bool
	}{
		{"string inf", "inf", true},
		{"string -inf", "-inf", true},
		{"string Inf", "Inf", true},
		{"float64 NaN", math.NaN(), true},
		{"float32 NaN", float32(math.NaN()), true},
		{"guard: string Infinity", "Infinity", false},
		{"guard: string INF", "INF", false},
		{"guard: string NaN", "NaN", false},
		{"guard: string nan", "nan", false},
		{"guard: float +Inf", math.Inf(1), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cols := map[string][]interface{}{"time": {int64(1767225600000000)}, "price": {c.v}}
			err := buf.WriteColumnarDirect(context.Background(), "d", "dc", cols)
			if err == nil {
				t.Fatalf("%v: write accepted, want a refusal", c.v)
			}
			if !errors.Is(err, ErrUnstorableColumnValue) {
				t.Fatalf("%v: %v, want ErrUnstorableColumnValue", c.v, err)
			}
		})
	}
	cols := map[string][]interface{}{"time": {int64(1767225600000000)}, "price": {"12.5"}}
	if err := buf.WriteColumnarDirect(context.Background(), "d", "dc", cols); err != nil {
		t.Fatal(err)
	}
}

// One value a declared decimal column cannot hold drops every point of that
// measurement in the request (#1424 semantics), and only that measurement's:
// through the batch Write, as the MessagePack handler and the MQTT
// subscriber call it.
func TestDecimalColumnRefusalDropsTheMeasurementsPoints2013(t *testing.T) {
	buf, dir := newDecimalTestBuffer(t)
	records := []interface{}{
		&models.ColumnarRecord{Measurement: "dc", Columnar: true, Columns: map[string][]interface{}{
			"time": {int64(1767225600000000), int64(1767225601000000)}, "price": {"1.25", "inf"}}},
		&models.ColumnarRecord{Measurement: "other", Columnar: true, Columns: map[string][]interface{}{
			"time": {int64(1767225600000000)}, "v": {1.5}}},
	}
	err := buf.Write(context.Background(), "d", records)
	var dropped *PointsDroppedError
	if !errors.As(err, &dropped) {
		t.Fatalf("err = %v, want a PointsDroppedError", err)
	}
	if len(dropped.Drops) != 1 || dropped.Drops[0].Measurement != "dc" || dropped.Drops[0].Points != 2 {
		t.Fatalf("drops = %+v, want both dc points", dropped.Drops)
	}
	if err := buf.FlushAllAndWait(context.Background()); err != nil {
		t.Fatal(err)
	}
	var files []string
	_ = filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && strings.HasSuffix(p, ".parquet") && !strings.Contains(p, "_schema") {
			files = append(files, p)
		}
		return nil
	})
	sawOther := false
	for _, f := range files {
		if strings.Contains(f, string(filepath.Separator)+"dc"+string(filepath.Separator)) {
			t.Fatalf("a dc point was written: %s", f)
		}
		sawOther = sawOther || strings.Contains(f, string(filepath.Separator)+"other"+string(filepath.Separator))
	}
	if !sawOther {
		t.Fatalf("the other measurement was not written: %v", files)
	}
}
