package mqtt

import (
	"bytes"
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/parquet/file"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/pkg/models"
	"github.com/rs/zerolog"
)

// A payload key padded with NUL bytes (a C struct dumped as JSON) used to be
// stored and read back under the name cut at the NUL. It is now dropped, and
// the rest of the reading is kept.
func TestPayloadKeyWithNULIsDroppedReadingKept(t *testing.T) {
	subscriber := &Subscriber{logger: zerolog.Nop()}
	decoded, err := subscriber.convertToRecords(map[string]interface{}{
		"temp\x00\x00\x00": 21.5,
		"hum":              40.0,
		"tags":             map[string]interface{}{"site\x00": "a", "room": "b"},
	}, TopicMappingRule{Measurement: "env"}, nil)
	if err != nil {
		t.Fatalf("convert payload: %v", err)
	}
	drops := ingest.StripRecordNames(decoded, nil)
	record := decoded[0].(*models.Record)
	if _, ok := record.Fields["temp\x00\x00\x00"]; ok {
		t.Errorf("NUL field kept: %#v", record.Fields)
	}
	if _, ok := record.Tags["site\x00"]; ok {
		t.Errorf("NUL tag kept: %#v", record.Tags)
	}
	if record.Fields["hum"] != 40.0 || record.Tags["room"] != "b" {
		t.Errorf("reading not kept: tags %#v fields %#v", record.Tags, record.Fields)
	}
	if len(drops) != 2 {
		t.Fatalf("drops = %+v, want the two NUL keys", drops)
	}
	for _, d := range drops {
		if d.Reason != ingest.ColumnNameNUL {
			t.Errorf("drop reason = %q", d.Reason)
		}
	}
}

// A subscription stored before NUL was refused, whose topic mapping names a
// tag with one, fails to start with the reason, instead of writing a column
// queries return cut at the NUL.
func TestStoredTopicMappingWithNULTagFailsStart(t *testing.T) {
	sub := &Subscription{
		ID: "legacy-nul", Name: "legacy", Broker: "tcp://127.0.0.1:1", ClientID: "c",
		Topics: []string{"factory/#"}, QoS: 1, Database: "iot", ConnectTimeoutSeconds: 1,
		TopicMapping: TopicMapping{"factory/+": {TagsFromTopic: []TopicTagExtraction{{Position: 1, TagName: "line\x00x"}}}},
	}
	sub.SetDefaults()
	err := NewSubscriber(sub, nil, nil, nil, zerolog.Nop()).Start()
	if err == nil || !strings.Contains(err.Error(), "invalid topic mapping") || !strings.Contains(err.Error(), ingest.ColumnNameNUL) {
		t.Fatalf("Start() = %v, want an invalid topic mapping naming the NUL rule", err)
	}
}

// A message, from its JSON payload to the stored file: the NUL-named key is
// not stored, the rest of the reading is, and the drop is logged with the
// name escaped. Below the broker (processMessage is what onMessage calls):
// the repo has no embedded MQTT broker to run a real subscription against.
func TestMQTTMessageWithNULKeyStoresTheRest(t *testing.T) {
	dir := t.TempDir()
	store, err := storage.NewLocalBackend(dir, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	buf := ingest.NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		ShardCount: 1, FlushWorkers: 1, FlushQueueSize: 4,
	}, store, zerolog.Nop())
	defer buf.Close()
	logs := &bytes.Buffer{}
	s := &Subscriber{id: "s", config: &Subscription{ID: "s", Name: "s", Database: "iot"},
		arrowBuffer: buf, ctx: context.Background(), logger: zerolog.New(logs)}
	payload := []byte(`{"m":"env","temp\u0000\u0000":21.5,"hum":40,"tags":{"room":"b"}}`)
	if err := s.processMessage(context.Background(), "sensors/env", payload, "iot"); err != nil {
		t.Fatal(err)
	}
	if err := buf.FlushAllAndWait(context.Background()); err != nil {
		t.Fatal(err)
	}
	var names []string
	var rows int64
	if err := filepath.WalkDir(filepath.Join(dir, "iot", "env"), func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(p, ".parquet") {
			return err
		}
		f, err := os.Open(p)
		if err != nil {
			return err
		}
		defer f.Close()
		pf, err := file.NewParquetReader(f)
		if err != nil {
			return err
		}
		defer pf.Close()
		rows += pf.NumRows()
		sc := pf.MetaData().Schema
		for i := 0; i < sc.NumColumns(); i++ {
			names = append(names, sc.Column(i).Name())
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	if rows != 1 {
		t.Fatalf("rows = %d, want the reading stored", rows)
	}
	joined := strings.Join(names, ",")
	if strings.Contains(joined, "\x00") || !strings.Contains(joined, "hum") || !strings.Contains(joined, "room") {
		t.Fatalf("stored columns = %q, want hum and room and no NUL name", names)
	}
	if !strings.Contains(logs.String(), "MQTT field dropped") || !strings.Contains(logs.String(), `temp\\x00\\x00`) {
		t.Fatalf("drop not logged with the name escaped:\n%s", logs.String())
	}
}
