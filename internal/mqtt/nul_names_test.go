package mqtt

import (
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/ingest"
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
