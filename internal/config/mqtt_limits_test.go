package config

import (
	"strings"
	"testing"
)

func TestMQTTLimits(t *testing.T) {
	const messageKey, queuedKey, decodeKey = "ARC_MQTT_MAX_MESSAGE_BYTES", "ARC_MQTT_MAX_QUEUED_BYTES", "ARC_MQTT_MAX_DECODE_BYTES"
	for _, tc := range []struct {
		name string
		env  map[string]string
		want MQTTConfig
		err  string // in the error, instead of want
	}{
		{name: "defaults", want: MQTTConfig{MaxMessageBytes: 1 << 20, MaxQueuedBytes: 16 << 20, MaxDecodeBytes: 128 << 20}},
		{name: "set", env: map[string]string{messageKey: "4MB", queuedKey: "32MB", decodeKey: "512MB"},
			want: MQTTConfig{MaxMessageBytes: 4 << 20, MaxQueuedBytes: 32 << 20, MaxDecodeBytes: 512 << 20}},
		{name: "queued equal to message", env: map[string]string{messageKey: "16MB"},
			want: MQTTConfig{MaxMessageBytes: 16 << 20, MaxQueuedBytes: 16 << 20, MaxDecodeBytes: 128 << 20}},
		{name: "queued below message", env: map[string]string{messageKey: "17MB"}, err: "mqtt.max_queued_bytes"},
		{name: "no off", env: map[string]string{messageKey: "0"}, err: "mqtt.max_message_bytes"},
		{name: "over the protocol's limit", env: map[string]string{messageKey: "257MB", queuedKey: "1GB"}, err: "mqtt.max_message_bytes"},
		{name: "decode too small", env: map[string]string{decodeKey: "1KB"}, err: "mqtt.max_decode_bytes"},
		{name: "not a size", env: map[string]string{decodeKey: "lots"}, err: "mqtt.max_decode_bytes"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Chdir(t.TempDir())
			for k, v := range tc.env {
				t.Setenv(k, v)
			}
			cfg, err := Load()
			if tc.err != "" {
				if err == nil || !strings.Contains(err.Error(), tc.err) {
					t.Fatalf("err = %v, want one naming %s", err, tc.err)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.MQTT != tc.want {
				t.Errorf("got %+v, want %+v", cfg.MQTT, tc.want)
			}
		})
	}
}
