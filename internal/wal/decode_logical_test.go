package wal

import (
	"strings"
	"testing"

	"github.com/Basekick-Labs/msgpack/v6"
)

// A payload that cannot be decoded is an entry carrying DecodeErr, in row and
// in columnar form; one that can is unchanged.
func TestDecodeLogicalMalformedPayload(t *testing.T) {
	const unrecognized, malformed = "unrecognized WAL entry format", "malformed WAL entry payload"
	for _, tc := range []struct {
		name    string
		payload []byte
		want    string
	}{
		{"empty", nil, unrecognized},
		{"scalar", []byte{0x01}, unrecognized},
		{"rows, nil key", []byte{0x91, 0x81, 0xa1, 'f', 0x81, 0xc0, 0x30}, malformed},
		{"columnar, nil key", []byte{0x82, 0xa1, 'm', 0xa1, 'x', 0xa1, 'f', 0x81, 0xc0, 0x30}, malformed},
		{"rows in an envelope, nil key", []byte{0x01, 0x00, 0x01, 'd', 0x91, 0x81, 0xa1, 'f', 0x81, 0xc0, 0x30}, malformed},
	} {
		e := DecodeLogical(tc.payload)
		if e == nil || e.DecodeErr == nil || !strings.HasPrefix(e.DecodeErr.Error(), tc.want) {
			t.Errorf("%s: %+v, want DecodeErr %q", tc.name, e, tc.want)
		}
	}
	good, err := msgpack.Marshal([]map[string]any{{"m": "cpu", "v": 1.5}})
	if err != nil {
		t.Fatal(err)
	}
	if e := DecodeLogical(good); e.DecodeErr != nil || len(e.Records) != 1 {
		t.Errorf("a valid payload: %+v", e)
	}
}
