package wal

import (
	"testing"

	"github.com/Basekick-Labs/msgpack/v6"
)

// A payload that cannot be decoded is an entry carrying DecodeErr, in row and
// in columnar form; one that can is unchanged.
func TestDecodeLogicalMalformedPayload(t *testing.T) {
	for name, payload := range map[string][]byte{
		"empty":               {},
		"scalar":              {0x01},
		"rows, nil key":       {0x91, 0x81, 0xa1, 'f', 0x81, 0xc0, 0x30},
		"columnar, nil key":   {0x82, 0xa1, 'm', 0xa1, 'x', 0xa1, 'f', 0x81, 0xc0, 0x30},
		"in an envelope, too": {0x01, 0x01, 'd', 0x91, 0x81, 0xa1, 'f', 0x81, 0xc0, 0x30},
	} {
		e := DecodeLogical(payload)
		if e == nil || e.DecodeErr == nil {
			t.Errorf("%s: %+v, want DecodeErr", name, e)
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
