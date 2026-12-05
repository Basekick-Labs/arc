package main

import (
	"testing"

	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/wal"
)

// The database delete handler forgets the deleted database's remembered
// column types (#2013) through its flusher: both forms deleteFlusher returns
// must offer ForgetDatabase.
func TestDeleteFlusherForgetsDatabase2013(t *testing.T) {
	var buf *ingest.ArrowBuffer
	for _, w := range []*wal.Writer{nil, {}} {
		if _, ok := deleteFlusher(buf, w).(interface{ ForgetDatabase(string) }); !ok {
			t.Fatalf("deleteFlusher(wal=%v) has no ForgetDatabase", w != nil)
		}
	}
}
