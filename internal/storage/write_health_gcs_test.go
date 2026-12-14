//go:build !fips

package storage

import (
	"context"
	"testing"

	"github.com/rs/zerolog"
)

// #2055: a GCS upload the store refuses is a failed write; a body of the
// wrong length is the caller's, and the store is never blamed for it.
func TestGCSWriteOutcomes(t *testing.T) {
	old := gcsUploadRetries
	gcsUploadRetries = 0
	t.Cleanup(func() { gcsUploadRetries = old })
	s := &gcsStub{}
	b, err := stubGCSBackend(t, s, "", zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Write(context.Background(), "db/x.parquet", []byte("abc")); err == nil {
		t.Fatal("Write against a store answering 503 succeeded")
	}
	wantWrites(t, b, WriteFailed, 1)

	// The upload streams the body, so the request is open when the length
	// check fails; the outcome is still the caller's.
	if err := b.WriteReader(context.Background(), "db/y.parquet", &cutBody{}, 10); err == nil {
		t.Fatal("WriteReader with a short body succeeded")
	}
	wantWrites(t, b, WriteFailed, 1)
}
