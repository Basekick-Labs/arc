package fieldschema

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"

	"github.com/rs/zerolog"
)

// failingExists makes the stored anchor unreadable.
type failingExists struct{ countingBackend }

func (f *failingExists) Exists(context.Context, string) (bool, error) {
	return false, errors.New("bucket down")
}

// FreshFields (pr-ct): what a DELETE decides a bare time keyword against.
// It reads the stored anchor every time, surfaces a failed read even with a
// schema cached, and reports complete only when the stored anchor says so
// and nothing written here is missing from it.
func TestFreshFields(t *testing.T) {
	ctx := context.Background()
	r, b, _ := newTestRegistry(t, Options{RefreshTTL: time.Hour})

	// Absent: incomplete, no fields.
	if f, complete, err := r.FreshFields(ctx, "db", "cpu"); err != nil || complete || len(f) != 0 {
		t.Fatalf("absent: %v %v %v", f, complete, err)
	}
	// Written by another node after this one cached "absent": read now,
	// inside RefreshTTL.
	data, err := EncodeAnchorComplete(fields("time", tTsTZ, "current_timestamp", tTsTZ), true)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Write(ctx, AnchorKey("db", "cpu"), data); err != nil {
		t.Fatal(err)
	}
	f, complete, err := r.FreshFields(ctx, "db", "cpu")
	if err != nil || !complete || len(f) != 2 || f[1].Name != "current_timestamp" || f[1].Type != "TIMESTAMP WITH TIME ZONE" {
		t.Fatalf("stored: %+v %v %v", f, complete, err)
	}
	// A read that fails is an error, though a schema is cached.
	r.backend = &failingExists{countingBackend{Backend: b}}
	if _, _, err := r.FreshFields(ctx, "db", "cpu"); err == nil {
		t.Fatal("a failed read was not reported")
	}
	r.backend = b
	// Columns of a file whose publish failed here: listed, and incomplete.
	e := r.entry("db", "cpu")
	e.mu.Lock()
	e.pending = fields("localtime", tInt64)
	e.mu.Unlock()
	if f, complete, err := r.FreshFields(ctx, "db", "cpu"); err != nil || complete || len(f) != 3 {
		t.Fatalf("pending: %+v %v %v", f, complete, err)
	}
	e.mu.Lock()
	e.pending = nil
	e.mu.Unlock()
	// Undecodable: incomplete, no fields.
	if err := b.Write(ctx, AnchorKey("db", "cpu"), []byte("not parquet")); err != nil {
		t.Fatal(err)
	}
	if f, complete, err := r.FreshFields(ctx, "db", "cpu"); err != nil || complete || len(f) != 0 {
		t.Fatalf("undecodable: %v %v %v", f, complete, err)
	}
	// An anchor not known to be complete.
	data, _ = EncodeAnchorComplete(fields("time", tTsTZ), false)
	_ = b.Write(ctx, AnchorKey("db", "cpu"), data)
	if _, complete, err := r.FreshFields(ctx, "db", "cpu"); err != nil || complete {
		t.Fatalf("incomplete: %v %v", complete, err)
	}
	// Disabled, and nil: incomplete, no I/O.
	off := New(b, nil, Options{Enabled: false}, zerolog.Nop())
	if f, complete, err := off.FreshFields(ctx, "db", "cpu"); err != nil || complete || f != nil {
		t.Fatalf("disabled: %v %v %v", f, complete, err)
	}
	var none *Registry
	if f, complete, err := none.FreshFields(ctx, "db", "cpu"); err != nil || complete || f != nil {
		t.Fatalf("nil: %v %v %v", f, complete, err)
	}
}

// IsComplete is pending-aware, as FreshFields is: the query path's
// current_timestamp pruning reads it.
func TestIsCompleteWithPendingColumns(t *testing.T) {
	ctx := context.Background()
	r, b, _ := newTestRegistry(t, Options{})
	data, _ := EncodeAnchorComplete(fields("time", tTsTZ), true)
	_ = b.Write(ctx, AnchorKey("db", "cpu"), data)
	if _, _, err := r.FreshFields(ctx, "db", "cpu"); err != nil || !r.IsComplete("db", "cpu") {
		t.Fatalf("complete: %v %v", r.IsComplete("db", "cpu"), err)
	}
	e := r.entry("db", "cpu")
	e.mu.Lock()
	e.pending = fields("current_timestamp", tTsTZ)
	e.mu.Unlock()
	if r.IsComplete("db", "cpu") {
		t.Fatal("complete with a column waiting to be published")
	}
}

func TestDuckDBTypeNameTimeAndUnsigned(t *testing.T) {
	for typ, want := range map[arrow.DataType]string{
		arrow.FixedWidthTypes.Time64us: "TIME", arrow.FixedWidthTypes.Time32ms: "TIME",
		arrow.PrimitiveTypes.Uint64: "UBIGINT", arrow.PrimitiveTypes.Uint8: "UTINYINT",
	} {
		if got := DuckDBTypeName(typ); got != want {
			t.Errorf("%v = %q, want %q", typ, got, want)
		}
	}
}
