// UNTAGGED on purpose, like shadow_drain_test.go: the relabelling reader sits on
// every served and shadowed result, so it is tested by the default build.
package arcxrouter

import (
	"bytes"
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
)

var bucketTS = &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}

// engineSchema is the engine's schema for a C-RAW15 result: the bucket named after
// the call it was sent, and count_star().
func engineSchema() *arrow.Schema {
	md := arrow.NewMetadata([]string{"k"}, []string{"v"})
	return arrow.NewSchema([]arrow.Field{
		{Name: `date_trunc('hour', "time")`, Type: bucketTS, Nullable: true},
		{Name: "count_star()", Type: arrow.PrimitiveTypes.Int64, Nullable: false},
	}, &md)
}

var raw15Relabel = columnRelabel{Pos: 0, From: `date_trunc('hour', "time")`, To: t1Hour}

// bucketBatches builds len(sizes) batches of the engine schema, bucket i*hour and
// count i, every 5th bucket NULL.
func bucketBatches(t *testing.T, s *arrow.Schema, sizes ...int) []arrow.RecordBatch {
	t.Helper()
	var out []arrow.RecordBatch
	row := 0
	for _, n := range sizes {
		b := array.NewRecordBuilder(memory.DefaultAllocator, s)
		tb := b.Field(0).(*array.TimestampBuilder)
		cb := b.Field(1).(*array.Int64Builder)
		for i := 0; i < n; i++ {
			if row%5 == 0 {
				tb.AppendNull()
			} else {
				tb.Append(arrow.Timestamp(int64(row) * 3_600_000_000))
			}
			cb.Append(int64(row))
			row++
		}
		out = append(out, b.NewRecordBatch())
		b.Release()
	}
	return out
}

// countingReader is an engine reader that records its Release.
type countingReader struct {
	array.RecordReader
	released int
}

func (c *countingReader) Release() {
	c.released++
	c.RecordReader.Release()
}

func engineReader(t *testing.T, s *arrow.Schema, batches []arrow.RecordBatch) *countingReader {
	t.Helper()
	rr, err := array.NewRecordReader(s, batches)
	if err != nil {
		t.Fatal(err)
	}
	for _, b := range batches {
		b.Release()
	}
	return &countingReader{RecordReader: rr}
}

// bn-1b: the relabelled reader serves Schema() and every batch, through both
// RecordBatch and Record, under one schema that differs from the engine's only in
// the bucket column's name and in every column being nullable (count_star() was
// not): types and metadata kept, the arrays the engine's own.
func TestRelabelReaderRelabelsTheSchemaAndEveryBatch(t *testing.T) {
	s := engineSchema()
	inner := engineReader(t, s, bucketBatches(t, s, 3, 1, 4))
	r, err := relabelStream(inner, raw15Relabel)
	if err != nil {
		t.Fatal(err)
	}
	want := arrow.NewSchema([]arrow.Field{
		{Name: t1Hour, Type: bucketTS, Nullable: true},
		{Name: "count_star()", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, func() *arrow.Metadata { md := s.Metadata(); return &md }())
	if !r.Schema().Equal(want) {
		t.Fatalf("schema\n %v\nwant\n %v", r.Schema(), want)
	}
	batches, rows := 0, 0
	for r.Next() {
		b := r.RecordBatch()
		if b.Schema() != r.Schema() || r.Record() != b {
			t.Fatalf("batch %d is not served under the reader's schema", batches)
		}
		if b.ColumnName(0) != t1Hour {
			t.Fatalf("batch %d bucket named %q", batches, b.ColumnName(0))
		}
		rows += int(b.NumRows())
		batches++
	}
	if err := r.Err(); err != nil {
		t.Fatal(err)
	}
	if batches != 3 || rows != 8 {
		t.Fatalf("%d batches, %d rows", batches, rows)
	}
	r.Release()
	if inner.released != 1 {
		t.Fatalf("inner released %d times", inner.released)
	}
}

// Without a relabel, an engine schema whose columns are all nullable is served as
// is: the engine's reader, untouched.
func TestRelabelStreamWithoutRelabelIsTheEngineReader(t *testing.T) {
	s := arrow.NewSchema([]arrow.Field{
		{Name: "b", Type: bucketTS, Nullable: true},
		{Name: "count_star()", Type: arrow.PrimitiveTypes.Int64, Nullable: true},
	}, nil)
	inner := engineReader(t, s, bucketBatches(t, s, 2))
	r, err := relabelStream(inner, columnRelabel{})
	if err != nil || r != array.RecordReader(inner) {
		t.Fatalf("got %T, %v", r, err)
	}
	r.Release()
}

// Without a relabel, a non-nullable engine column (a count) is still served
// nullable, as Arc's DuckDB path declares every column, in the schema and in every
// batch; names and arrays unchanged.
func TestDeliveredSchemaIsNullableWithoutARelabel(t *testing.T) {
	s := engineSchema()
	inner := engineReader(t, s, bucketBatches(t, s, 2, 3))
	r, err := relabelStream(inner, columnRelabel{})
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	for i, f := range r.Schema().Fields() {
		if !f.Nullable || f.Name != s.Field(i).Name || !arrow.TypeEqual(f.Type, s.Field(i).Type) {
			t.Fatalf("field %d served as %v, engine %v", i, f, s.Field(i))
		}
	}
	if !r.Schema().Metadata().Equal(s.Metadata()) {
		t.Fatal("schema metadata not kept")
	}
	n := 0
	for r.Next() {
		if r.RecordBatch().Schema() != r.Schema() {
			t.Fatalf("batch %d not served under the delivered schema", n)
		}
		n++
	}
	if n != 2 || r.Err() != nil {
		t.Fatalf("%d batches, %v", n, r.Err())
	}
}

// A schema the relabel was not planned for is a typed error, never a panic: the
// bucket position out of range, a non-timestamp there, or another engine name.
func TestRelabelStreamRefusesAnUnplannedSchema(t *testing.T) {
	s := engineSchema()
	for _, rl := range []columnRelabel{
		{Pos: 2, From: raw15Relabel.From, To: t1Hour},
		{Pos: -1, From: raw15Relabel.From, To: t1Hour},
		{Pos: 1, From: "count_star()", To: t1Hour},
		{Pos: 0, From: `date_trunc('hour', time)`, To: t1Hour},
	} {
		inner := engineReader(t, s, bucketBatches(t, s, 2))
		r, err := relabelStream(inner, rl)
		var re *RelabelError
		if r != nil || !errors.As(err, &re) {
			t.Errorf("%+v: got %v, %v; want a *RelabelError", rl, r, err)
		}
		inner.Release()
	}
}

// A batch whose schema differs from the stream's ends the stream with a typed error
// from Err (an alarm), not a panic in array.NewRecordBatch.
func TestRelabelReaderRefusesAMisfitBatch(t *testing.T) {
	s := engineSchema()
	good := bucketBatches(t, s, 2)
	other := arrow.NewSchema([]arrow.Field{{Name: `date_trunc('hour', "time")`, Type: bucketTS, Nullable: true}}, nil)
	ob := array.NewRecordBuilder(memory.DefaultAllocator, other)
	ob.Field(0).(*array.TimestampBuilder).Append(1)
	bad := ob.NewRecordBatch()
	ob.Release()
	inner := &countingReader{RecordReader: &listReader{schema: s, batches: []arrow.RecordBatch{good[0], bad}}}
	r, err := relabelStream(inner, raw15Relabel)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Next() {
		t.Fatal("the fitting first batch was not served")
	}
	if r.Next() {
		t.Fatal("a misfit batch was served")
	}
	var re *RelabelError
	if !errors.As(r.Err(), &re) {
		t.Fatalf("Err %v, want a *RelabelError", r.Err())
	}
	r.Release()
	if inner.released != 1 {
		t.Fatalf("inner released %d times", inner.released)
	}
}

// An engine error mid-stream reaches the consumer through the relabelled reader.
func TestRelabelReaderForwardsTheEngineError(t *testing.T) {
	s := engineSchema()
	boom := errors.New("engine failed mid-stream")
	inner := &countingReader{RecordReader: &listReader{schema: s, batches: bucketBatches(t, s, 2), err: boom}}
	r, err := relabelStream(inner, raw15Relabel)
	if err != nil {
		t.Fatal(err)
	}
	for r.Next() {
	}
	if !errors.Is(r.Err(), boom) {
		t.Fatalf("Err %v", r.Err())
	}
	r.Release()
}

// Retain/Release count: the inner reader is released once, by the last Release.
func TestRelabelReaderReleasesTheInnerOnce(t *testing.T) {
	s := engineSchema()
	inner := engineReader(t, s, bucketBatches(t, s, 2, 2))
	r, err := relabelStream(inner, raw15Relabel)
	if err != nil {
		t.Fatal(err)
	}
	r.Retain()
	r.Next() // a reader stopped before EOF still frees its batch and the engine's
	r.Release()
	if inner.released != 0 {
		t.Fatal("released while a reference remained")
	}
	r.Release()
	if inner.released != 1 {
		t.Fatalf("inner released %d times", inner.released)
	}
}

// Finding 1: the Arrow IPC endpoint writes the reader's Schema() once and then each
// batch, and the writer refuses a batch whose schema differs from the stream's. A
// multi-batch relabelled result is written whole, and reads back under the relabelled
// names with the engine's values.
func TestRelabelReaderThroughTheArrowIPCWriter(t *testing.T) {
	s := engineSchema()
	inner := engineReader(t, s, bucketBatches(t, s, 3, 2, 4))
	r, err := relabelStream(inner, raw15Relabel)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Release()
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(r.Schema()), ipc.WithAllocator(memory.DefaultAllocator))
	written := 0
	for r.Next() {
		if err := w.Write(r.RecordBatch()); err != nil {
			t.Fatalf("batch %d: %v", written, err)
		}
		written++
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	if written != 3 {
		t.Fatalf("%d batches written", written)
	}
	rd, err := ipc.NewReader(&buf)
	if err != nil {
		t.Fatal(err)
	}
	defer rd.Release()
	if !rd.Schema().Equal(r.Schema()) {
		t.Fatalf("IPC schema %v", rd.Schema())
	}
	rows, nulls := 0, 0
	for rd.Next() {
		b := rd.RecordBatch()
		ts := b.Column(0).(*array.Timestamp)
		cnt := b.Column(1).(*array.Int64)
		for i := 0; i < int(b.NumRows()); i++ {
			if cnt.Value(i) != int64(rows) {
				t.Fatalf("row %d count %d", rows, cnt.Value(i))
			}
			if ts.IsNull(i) != (rows%5 == 0) || (!ts.IsNull(i) && int64(ts.Value(i)) != int64(rows)*3_600_000_000) {
				t.Fatalf("row %d bucket", rows)
			}
			if ts.IsNull(i) {
				nulls++
			}
			rows++
		}
	}
	if rows != 9 || nulls != 2 {
		t.Fatalf("%d rows, %d null buckets", rows, nulls)
	}
}

// The shadow drain returns a single-batch result as that batch: it carries the
// relabelled names, which the shadow compares with DuckDB's.
func TestRelabelReaderThroughTheShadowDrain(t *testing.T) {
	for _, sizes := range [][]int{{3}, {2, 3}} {
		s := engineSchema()
		inner := engineReader(t, s, bucketBatches(t, s, sizes...))
		r, err := relabelStream(inner, raw15Relabel)
		if err != nil {
			t.Fatal(err)
		}
		rec, err := drainReaderToRecord(r, ShadowMaxRows)
		r.Release()
		if err != nil {
			t.Fatal(err)
		}
		if rec.ColumnName(0) != t1Hour || rec.ColumnName(1) != "count_star()" {
			t.Errorf("%d batches: drained names %q, %q", len(sizes), rec.ColumnName(0), rec.ColumnName(1))
		}
		rec.Release()
	}
}

// listReader is a RecordReader over fixed batches that may end with an error, and
// that hands out batches of any schema (array.NewRecordReader refuses a misfit).
type listReader struct {
	schema  *arrow.Schema
	batches []arrow.RecordBatch
	err     error
	i       int
	cur     arrow.RecordBatch
}

func (l *listReader) Retain()                        {}
func (l *listReader) Schema() *arrow.Schema          { return l.schema }
func (l *listReader) RecordBatch() arrow.RecordBatch { return l.cur }
func (l *listReader) Record() arrow.RecordBatch      { return l.cur }
func (l *listReader) Err() error {
	if l.i >= len(l.batches) {
		return l.err
	}
	return nil
}
func (l *listReader) Next() bool {
	if l.i >= len(l.batches) {
		l.cur = nil
		return false
	}
	l.cur = l.batches[l.i]
	l.i++
	return true
}
func (l *listReader) Release() {
	for _, b := range l.batches {
		b.Release()
	}
	l.batches = nil
}
