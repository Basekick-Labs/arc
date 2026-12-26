package arcxrouter

// No build tag: plain Go, so the name formatter and the relabelling reader are
// compiled and tested by the default build, which never links the arcx engine, and
// api's untagged pin test can drive the formatter through the recognizer.

import (
	"fmt"
	"runtime"
	"strings"
	"sync/atomic"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
)

// bn-1b: an unaliased date_trunc select item is named after its text, and Arc's
// DuckDB path names it after the text DuckDB parses, which is Arc's rewrite of it
// (api.rewriteDateTrunc) where the rewrite applies. The engine names it after the
// call it was sent. So the router computes the DuckDB path's name here and relabels
// the engine's result column to it (columnRelabel, relabelReader). DuckDB fixes the
// name at parse time from the unit as written, the column as written and its keyword
// list only: not from the column's type, the data or the session TimeZone (bn-1b
// adversarial, DuckDB 1.5.6).

// bucketOriginMicros is the origin of Arc's epoch bucket, 2000-01-03 00:00:00 UTC
// (api.defaultBucketOriginUs).
const bucketOriginMicros int64 = 946857600 * 1_000_000

// duckdbColumnRef is how DuckDB writes a column reference into a derived column
// name: double-quoted, the case kept, exactly when its lowercased name is a DuckDB
// keyword (duckdbKeywords). That rule holds for a name of letters, digits and
// underscores not starting with a digit, the only kind a routed bucket column is
// (isBareIdent); probed over every keyword and the case variants.
func duckdbColumnRef(name string) string {
	if duckdbKeywordSet[strings.ToLower(name)] {
		return `"` + name + `"`
	}
	return name
}

// duckdbDateTruncName is DuckDB's name for the item date_trunc('<unit>', <col>) as
// DuckDB parses it: the function name lowercase, the unit as written.
func duckdbDateTruncName(unit, col string) string {
	return "date_trunc('" + unit + "', " + duckdbColumnRef(col) + ")"
}

// arcBucketColumnName is the column name Arc's DuckDB path gives an unaliased
// date_trunc('<unit>', <col>) item: where Arc's rewrite replaces the call
// (rewritten, arcRenamesDateTrunc), DuckDB's rendering of the epoch arithmetic it
// puts in its place (api.epochBucket, parenthesized as DuckDB writes it back, `CASE
// WHEN` with two spaces); otherwise DuckDB's rendering of the call.
func arcBucketColumnName(unit, col string, rewritten bool) string {
	secs, ok := arcEpochRewriteUnits[strings.ToLower(unit)]
	if !rewritten || !ok {
		return duckdbDateTruncName(unit, col)
	}
	c, n, o := duckdbColumnRef(col), secs*1_000_000, bucketOriginMicros
	return fmt.Sprintf("make_timestamptz((%d + ((((epoch_us(%s) - %d) // %d) - CASE  WHEN ((((epoch_us(%s) - %d) %% %d) < 0)) THEN (1) ELSE 0 END) * %d)))",
		o, c, o, n, c, o, n, n)
}

// ArcBucketColumnName is the name Arc's DuckDB path gives an unaliased
// date_trunc('<unit>', <col>) item, the column written double-quoted or not, for
// api's pin test against Arc's rewrite and its DuckDB.
func ArcBucketColumnName(unit, col string, quoted bool) string {
	kind := tokIdent
	if quoted {
		kind = tokQuoted
	}
	return arcBucketColumnName(unit, col, arcRenamesDateTrunc(unit, token{kind: kind, orig: col}))
}

// columnRelabel renames one result column from the name the engine gives it to the
// name Arc's DuckDB path gives it. The zero value relabels nothing.
type columnRelabel struct {
	Pos  int    // 0-based result column
	From string // the engine's name for it
	To   string // Arc's DuckDB path's name ("" = no relabel)
}

// bucketRelabel is the relabel for an unaliased date_trunc item at select position
// pos, sent to the engine as date_trunc('<unit>', <engineCol>) over the user's
// <col> (quoted: written double-quoted). Zero when the two names agree.
func bucketRelabel(pos int, unit, engineCol string, col token) columnRelabel {
	from := duckdbDateTruncName(unit, engineCol)
	to := arcBucketColumnName(unit, col.orig, arcRenamesDateTrunc(unit, col))
	if from == to {
		return columnRelabel{}
	}
	return columnRelabel{Pos: pos, From: from, To: to}
}

// ExpectedBucketColumnName is the name the router serves an unaliased date_trunc
// bucket of sql under: its relabel target, or the engine's own name when none is
// needed. ok is false when sql does not route or has no such bucket. For api's pin
// test, which drives the formatter through the recognizer.
func ExpectedBucketColumnName(sql string) (pos int, name string, ok bool) {
	m, routed := eligibleShape(sql)
	if !routed {
		return 0, "", false
	}
	if m.relabel.To != "" {
		return m.relabel.Pos, m.relabel.To, true
	}
	switch {
	case m.shape == ShapeDateTruncCent:
		return 0, duckdbDateTruncName(m.unit, timeColumn), true
	case m.shape == ShapeScanAggGrouped && m.bucketUnit != "" && m.bucketAlias == "":
		for i, item := range m.aggItems {
			if item == m.bucketText {
				return i, duckdbDateTruncName(m.bucketUnit, m.bucketCol), true
			}
		}
	}
	return 0, "", false
}

// RelabelError is an engine result whose schema is not the one the router planned
// the relabel for. It is an alarm, never a panic: on a serve path before any byte is
// written it falls back to DuckDB as an engine error, mid-stream it is the stream's
// error. It names positions and kinds only (column names can be user text).
type RelabelError struct{ Reason string }

func (e *RelabelError) Error() string {
	return "arcx result does not have the schema the router planned: " + e.Reason
}

// delivered builds the schema an engine result is served under: s with every field
// nullable and, for a relabel, column r.Pos named r.To; types and metadata kept.
// Every field is nullable because Arc's DuckDB path declares every column so
// (DuckDB's Arrow export), while the engine marks some non-nullable (a count): the
// flag is in the Arrow IPC schema message, and a non-null array satisfies a nullable
// field, so the change is metadata only. For a relabel it checks first that s is the
// schema the relabel was planned for: the column exists, is a timestamp, and carries
// the name the router expects the engine to give it.
func (r columnRelabel) delivered(s *arrow.Schema) (*arrow.Schema, error) {
	fields := s.Fields() // a copy
	for i := range fields {
		fields[i].Nullable = true
	}
	md := s.Metadata()
	if r.To == "" {
		return arrow.NewSchemaWithEndian(fields, &md, s.Endianness()), nil
	}
	if r.Pos < 0 || r.Pos >= s.NumFields() {
		return nil, &RelabelError{Reason: fmt.Sprintf("bucket column %d of %d", r.Pos, s.NumFields())}
	}
	f := s.Field(r.Pos)
	if _, ok := f.Type.(*arrow.TimestampType); !ok {
		return nil, &RelabelError{Reason: fmt.Sprintf("bucket column %d is %s, not a timestamp", r.Pos, f.Type.Name())}
	}
	if f.Name != r.From {
		return nil, &RelabelError{Reason: fmt.Sprintf("bucket column %d is not named as the router expects the engine to name it", r.Pos)}
	}
	fields[r.Pos].Name = r.To
	return arrow.NewSchemaWithEndian(fields, &md, s.Endianness()), nil
}

// relabelReader serves an engine reader's batches under the delivered schema. Each
// batch is rebuilt over the same column arrays (no copy) with that schema, so the
// schema a consumer sees from Schema() and from every batch is the same one: the
// Arrow IPC writer refuses a batch whose schema differs from the stream's, and the
// shadow drain returns a single batch as is. It owns the inner reader, which it holds
// until Release, so the FFI-backed buffers stay reachable while a batch is in use.
type relabelReader struct {
	refs   atomic.Int64
	inner  array.RecordReader
	engine *arrow.Schema // the inner reader's schema, which every batch must carry
	schema *arrow.Schema
	cur    arrow.RecordBatch
	err    error
}

// relabelStream wraps r to serve it under its delivered schema (delivered), or
// returns r as is when that is already r's schema (every field nullable, no
// relabel). On a schema the relabel was not planned for it returns a *RelabelError
// and leaves r to the caller.
func relabelStream(r array.RecordReader, rl columnRelabel) (array.RecordReader, error) {
	engine := r.Schema()
	schema, err := rl.delivered(engine)
	if err != nil {
		return nil, err
	}
	if schema.Equal(engine) {
		return r, nil
	}
	rr := &relabelReader{inner: r, engine: engine, schema: schema}
	rr.refs.Store(1)
	return rr, nil
}

func (r *relabelReader) Schema() *arrow.Schema { return r.schema }

func (r *relabelReader) Next() bool {
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
	if r.err != nil || !r.inner.Next() {
		return false
	}
	b := r.inner.RecordBatch()
	if b == nil {
		return false
	}
	if reason := r.misfit(b); reason != "" {
		r.err = &RelabelError{Reason: reason}
		return false
	}
	var meta arrow.Metadata
	if bm, ok := b.(arrow.RecordBatchWithMetadata); ok {
		meta = bm.Metadata()
	}
	r.cur = array.NewRecordBatchWithMetadata(r.schema, b.Columns(), b.NumRows(), meta)
	runtime.KeepAlive(r.inner)
	return true
}

// misfit is why b cannot be served under the relabelled schema ("" = it can): a
// batch with any other schema would be rebuilt over the wrong columns, and
// array.NewRecordBatch panics on a column count, length or type that does not fit.
func (r *relabelReader) misfit(b arrow.RecordBatch) string {
	if !b.Schema().Equal(r.engine) {
		return "a result batch's schema differs from the stream's"
	}
	cols := b.Columns()
	if len(cols) != r.schema.NumFields() {
		return fmt.Sprintf("a result batch has %d columns, the stream %d", len(cols), r.schema.NumFields())
	}
	for i, c := range cols {
		if int64(c.Len()) < b.NumRows() || !arrow.TypeEqual(c.DataType(), r.schema.Field(i).Type) {
			return fmt.Sprintf("result batch column %d does not fit the stream's schema", i)
		}
	}
	return ""
}

func (r *relabelReader) RecordBatch() arrow.RecordBatch { return r.cur }

// Record is RecordBatch under arrow-go's older name, which RecordReader still
// requires. Implemented here, not promoted from an embedded inner reader, which would
// hand out the engine's unrelabelled batch.
func (r *relabelReader) Record() arrow.RecordBatch { return r.cur }

func (r *relabelReader) Err() error {
	if r.err != nil {
		return r.err
	}
	return r.inner.Err()
}

func (r *relabelReader) Retain() { r.refs.Add(1) }

// Release drops a reference; the last one frees the current batch and the inner
// reader (its current batch and the engine stream).
func (r *relabelReader) Release() {
	if r.refs.Add(-1) != 0 {
		return
	}
	if r.cur != nil {
		r.cur.Release()
		r.cur = nil
	}
	r.inner.Release()
	runtime.KeepAlive(r.inner)
}
