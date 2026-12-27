package arcxengine

// UNTAGGED on purpose: Arc's CI never compiles `arcx_engine`, and these are the
// only tests that can feed the bridge a status the engine does not return today
// (4) or a carrier the engine never sends (EIO without the prefix).

import (
	"errors"
	"fmt"
	"strings"
	"syscall"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"

	sqlutil "github.com/basekick-labs/arc/internal/sql"
)

// The engine's client messages (arcX src/refusal.rs, the cf-1 kind table).
var engineRefusalMessages = map[string][]string{
	KindFooter: {
		"a column chunk has a negative offset or size",
		"a column chunk is empty but holds values",
		"a column chunk lies outside the file",
		"column chunks overlap",
		"the footer's row counts are invalid",
		"the footer's schema is malformed",
	},
	KindPage: {"a page contradicts its header or the Parquet format"},
	KindLimit: {
		"decoding needs memory far beyond the file",
		"the file's schema is nested or sized beyond arcx's limits",
	},
}

const detailPath = "decode /data/arc/mydb/cpu/2026/02/03/10/a.parquet: row group 0 column c page 0: SNAPPY preamble says 8007 bytes, the header 1073741824; corrupt file"

func TestStatusCorruptSplitsAtTheFirstNewline(t *testing.T) {
	err := statusError(StatusCorrupt, "page: a page contradicts its header or the Parquet format\n"+detailPath)
	c, ok := AsCorrupt(err)
	if !ok {
		t.Fatalf("status 3 is not a refusal: %T %v", err, err)
	}
	if c.Kind != KindPage || c.Msg != "a page contradicts its header or the Parquet format" || c.Detail != detailPath {
		t.Fatalf("split wrong: %+v", c)
	}
	client := c.ClientMessage()
	if client != "arcx: corrupt or over-limit Parquet file (page): a page contradicts its header or the Parquet format" {
		t.Fatalf("client message %q", client)
	}
	if strings.Contains(client, "/data/arc") || strings.Contains(client, "row group") {
		t.Fatalf("the detail reached the client line: %q", client)
	}
	first, rest, _ := strings.Cut(c.Error(), "\n")
	if first != client || rest != detailPath {
		t.Fatalf("Error() must be the client line, then the detail: %q", c.Error())
	}
	if _, ok := err.(ErrUnsupported); ok {
		t.Fatal("a refusal must not read as a decline (that would fall back)")
	}
}

// ONLY the status decides the class: a status-2 text shaped like a refusal or like
// the stream carrier stays a plain error, and so does a status this Arc does not
// know. Each must fall back (not ErrCorrupt, not ErrUnsupported).
func TestOnlyTheStatusMakesARefusal(t *testing.T) {
	for _, c := range []struct {
		status int
		text   string
	}{
		{StatusError, "page: a page contradicts its header or the Parquet format\n/x/a.parquet"},
		{StatusError, "footer: column chunks overlap"},
		{StatusError, "arcx-corrupt:page: a page contradicts its header (file a.parquet)"},
		{StatusError, "limit: decoding needs memory far beyond the file"},
		{4, "page: a page contradicts its header or the Parquet format\n/x/a.parquet"},
		{4, ""},
		{99, "limit: x"},
		{-1, "footer: x"},
	} {
		err := statusError(c.status, c.text)
		if _, ok := AsCorrupt(err); ok {
			t.Errorf("status %d %q: read as a refusal", c.status, c.text)
		}
		if _, ok := err.(ErrUnsupported); ok {
			t.Errorf("status %d %q: read as a decline", c.status, c.text)
		}
		if err == nil || err.Error() != "arcx: "+c.text {
			t.Errorf("status %d: error %v, want the plain %q", c.status, err, "arcx: "+c.text)
		}
	}
	if _, ok := statusError(StatusUnsupported, "shape: x").(ErrUnsupported); !ok {
		t.Fatal("status 1 must stay a decline")
	}
}

func TestRefusalKindsAreNonExhaustive(t *testing.T) {
	for _, c := range []struct{ text, kind, msg string }{
		{"footer: column chunks overlap\nd", KindFooter, "column chunks overlap"},
		{"limit: decoding needs memory far beyond the file\nd", KindLimit, "decoding needs memory far beyond the file"},
		// `rows` existed only during the engine build; a newer engine's kind alike.
		{"rows: rows decoded differ\nd", KindUnknown, "rows decoded differ"},
		{"brandnew: something\nd", KindUnknown, "something"},
		{"no kind at all", KindUnknown, "no kind at all"},
		{"", KindUnknown, noMsg},
		{"page: \nd", KindPage, noMsg},
	} {
		got, ok := AsCorrupt(statusError(StatusCorrupt, c.text))
		if !ok || got.Kind != c.kind || got.Msg != c.msg {
			t.Errorf("%q: got %+v, want kind %q msg %q", c.text, got, c.kind, c.msg)
		}
	}
}

// Every engine message must reach a client unchanged through the response
// sanitiser, and the log/registry/trailer sanitiser must keep the client line and
// drop the detail. Several messages carry apostrophes, which MaskErrText masks in
// pairs ("the file's … arcx's").
func TestRefusalMessagesSurviveTheSanitisers(t *testing.T) {
	for kind, msgs := range engineRefusalMessages {
		for _, msg := range msgs {
			c := &ErrCorrupt{Kind: kind, Msg: msg, Detail: detailPath}
			client := c.ClientMessage()
			if got, paths := sqlutil.ClientErrText(client); got != client || len(paths) != 0 {
				t.Errorf("ClientErrText(%q) = %q, paths %v", client, got, paths)
			}
			if got := sqlutil.SanitizeErrText(c.Error()); strings.Contains(got, "/data/arc") || strings.Contains(got, "row group") {
				t.Errorf("SanitizeErrText kept the detail: %q", got)
			}
			if got := sqlutil.SanitizeErrText(c.Error()); !strings.HasPrefix(client, strings.SplitN(got, "'", 2)[0]) {
				t.Errorf("SanitizeErrText(%q) = %q, not the client line", c.Error(), got)
			}
		}
	}
}

// The exact text arrow-go v18.8.0 builds (cdata.go getError: "%w: %s" over
// syscall.Errno) around the engine's get_last_error, which the engine's own arrow-go
// pin (arcX tests/go/cf1carrier) asserts.
func carrier(errno syscall.Errno, last string) error {
	return fmt.Errorf("%w: %s", errno, last)
}

func TestStreamRefusalIsEIOPlusTheAnchoredPrefix(t *testing.T) {
	c, ok := streamRefusal(carrier(syscall.EIO, "Io error: arcx-corrupt:page: a page contradicts its header or the Parquet format (file 1735000000000000000_x.parquet)"))
	if !ok || c.Kind != KindPage || c.Msg != "a page contradicts its header or the Parquet format" || c.Detail != "1735000000000000000_x.parquet" {
		t.Fatalf("carrier not parsed: %+v %v", c, ok)
	}
	if strings.Contains(c.ClientMessage(), ".parquet") {
		t.Fatalf("the base name reached the client line: %q", c.ClientMessage())
	}
	if c, ok := streamRefusal(carrier(syscall.EIO, "IO error: arcx-corrupt:limit: decoding needs memory far beyond the file (file a.parquet)")); !ok || c.Kind != KindLimit {
		t.Fatalf("arrow-rs's other spelling: %+v %v", c, ok)
	}
	// A base name that itself contains " (file ": the split is at the FIRST one, so
	// no part of the name reaches the client line.
	if c, ok := streamRefusal(carrier(syscall.EIO, "Io error: arcx-corrupt:page: a page contradicts its header or the Parquet format (file a (file b).parquet)")); !ok ||
		c.Msg != "a page contradicts its header or the Parquet format" || c.Detail != "a (file b).parquet" || strings.Contains(c.ClientMessage(), "(file") {
		t.Fatalf("a base name holding \" (file \": %+v %v", c, ok)
	}
	if c, ok := streamRefusal(carrier(syscall.EIO, "Io error: arcx-corrupt:page: no base name")); !ok || c.Msg != "no base name" || c.Detail != "" {
		t.Fatalf("a carrier without a base name: %+v %v", c, ok)
	}
	for _, err := range []error{
		nil,
		// EIO without the prefix: a real I/O failure.
		carrier(syscall.EIO, "Io error: Input/output error (os error 5)"),
		// The prefix without EIO: a plain error that names a file "arcx-corrupt:…".
		carrier(syscall.EINVAL, "Io error: arcx-corrupt:page: a page contradicts its header (file a.parquet)"),
		carrier(syscall.EINVAL, "Compute error: execution error: arcx-corrupt:page: x"),
		// EIO, the token, but not anchored: a ComputeError imitation.
		carrier(syscall.EIO, "Compute error: arcx-corrupt:page: a page contradicts its header"),
		// Wrapped with a prefix before detection: the anchor no longer holds.
		fmt.Errorf("arrow reader error after 3 rows: %w", carrier(syscall.EIO, "Io error: arcx-corrupt:page: x (file a.parquet)")),
		// No ": " after the kind.
		carrier(syscall.EIO, "Io error: arcx-corrupt:page"),
		errors.New("input/output error: Io error: arcx-corrupt:page: not an Errno"),
	} {
		if c, ok := streamRefusal(err); ok {
			t.Errorf("%v: read as a refusal %+v", err, c)
		}
	}
}

// fakeReader is an engine stream: batches, then err (nil for a clean end).
type fakeReader struct {
	schema  *arrow.Schema
	batches []arrow.RecordBatch
	err     error
	i       int
	nexts   int
	cur     arrow.RecordBatch
}

func (r *fakeReader) Retain()               {}
func (r *fakeReader) Release()              {}
func (r *fakeReader) Schema() *arrow.Schema { return r.schema }
func (r *fakeReader) Next() bool {
	r.nexts++
	if r.i < len(r.batches) {
		r.cur = r.batches[r.i]
		r.i++
		return true
	}
	r.cur = nil
	return false
}
func (r *fakeReader) RecordBatch() arrow.RecordBatch { return r.cur }
func (r *fakeReader) Record() arrow.RecordBatch      { return r.cur }
func (r *fakeReader) Err() error {
	if r.i >= len(r.batches) && r.cur == nil {
		return r.err
	}
	return nil
}

func oneBatch(t *testing.T, vals ...int64) (*arrow.Schema, arrow.RecordBatch) {
	t.Helper()
	schema := arrow.NewSchema([]arrow.Field{{Name: "c", Type: arrow.PrimitiveTypes.Int64}}, nil)
	b := array.NewInt64Builder(memory.DefaultAllocator)
	defer b.Release()
	b.AppendValues(vals, nil)
	col := b.NewArray()
	defer col.Release()
	return schema, array.NewRecordBatch(schema, []arrow.Array{col}, int64(len(vals)))
}

var refusalCarrier = carrier(syscall.EIO, "Io error: arcx-corrupt:page: a page contradicts its header or the Parquet format (file a.parquet)")

// A refusal on the first batch is returned before the caller writes a byte.
func TestFirstBatchRefusalIsReturnedEagerly(t *testing.T) {
	schema, _ := oneBatch(t)
	r, err := checkFirstBatch(&fakeReader{schema: schema, err: refusalCarrier})
	if r != nil {
		t.Fatal("a refused first batch must not hand back a reader")
	}
	if c, ok := AsCorrupt(err); !ok || c.Kind != KindPage || c.Detail != "a.parquet" {
		t.Fatalf("got %v", err)
	}
}

// After a first batch, the refusal surfaces from Err, converted, and the first
// batch is replayed exactly once.
func TestLaterRefusalSurfacesFromErr(t *testing.T) {
	schema, b1 := oneBatch(t, 1, 2)
	_, b2 := oneBatch(t, 3)
	inner := &fakeReader{schema: schema, batches: []arrow.RecordBatch{b1, b2}, err: refusalCarrier}
	r, err := checkFirstBatch(inner)
	if err != nil {
		t.Fatal(err)
	}
	var rows int64
	n := 0
	for r.Next() {
		rows += r.RecordBatch().NumRows()
		if r.Record() != r.RecordBatch() {
			t.Fatal("Record and RecordBatch disagree")
		}
		n++
	}
	if n != 2 || rows != 3 {
		t.Fatalf("batches %d rows %d, want 2 and 3 (the peeked batch replayed once)", n, rows)
	}
	if c, ok := AsCorrupt(r.Err()); !ok || c.Kind != KindPage {
		t.Fatalf("Err = %v, want the refusal", r.Err())
	}
	if r.Err() != r.Err() {
		t.Fatal("Err must be stable")
	}
	nexts := inner.nexts
	if r.Next() || inner.nexts != nexts {
		t.Fatal("Next after the end must not reach the engine reader")
	}
}

// Anything else on the first batch is replayed unchanged: a clean end, an empty
// result, a plain error (a removed file's), and a lookalike that is not EIO.
func TestFirstBatchNonRefusalsReplayUnchanged(t *testing.T) {
	schema, _ := oneBatch(t)
	plain := carrier(syscall.EINVAL, "Io error: arcx-corrupt:page: lookalike")
	for _, inner := range []*fakeReader{
		{schema: schema},
		{schema: schema, err: plain},
		{schema: schema, err: errors.New("execution error: No such file or directory")},
	} {
		r, err := checkFirstBatch(inner)
		if err != nil {
			t.Fatalf("%v: returned eagerly", inner.err)
		}
		if r.Next() {
			t.Fatal("an empty stream produced a batch")
		}
		if got := r.Err(); got != inner.err {
			t.Fatalf("Err = %v, want the engine's %v unchanged", got, inner.err)
		}
		if _, ok := AsCorrupt(r.Err()); ok {
			t.Fatal("read as a refusal")
		}
		if r.Schema() != schema {
			t.Fatal("schema not passed through")
		}
	}
}
