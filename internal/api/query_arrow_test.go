//go:build duckdb_arrow

package api

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"math"
	"math/big"
	"math/rand"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/gofiber/fiber/v2"
	"github.com/rs/zerolog"
)

func TestDecimal128Float64ConversionsRoundToNearest(t *testing.T) {
	tests := []struct {
		value     string
		precision int32
		scale     int32
	}{
		{value: "22225.35", precision: 7, scale: 2},
		{value: "20326.35", precision: 7, scale: 2},
		{value: "11540.05", precision: 7, scale: 2},
		{value: "123456789012345678901234567890.12345678", precision: 38, scale: 8},
		{value: "-99999999999999999999.99", precision: 22, scale: 2},
		{value: "-22225.35", precision: 7, scale: 2},
		// 2^53-1 and 2^53 unscaled: the last fast-path value and the first
		// that takes the text path.
		{value: "90071992547409.91", precision: 16, scale: 2},
		{value: "90071992547409.92", precision: 16, scale: 2},
		{value: "0.000000000000000000000001", precision: 38, scale: 24},
	}

	for _, tc := range tests {
		t.Run(tc.value, func(t *testing.T) {
			num, err := decimal128.FromString(tc.value, tc.precision, tc.scale)
			if err != nil {
				t.Fatalf("decimal128.FromString() error = %v", err)
			}

			rational, ok := new(big.Rat).SetString(tc.value)
			if !ok {
				t.Fatalf("could not parse test decimal %q", tc.value)
			}
			want, _ := rational.Float64()

			got, err := decimal128ToFloat64(num, tc.scale)
			if err != nil {
				t.Fatalf("decimal128ToFloat64() error = %v", err)
			}
			if got != want {
				t.Errorf("decimal128ToFloat64() = %.17g, want correctly rounded %.17g", got, want)
			}

			decimalType := &arrow.Decimal128Type{Precision: tc.precision, Scale: tc.scale}
			field := arrow.Field{Name: "value", Type: decimalType, Nullable: true}
			builder := array.NewDecimal128Builder(memory.DefaultAllocator, decimalType)
			builder.Append(num)
			builder.AppendNull()
			values := builder.NewDecimal128Array()
			builder.Release()
			defer values.Release()

			schema := arrow.NewSchema([]arrow.Field{field}, nil)
			record := array.NewRecord(schema, []arrow.Array{values}, 2)
			defer record.Release()

			castInfo := normalizeDecimalSchema(schema)
			casted, err := castDecimalBatch(record, castInfo)
			if err != nil {
				t.Fatalf("castDecimalBatch() error = %v", err)
			}
			defer casted.Release()

			queryValues := casted.Column(0).(*array.Float64)
			if got := queryValues.Value(0); got != want {
				t.Errorf("query conversion = %.17g, want %.17g", got, want)
			}
			if !queryValues.IsNull(1) {
				t.Error("query conversion did not preserve the null value")
			}

			column := arrow.NewColumnFromArr(field, values)
			defer column.Release()
			imported, validity, err := arrowColumnToTyped(&column)
			if err != nil {
				t.Fatalf("arrowColumnToTyped() error = %v", err)
			}
			importValues := imported.([]float64)
			if got := importValues[0]; got != want {
				t.Errorf("import conversion = %.17g, want %.17g", got, want)
			}
			if validity[1] {
				t.Error("import conversion did not preserve the null value")
			}
		})
	}
}

// TestDecimal128ToFloat64MatchesExactRounding checks the conversion against
// big.Rat's correctly rounded Float64 across the fast path's boundaries (scale
// +-22, |unscaled| = 2^53) and the text path beyond them, both signs (#2014).
func TestDecimal128ToFloat64MatchesExactRounding(t *testing.T) {
	rng := rand.New(rand.NewSource(2014))
	limit := new(big.Int).Lsh(big.NewInt(1), 126)
	twoTo53 := new(big.Int).Lsh(big.NewInt(1), 53)
	for _, scale := range []int32{-23, -22, -5, -1, 0, 1, 2, 4, 10, 18, 22, 23, 30, 38} {
		for i := 0; i < 2000; i++ {
			var unscaled *big.Int
			switch i % 4 {
			case 0: // fast-path magnitude
				unscaled = new(big.Int).Rand(rng, twoTo53)
			case 1: // around 2^53
				unscaled = new(big.Int).Add(twoTo53, big.NewInt(int64(rng.Intn(64)-32)))
			default: // anywhere in range
				unscaled = new(big.Int).Rand(rng, limit)
			}
			if rng.Intn(2) == 0 {
				unscaled.Neg(unscaled)
			}
			num := decimal128.FromBigInt(unscaled)

			want := new(big.Rat).SetInt(unscaled)
			pow := new(big.Int).Exp(big.NewInt(10), big.NewInt(int64(abs32(scale))), nil)
			if scale > 0 {
				want.Quo(want, new(big.Rat).SetInt(pow))
			} else {
				want.Mul(want, new(big.Rat).SetInt(pow))
			}
			wantF, _ := want.Float64()

			got, err := decimal128ToFloat64(num, scale)
			if err != nil {
				t.Fatalf("scale %d, unscaled %s: %v", scale, unscaled, err)
			}
			if got != wantF {
				t.Fatalf("scale %d, unscaled %s: got %.17g, want %.17g", scale, unscaled, got, wantF)
			}
		}
	}

	// The minimum decimal128, -2^127, negates to itself.
	minNum := decimal128.New(math.MinInt64, 0)
	want, _ := new(big.Rat).SetFrac(minNum.BigInt(), big.NewInt(100)).Float64()
	if got, err := decimal128ToFloat64(minNum, 2); err != nil || got != want {
		t.Fatalf("min decimal128: got %.17g, %v; want %.17g", got, err, want)
	}
}

func abs32(v int32) int32 {
	if v < 0 {
		return -v
	}
	return v
}

// TestDecimal128ToFloat64FastPathDoesNotAllocate pins the fast path's cost:
// it runs once per value of every DECIMAL query result column, and a version
// that built a big.Int per value made a 5M-row result about 2.7x slower.
func TestDecimal128ToFloat64FastPathDoesNotAllocate(t *testing.T) {
	num, err := decimal128.FromString("-22225.35", 7, 2)
	if err != nil {
		t.Fatal(err)
	}
	var sink float64
	allocs := testing.AllocsPerRun(1000, func() {
		f, _ := decimal128ToFloat64(num, 2)
		sink += f
	})
	if allocs != 0 {
		t.Fatalf("fast path allocated %.1f times per value, want 0", allocs)
	}
	_ = sink
}

// TestDecimal128ScaleOutOfRangeIsRefused: decimal128 formats scales -38..38
// and panics past them, and a Parquet file can declare one. The conversion,
// the import's column conversion (even of an all-NULL batch) and the schema
// check all refuse it instead (#2014).
func TestDecimal128ScaleOutOfRangeIsRefused(t *testing.T) {
	one := decimal128.FromI64(1)
	for _, scale := range []int32{-38, 38} {
		if _, err := decimal128ToFloat64(one, scale); err != nil {
			t.Errorf("scale %d: unexpected error %v", scale, err)
		}
	}
	for _, scale := range []int32{-39, 39, 50} {
		if _, err := decimal128ToFloat64(one, scale); err == nil {
			t.Errorf("scale %d: expected an error", scale)
		}
	}

	dt := &arrow.Decimal128Type{Precision: 9, Scale: 50}
	field := arrow.Field{Name: "price", Type: dt, Nullable: true}
	for _, withValue := range []bool{false, true} {
		builder := array.NewDecimal128Builder(memory.DefaultAllocator, dt)
		builder.AppendNull()
		if withValue {
			builder.Append(one)
		}
		values := builder.NewDecimal128Array()
		builder.Release()
		column := arrow.NewColumnFromArr(field, values)
		values.Release()
		if _, _, err := arrowColumnToTyped(&column); err == nil {
			t.Errorf("import conversion (value present: %v): expected an error", withValue)
		}
		column.Release()
	}

	schema := arrow.NewSchema([]arrow.Field{
		{Name: "time", Type: arrow.FixedWidthTypes.Timestamp_us},
		field,
	}, nil)
	ierr := decimalScaleColumnError(schema)
	if ierr == nil || ierr.StatusCode != fiber.StatusUnprocessableEntity {
		t.Fatalf("schema check = %+v, want a 422", ierr)
	}
	ok := arrow.NewSchema([]arrow.Field{{Name: "price", Type: &arrow.Decimal128Type{Precision: 38, Scale: 38}}}, nil)
	if ierr := decimalScaleColumnError(ok); ierr != nil {
		t.Fatalf("scale 38 refused: %+v", ierr)
	}
}

type errorRecordReader struct {
	*simpleRecordReader
	err error
}

func (r *errorRecordReader) Err() error { return r.err }

func TestStreamArrowIPCFlushErrorBreaksLoop(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	records := make([]arrow.Record, 3)
	for batch := range records {
		rows := make([][]interface{}, 128)
		for row := range rows {
			rows[row] = []interface{}{int64(batch*len(rows) + row)}
		}
		records[batch] = buildArrowBatch(alloc, schema, rows)
	}
	reader := newSimpleRecordReader(schema, records)

	sentinel := errors.New("client disconnected")
	failingWriter := &errAfterNBytes{limit: 256, err: sentinel}
	w := bufio.NewWriterSize(failingWriter, 1<<20)

	rows, err := streamArrowIPC(
		context.Background(), w, reader, schema, nil, false, "", 0, zerolog.Nop(),
	)
	reader.Release()

	if !errors.Is(err, sentinel) {
		t.Fatalf("expected error to wrap %v, got %v", sentinel, err)
	}
	if !errors.Is(err, errClientDisconnected) {
		t.Fatalf("expected error to wrap errClientDisconnected, got %v", err)
	}
	if rows != 128 {
		t.Fatalf("expected the first flush to stop at 128 rows, got %d", rows)
	}
	if reader.idx != 0 {
		t.Fatalf("expected one record to be consumed, reader index is %d", reader.idx)
	}
}

func TestStreamArrowIPCCancelledContextStopsBeforeWritingBatch(t *testing.T) {
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	record := buildArrowBatch(memory.NewGoAllocator(), schema, [][]interface{}{{int64(1)}})
	reader := newSimpleRecordReader(schema, []arrow.Record{record})
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	var output bytes.Buffer
	rows, err := streamArrowIPC(
		ctx, bufio.NewWriter(&output), reader, schema, nil, false, "", 0, zerolog.Nop(),
	)
	reader.Release()

	if !errors.Is(err, context.Canceled) {
		t.Fatalf("expected context cancellation, got %v", err)
	}
	if rows != 0 {
		t.Fatalf("expected no rows to be written, got %d", rows)
	}
}

func TestStreamArrowIPCSurfacesReaderError(t *testing.T) {
	sentinel := errors.New("reader failed")
	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	reader := &errorRecordReader{
		simpleRecordReader: newSimpleRecordReader(schema, nil),
		err:                sentinel,
	}

	var output bytes.Buffer
	rows, err := streamArrowIPC(
		context.Background(), bufio.NewWriter(&output), reader, schema, nil, false, "", 0, zerolog.Nop(),
	)
	reader.Release()

	if !errors.Is(err, sentinel) {
		t.Fatalf("expected error to wrap %v, got %v", sentinel, err)
	}
	if rows != 0 {
		t.Fatalf("expected no rows to be written, got %d", rows)
	}
}

func TestStreamArrowIPCReleasesCastedBatchOnFlushError(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	previousAllocator := memory.DefaultAllocator
	memory.DefaultAllocator = alloc
	defer func() { memory.DefaultAllocator = previousAllocator }()
	defer alloc.AssertSize(t, 0)

	decimalType := &arrow.Decimal128Type{Precision: 10, Scale: 2}
	sourceSchema := arrow.NewSchema([]arrow.Field{{Name: "price", Type: decimalType}}, nil)
	builder := array.NewDecimal128Builder(alloc, decimalType)
	builder.Append(decimal128.FromI64(123))
	values := builder.NewArray()
	builder.Release()
	record := array.NewRecord(sourceSchema, []arrow.Array{values}, 1)
	values.Release()
	reader := newSimpleRecordReader(sourceSchema, []arrow.Record{record})

	castInfo := normalizeDecimalSchema(sourceSchema)
	sentinel := errors.New("client disconnected")
	failingWriter := &errAfterNBytes{limit: 64, err: sentinel}
	w := bufio.NewWriterSize(failingWriter, 1<<20)

	rows, err := streamArrowIPC(
		context.Background(), w, reader, castInfo.schema, castInfo, false, "", 0, zerolog.Nop(),
	)
	reader.Release()

	if !errors.Is(err, sentinel) {
		t.Fatalf("expected error to wrap %v, got %v", sentinel, err)
	}
	if rows != 1 {
		t.Fatalf("expected one casted row before the flush failure, got %d", rows)
	}
}

// TestStreamArrowIPCGovernanceRowCap covers the #702 row cap on the IPC path:
// the batch that crosses maxRows is sliced at the boundary, the stream stops
// there instead of draining the rest, and the sliced record is released (the
// checked allocator fails the test if it is not).
//
// Releases are deferred rather than called after the assertions so a failing
// assertion reports the cap problem instead of surfacing as allocator leak
// noise and an AssertSize panic on the way out.
func TestStreamArrowIPCGovernanceRowCap(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	records := make([]arrow.Record, 3)
	for batch := range records {
		rows := make([][]interface{}, 100)
		for row := range rows {
			rows[row] = []interface{}{int64(batch*len(rows) + row)}
		}
		records[batch] = buildArrowBatch(alloc, schema, rows)
	}
	reader := newSimpleRecordReader(schema, records)
	defer reader.Release()

	var output bytes.Buffer
	// 150 splits the second batch, so the cap exercises the slice path.
	rows, err := streamArrowIPC(
		context.Background(), bufio.NewWriter(&output), reader, schema, nil, false, "", 150, zerolog.Nop(),
	)
	if err != nil {
		t.Fatalf("streamArrowIPC() error = %v", err)
	}
	if rows != 150 {
		t.Errorf("rows streamed = %d, want the cap of 150", rows)
	}
	// The third batch must never be consumed: the loop stops at the cap
	// rather than materializing a batch it would only discard.
	if reader.idx != 1 {
		t.Errorf("reader consumed up to index %d, want 1 (third batch untouched)", reader.idx)
	}

	// The emitted stream must actually carry the capped rows, in order, with
	// no slice-offset corruption.
	ipcReader, err := ipc.NewReader(&output, ipc.WithAllocator(alloc))
	if err != nil {
		t.Fatalf("ipc.NewReader() error = %v", err)
	}
	defer ipcReader.Release()
	var decoded int64
	for ipcReader.Next() {
		rec := ipcReader.Record()
		col := rec.Column(0).(*array.Int64)
		for i := 0; i < col.Len(); i++ {
			if col.Value(i) != decoded {
				t.Fatalf("row %d has id %d, want %d (slice offset corruption)", decoded, col.Value(i), decoded)
			}
			decoded++
		}
	}
	if err := ipcReader.Err(); err != nil {
		t.Fatalf("reading back the IPC stream: %v", err)
	}
	if decoded != 150 {
		t.Errorf("decoded %d rows from the IPC stream, want 150", decoded)
	}
}

// TestStreamArrowIPCGovernanceCapExactBoundary pins the off-by-one edge: a cap
// landing exactly on a batch boundary stops there, consuming whole batches and
// leaving the next one untouched. reader.idx is what catches a cap comparison
// that is off by one in either direction. Whether the boundary batch is also
// passed through NewSlice is deliberately not asserted: a full-length slice
// would emit identical bytes and is released on the same path, so it is a
// spare allocation rather than a behavior worth pinning.
func TestStreamArrowIPCGovernanceCapExactBoundary(t *testing.T) {
	alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
	defer alloc.AssertSize(t, 0)

	schema := arrow.NewSchema([]arrow.Field{{Name: "id", Type: arrow.PrimitiveTypes.Int64}}, nil)
	records := make([]arrow.Record, 3)
	for batch := range records {
		rows := make([][]interface{}, 50)
		for row := range rows {
			rows[row] = []interface{}{int64(batch*len(rows) + row)}
		}
		records[batch] = buildArrowBatch(alloc, schema, rows)
	}
	reader := newSimpleRecordReader(schema, records)
	defer reader.Release()

	var output bytes.Buffer
	rows, err := streamArrowIPC(
		context.Background(), bufio.NewWriter(&output), reader, schema, nil, false, "", 100, zerolog.Nop(),
	)
	if err != nil {
		t.Fatalf("streamArrowIPC() error = %v", err)
	}
	if rows != 100 {
		t.Errorf("rows streamed = %d, want exactly 100", rows)
	}
	// Two full batches consume the cap exactly, so the third is untouched.
	if reader.idx != 1 {
		t.Errorf("reader consumed up to index %d, want 1", reader.idx)
	}

	ipcReader, err := ipc.NewReader(&output, ipc.WithAllocator(alloc))
	if err != nil {
		t.Fatalf("ipc.NewReader() error = %v", err)
	}
	defer ipcReader.Release()
	var decoded int64
	batches := 0
	for ipcReader.Next() {
		batches++
		decoded += ipcReader.Record().NumRows()
	}
	if err := ipcReader.Err(); err != nil {
		t.Fatalf("reading back the IPC stream: %v", err)
	}
	if decoded != 100 {
		t.Errorf("decoded %d rows, want 100", decoded)
	}
	// Two whole batches reach the cap, so the stream must carry exactly two:
	// a third would mean the loop ran past the boundary.
	if batches != 2 {
		t.Errorf("stream carries %d batches, want 2", batches)
	}
}
