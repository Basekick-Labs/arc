package ingest

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/tiering"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// fieldTypesFake is a registrar with fixed stored field types.
type fieldTypesFake struct {
	stored   map[string]arrow.DataType
	exists   bool
	complete bool
	noFiles  bool
	reads    int
	ensured  *arrow.Schema
	unknown  bool
	failErr  error
}

func (f *fieldTypesFake) Declare(_ context.Context, _, _ string, schema *arrow.Schema) error {
	if f.failErr != nil {
		return f.failErr
	}
	f.ensured = schema
	merged := map[string]arrow.DataType{}
	for k, v := range f.stored {
		merged[k] = v
	}
	for _, fld := range schema.Fields() {
		merged[fld.Name] = fld.Type
	}
	f.stored, f.exists = merged, true
	return nil
}

func (f *fieldTypesFake) EnsureFile(context.Context, string, string, *arrow.Schema, []string, string) error {
	return nil
}
func (f *fieldTypesFake) KnownFieldTypes(string, string) map[string]arrow.DataType { return f.stored }
func (f *fieldTypesFake) FieldTypes(context.Context, string, string) (map[string]arrow.DataType, bool) {
	if f.unknown {
		return nil, false
	}
	return f.stored, true
}
func (f *fieldTypesFake) StoredFieldTypes(context.Context, string, string) (map[string]arrow.DataType, bool, bool, error) {
	f.reads++
	return f.stored, f.exists, f.complete, nil
}
func (f *fieldTypesFake) HasNoFiles(context.Context, string, string) bool { return f.noFiles }
func (f *fieldTypesFake) Enabled() bool                                   { return true }

func TestFlushColumnTypesStoredWins2013(t *testing.T) {
	ts := &arrow.TimestampType{Unit: arrow.Microsecond}
	fake := &fieldTypesFake{stored: map[string]arrow.DataType{
		"a": arrow.PrimitiveTypes.Int64,
		"d": arrow.FixedWidthTypes.Date32,
		"n": &arrow.TimestampType{Unit: arrow.Nanosecond, TimeZone: "UTC"},
	}}
	fake.stored["x"] = ts
	b := &ArrowBuffer{fieldSchema: fake}
	data := map[string]interface{}{"time": []int64{1}, "a": []int64{1}, "d": []int64{1}, "n": []int64{1}, "x": []int64{1}, "k": []int64{1}}
	got := b.flushColumnTypes(context.Background(), "db", "m", data)
	require.Len(t, got, 3)
	require.Nil(t, got["a"], "stored BIGINT stays BIGINT")
	require.Equal(t, arrow.FixedWidthTypes.Date32, got["d"])
	require.Equal(t, &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: "UTC"}, got["n"], "written at microseconds, zone kept")
	require.Equal(t, ts, got["x"])
	require.Nil(t, got["time"])

	// Nothing stored or declared: nil, so the schema cache key is unchanged.
	b2 := &ArrowBuffer{fieldSchema: &fieldTypesFake{}}
	require.Nil(t, b2.flushColumnTypes(context.Background(), "db", "m", data))
}

func TestMicrosToDays2013(t *testing.T) {
	require.Equal(t, int32(0), microsToDays(0))
	require.Equal(t, int32(10471), microsToDays(904_694_400_000_000))
	require.Equal(t, int32(-1), microsToDays(-1), "floor, not truncation")
	require.Equal(t, int32(-1), microsToDays(-epochMicrosPerDay))
	require.Equal(t, int32(-2), microsToDays(-epochMicrosPerDay-1))
}

// A column written as DATE or TIMESTAMP gets its own schema (and cache
// entry) next to the same column written as BIGINT.
func TestSchemaCacheKeysColumnTypes2013(t *testing.T) {
	w := NewArrowWriter(&config.IngestConfig{Compression: "snappy", DataPageVersion: "2.0"}, zerolog.Nop())
	cols := map[string]interface{}{"time": []int64{1}, "d": []int64{86_400_000_000}}
	s1, err := w.getSchema("m", cols, nil, false, nil, nil)
	require.NoError(t, err)
	s2, err := w.getSchema("m", cols, nil, false, nil, map[string]arrow.DataType{"d": arrow.FixedWidthTypes.Date32})
	require.NoError(t, err)
	f1, _ := s1.FieldsByName("d")
	f2, _ := s2.FieldsByName("d")
	require.Equal(t, arrow.INT64, f1[0].Type.ID())
	require.Equal(t, arrow.DATE32, f2[0].Type.ID())
	arrays, err := buildParquetArrays(s2, cols, nil, 1, 0, 1)
	require.NoError(t, err)
	defer releaseArrays(arrays)
	for i, f := range s2.Fields() {
		if f.Name == "d" {
			require.Equal(t, "[1970-01-02]", arrays[i].String())
		}
	}
}

func TestCoerceTemporalColumns2013(t *testing.T) {
	b := &ArrowBuffer{}
	batch := &TypedColumnBatch{
		Data: map[string]interface{}{
			"time": []int64{1, 2},
			"p":    []string{"", ""}, // all-NULL placeholder
			"f":    []float64{1.5, 2.5},
			"i":    []int64{7, 8},
		},
		Validity: map[string][]bool{"p": {false, false}},
	}
	keep := batch.Data["f"].([]float64)
	types := map[string]arrow.DataType{"p": arrow.FixedWidthTypes.Date32, "f": arrow.FixedWidthTypes.Date32, "i": arrow.FixedWidthTypes.Date32}
	b.coerceTemporalColumns("db", "m", batch, types)
	require.Equal(t, []int64{0, 0}, batch.Data["p"])
	require.Equal(t, []bool{false, false}, batch.Validity["p"])
	require.Equal(t, []int64{0, 0}, batch.Data["f"])
	require.Equal(t, []bool{false, false}, batch.Validity["f"])
	require.Equal(t, []float64{1.5, 2.5}, keep, "the old slice is not modified")
	require.Equal(t, []int64{7, 8}, batch.Data["i"])
	require.Nil(t, batch.Validity["i"])
}

func TestDeclareNativeColumns2013(t *testing.T) {
	ts := &arrow.TimestampType{Unit: arrow.Microsecond}
	cols := map[string]arrow.DataType{"ts": ts}
	ctx := context.Background()
	newBuf := func(f *fieldTypesFake) *ArrowBuffer {
		backend, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
		require.NoError(t, err)
		b := NewArrowBuffer(&config.IngestConfig{MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
			FlushWorkers: 1, FlushQueueSize: 4, ShardCount: 1, DataPageVersion: "2.0"}, backend, zerolog.Nop())
		t.Cleanup(func() { b.Close() })
		if f != nil {
			b.SetFieldSchema(f)
		}
		return b
	}

	f := &fieldTypesFake{noFiles: true}
	require.NoError(t, newBuf(f).DeclareNativeColumns(ctx, "db", "m", cols))
	require.NotNil(t, f.ensured, "published into the anchor")
	require.Equal(t, ts, f.stored["ts"])

	f = &fieldTypesFake{exists: true, complete: true, stored: map[string]arrow.DataType{"ts": arrow.PrimitiveTypes.Int64}}
	require.ErrorIs(t, newBuf(f).DeclareNativeColumns(ctx, "db", "m", cols), ErrNativeTypesConflict)
	require.Nil(t, f.ensured)

	f = &fieldTypesFake{exists: true, complete: false}
	require.ErrorIs(t, newBuf(f).DeclareNativeColumns(ctx, "db", "m", cols), ErrNativeTypesUnknown)
	require.Nil(t, f.ensured)
	f = &fieldTypesFake{exists: false, noFiles: false}
	require.ErrorIs(t, newBuf(f).DeclareNativeColumns(ctx, "db", "m", cols), ErrNativeTypesUnknown)
	require.Nil(t, f.ensured)

	// Stored temporal: nothing to publish (the stored type wins).
	f = &fieldTypesFake{exists: true, complete: true, stored: map[string]arrow.DataType{"ts": arrow.FixedWidthTypes.Date32}}
	require.NoError(t, newBuf(f).DeclareNativeColumns(ctx, "db", "m", cols))
	require.Nil(t, f.ensured)

	require.ErrorIs(t, newBuf(nil).DeclareNativeColumns(ctx, "db", "m", cols), ErrNativeTypesUnavailable)

	// A failed anchor write is retryable (503), and declares nothing.
	f = &fieldTypesFake{noFiles: true, failErr: errors.New("store down")}
	err := newBuf(f).DeclareNativeColumns(ctx, "db", "m", cols)
	require.ErrorIs(t, err, ErrNativeTypesRetry)
	require.Contains(t, err.Error(), "store down")
	require.Nil(t, f.stored)

	// Columns ingest never writes ('_'-prefixed) are not declared.
	f = &fieldTypesFake{noFiles: true}
	require.NoError(t, newBuf(f).DeclareNativeColumns(ctx, "db", "m", map[string]arrow.DataType{"_loaded_at": ts}))
	require.Nil(t, f.ensured)

	// Tiered storage refuses before anything else.
	b := newBuf(&fieldTypesFake{noFiles: true})
	b.tieringManager = &tiering.Manager{}
	require.ErrorIs(t, b.DeclareNativeColumns(ctx, "db", "m", cols), ErrNativeTypesUnavailable)
}

func TestTemporalWriteChecks2013(t *testing.T) {
	types := map[string]arrow.DataType{"d": arrow.FixedWidthTypes.Date32, "s": arrow.BinaryTypes.String}
	require.NoError(t, checkColumnsTemporal(types, "m", map[string][]interface{}{"d": {nil, int64(2 * epochMicrosPerDay), uint64(epochMicrosPerDay)}, "s": {1.5}}))
	require.ErrorIs(t, checkColumnsTemporal(types, "m", map[string][]interface{}{"d": {int64(5)}}), ErrColumnTypeChange, "not midnight")
	require.ErrorIs(t, checkTypedTemporal(types, "m", &TypedColumnBatch{Data: map[string]interface{}{"d": []int64{epochMicrosPerDay, 5}}}), ErrColumnTypeChange, "not midnight")
	require.NoError(t, checkTypedTemporal(types, "m", &TypedColumnBatch{Data: map[string]interface{}{"d": []int64{epochMicrosPerDay, 5}}, Validity: map[string][]bool{"d": {true, false}}}), "NULL row not checked")
	ts := map[string]arrow.DataType{"t": &arrow.TimestampType{Unit: arrow.Microsecond}}
	require.NoError(t, checkColumnsTemporal(ts, "m", map[string][]interface{}{"t": {int64(5)}}), "any integer into TIMESTAMP")
	require.ErrorIs(t, checkColumnsTemporal(types, "m", map[string][]interface{}{"d": {nil, 1.5}}), ErrColumnTypeChange)
	require.ErrorIs(t, checkColumnsTemporal(types, "m", map[string][]interface{}{"d": {"1998-09-02"}}), ErrColumnTypeChange)
	require.NoError(t, checkTypedTemporal(types, "m", &TypedColumnBatch{Data: map[string]interface{}{"d": []int64{epochMicrosPerDay}}}))
	require.NoError(t, checkTypedTemporal(types, "m", &TypedColumnBatch{Data: map[string]interface{}{"d": []string{""}}, Validity: map[string][]bool{"d": {false}}}))
	require.ErrorIs(t, checkTypedTemporal(types, "m", &TypedColumnBatch{Data: map[string]interface{}{"d": []float64{1}}}), ErrColumnTypeChange)
	require.ErrorIs(t, checkTypedTemporal(types, "m", &TypedColumnBatch{Data: map[string]interface{}{"d": []bool{true, false}}, Validity: map[string][]bool{"d": {false, true}}}), ErrColumnTypeChange)
}

// A types=native admission waits for a flush of the measurement that is
// deciding its column types (holding the read side of the type lock), so
// that flush cannot write BIGINT after the declaration.
func TestDeclareWaitsForDecidingFlush2013(t *testing.T) {
	backend, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	require.NoError(t, err)
	b := NewArrowBuffer(&config.IngestConfig{MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 1, FlushQueueSize: 4, ShardCount: 1, DataPageVersion: "2.0"}, backend, zerolog.Nop())
	t.Cleanup(func() { b.Close() })
	b.SetFieldSchema(&fieldTypesFake{noFiles: true})
	lock := b.typeLock("db/m")
	lock.RLock()
	done := make(chan error, 1)
	go func() {
		done <- b.DeclareNativeColumns(context.Background(), "db", "m", map[string]arrow.DataType{"d": arrow.FixedWidthTypes.Date32})
	}()
	select {
	case err := <-done:
		t.Fatalf("declared while a flush was deciding: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	lock.RUnlock()
	require.NoError(t, <-done)
}

// When the anchor cannot be read, a column this process has seen stored as
// DATE keeps DATE (no BIGINT file beside it); so does one the anchor now
// records at its conflict (bottom) type.
func TestFlushColumnTypesRemembersTemporal2013(t *testing.T) {
	f := &fieldTypesFake{stored: map[string]arrow.DataType{"d": arrow.FixedWidthTypes.Date32}}
	b := &ArrowBuffer{fieldSchema: f}
	data := map[string]interface{}{"time": []int64{1}, "d": []int64{1}}
	require.Equal(t, arrow.FixedWidthTypes.Date32, b.flushColumnTypes(context.Background(), "db", "m", data)["d"])
	f.unknown = true
	require.Equal(t, arrow.FixedWidthTypes.Date32, b.flushColumnTypes(context.Background(), "db", "m", data)["d"])
	f.unknown = false
	f.stored = map[string]arrow.DataType{"d": arrow.FixedWidthTypes.Boolean}
	require.Equal(t, arrow.FixedWidthTypes.Date32, b.flushColumnTypes(context.Background(), "db", "m", data)["d"])
	bools := map[string]interface{}{"time": []int64{1}, "d": []bool{true}}
	require.Nil(t, b.flushColumnTypes(context.Background(), "db", "m", bools)["d"], "a real BOOLEAN column keeps BOOLEAN")
	f.stored = map[string]arrow.DataType{}
	require.Nil(t, b.flushColumnTypes(context.Background(), "db", "m", data)["d"], "an anchor without the column (database deleted) wins")
	require.Nil(t, b.temporalSeen("db/m"), "and is forgotten")
	f.unknown = true
	require.Nil(t, b.flushColumnTypes(context.Background(), "db", "m", data)["d"], "not remembered once forgotten")
}

// A flush logs, rather than silently truncating, values that are not
// midnight written to a DATE column.
func TestCoerceLogsTruncatedDates2013(t *testing.T) {
	var logs strings.Builder
	b := &ArrowBuffer{logger: zerolog.New(&logs)}
	batch := &TypedColumnBatch{Data: map[string]interface{}{"time": []int64{1, 2}, "d": []int64{epochMicrosPerDay, 5}}}
	b.coerceTemporalColumns("db", "m", batch, map[string]arrow.DataType{"d": arrow.FixedWidthTypes.Date32})
	require.Contains(t, logs.String(), `"values_truncated":1`)
}

// The admission does not queue on the type lock: a long flush holding it
// makes the admission give up with a retryable error, without holding back
// other flushes meanwhile.
func TestAdmissionLockDoesNotQueue2013(t *testing.T) {
	old := admissionLockWait
	admissionLockWait = 50 * time.Millisecond
	t.Cleanup(func() { admissionLockWait = old })
	var mu sync.RWMutex
	mu.RLock()
	require.Error(t, lockTypesForAdmission(context.Background(), &mu))
	ok := make(chan struct{})
	go func() { mu.RLock(); mu.RUnlock(); close(ok) }()
	select {
	case <-ok:
	case <-time.After(time.Second):
		t.Fatal("a reader was held back")
	}
	mu.RUnlock()
	require.NoError(t, lockTypesForAdmission(context.Background(), &mu))
	mu.Unlock()
}

// ForgetDatabase drops only the deleted database's remembered types.
func TestForgetDatabase2013(t *testing.T) {
	b := &ArrowBuffer{}
	d := map[string]arrow.DataType{"d": arrow.FixedWidthTypes.Date32}
	b.rememberTemporal("db/m", d)
	b.rememberTemporal("db2/m", d)
	b.warmed.Store("db/m", time.Now())
	b.ForgetDatabase("db")
	require.Nil(t, b.temporalSeen("db/m"))
	require.NotNil(t, b.temporalSeen("db2/m"))
	_, ok := b.warmed.Load("db/m")
	require.False(t, ok)
}

// A failed background read is retried, not given up on for good.
func TestWarmFieldTypesRetries2013(t *testing.T) {
	f := &fieldTypesFake{unknown: true}
	b := &ArrowBuffer{}
	b.warmFieldTypes(f, "db", "m")
	b.warmWG.Wait()
	v, ok := b.warmed.Load("db/m")
	require.True(t, ok, "failure recorded")
	b.warmed.Store("db/m", v.(time.Time).Add(-warmRetryAfter))
	f.unknown = false
	f.stored = map[string]arrow.DataType{"d": arrow.FixedWidthTypes.Date32}
	b.warmFieldTypes(f, "db", "m")
	b.warmWG.Wait()
	_, ok = b.warmed.Load("db/m")
	require.False(t, ok, "success leaves the answer in the registry")
	require.NotNil(t, b.temporalSeen("db/m"))
}
