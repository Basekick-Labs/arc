package ingest

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"sync"

	"github.com/apache/arrow-go/v18/arrow"
)

// Temporal columns (#2012, #2013). A DATE or TIMESTAMP column other than
// `time` travels through ingest as []int64 epoch microseconds, the form a
// Parquet import has always used for TIMESTAMP columns; nothing between the
// write and the flush (merge, sort, slice, the WAL and its replay) sees a
// different Go type. Which Arrow type such a column is written with is
// decided once per flush (flushColumnTypes):
//
//  1. its type in the measurement's field schema anchor, when that is DATE or
//     TIMESTAMP (written as that type) or any other type (written as today):
//     the type the files already hold wins, so a column never gets a second
//     type DuckDB cannot read beside the first (BIGINT next to TIMESTAMP
//     fails every read, compaction and predicate DELETE of the partition);
//  2. else the type a Parquet import with types=native declared for it
//     (DeclareNativeColumns);
//  3. else BIGINT, as before.

// fieldTypesSource is implemented by a registrar that knows a measurement's
// stored field types (*fieldschema.Registry).
type fieldTypesSource interface {
	KnownFieldTypes(database, measurement string) map[string]arrow.DataType
	FieldTypes(ctx context.Context, database, measurement string) (map[string]arrow.DataType, bool)
	StoredFieldTypes(ctx context.Context, database, measurement string) (map[string]arrow.DataType, bool, bool, error)
	HasNoFiles(ctx context.Context, database, measurement string) bool
	Enabled() bool
}

// nativeColumns holds the declarations of types=native imports: buffer key
// (database/measurement) → column → Arrow type. Each map is replaced, never
// modified, so a reader holds it without the lock.
type nativeColumns struct {
	mu sync.Mutex
	m  map[string]map[string]arrow.DataType
}

func (n *nativeColumns) get(key string) map[string]arrow.DataType {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.m[key]
}

func (n *nativeColumns) set(key string, cols map[string]arrow.DataType) {
	n.mu.Lock()
	defer n.mu.Unlock()
	next := make(map[string]arrow.DataType, len(n.m[key])+len(cols))
	for c, t := range n.m[key] {
		next[c] = t
	}
	for c, t := range cols {
		next[c] = t
	}
	if n.m == nil {
		n.m = make(map[string]map[string]arrow.DataType)
	}
	n.m[key] = next
}

func (n *nativeColumns) unset(key string, cols map[string]arrow.DataType) {
	n.mu.Lock()
	defer n.mu.Unlock()
	cur := n.m[key]
	if cur == nil {
		return
	}
	next := make(map[string]arrow.DataType, len(cur))
	for c, t := range cur {
		if _, drop := cols[c]; !drop {
			next[c] = t
		}
	}
	if len(next) == 0 {
		delete(n.m, key)
		return
	}
	n.m[key] = next
}

// IsTemporalType reports whether t is a DATE or TIMESTAMP type, the types a
// non-time column carried as epoch microseconds can be written with.
func IsTemporalType(t arrow.DataType) bool {
	if t == nil {
		return false
	}
	switch t.ID() {
	case arrow.TIMESTAMP, arrow.DATE32, arrow.DATE64:
		return true
	}
	return false
}

// epochWriteType is the Arrow type an epoch-microsecond column is written
// with for a stored or declared temporal type: TIMESTAMP at microseconds
// (keeping the zone, which makes it TIMESTAMPTZ in DuckDB), or DATE32. A
// stored TIMESTAMP at another unit or a DATE64 holds the same DuckDB type.
func epochWriteType(t arrow.DataType) arrow.DataType {
	switch tt := t.(type) {
	case *arrow.TimestampType:
		if tt.Unit == arrow.Microsecond {
			return tt
		}
		return &arrow.TimestampType{Unit: arrow.Microsecond, TimeZone: tt.TimeZone}
	case *arrow.Date32Type, *arrow.Date64Type:
		return arrow.FixedWidthTypes.Date32
	}
	return nil
}

// TemporalTypeName is a temporal type's name as DuckDB shows it.
func TemporalTypeName(t arrow.DataType) string {
	switch tt := t.(type) {
	case *arrow.TimestampType:
		if tt.TimeZone != "" {
			return "TIMESTAMP WITH TIME ZONE"
		}
		return "TIMESTAMP"
	case *arrow.Date32Type, *arrow.Date64Type:
		return "DATE"
	}
	if t == nil {
		return "unknown"
	}
	return t.String()
}

func (b *ArrowBuffer) fieldTypes() fieldTypesSource {
	src, ok := b.fieldSchema.(fieldTypesSource)
	if !ok || src == nil || !src.Enabled() {
		return nil
	}
	return src
}

// flushColumnTypes is, for the columns of a flush of database/measurement,
// the temporal type each one that has one is written with (see the comment
// at the top of this file); nil when none has. The stored types are read
// once per measurement and process (FieldTypes), then from memory.
func (b *ArrowBuffer) flushColumnTypes(ctx context.Context, database, measurement string, data map[string]interface{}) map[string]arrow.DataType {
	declared := b.native.get(database + "/" + measurement)
	var stored map[string]arrow.DataType
	if src := b.fieldTypes(); src != nil {
		stored, _ = src.FieldTypes(ctx, database, measurement)
	}
	if len(stored) == 0 && len(declared) == 0 {
		return nil
	}
	var out map[string]arrow.DataType
	for name := range data {
		if name == "time" || unstoredColumn(name) {
			continue
		}
		var t arrow.DataType
		if st, ok := stored[name]; ok {
			t = epochWriteType(st) // nil for a non-temporal stored type: as today
		} else if dt, ok := declared[name]; ok {
			t = epochWriteType(dt)
		}
		if t == nil {
			continue
		}
		if out == nil {
			out = make(map[string]arrow.DataType)
		}
		out[name] = t
	}
	return out
}

// coerceTemporalColumns makes every column of batch that types gives a
// temporal type an []int64 column, so it can be written with that type.
// An []int64 column is kept. A column of another Go type is either the
// all-NULL placeholder a write without values for it produces (kept NULL),
// or values the write-time check could not refuse because the stored type
// was not in memory yet (after a restart): those are written as NULL and
// logged at Error, instead of a second type in the column, which would stop
// every read and compaction of the partition. Columns are replaced, never
// modified in place.
func (b *ArrowBuffer) coerceTemporalColumns(database, measurement string, batch *TypedColumnBatch, types map[string]arrow.DataType) {
	if len(types) == 0 || batch == nil {
		return
	}
	rows := columnLen(batch.Data["time"])
	for name, t := range types {
		col, ok := batch.Data[name]
		if !ok {
			continue
		}
		if _, isInt := col.([]int64); isInt {
			continue
		}
		n := columnLen(col)
		if n < 0 {
			n = rows
		}
		valid := batch.Validity[name]
		nonNull := 0
		if valid == nil {
			nonNull = n
		} else {
			for _, v := range valid {
				if v {
					nonNull++
				}
			}
		}
		if nonNull > 0 {
			b.logger.Error().
				Str("database", database).
				Str("measurement", measurement).
				Str("column", name).
				Str("stored_type", TemporalTypeName(t)).
				Str("value_type", fmt.Sprintf("%T", col)).
				Int("values_nulled", nonNull).
				Msg("Values that the column's stored type cannot hold were written as NULL; writing them would give the column a second type that no query or compaction of the partition could read")
		}
		if batch.Validity == nil {
			batch.Validity = make(map[string][]bool)
		}
		batch.Data[name] = make([]int64, n)
		batch.Validity[name] = make([]bool, n)
	}
}

// epochMicrosPerDay converts epoch microseconds to DATE32 days.
const epochMicrosPerDay = 86_400_000_000

// microsToDays is floor(us / epochMicrosPerDay).
func microsToDays(us int64) int32 {
	d := us / epochMicrosPerDay
	if us%epochMicrosPerDay < 0 {
		d--
	}
	return int32(d)
}

// ErrNativeTypes is returned by DeclareNativeColumns when a types=native
// import cannot be admitted; errors.Is it for the HTTP status, the message
// says why.
var (
	ErrNativeTypesUnavailable = errors.New("native column types are unavailable")
	ErrNativeTypesConflict    = errors.New("native column types conflict with the stored types")
	ErrNativeTypesUnknown     = errors.New("stored column types cannot be established")
)

// DeclareNativeColumns admits a types=native import of cols (column →
// DATE32 or TIMESTAMP) into database/measurement and declares the columns
// the measurement does not hold yet, so their flushes write those types. A
// column already stored with a temporal type needs no declaration (the
// stored type wins); one stored with any other type refuses the import, and
// so does a column the stored anchor cannot vouch for (an incomplete anchor,
// or no anchor while the measurement has files or a cold tier could hold
// some). The anchor is re-read after the flushes already under way for the
// measurement finish, since one of them may give a declared column another
// type before its file is registered. Nothing is declared on an error.
func (b *ArrowBuffer) DeclareNativeColumns(ctx context.Context, database, measurement string, cols map[string]arrow.DataType) error {
	src := b.fieldTypes()
	if src == nil {
		return fmt.Errorf("%w: types=native needs the field schema registry (query.stable_schema)", ErrNativeTypesUnavailable)
	}
	if len(cols) == 0 {
		return nil
	}
	check := func() (map[string]arrow.DataType, error) {
		stored, exists, complete, err := src.StoredFieldTypes(ctx, database, measurement)
		if err != nil {
			return nil, fmt.Errorf("%w: reading the stored field schema of measurement %q: %v", ErrNativeTypesUnknown, measurement, err)
		}
		todo := make(map[string]arrow.DataType)
		names := make([]string, 0, len(cols))
		for name := range cols {
			names = append(names, name)
		}
		sort.Strings(names) // the first conflict in name order: a stable answer
		for _, name := range names {
			t := cols[name]
			if st, ok := stored[name]; ok {
				if !IsTemporalType(st) {
					return nil, fmt.Errorf("%w: measurement %q column %s is stored as %s; import it without types=native", ErrNativeTypesConflict, measurement, strconv.Quote(name), duckDBName(st))
				}
				continue
			}
			todo[name] = t
		}
		if len(todo) == 0 {
			return todo, nil
		}
		switch {
		case exists && complete:
		case !exists && b.tieringManager == nil && src.HasNoFiles(ctx, database, measurement):
		default:
			return nil, fmt.Errorf("%w: measurement %q has files whose column types its field schema does not record; rebuild its field schema, or import without types=native", ErrNativeTypesUnknown, measurement)
		}
		return todo, nil
	}
	todo, err := check()
	if err != nil || len(todo) == 0 {
		return err
	}
	key := database + "/" + measurement
	fence := b.asyncFlushFence()
	b.native.set(key, todo)
	if err := b.waitForFlushesThrough(ctx, fence, key); err != nil {
		b.native.unset(key, todo)
		return fmt.Errorf("%w: waiting for the flushes of measurement %q: %v", ErrNativeTypesUnknown, measurement, err)
	}
	if _, err := check(); err != nil {
		b.native.unset(key, todo)
		return err
	}
	return nil
}

// waitForFlushesThrough waits for the flush tasks of key registered at or
// before fence.
func (b *ArrowBuffer) waitForFlushesThrough(ctx context.Context, fence uint64, key string) error {
	for {
		pending, changed := b.asyncFlushState(fence, func(k string) bool { return k == key })
		if !pending {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// ColumnTypes is, for a write to database/measurement, the stored type of
// each column the measurement holds, overlaid on the types=native
// declarations; nil when neither is known. No I/O.
func (b *ArrowBuffer) ColumnTypes(database, measurement string) map[string]arrow.DataType {
	if b == nil {
		return nil
	}
	declared := b.native.get(database + "/" + measurement)
	var stored map[string]arrow.DataType
	if src := b.fieldTypes(); src != nil {
		stored = src.KnownFieldTypes(database, measurement)
	}
	if len(declared) == 0 {
		return stored
	}
	out := make(map[string]arrow.DataType, len(stored)+len(declared))
	for c, t := range declared {
		out[c] = t
	}
	for c, t := range stored {
		out[c] = t
	}
	return out
}

func duckDBName(t arrow.DataType) string {
	if IsTemporalType(t) {
		return TemporalTypeName(t)
	}
	switch t.ID() {
	case arrow.INT8:
		return "TINYINT"
	case arrow.INT16:
		return "SMALLINT"
	case arrow.INT32:
		return "INTEGER"
	case arrow.INT64:
		return "BIGINT"
	case arrow.FLOAT32:
		return "FLOAT"
	case arrow.FLOAT64:
		return "DOUBLE"
	case arrow.STRING, arrow.LARGE_STRING:
		return "VARCHAR"
	case arrow.BINARY, arrow.LARGE_BINARY:
		return "BLOB"
	case arrow.BOOL:
		return "BOOLEAN"
	case arrow.DECIMAL128:
		return t.String()
	}
	return t.String()
}

// temporalTypeChangeError refuses a value a DATE or TIMESTAMP column cannot
// hold (#2013): written, it would give the column a second type, and DuckDB
// cannot read a DOUBLE, VARCHAR or BOOLEAN file beside a DATE or TIMESTAMP
// one in a partition, so every read and compaction of it would fail.
func temporalTypeChangeError(measurement, name string, stored arrow.DataType, value string) error {
	return fmt.Errorf("%w: measurement %q column %s is stored as %s; a %s value cannot be written to it (send epoch microseconds as an integer, or no value)",
		ErrColumnTypeChange, measurement, strconv.Quote(name), TemporalTypeName(stored), value)
}

// checkColumnsTemporal refuses a generic columnar write that puts a
// non-integer value in a column stored (or declared) as DATE or TIMESTAMP.
// Best-effort, as #440's check: types is nil when nothing is known.
func checkColumnsTemporal(types map[string]arrow.DataType, measurement string, columns map[string][]interface{}) error {
	if len(types) == 0 {
		return nil
	}
	for name, col := range columns {
		if name == "time" {
			continue
		}
		t, ok := types[name]
		if !ok || !IsTemporalType(t) {
			continue
		}
		for _, v := range col {
			if v == nil || isIntegerValue(v) {
				continue
			}
			return temporalTypeChangeError(measurement, name, t, fmt.Sprintf("%T", v))
		}
	}
	return nil
}

// checkTypedTemporal is checkColumnsTemporal for a typed batch: a column of
// another Go type than []int64 is refused when it holds a value (an
// all-NULL placeholder is written as a NULL column of the stored type).
func checkTypedTemporal(types map[string]arrow.DataType, measurement string, batch *TypedColumnBatch) error {
	if len(types) == 0 || batch == nil {
		return nil
	}
	for name, col := range batch.Data {
		if name == "time" {
			continue
		}
		t, ok := types[name]
		if !ok || !IsTemporalType(t) {
			continue
		}
		if _, isInt := col.([]int64); isInt {
			continue
		}
		valid, hasValidity := batch.Validity[name]
		if !hasValidity || valid == nil {
			if columnLen(col) != 0 {
				return temporalTypeChangeError(measurement, name, t, typedValueName(col))
			}
			continue
		}
		for _, v := range valid {
			if v {
				return temporalTypeChangeError(measurement, name, t, typedValueName(col))
			}
		}
	}
	return nil
}

func typedValueName(col interface{}) string {
	switch col.(type) {
	case []float64:
		return "float"
	case []string:
		return "string"
	case []bool:
		return "boolean"
	case [][]byte:
		return "binary"
	}
	return fmt.Sprintf("%T", col)
}

// StoredColumnTypes is ColumnTypes for an import, which may wait for I/O:
// the measurement's stored anchor is read if this process has not read it
// yet (FieldTypes), so a default-mode import into a measurement made native
// before a restart still sees its DATE and TIMESTAMP columns.
func (b *ArrowBuffer) StoredColumnTypes(ctx context.Context, database, measurement string) map[string]arrow.DataType {
	if b == nil {
		return nil
	}
	if src := b.fieldTypes(); src != nil {
		src.FieldTypes(ctx, database, measurement)
	}
	return b.ColumnTypes(database, measurement)
}
