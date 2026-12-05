package ingest

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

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
//  2. else BIGINT, as before.
//
// A Parquet import with types=native (DeclareNativeColumns) publishes its
// DATE and TIMESTAMP columns into the anchor before it writes a row, so the
// anchor answers for them from then on, across restarts and WAL replay.

// fieldTypesSource is implemented by a registrar that knows a measurement's
// stored field types (*fieldschema.Registry).
type fieldTypesSource interface {
	KnownFieldTypes(database, measurement string) map[string]arrow.DataType
	FieldTypes(ctx context.Context, database, measurement string) (map[string]arrow.DataType, bool)
	StoredFieldTypes(ctx context.Context, database, measurement string) (map[string]arrow.DataType, bool, bool, error)
	HasNoFiles(ctx context.Context, database, measurement string) bool
	Declare(ctx context.Context, database, measurement string, schema *arrow.Schema) error
	Enabled() bool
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

// fieldTypes is the registrar that knows stored field types, or nil. It
// answers with query.stable_schema off too: the DATE and TIMESTAMP columns
// an anchor records keep their types whatever the query side uses.
func (b *ArrowBuffer) fieldTypes() fieldTypesSource {
	src, ok := b.fieldSchema.(fieldTypesSource)
	if !ok || src == nil {
		return nil
	}
	return src
}

// temporalSeen is the DATE and TIMESTAMP columns this process has seen in
// database/measurement's anchor (key), with their write types; nil if none.
func (b *ArrowBuffer) temporalSeen(key string) map[string]arrow.DataType {
	if v, ok := b.temporalCols.Load(key); ok {
		return v.(map[string]arrow.DataType)
	}
	return nil
}

// rememberTemporal records, from a successful read of key's anchor
// (stored), the DATE and TIMESTAMP columns this process has seen for it.
// The record outlives the registry's entries (eviction) and its failed
// reads. A read replaces it: a column the anchor still records at the
// conflict type (BOOLEAN) keeps its remembered type, any other is
// forgotten, and an absent anchor (a deleted database) forgets them all.
func (b *ArrowBuffer) rememberTemporal(key string, stored map[string]arrow.DataType) {
	b.temporalMu.Lock()
	defer b.temporalMu.Unlock()
	prev := b.temporalSeen(key)
	var next map[string]arrow.DataType
	for name, t := range stored {
		wt := epochWriteType(t)
		if wt == nil && t != nil && t.ID() == arrow.BOOL {
			wt = prev[name]
		}
		if wt == nil {
			continue
		}
		if next == nil {
			next = make(map[string]arrow.DataType)
		}
		next[name] = wt
	}
	if len(next) == 0 {
		if prev != nil {
			b.temporalCols.Delete(key)
		}
		return
	}
	b.temporalCols.Store(key, next)
}

// typeLock is the lock that orders a measurement's flushes (read side, from
// the column type decision through the file's field schema registration)
// against a types=native admission (write side), so no flush can decide
// BIGINT for a column while an admission declares it DATE or TIMESTAMP.
//
// The locks are striped (a fixed set, by a hash of the key), so their memory
// does not grow with the number of measurements; an admission briefly holds
// back the flushes of the other measurements of its stripe too.
func (b *ArrowBuffer) typeLock(key string) *sync.RWMutex {
	h := fnv.New32a()
	_, _ = h.Write([]byte(key))
	return &b.typeLocks[h.Sum32()%uint32(len(b.typeLocks))]
}

// lockTypesForAdmission takes lock's write side without queueing on it
// (TryLock): a queued writer would hold back every new flush of the stripe
// (RWMutex writer preference) for as long as a long flush holding the read
// side runs. It gives up when ctx ends or after admissionLockWait.
func lockTypesForAdmission(ctx context.Context, lock *sync.RWMutex) error {
	deadline := time.Now().Add(admissionLockWait)
	for !lock.TryLock() {
		if time.Now().After(deadline) {
			return errors.New("the measurement is being flushed; retry")
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(10 * time.Millisecond):
		}
	}
	return nil
}

// admissionLockWait bounds lockTypesForAdmission. A var for tests.
var admissionLockWait = 30 * time.Second

// flushColumnTypes is, for the columns of a flush of database/measurement,
// the temporal type each one that has one is written with (see the comment
// at the top of this file); nil when none has. The stored types are read
// once per measurement and process (FieldTypes), then from memory.
func (b *ArrowBuffer) flushColumnTypes(ctx context.Context, database, measurement string, data map[string]interface{}) map[string]arrow.DataType {
	src := b.fieldTypes()
	if src == nil {
		return nil
	}
	key := database + "/" + measurement
	// Bounded like the field schema registration it precedes (#1692): a
	// stuck store must not hold the flush, and its type lock, for ever.
	fctx, cancel := b.fileContext(ctx)
	stored, known := src.FieldTypes(fctx, database, measurement)
	cancel()
	seen := b.temporalSeen(key)
	if known {
		b.rememberTemporal(key, stored)
		seen = b.temporalSeen(key)
	}
	if len(stored) == 0 && len(seen) == 0 {
		return nil
	}
	var out map[string]arrow.DataType
	for name := range data {
		if name == "time" || unstoredColumn(name) {
			continue
		}
		st, inStored := stored[name]
		t := epochWriteType(st) // nil unless stored DATE/TIMESTAMP: as today
		if t == nil {
			switch {
			case !known:
				// The anchor could not be read: a column this process
				// has seen stored as DATE or TIMESTAMP keeps that type
				// rather than getting BIGINT beside it.
				t = seen[name]
			case inStored && st.ID() == arrow.BOOL:
				// BOOLEAN is both a real column type and the anchor's
				// conflict type: only epoch microseconds (an []int64
				// column) keep a remembered temporal type here.
				if _, isInt := data[name].([]int64); isInt {
					t = seen[name]
				}
			}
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
		if ints, isInt := col.([]int64); isInt {
			if t.ID() == arrow.DATE32 {
				b.logTruncatedDates(database, measurement, name, ints, batch.Validity[name])
			}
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

// logTruncatedDates logs at Error the values of a column written as DATE
// that are not midnight UTC: the file keeps only their day. The write-time
// check refuses them; these got past it (written before the column was
// stored as DATE, or replayed).
func (b *ArrowBuffer) logTruncatedDates(database, measurement, name string, ints []int64, valid []bool) {
	n := 0
	for i, us := range ints {
		if us%epochMicrosPerDay != 0 && (valid == nil || valid[i]) {
			n++
		}
	}
	if n > 0 {
		b.logger.Error().
			Str("database", database).
			Str("measurement", measurement).
			Str("column", name).
			Int("values_truncated", n).
			Msg("Values that are not midnight UTC were written to a DATE column; the file keeps only their day")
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
	// ErrNativeTypesRetry: a storage error, a flush failure, a timeout or a
	// busy measurement; the same import may succeed when retried.
	ErrNativeTypesRetry = errors.New("native column types could not be recorded now; retry")
)

// DeclareNativeColumns admits a types=native import of cols (column →
// DATE32 or TIMESTAMP) into database/measurement, and publishes the columns
// the measurement does not hold yet into its field schema anchor, before the
// import writes a row: every flush of the measurement then writes them with
// those types, after a restart and in a WAL replay too. A column already
// stored with a temporal type needs nothing (the stored type wins); one
// stored with any other type refuses the import, and so does a column the
// anchor cannot vouch for (an incomplete anchor, or no anchor while the
// measurement has files, or a cold tier that could hold some). The
// measurement's buffered rows are flushed first, so rows written before the
// import land with their own types (and refuse it if they disagree) rather
// than being converted. Nothing is published on an error.
func (b *ArrowBuffer) DeclareNativeColumns(ctx context.Context, database, measurement string, cols map[string]arrow.DataType) error {
	if err := b.NativeTypesAvailable(); err != nil {
		return err
	}
	src := b.fieldTypes()
	if len(cols) == 0 {
		return nil
	}
	names := make([]string, 0, len(cols))
	for name := range cols {
		if name == "time" || unstoredColumn(name) {
			continue // never written as a column
		}
		names = append(names, name)
	}
	if len(names) == 0 {
		return nil
	}
	sort.Strings(names) // the first conflict in name order: a stable answer
	check := func(publishing bool) (map[string]arrow.DataType, error) {
		stored, exists, complete, err := src.StoredFieldTypes(ctx, database, measurement)
		if err != nil {
			return nil, fmt.Errorf("%w: reading the stored field schema of measurement %q: %w", ErrNativeTypesRetry, measurement, err)
		}
		todo := make(map[string]arrow.DataType)
		for _, name := range names {
			if st, ok := stored[name]; ok {
				if !IsTemporalType(st) {
					return nil, fmt.Errorf("%w: measurement %q column %s is stored as %s; import it without types=native", ErrNativeTypesConflict, measurement, strconv.Quote(name), duckDBName(st))
				}
				continue
			}
			todo[name] = cols[name]
		}
		if len(todo) == 0 || !publishing {
			return todo, nil
		}
		switch {
		case exists && complete:
		case !exists && src.HasNoFiles(ctx, database, measurement):
		default:
			return nil, fmt.Errorf("%w: measurement %q has files whose column types its field schema does not record; rebuild its field schema, or import without types=native", ErrNativeTypesUnknown, measurement)
		}
		return todo, nil
	}
	todo, err := check(true)
	if err != nil || len(todo) == 0 {
		return err
	}
	// Every row of the measurement accepted before this point, buffered or
	// already queued for an asynchronous flush, is written (with its own
	// types, which the re-check below then sees) before the declaration.
	if _, err := b.FlushScopeAndWait(ctx, database, measurement); err != nil {
		return fmt.Errorf("%w: flushing measurement %q before declaring its column types: %w", ErrNativeTypesRetry, measurement, err)
	}
	// From here to the anchor write no flush of the measurement decides
	// its column types: one already deciding finishes (and registers its
	// file) first.
	lock := b.typeLock(database + "/" + measurement)
	if err := lockTypesForAdmission(ctx, lock); err != nil {
		return fmt.Errorf("%w: %w", ErrNativeTypesRetry, err)
	}
	defer lock.Unlock()
	// Flushes of the stripe wait while this holds the lock: its storage
	// calls are bounded like a flush's own (#1692), and a timeout is a 503.
	ctx, cancel := b.fileContext(ctx)
	defer cancel()
	if todo, err = check(true); err != nil || len(todo) == 0 {
		return err
	}
	// time first, as every file has it, so the anchor (and SELECT *) keeps
	// time as the first column of a measurement this import creates.
	fields := make([]arrow.Field, 0, len(todo)+1)
	fields = append(fields, arrow.Field{Name: "time", Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true})
	for _, name := range names {
		if t, ok := todo[name]; ok {
			fields = append(fields, arrow.Field{Name: name, Type: t, Nullable: true})
		}
	}
	if err := src.Declare(ctx, database, measurement, arrow.NewSchema(fields, nil)); err != nil {
		return fmt.Errorf("%w: recording the column types of measurement %q: %w", ErrNativeTypesRetry, measurement, err)
	}
	// A flush that registered one of the columns with another type between
	// the check and the write leaves the anchor at a conflict (not temporal).
	if _, err := check(false); err != nil {
		return err
	}
	if stored, _, _, err := src.StoredFieldTypes(ctx, database, measurement); err == nil {
		b.rememberTemporal(database+"/"+measurement, stored)
	}
	return nil
}

// NativeTypesAvailable is nil when this node can admit a types=native
// import: the field schema registry is on, and storage is not tiered (the
// anchor is built from the hot tier, so it cannot vouch for the column
// types of cold files). No I/O.
func (b *ArrowBuffer) NativeTypesAvailable() error {
	src := b.fieldTypes()
	if src == nil || !src.Enabled() {
		return fmt.Errorf("%w: types=native needs the field schema registry (query.stable_schema)", ErrNativeTypesUnavailable)
	}
	if b.tieringManager != nil {
		return fmt.Errorf("%w: types=native is not available with tiered storage in this release", ErrNativeTypesUnavailable)
	}
	return nil
}

// ColumnTypes is, for a write to database/measurement, the stored type of
// each column the measurement holds; nil when unknown. No I/O.
func (b *ArrowBuffer) ColumnTypes(database, measurement string) map[string]arrow.DataType {
	if b == nil {
		return nil
	}
	src := b.fieldTypes()
	if src == nil {
		return nil
	}
	types := src.KnownFieldTypes(database, measurement)
	if types == nil {
		b.warmFieldTypes(src, database, measurement)
	}
	return types
}

// warmRetryAfter is how long warmFieldTypes waits before it reads the same
// anchor again after a read that failed (or is still running).
const warmRetryAfter = 30 * time.Second

// warmFieldTypes reads database/measurement's stored anchor in the
// background when a write finds its field types not in memory (after a
// restart, a measurement new to the process, or one the registry evicted):
// the write is not held up, and the writes after it are checked against the
// stored DATE and TIMESTAMP columns instead of being nulled at their flush.
// At most len(warmSlots) reads run at once; warmed holds the start time of
// a read that is running or failed, so one key is read at most once per
// warmRetryAfter. A successful read leaves the answer in the registry.
func (b *ArrowBuffer) warmFieldTypes(src fieldTypesSource, database, measurement string) {
	key := database + "/" + measurement
	now := time.Now()
	if v, ok := b.warmed.Load(key); ok && now.Sub(v.(time.Time)) < warmRetryAfter {
		return
	}
	select {
	case warmSlots <- struct{}{}:
	default:
		return // enough reads in flight; a later write asks again
	}
	if v, ok := b.warmed.Load(key); ok && now.Sub(v.(time.Time)) < warmRetryAfter {
		<-warmSlots
		return
	}
	b.warmed.Store(key, now)
	parent := b.ctx
	if parent == nil {
		parent = context.Background()
	}
	// Add only while not closing, under the lock Close takes before it
	// waits: a WaitGroup must not grow from zero during Wait.
	b.warmMu.Lock()
	if b.closing.Load() {
		b.warmMu.Unlock()
		<-warmSlots
		return
	}
	b.warmWG.Add(1)
	b.warmMu.Unlock()
	go func() {
		defer b.warmWG.Done()
		defer func() { <-warmSlots }()
		ctx, cancel := context.WithTimeout(parent, warmRetryAfter)
		defer cancel()
		types, known := src.FieldTypes(ctx, database, measurement)
		if !known {
			return // read again after warmRetryAfter
		}
		b.warmed.Delete(key)
		b.rememberTemporal(key, types)
	}()
}

// ForgetDatabase drops what this process remembers of database's column
// types (#2013): called when the database is deleted, so a database of the
// same name created later starts from its own anchors.
func (b *ArrowBuffer) ForgetDatabase(database string) {
	if b == nil {
		return
	}
	prefix := database + "/"
	b.temporalMu.Lock()
	b.temporalCols.Range(func(k, _ any) bool {
		if strings.HasPrefix(k.(string), prefix) {
			b.temporalCols.Delete(k)
		}
		return true
	})
	b.temporalMu.Unlock()
	b.warmed.Range(func(k, _ any) bool {
		if strings.HasPrefix(k.(string), prefix) {
			b.warmed.Delete(k)
		}
		return true
	})
}

// warmSlots bounds the anchor reads warmFieldTypes runs at once.
var warmSlots = make(chan struct{}, 8)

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
		isDate := t.ID() == arrow.DATE32 || t.ID() == arrow.DATE64
		for _, v := range col {
			if v == nil {
				continue
			}
			if !isIntegerValue(v) {
				return temporalTypeChangeError(measurement, name, t, fmt.Sprintf("%T", v))
			}
			if isDate {
				if us, ok := toInt64(v); !ok || us%epochMicrosPerDay != 0 {
					return notMidnightDateError(measurement, name)
				}
			}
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
		if ints, isInt := col.([]int64); isInt {
			if t.ID() == arrow.DATE32 || t.ID() == arrow.DATE64 {
				valid := batch.Validity[name]
				for i, us := range ints {
					if (valid == nil || valid[i]) && us%epochMicrosPerDay != 0 {
						return notMidnightDateError(measurement, name)
					}
				}
			}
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

// notMidnightDateError refuses an integer into a DATE column that is not
// midnight UTC in epoch microseconds: it would be truncated to its day.
func notMidnightDateError(measurement, name string) error {
	return fmt.Errorf("%w: measurement %q column %s is stored as DATE; an integer written to it must be epoch microseconds at midnight UTC",
		ErrColumnTypeChange, measurement, strconv.Quote(name))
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
		types, _ := src.FieldTypes(ctx, database, measurement)
		return types
	}
	return nil
}
