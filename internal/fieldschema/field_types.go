package fieldschema

import (
	"context"

	"github.com/apache/arrow-go/v18/arrow"
)

// KnownFieldTypes is the measurement's registered field types by name
// (#2013). Same contract as KnownTextBinaryColumns: no I/O, no entry lock,
// never creates an entry; nil when the anchor is not in memory. The map is
// shared; callers must not modify it. Unlike the query side it answers with
// the feature off (query.stable_schema=false) too: a stored anchor still
// records the DATE and TIMESTAMP columns a types=native import made, and
// ingest must keep writing them with those types.
func (r *Registry) KnownFieldTypes(database, measurement string) map[string]arrow.DataType {
	if r == nil {
		return nil
	}
	r.mu.RLock()
	e := r.entries[key(database, measurement)]
	r.mu.RUnlock()
	if e == nil {
		return nil
	}
	if m := e.fieldTypes.Load(); m != nil {
		return *m
	}
	return nil
}

// FieldTypes is the measurement's registered field types for a flush
// (#2013): the column types the files already written hold, which a flush
// must keep. The stored anchor is read (I/O) the first time a process asks
// for a measurement, the read the flush's own EnsureFile would make; later
// calls answer from memory without the entry's lock. known is false when
// the read failed: the caller then has no stored types to go by. Answers
// with the feature off too (see KnownFieldTypes). The map (nil for a
// measurement without an anchor) is shared; callers must not modify it.
func (r *Registry) FieldTypes(ctx context.Context, database, measurement string) (types map[string]arrow.DataType, known bool) {
	if r == nil {
		return nil, false
	}
	r.mu.RLock()
	e := r.entries[key(database, measurement)]
	r.mu.RUnlock()
	if e == nil || !e.read.Load() {
		e = r.entry(database, measurement)
		e.mu.Lock()
		if !e.read.Load() {
			if r.now().Before(e.retryAfter) {
				e.mu.Unlock()
				return nil, false
			}
			if err := r.loadStored(ctx, e); err != nil {
				e.mu.Unlock()
				r.logger.Warn().Err(err).
					Str("database", database).
					Str("measurement", measurement).
					Msg("Field schema anchor unavailable; this flush writes integer columns as BIGINT")
				return nil, false
			}
		}
		e.mu.Unlock()
	}
	if m := e.fieldTypes.Load(); m != nil {
		return *m, true
	}
	return nil, true
}

// StoredFieldTypes re-reads the measurement's stored anchor (I/O) and
// returns its field types, whether an anchor exists, and whether it is
// complete (carries every field the measurement's files hold, #928). For a
// decision that must not rest on a cached view: an import that asks for
// native column types (#2013).
func (r *Registry) StoredFieldTypes(ctx context.Context, database, measurement string) (types map[string]arrow.DataType, exists, complete bool, err error) {
	if !r.Enabled() {
		return nil, false, false, nil
	}
	e := r.entry(database, measurement)
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := r.loadStored(ctx, e); err != nil {
		return nil, false, false, err
	}
	if e.absent || e.schema == nil {
		return nil, false, false, nil
	}
	types = make(map[string]arrow.DataType, e.schema.NumFields())
	for _, f := range e.schema.Fields() {
		types[f.Name] = f.Type
	}
	return types, true, e.complete, nil
}

// HasNoFiles reports whether the measurement has no files in the storage
// backend; false when that cannot be told (no lister, or an error).
func (r *Registry) HasNoFiles(ctx context.Context, database, measurement string) bool {
	if r == nil {
		return false
	}
	return r.measurementHasNoFiles(ctx, database, measurement)
}
