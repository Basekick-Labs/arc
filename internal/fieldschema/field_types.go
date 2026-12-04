package fieldschema

import (
	"context"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
)

// fieldTypesRetryDelay is how long FieldTypes waits before its one retry of
// a failed anchor read. A var for tests.
var fieldTypesRetryDelay = 200 * time.Millisecond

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
			// Not gated by retryAfter: a flush must not go without the
			// stored types for NegativeTTL after one failed read. One retry.
			err := r.loadStored(ctx, e)
			if err != nil && ctx.Err() == nil {
				e.mu.Unlock()
				select {
				case <-ctx.Done():
				case <-time.After(fieldTypesRetryDelay):
				}
				e.mu.Lock()
				if !e.read.Load() {
					err = r.loadStored(ctx, e)
				} else {
					err = nil
				}
			}
			if err != nil {
				e.mu.Unlock()
				r.logger.Warn().Err(err).
					Str("database", database).
					Str("measurement", measurement).
					Msg("Field schema anchor unavailable; its stored column types are not known to this write")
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
	types = map[string]arrow.DataType{}
	// A file whose registration failed is in pending: its types are in
	// storage even though the anchor does not record them yet.
	if e.pending != nil {
		for _, f := range e.pending.Fields() {
			types[f.Name] = f.Type
		}
	}
	if e.absent || e.schema == nil {
		if len(types) > 0 {
			return types, false, false, nil
		}
		return nil, false, false, nil
	}
	for _, f := range e.schema.Fields() {
		if _, ok := types[f.Name]; ok {
			// Keep the pending (written, unregistered) type, so a caller
			// that compares types sees a file that disagrees.
			continue
		}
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
