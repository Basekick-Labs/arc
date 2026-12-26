package fieldschema

import (
	"context"
	"crypto/sha256"
	"database/sql"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/rs/zerolog"

	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/basekick-labs/arc/internal/storage"
)

// Options configures a Registry.
type Options struct {
	// Enabled turns the feature on. Off, Resolve never returns a path and
	// Ensure never writes, so the query SQL is byte-identical to a build
	// without this package.
	Enabled bool
	// Bootstrap lets a measurement that has data but no stored anchor get
	// one built in the background from a bounded sample of its files, the
	// first time it is queried. Off, only ingest and POST rebuild create
	// anchors.
	Bootstrap bool
	// BootstrapMaxFiles caps how many file footers one bootstrap reads.
	// Newest days are sampled first; compacted files are preferred within a
	// day because they carry the union of their inputs' columns.
	BootstrapMaxFiles int
	// LocalDir is the directory the materialized anchors DuckDB reads are
	// written to. It must be inside DuckDB's allowed_directories. Empty
	// disables Resolve (queries run as today) but not Ensure.
	LocalDir string
	// RefreshTTL bounds how stale this process's view of a stored anchor can
	// be on the query side; another node's ingest becomes visible within it.
	RefreshTTL time.Duration
	// VerifyTTL bounds how long an ingest node trusts its cached view before
	// re-reading the stored anchor, which repairs a column lost to a
	// concurrent writer on shared storage.
	VerifyTTL time.Duration
	// NegativeTTL is how long "no stored anchor" is remembered.
	NegativeTTL time.Duration
}

func (o Options) withDefaults() Options {
	if o.BootstrapMaxFiles <= 0 {
		o.BootstrapMaxFiles = 500
	}
	if o.RefreshTTL <= 0 {
		o.RefreshTTL = time.Minute
	}
	if o.VerifyTTL <= 0 {
		o.VerifyTTL = 5 * time.Minute
	}
	if o.NegativeTTL <= 0 {
		o.NegativeTTL = 30 * time.Second
	}
	return o
}

// Field is one registered column, for the schema API.
type Field struct {
	Name string `json:"name"`
	Type string `json:"type"`
	// EngineType is the type as DuckDB reads it from a file (EngineTypeName),
	// for a caller that writes it into SQL; set by FreshFields only.
	EngineType string `json:"-"`
}

// describeFunc runs DESCRIBE over a read_parquet of the given DuckDB paths
// and returns (name, type) pairs. Overridable in tests.
type describeFunc func(ctx context.Context, paths []string) ([][2]string, error)

// Registry holds every measurement's registered field schema this process
// knows about, backed by the stored anchors under _schema/.
type Registry struct {
	backend  storage.Backend
	opts     Options
	logger   zerolog.Logger
	describe describeFunc
	now      func() time.Time

	mu      sync.RWMutex
	entries map[string]*entry

	queue   chan *entry
	stop    chan struct{}
	workers sync.WaitGroup
	once    sync.Once
}

type entry struct {
	mu          sync.Mutex
	database    string
	measurement string

	schema     *arrow.Schema // registered fields; nil when none are known
	complete   bool          // stored anchor carries every field the files hold (#928)
	pending    *arrow.Schema // schemas of files whose registration failed; merged on the next success
	loaded     bool          // stored anchor consulted at least once
	loadedAt   time.Time     // last read of the stored anchor
	absent     bool          // stored anchor was absent at loadedAt
	verifiedAt time.Time     // last time Ensure re-read the stored anchor

	localPath        string
	localFingerprint string

	bootstrapping     bool
	bootstrapFailures int
	nextBootstrap     time.Time
	refreshing        bool      // background re-read of the stored anchor in flight
	retryAfter        time.Time // backend error: do not re-issue the lookup before this

	// folds is schema's field names keyed by their ASCII-lowered form
	// (KnownColumnFolds, #1342), republished by publishFolds whenever schema
	// changes, so ingest reads it without the entry's lock: a lookup that
	// waited for, or gave up on, a busy entry would cost or skip the check.
	folds    atomic.Pointer[map[string]string]
	foldsFor *arrow.Schema
	// textBinary is, for schema's STRING and BINARY fields, whether the field
	// is BINARY (KnownTextBinaryColumns, #440); published with folds.
	textBinary atomic.Pointer[map[string]bool]
	// fieldTypes is schema's field types by name (KnownFieldTypes, #2013);
	// published with folds.
	fieldTypes atomic.Pointer[map[string]arrow.DataType]
	// read is set once the stored anchor has been read (loaded), so
	// FieldTypes answers from fieldTypes without the entry's lock.
	read atomic.Bool
	// dirty: the stored anchor holds fields Clean drops (#1342); the next
	// publish rewrites it even when nothing else changed.
	dirty bool
}

// maxEntries bounds the registry's memory against clients naming measurements
// that do not exist; beyond it, entries with no schema are evicted first.
const maxEntries = 10000

// New creates a registry. db may be nil, which disables bootstrap.
func New(backend storage.Backend, db *sql.DB, opts Options, logger zerolog.Logger) *Registry {
	r := &Registry{
		backend: backend,
		opts:    opts.withDefaults(),
		logger:  logger.With().Str("component", "fieldschema").Logger(),
		now:     time.Now,
		entries: make(map[string]*entry),
		queue:   make(chan *entry, 256),
		stop:    make(chan struct{}),
	}
	if db != nil {
		r.describe = duckDBDescribe(db)
	}
	return r
}

// Start launches the background bootstrap worker. One bootstrap runs at a
// time per process so a fleet of measurements without anchors cannot flood
// the object store with footer reads on upgrade day.
func (r *Registry) Start(ctx context.Context) {
	r.once.Do(func() {
		r.workers.Add(1)
		go func() {
			defer r.workers.Done()
			for {
				select {
				case <-ctx.Done():
					return
				case <-r.stop:
					return
				case e := <-r.queue:
					r.runBootstrap(ctx, e)
				}
			}
		}()
	})
}

// Stop ends the bootstrap worker and waits for a running bootstrap.
func (r *Registry) Stop() {
	select {
	case <-r.stop:
	default:
		close(r.stop)
	}
	r.workers.Wait()
}

// Enabled reports whether anchors are in use.
func (r *Registry) Enabled() bool { return r != nil && r.opts.Enabled }

func key(database, measurement string) string { return database + "/" + measurement }

func (r *Registry) entry(database, measurement string) *entry {
	k := key(database, measurement)
	r.mu.Lock()
	defer r.mu.Unlock()
	e, ok := r.entries[k]
	if !ok {
		if len(r.entries) >= maxEntries {
			r.evictLocked()
		}
		e = &entry{database: database, measurement: measurement}
		r.entries[k] = e
	}
	return e
}

// evictLocked drops up to a tenth of the entries, schema-less ones first.
// Caller holds r.mu. Dropping an entry only costs a re-read of its stored
// anchor on the next use.
func (r *Registry) evictLocked() {
	budget := maxEntries / 10
	for _, pass := range []bool{true, false} {
		for k, e := range r.entries {
			if budget == 0 {
				return
			}
			if pass && (e.schema != nil || e.bootstrapping) {
				continue
			}
			delete(r.entries, k)
			budget--
		}
	}
}

// loadStored reads the stored anchor into e (union-merged with what e
// already knows, narrowest type winning). Caller holds e.mu. A read failure
// is returned and leaves e untouched, so a transient outage never makes a
// known schema disappear.
// loadStored reads the stored anchor into e. The stored anchor is the
// source of truth: its column order and types are the base, and whatever
// this process had cached is folded in after it (so a column lost to a
// concurrent writer is still known locally and put back by publishLocked).
// Basing on the stored copy is what makes every node converge: two nodes
// that cached different orders both end up rewriting to the same stored
// order and then stop rewriting. An absent anchor forgets the cached view,
// because absence is how a deleted database looks. A backend error leaves
// the entry as it was and parks the next lookup for NegativeTTL.
// Caller holds e.mu.
func (r *Registry) loadStored(ctx context.Context, e *entry) error {
	k := AnchorKey(e.database, e.measurement)
	exists, err := r.backend.Exists(ctx, k)
	if err != nil {
		e.retryAfter = r.now().Add(r.opts.NegativeTTL)
		return fmt.Errorf("fieldschema: check %s: %w", k, err)
	}
	if !exists {
		e.loaded = true
		e.loadedAt = r.now()
		e.absent = true
		e.schema = nil
		e.publishFolds()
		e.read.Store(true)
		return nil
	}
	data, err := r.backend.Read(ctx, k)
	if err != nil {
		e.retryAfter = r.now().Add(r.opts.NegativeTTL)
		return fmt.Errorf("fieldschema: read %s: %w", k, err)
	}
	e.loaded = true
	e.loadedAt = r.now()
	stored, complete, err := DecodeAnchorComplete(data)
	if err != nil {
		// An undecodable anchor names nothing; treat it as absent so ingest
		// rewrites it on the next schema change and bootstrap can rebuild it.
		r.logger.Warn().Err(err).Str("anchor", k).Msg("Stored field schema anchor cannot be decoded; ignoring it")
		e.absent = true
		e.schema = nil
		e.publishFolds()
		e.read.Store(true)
		return nil
	}
	e.absent = false
	e.complete = complete
	if cleaned, removed := Clean(stored); len(removed) > 0 {
		stored = cleaned // order kept: the anchor was written in anchor order
		e.dirty = true
		r.logger.Warn().
			Str("anchor", k).
			Strs("fields", quoteNames(removed)).
			Msg("Field schema anchor holds field names Arc cannot read back; they are left out of every query (#1342)")
	} else {
		e.dirty = false
	}
	merged, _, conflicts := Merge(stored, e.schema)
	r.logConflicts(e, conflicts)
	// Each side is clean on its own, but a merge can still pair two spellings
	// ("Temp" stored, "temp" cached from a file): clean the result too.
	merged, _ = Clean(merged)
	e.schema = merged
	e.publishFolds()
	e.read.Store(true)
	return nil
}

// measurementHasNoFiles reports whether the measurement directory has no
// children yet, which is what makes an anchor created by ingest complete:
// every later file passes through Ensure. Unknown (no lister, or an error)
// is reported as false, which only costs the empty-range shortcut.
func (r *Registry) measurementHasNoFiles(ctx context.Context, database, measurement string) bool {
	lister, ok := r.backend.(storage.DirectoryLister)
	if !ok {
		return false
	}
	dirs, err := lister.ListDirectories(ctx, database+"/"+measurement+"/")
	if err != nil {
		return false
	}
	return len(withoutIcebergMetadataDir(dirs)) == 0
}

// withoutIcebergMetadataDir drops a colocated Iceberg table's metadata
// directory (#1676) from a measurement directory's children: it holds no
// data, so it must not make a measurement look like it has files.
func withoutIcebergMetadataDir(children []string) []string {
	out := children[:0:0]
	for _, c := range children {
		name := strings.TrimSuffix(c, "/")
		if j := strings.LastIndex(name, "/"); j >= 0 {
			name = name[j+1:]
		}
		if name != "metadata" {
			out = append(out, c)
		}
	}
	return out
}

// IsComplete reports whether the measurement's anchor is known to carry
// every field its files hold. No I/O: it reflects the last loaded state.
func (r *Registry) IsComplete(database, measurement string) bool {
	if !r.Enabled() {
		return false
	}
	e := r.entry(database, measurement)
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.schema != nil && e.complete
}

func (r *Registry) logConflicts(e *entry, conflicts []Conflict) {
	for _, c := range conflicts {
		r.logger.Warn().
			Str("database", e.database).
			Str("measurement", e.measurement).
			Str("field", c.Field).
			Str("registered_type", DuckDBTypeName(c.Stored)).
			Str("incoming_type", DuckDBTypeName(c.Incoming)).
			Msg("Field type conflict: the registered type is kept; DuckDB still promotes per query where files disagree")
	}
}

// Ensure registers the schema of a file that was just written for the
// measurement. It is the ingest hook and must never fail a flush: errors
// are logged and returned for tests only. The fast path (schema already
// covered, stored anchor verified recently) does no I/O.
func (r *Registry) Ensure(ctx context.Context, database, measurement string, schema *arrow.Schema, tagColumns []string) error {
	return r.EnsureFile(ctx, database, measurement, schema, tagColumns, "")
}

// EnsureFile is Ensure for a file that was just written at storageKey. The
// key lets a brand-new anchor be marked complete: when that file is the
// measurement's only one, every later file passes through here too. An
// empty key means the caller does not know, and the anchor starts
// incomplete unless the measurement has no files at all.
func (r *Registry) EnsureFile(ctx context.Context, database, measurement string, schema *arrow.Schema, tagColumns []string, storageKey string) error {
	if !r.Enabled() {
		return nil
	}
	incoming := Normalize(schema, tagColumns)
	if incoming == nil || incoming.NumFields() == 0 {
		return nil
	}
	e := r.entry(database, measurement)
	e.mu.Lock()
	defer e.mu.Unlock()
	now := r.now()
	if !e.loaded {
		if err := r.loadStored(ctx, e); err != nil {
			// This file's columns are not lost: they ride along with the
			// next flush that gets through, which is what keeps a complete
			// anchor complete.
			e.pending, _, _ = Merge(e.pending, incoming)
			r.logger.Warn().Err(err).Msg("Field schema anchor unavailable; will retry on the next flush")
			return err
		}
		e.verifiedAt = now
	}
	if e.pending != nil {
		incoming, _, _ = Merge(e.pending, incoming)
	}
	if e.schema != nil && !e.absent && !e.dirty && Covers(e.schema, incoming) && now.Sub(e.verifiedAt) < r.opts.VerifyTTL {
		return nil
	}
	var hint *bool
	if e.absent && storageKey != "" {
		// Creating the anchor: complete only when the written file is the
		// measurement's only one. Decided before publishLocked's re-read
		// so the (cheap) directory walk is not repeated on the slow path.
		only := r.isOnlyFile(ctx, database, measurement, storageKey)
		hint = &only
	}
	return r.publishLocked(ctx, e, incoming, hint)
}

// isOnlyFile reports whether storageKey is the only object under the
// measurement, walking one directory level at a time so a large legacy
// measurement costs four small listings, not a full one.
func (r *Registry) isOnlyFile(ctx context.Context, database, measurement, storageKey string) bool {
	lister, ok := r.backend.(storage.DirectoryLister)
	if !ok {
		return false
	}
	prefix := database + "/" + measurement + "/"
	rest := strings.TrimPrefix(storageKey, prefix)
	if rest == storageKey {
		return false
	}
	segs := strings.Split(rest, "/")
	if len(segs) < 2 {
		return false
	}
	// Walk down to the written file's day directory, requiring a single
	// child at every level; the day listing must then hold just the file.
	dir := prefix
	for i := 0; i < len(segs)-1 && i < 3; i++ {
		children, err := lister.ListDirectories(ctx, dir)
		if err == nil && i == 0 {
			children = withoutIcebergMetadataDir(children)
		}
		if err != nil || len(children) != 1 {
			return false
		}
		child := strings.TrimSuffix(children[0], "/")
		if j := strings.LastIndex(child, "/"); j >= 0 {
			child = child[j+1:]
		}
		if child != segs[i] {
			return false
		}
		dir += segs[i] + "/"
	}
	keys, err := r.backend.List(ctx, dir)
	if err != nil {
		return false
	}
	return len(keys) == 1 && keys[0] == storageKey
}

// publishLocked re-reads the stored anchor, folds the cached view and the
// incoming schema into it (stored order and types first), and writes it
// back when that changes it. The re-read is what repairs a column lost to a
// concurrent writer on shared storage: whichever node next passes through
// here puts it back. When the stored anchor is absent the cached view is NOT
// resurrected: absence means the database was deleted, and the new anchor
// starts from the incoming schema alone. Caller holds e.mu.
// completeHint, when non-nil, is the caller's knowledge about completeness
// (a bootstrap that sampled every file); nil means "decide": a new anchor
// is complete when the measurement has no files yet, an existing one keeps
// its stored flag. Completeness is never taken away by a merge.
func (r *Registry) publishLocked(ctx context.Context, e *entry, incoming *arrow.Schema, completeHint *bool) error {
	cached := e.schema
	e.schema = nil
	if err := r.loadStored(ctx, e); err != nil {
		e.schema = cached
		e.publishFolds()
		e.pending, _, _ = Merge(e.pending, incoming)
		r.logger.Warn().Err(err).Msg("Field schema anchor unavailable; will retry on the next flush")
		return err
	}
	e.pending = nil
	stored := e.schema
	base := stored
	var c1 []Conflict
	if stored != nil {
		base, _, c1 = Merge(stored, cached)
	}
	merged, _, c2 := Merge(base, incoming)
	merged, _ = Clean(merged) // a merge can pair two spellings; see loadStored
	r.logConflicts(e, append(c1, c2...))
	e.schema = merged
	e.publishFolds()
	e.verifiedAt = r.now()
	complete := e.complete
	switch {
	case completeHint != nil && *completeHint:
		complete = true
	case stored == nil && completeHint == nil:
		complete = r.measurementHasNoFiles(ctx, e.database, e.measurement)
	}
	if stored != nil && !e.dirty && complete == e.complete && Fingerprint(stored) == Fingerprint(merged) {
		return nil
	}
	e.complete = complete
	data, err := EncodeAnchorComplete(merged, complete)
	if err != nil {
		return err
	}
	k := AnchorKey(e.database, e.measurement)
	if err := r.backend.Write(ctx, k, data); err != nil {
		r.logger.Warn().Err(err).Str("anchor", k).Msg("Failed to write field schema anchor; will retry on the next flush")
		e.verifiedAt = time.Time{} // force the slow path next time
		return fmt.Errorf("fieldschema: write %s: %w", k, err)
	}
	e.absent = false
	e.dirty = false
	r.logger.Info().
		Str("database", e.database).
		Str("measurement", e.measurement).
		Int("fields", merged.NumFields()).
		Msg("Field schema anchor updated")
	return nil
}

// Resolve returns the local anchor path DuckDB should list first for the
// measurement, or ok=false when there is none (no fields registered yet,
// feature off, or no local directory). It never blocks on a bootstrap: a
// missing anchor queues one and this query runs as today.
func (r *Registry) Resolve(ctx context.Context, database, measurement string) (string, bool) {
	if !r.Enabled() || r.opts.LocalDir == "" {
		return "", false
	}
	e := r.entry(database, measurement)
	e.mu.Lock()
	defer e.mu.Unlock()
	now := r.now()
	ttl := r.opts.RefreshTTL
	if e.absent {
		ttl = r.opts.NegativeTTL
	}
	stale := !e.loaded || now.Sub(e.loadedAt) >= ttl
	switch {
	case stale && e.schema != nil:
		// A known schema stays in service while the stored anchor is
		// re-read in the background: a query must never wait on the object
		// store for metadata it already has.
		if !e.refreshing {
			e.refreshing = true
			go r.refresh(e)
		}
	case stale && now.Before(e.retryAfter):
		// The backend failed recently; do not hammer it per query.
	case stale:
		if err := r.loadStored(ctx, e); err != nil {
			r.logger.Debug().Err(err).Msg("Field schema anchor lookup failed; query runs without it")
			return "", false
		}
	}
	if e.schema == nil {
		r.maybeBootstrapLocked(e)
		return "", false
	}
	path, err := r.materializeLocked(e)
	if err != nil {
		r.logger.Warn().Err(err).Msg("Failed to materialize field schema anchor; query runs without it")
		return "", false
	}
	return path, true
}

// refresh re-reads the stored anchor for an entry whose cached schema is
// past RefreshTTL. Runs off the query path.
func (r *Registry) refresh(e *entry) {
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	e.mu.Lock()
	defer e.mu.Unlock()
	e.refreshing = false
	if err := r.loadStored(ctx, e); err != nil {
		r.logger.Debug().Err(err).Msg("Field schema anchor refresh failed; keeping the cached view")
	}
}

// IsLocalAnchorPath reports whether a DuckDB path is one of this process's
// materialized anchors, for the query path's error handling.
func (r *Registry) IsLocalAnchorPath(p string) bool {
	if r == nil || r.opts.LocalDir == "" {
		return false
	}
	prefix := filepath.ToSlash(filepath.Join(r.opts.LocalDir, "schema")) + "/"
	return strings.HasPrefix(filepath.ToSlash(p), prefix)
}

// localAnchorFile is where this process materializes a measurement's anchor: a pure
// function of the measurement, so a path can be checked against it without a lookup.
func localAnchorFile(localDir, database, measurement string) string {
	sum := sha256.Sum256([]byte(key(database, measurement)))
	return filepath.Join(localDir, "schema", hex.EncodeToString(sum[:16])+".parquet")
}

// IsLocalAnchorFor reports whether p is exactly the local anchor path of
// database/measurement, as Resolve hands it out (slash form). The arcx router uses it
// to take a measurement's anchor out of the SQL DuckDB runs without a second Resolve.
func (r *Registry) IsLocalAnchorFor(p, database, measurement string) bool {
	if r == nil || r.opts.LocalDir == "" {
		return false
	}
	return p == filepath.ToSlash(localAnchorFile(r.opts.LocalDir, database, measurement))
}

// materializeLocked writes e.schema as a local anchor when the local copy is
// missing or stale, and returns its slash-form path. Caller holds e.mu.
func (r *Registry) materializeLocked(e *entry) (string, error) {
	fp := Fingerprint(e.schema)
	if e.localPath != "" && e.localFingerprint == fp {
		if _, err := os.Stat(e.localPath); err == nil {
			return e.localPath, nil
		}
	}
	dir := filepath.Join(r.opts.LocalDir, "schema")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	final := localAnchorFile(r.opts.LocalDir, e.database, e.measurement)
	data, err := EncodeAnchor(e.schema)
	if err != nil {
		return "", err
	}
	tmp, err := os.CreateTemp(dir, ".anchor-*.tmp")
	if err != nil {
		return "", err
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return "", err
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return "", err
	}
	if err := os.Rename(tmpName, final); err != nil {
		os.Remove(tmpName)
		return "", err
	}
	e.localPath = filepath.ToSlash(final)
	e.localFingerprint = fp
	return e.localPath, nil
}

// Fields returns the registered fields of a measurement. ok is false when
// no anchor exists.
func (r *Registry) Fields(ctx context.Context, database, measurement string) ([]Field, bool, error) {
	if !r.Enabled() {
		return nil, false, nil
	}
	e := r.entry(database, measurement)
	e.mu.Lock()
	defer e.mu.Unlock()
	if !e.loaded || r.now().Sub(e.loadedAt) >= r.opts.RefreshTTL {
		if err := r.loadStored(ctx, e); err != nil && e.schema == nil {
			return nil, false, err
		}
	}
	if e.schema == nil {
		return nil, false, nil
	}
	out := make([]Field, 0, e.schema.NumFields())
	for _, f := range e.schema.Fields() {
		out = append(out, Field{Name: f.Name, Type: DuckDBTypeName(f.Type)})
	}
	return out, true, nil
}

// FreshFields is Fields read from the stored anchor now, whatever RefreshTTL
// says, for a decision that must not rest on a stale view: a DELETE deciding
// whether a bare SQL time keyword names a column (delete_time_keywords.go).
// Unlike Fields it returns a failed read even when a schema is cached.
// complete is false when the registry is disabled, the anchor is absent or
// undecodable, or it is not known to carry every field the files hold.
func (r *Registry) FreshFields(ctx context.Context, database, measurement string) (fields []Field, complete bool, err error) {
	if !r.Enabled() {
		return nil, false, nil
	}
	e := r.entry(database, measurement)
	e.mu.Lock()
	defer e.mu.Unlock()
	if err := r.loadStored(ctx, e); err != nil {
		return nil, false, err
	}
	schema := e.schema
	if e.pending != nil {
		// Columns of files written here whose publish failed: in storage
		// already, not in the stored anchor yet, which therefore is not
		// complete whatever its flag says.
		schema, _, _ = Merge(schema, e.pending)
	}
	if schema == nil {
		return nil, false, nil
	}
	fields = make([]Field, 0, schema.NumFields())
	for _, f := range schema.Fields() {
		fields = append(fields, Field{Name: f.Name, Type: DuckDBTypeName(f.Type), EngineType: EngineTypeName(f.Type)})
	}
	return fields, e.complete && !e.absent && e.pending == nil, nil
}

// KnownColumnFolds is the measurement's registered field names keyed by their
// ASCII-lowered form (fold -> stored spelling), for ingest to refuse a new
// column that differs from a known one only in letter case (#1342). It takes
// no entry lock, never blocks on I/O and never creates an entry: it answers
// the folds last published for the entry's schema, or nil for a measurement
// whose anchor is not in memory yet, and ingest then checks the write
// against itself only. The map is shared; callers must not modify it.
func (r *Registry) KnownColumnFolds(database, measurement string) map[string]string {
	if !r.Enabled() {
		return nil
	}
	r.mu.RLock()
	e := r.entries[key(database, measurement)]
	r.mu.RUnlock()
	if e == nil {
		return nil
	}
	if f := e.folds.Load(); f != nil {
		return *f
	}
	return nil
}

// KnownTextBinaryColumns is, for the measurement's registered STRING and
// BINARY fields, whether the field is BINARY (#440). Ingest refuses a write
// that would change a column between the two: DuckDB binds VARCHAR and BLOB
// across files as BLOB, so the stored strings would stop answering string
// functions. Same contract as KnownColumnFolds: no I/O, no entry lock, never
// creates an entry; nil when the anchor is not in memory, and the check is
// then not made. A field with any other type (including the bottom type a
// conflicting merge records) is absent: no opinion.
func (r *Registry) KnownTextBinaryColumns(database, measurement string) map[string]bool {
	if !r.Enabled() {
		return nil
	}
	r.mu.RLock()
	e := r.entries[key(database, measurement)]
	r.mu.RUnlock()
	if e == nil {
		return nil
	}
	if m := e.textBinary.Load(); m != nil {
		return *m
	}
	return nil
}

// publishFolds republishes e.folds and e.textBinary for e.schema. Caller
// holds e.mu.
func (e *entry) publishFolds() {
	if e.foldsFor == e.schema {
		return
	}
	e.foldsFor = e.schema
	if e.schema == nil {
		e.folds.Store(nil)
		e.textBinary.Store(nil)
		e.fieldTypes.Store(nil)
		return
	}
	textBinary := make(map[string]bool)
	fieldTypes := make(map[string]arrow.DataType, e.schema.NumFields())
	for _, f := range e.schema.Fields() {
		fieldTypes[f.Name] = f.Type
		switch f.Type.ID() {
		case arrow.STRING, arrow.LARGE_STRING:
			textBinary[f.Name] = false
		case arrow.BINARY, arrow.LARGE_BINARY:
			textBinary[f.Name] = true
		}
	}
	e.textBinary.Store(&textBinary)
	e.fieldTypes.Store(&fieldTypes)
	folds := make(map[string]string, e.schema.NumFields())
	for _, f := range e.schema.Fields() {
		// An anchor from before #1342 can hold two spellings; the one listed
		// first is the measurement's.
		if k := asciiLower(f.Name); folds[k] == "" {
			folds[k] = f.Name
		}
	}
	e.folds.Store(&folds)
}

// asciiLower lower-cases ASCII letters only, as DuckDB folds identifiers.
func asciiLower(s string) string {
	for i := 0; i < len(s); i++ {
		if c := s[i]; c >= 'A' && c <= 'Z' {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if c := b[j]; c >= 'A' && c <= 'Z' {
					b[j] = c + ('a' - 'A')
				}
			}
			return string(b)
		}
	}
	return s
}

// DeleteDatabase removes every stored anchor of a database and forgets them
// locally. Called when the database itself is deleted.
func (r *Registry) DeleteDatabase(ctx context.Context, database string) error {
	if r == nil {
		return nil
	}
	prefix := AnchorPrefixForDatabase(database)
	keys, err := r.backend.List(ctx, prefix)
	if err != nil {
		return fmt.Errorf("fieldschema: list %s: %w", prefix, err)
	}
	var errs error
	for _, k := range keys {
		if !isAnchorPath(k) {
			continue
		}
		if err := r.backend.Delete(ctx, k); err != nil {
			errs = errors.Join(errs, fmt.Errorf("fieldschema: delete %s: %w", k, err))
		}
	}
	var dropped []*entry
	r.mu.Lock()
	for k, e := range r.entries {
		if e.database == database {
			dropped = append(dropped, e)
			delete(r.entries, k)
		}
	}
	r.mu.Unlock()
	for _, e := range dropped {
		e.mu.Lock()
		if e.localPath != "" {
			os.Remove(e.localPath)
		}
		e.schema = nil
		e.publishFolds()
		e.mu.Unlock()
	}
	return errs
}

// RebuildStatus is the outcome of Rebuild.
type RebuildStatus int

const (
	RebuildQueued RebuildStatus = iota
	RebuildAlreadyRunning
	RebuildQueueFull
	RebuildUnavailable // no query engine handle, or registry disabled
)

// Rebuild forces a bootstrap of the measurement from its files, merging into
// whatever is registered (never dropping a field).
func (r *Registry) Rebuild(database, measurement string) RebuildStatus {
	if !r.Enabled() || r.describe == nil {
		return RebuildUnavailable
	}
	e := r.entry(database, measurement)
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.bootstrapping {
		return RebuildAlreadyRunning
	}
	e.bootstrapFailures = 0
	e.nextBootstrap = time.Time{}
	if !r.enqueueLocked(e) {
		return RebuildQueueFull
	}
	return RebuildQueued
}

// maybeBootstrapLocked queues a bootstrap for a measurement with no known
// schema, subject to backoff. Caller holds e.mu.
func (r *Registry) maybeBootstrapLocked(e *entry) {
	if !r.opts.Bootstrap || r.describe == nil || e.bootstrapping || r.now().Before(e.nextBootstrap) {
		return
	}
	r.enqueueLocked(e)
}

func (r *Registry) enqueueLocked(e *entry) bool {
	e.bootstrapping = true
	select {
	case r.queue <- e:
		return true
	default:
		e.bootstrapping = false
		e.nextBootstrap = r.now().Add(r.opts.NegativeTTL)
		return false
	}
}

// bootstrapBackoff grows 1m, 2m, 4m ... up to 1h.
func bootstrapBackoff(failures int) time.Duration {
	d := time.Minute
	for i := 1; i < failures && d < time.Hour; i++ {
		d *= 2
	}
	if d > time.Hour {
		d = time.Hour
	}
	return d
}

// runBootstrap builds an anchor from a bounded sample of the measurement's
// files. The anchor is additive, so a partial sample is safe: any column it
// misses binds wherever files carry it (as today) and ingest adds it on the
// next flush that writes it.
func (r *Registry) runBootstrap(parent context.Context, e *entry) {
	e.mu.Lock()
	database, measurement := e.database, e.measurement
	e.mu.Unlock()

	// One bound for the listing and the footer reads together.
	ctx, cancel := context.WithTimeout(parent, 10*time.Minute)
	defer cancel()

	// park records an outcome that produced nothing to register (no files,
	// or no field with a mappable type) and defers the next attempt so a
	// query loop cannot relist and re-DESCRIBE the measurement per query.
	park := func(reason string) {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.bootstrapping = false
		e.nextBootstrap = r.now().Add(10 * time.Minute)
		r.logger.Debug().Str("database", database).Str("measurement", measurement).Str("reason", reason).Msg("Field schema bootstrap found nothing to register")
	}

	finish := func(err error) {
		e.mu.Lock()
		defer e.mu.Unlock()
		e.bootstrapping = false
		if err != nil {
			e.bootstrapFailures++
			e.nextBootstrap = r.now().Add(bootstrapBackoff(e.bootstrapFailures))
			r.logger.Warn().Err(err).
				Str("database", database).
				Str("measurement", measurement).
				Int("failures", e.bootstrapFailures).
				Time("next_attempt", e.nextBootstrap).
				Msg("Field schema bootstrap failed")
			return
		}
		e.bootstrapFailures = 0
	}

	paths, sampledAll, err := r.sampleFiles(ctx, database, measurement)
	if err != nil {
		finish(err)
		return
	}
	if len(paths) == 0 {
		park("no files")
		return
	}
	uris := make([]string, 0, len(paths))
	for _, p := range paths {
		u, err := storage.ObjectURI(r.backend, p)
		if err != nil {
			continue
		}
		if err := storage.ValidateGlobSafe(u); err != nil {
			continue
		}
		uris = append(uris, u)
	}
	if len(uris) == 0 {
		park("no addressable files")
		return
	}
	rows, err := r.describe(ctx, uris)
	if err != nil {
		finish(err)
		return
	}
	fields := make([]arrow.Field, 0, len(rows))
	allMapped := len(uris) == len(paths)
	for _, row := range rows {
		t, ok := ArrowTypeFromDuckDB(row[1])
		if !ok {
			allMapped = false
			r.logger.Warn().
				Str("database", database).
				Str("measurement", measurement).
				Str("field", row[0]).
				Str("duckdb_type", row[1]).
				Msg("Field type has no anchor mapping; it binds only where files carry it")
			continue
		}
		fields = append(fields, arrow.Field{Name: row[0], Type: t, Nullable: true})
	}
	if len(fields) == 0 {
		park("no field with a mappable type")
		return
	}
	// DESCRIBE renames the second of two names equal ignoring case
	// ("temp_1"): drop those renames before the schema is used (#1342).
	described, _ := CleanDescribed(arrow.NewSchema(fields, nil))
	incoming := Normalize(described, nil)
	// The anchor is complete only when every file was sampled and every
	// field mapped; a partial sample may miss a column older files carry.
	complete := sampledAll && allMapped
	e.mu.Lock()
	err = r.publishLocked(ctx, e, incoming, &complete)
	e.mu.Unlock()
	if err == nil {
		r.logger.Info().
			Str("database", database).
			Str("measurement", measurement).
			Int("sampled_files", len(uris)).
			Int("fields", len(fields)).
			Msg("Field schema anchor bootstrapped from existing files")
	}
	finish(err)
}

// sampleFiles picks at most BootstrapMaxFiles keys under the measurement,
// newest days first. Within a day it prefers daily then hourly compaction
// outputs (each carries the union of its inputs' columns) and otherwise the
// newest raw file of each hour. all reports whether every Parquet file of
// the measurement made it into the sample.
func (r *Registry) sampleFiles(ctx context.Context, database, measurement string) (sample []string, all bool, err error) {
	prefix := database + "/" + measurement + "/"
	keys, err := r.backend.List(ctx, prefix)
	if err != nil {
		return nil, false, fmt.Errorf("fieldschema: list %s: %w", prefix, err)
	}
	total := 0
	type dayPick struct {
		daily     []string
		compacted []string
		rawByHour map[string]string
	}
	days := make(map[string]*dayPick)
	for _, k := range keys {
		if !strings.HasSuffix(k, ".parquet") {
			continue
		}
		rest := strings.TrimPrefix(k, prefix)
		segs := strings.Split(rest, "/")
		base := segs[len(segs)-1]
		if strings.HasPrefix(base, ".") {
			continue
		}
		total++
		day := rest
		hour := rest
		if len(segs) >= 4 {
			day = strings.Join(segs[:3], "/")
			hour = strings.Join(segs[:len(segs)-1], "/")
		}
		d := days[day]
		if d == nil {
			d = &dayPick{rawByHour: make(map[string]string)}
			days[day] = d
		}
		switch {
		case strings.Contains(base, "_daily"):
			d.daily = append(d.daily, k)
		case strings.Contains(base, "_compacted"):
			d.compacted = append(d.compacted, k)
		default:
			if cur, ok := d.rawByHour[hour]; !ok || base > filepath.Base(cur) {
				d.rawByHour[hour] = k
			}
		}
	}
	// When every file fits under the cap there is no reason to sample:
	// take them all, which is also what makes the anchor complete.
	if total <= r.opts.BootstrapMaxFiles {
		all := make([]string, 0, total)
		for _, k := range keys {
			if strings.HasSuffix(k, ".parquet") && !strings.HasPrefix(filepath.Base(k), ".") {
				all = append(all, k)
			}
		}
		sort.Sort(sort.Reverse(sort.StringSlice(all)))
		return all, true, nil
	}
	dayKeys := make([]string, 0, len(days))
	for d := range days {
		dayKeys = append(dayKeys, d)
	}
	sort.Sort(sort.Reverse(sort.StringSlice(dayKeys)))
	var out []string
	for _, dk := range dayKeys {
		d := days[dk]
		var pick []string
		switch {
		case len(d.daily) > 0:
			pick = d.daily
		case len(d.compacted) > 0:
			pick = d.compacted
		}
		// Raw files of hours not yet compacted always add potential columns.
		hours := make([]string, 0, len(d.rawByHour))
		for h := range d.rawByHour {
			hours = append(hours, h)
		}
		sort.Sort(sort.Reverse(sort.StringSlice(hours)))
		for _, h := range hours {
			pick = append(pick, d.rawByHour[h])
		}
		for _, p := range pick {
			if len(out) >= r.opts.BootstrapMaxFiles {
				return out, false, nil
			}
			out = append(out, p)
		}
	}
	// Every file was considered; the sample is complete only when it holds
	// them all (the per-hour raw pick drops older raw files of a busy hour).
	return out, len(out) == total, nil
}

// duckDBDescribe returns a describeFunc over the query engine.
func duckDBDescribe(db *sql.DB) describeFunc {
	return func(ctx context.Context, paths []string) ([][2]string, error) {
		quoted := make([]string, len(paths))
		for i, p := range paths {
			quoted[i] = sqlutil.QuoteStringLiteral(p)
		}
		// Hive inference off: this is a DESCRIBE, so an inferred column would
		// widen the schema this registry PERSISTS as the measurement's anchor
		// (#1005).
		query := "DESCRIBE SELECT * FROM " + sqlutil.ReadParquetList(quoted, "union_by_name=true")
		rows, err := db.QueryContext(ctx, query)
		if err != nil {
			return nil, err
		}
		defer rows.Close()
		cols, err := rows.Columns()
		if err != nil {
			return nil, err
		}
		var out [][2]string
		for rows.Next() {
			vals := make([]interface{}, len(cols))
			ptrs := make([]interface{}, len(cols))
			for i := range vals {
				ptrs[i] = &vals[i]
			}
			if err := rows.Scan(ptrs...); err != nil {
				return nil, err
			}
			name, _ := vals[0].(string)
			typ, _ := vals[1].(string)
			if name == "" {
				continue
			}
			out = append(out, [2]string{name, typ})
		}
		return out, rows.Err()
	}
}

// quoteNames is names for a log field, an invalid byte escaped.
func quoteNames(names []string) []string {
	out := make([]string, len(names))
	for i, n := range names {
		if utf8.ValidString(n) {
			out[i] = n
		} else {
			out[i] = strconv.Quote(n)
		}
	}
	return out
}
