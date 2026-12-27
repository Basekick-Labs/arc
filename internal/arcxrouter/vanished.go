package arcxrouter

// No build tag: this file is plain Go so the evidence check is compiled and
// tested by the default build, which never links the arcx engine.

import (
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/basekick-labs/arc/internal/arcxengine"
)

// VanishedMessage is what a client is told when a file arcx was reading was
// removed while it ran. It is the text the DuckDB path answers for the same
// condition (api.vanishedPartitionMessage; a test pins the two together), and
// it names no storage path.
const VanishedMessage = "data read by this query was removed while it ran (retention, compaction or a delete); retry the query"

// FileVanishedError is an engine error that happened because a file in the
// query's plan was removed while the engine read it: compaction deleting a
// batch's inputs, retention, or a DELETE (#1357). Error is the client-safe
// VanishedMessage; the engine's own text, which names the path, stays in
// Cause for logs.
type FileVanishedError struct {
	Path  string
	Cause error
}

func (e *FileVanishedError) Error() string { return VanishedMessage }

func (e *FileVanishedError) Unwrap() error { return e.Cause }

// VanishedPath lets the api package recognise the error through errors.As
// with an interface of its own, so the stock (non-arcx) build does not have
// to import this package.
func (e *FileVanishedError) VanishedPath() string { return e.Path }

// vanishedPlanFile returns the planned file an engine error is about, when
// that file no longer exists. Evidence is two-part: the file's absolute path
// (built by planEngine, so a string Arc chose) occurs in the error text, and
// the file system says it is gone. Neither alone is enough: arcx's message
// format is not a contract, and on a busy measurement some planned file is
// often gone by the time a long scan fails for an unrelated reason.
//
// arcx canonicalises every path it is given before opening it, so with a
// storage root reached through a symlink (/srv/arc -> /mnt/disk1/arc) its
// error names the resolved path. Both spellings are matched; the base is
// resolved only here, on the error path. (A root configured in a different
// letter case on a case-insensitive volume is not matched, and keeps the
// engine's error.)
//
// Lstat, not Stat: a dangling symlink in the plan is still there, so its
// error stays an error instead of a 503 every retry would repeat.
func vanishedPlanFile(err error, basePath string, entries []string) (string, bool) {
	if err == nil {
		return "", false
	}
	text := err.Error()
	canonBase := basePath
	if resolved, rerr := filepath.EvalSymlinks(basePath); rerr == nil {
		canonBase = resolved
	}
	for _, e := range entries {
		p := basePath + "/" + e
		if !strings.Contains(text, p) && (canonBase == basePath || !strings.Contains(text, canonBase+"/"+e)) {
			continue
		}
		if _, serr := os.Lstat(p); errors.Is(serr, fs.ErrNotExist) {
			return p, true
		}
	}
	return "", false
}

// vanishCheckReader reports a mid-stream engine error caused by a removed
// plan file as a *FileVanishedError. Everything else, the batches included,
// passes straight to the engine's reader: Release, Retain, Next, RecordBatch
// and Record through embedding. The caller's runtime.KeepAlive on this
// wrapper keeps the FFI-backed reader it holds reachable.
type vanishCheckReader struct {
	array.RecordReader
	basePath   string
	entries    []string
	onVanished func(path string, cause error)
	onRefused  func(refusal *arcxengine.ErrCorrupt)

	once sync.Once
	err  error
}

// wrapVanishCheck wraps an engine reader for the plan it was built from.
// onVanished, if set, is called once when the evidence is found. onRefused, if
// set, is called once when the stream's error is an engine refusal (cf-1), which
// is never classified as a removed file; the error is returned unchanged.
func wrapVanishCheck(r array.RecordReader, basePath string, entries []string, onVanished func(path string, cause error), onRefused func(*arcxengine.ErrCorrupt)) array.RecordReader {
	return &vanishCheckReader{RecordReader: r, basePath: basePath, entries: entries, onVanished: onVanished, onRefused: onRefused}
}

// Err returns nil without touching the file system when the stream had no
// error, so a successful (or capped, or cancelled) stream pays nothing. The
// classification runs once; later calls return the same error.
func (r *vanishCheckReader) Err() error {
	inner := r.RecordReader.Err()
	if inner == nil {
		return nil
	}
	r.once.Do(func() {
		r.err = inner
		// A refusal first, never searched for removed paths (its text holds content
		// read from the file; serveQuery has the same order and the reason).
		if refusal, ok := arcxengine.AsCorrupt(inner); ok {
			if r.onRefused != nil {
				r.onRefused(refusal)
			}
		} else if p, ok := vanishedPlanFile(inner, r.basePath, r.entries); ok {
			if r.onVanished != nil {
				r.onVanished(p, inner)
			}
			r.err = &FileVanishedError{Path: p, Cause: inner}
		}
	})
	return r.err
}
