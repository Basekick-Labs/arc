package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/rs/zerolog"
	"golang.org/x/sync/singleflight"
)

// maxDirCacheEntries bounds the directory cache. It holds every level of a
// partition path (database, measurement, year, month, day, hour), and a miss
// costs a directory fsync per uncached level (ensureDir), so it is sized for
// a few thousand active measurements rather than one entry each.
const maxDirCacheEntries = 8192

// LocalBackend implements the Backend interface for local filesystem storage
type LocalBackend struct {
	// writes records what the store answered writes, for /health (#2055).
	writes writeOutcomes

	basePath string
	// basePath plus a trailing separator, precomputed so validatePath is one
	// concatenation. Computed rather than assumed because a root of "/" is
	// already separator-terminated, and appending another would produce "//a".
	pathPrefix string
	logger     zerolog.Logger

	// OPTIMIZATION: Directory cache to avoid redundant os.MkdirAll calls
	// Under sustained load, hundreds of goroutines would call MkdirAll for same dirs
	// causing filesystem lock contention. This cache eliminates that.
	dirCache map[string]bool
	dirMu    sync.RWMutex
	// dirGen counts cache invalidations (forgetDir, RemoveAll,
	// RemoveDirectory), so a creation that ran outside dirMu does not cache
	// a chain a removal may have taken meanwhile. Guarded by dirMu.
	dirGen uint64
	// dirFlight shares one durable creation among concurrent writers that
	// miss the cache for the same directory (ensureDir).
	dirFlight singleflight.Group
	// dirSyncWarn logs once that the volume refuses directory fsync.
	dirSyncWarn sync.Once

	// spelling refuses database and measurement names that exist on disk
	// in another spelling, armed only when the root folds names (#1509).
	spelling nameSpelling
}

// NewLocalBackend creates a new local filesystem storage backend
func NewLocalBackend(basePath string, logger zerolog.Logger) (*LocalBackend, error) {
	// Convert to absolute path to avoid issues with filepath.Rel during List operations
	absPath, err := filepath.Abs(basePath)
	if err != nil {
		return nil, fmt.Errorf("failed to resolve absolute path: %w", err)
	}

	// Ensure base path exists with owner-only permissions for security
	// Files inside are created with 0600 via os.CreateTemp
	if err := os.MkdirAll(absPath, 0700); err != nil {
		return nil, fmt.Errorf("failed to create base path: %w", err)
	}

	prefix := absPath
	if !strings.HasSuffix(prefix, storagePathSeparator) {
		prefix += storagePathSeparator
	}

	b := &LocalBackend{
		basePath:   absPath,
		pathPrefix: prefix,
		logger:     logger.With().Str("component", "local-storage").Logger(),
		dirCache:   make(map[string]bool),
	}
	folds, err := probeNamesFold(absPath)
	b.spelling = nameSpelling{armed: folds.Case || folds.Normalization, folds: folds, listings: make(map[string]dirListing)}
	switch {
	case err != nil:
		b.logger.Warn().Err(err).Msg("Could not tell whether the storage volume distinguishes names by case; database and measurement names are only accepted in the spelling they have on disk")
	case folds.Case:
		b.logger.Warn().Str("path", absPath).Msg("The storage volume does not distinguish names that differ only in case (for example macOS APFS by default); database and measurement names are only accepted in the spelling they have on disk. Use a case-sensitive volume if names may differ only by case")
	case folds.Normalization:
		// Case-sensitive APFS: ingest names are ASCII, so only an existing
		// non-ASCII name can meet this fold.
		b.logger.Debug().Str("path", absPath).Msg("The storage volume folds Unicode normalization; names are only accepted in the spelling they have on disk")
	}
	return b, nil
}

// Write writes data to the specified path with atomic write (write to temp, then rename)
func (b *LocalBackend) Write(ctx context.Context, path string, data []byte) (retErr error) {
	// Reject the key unless it names something inside the root
	fullPath, err := b.validatePath(path)
	if err != nil {
		return fmt.Errorf("invalid path: %w", err)
	}
	// Past validation every failure is the disk's (#2055). The disk does not
	// honour ctx, so ctx does not decide the outcome either.
	attempt := b.writes.begin(context.Background(), true)
	defer func() { attempt.done(retErr) }()

	dir := filepath.Dir(fullPath)
	if err := b.ensureDir(dir); err != nil {
		return err
	}

	// Write to temporary file with cryptographically random name (prevents TOCTOU attacks)
	tmpFile, err := createTempFn(dir, ".arc-*.tmp")
	if err != nil {
		// Directory might have been deleted externally — invalidate cache and retry
		if dirGone(err) {
			b.forgetDir(dir)
			if err := b.ensureDir(dir); err != nil {
				return err
			}
			tmpFile, err = createTempFn(dir, ".arc-*.tmp")
			if err != nil {
				return fmt.Errorf("failed to create temp file: %w", err)
			}
		} else {
			return fmt.Errorf("failed to create temp file: %w", err)
		}
	}
	tmpPath := tmpFile.Name()

	// Write the data, make it durable, and close the file
	_, writeErr := tmpFile.Write(data)
	var syncErr error
	if writeErr == nil {
		syncErr = syncFileFn(tmpFile)
	}
	closeErr := tmpFile.Close()
	if writeErr != nil {
		os.Remove(tmpPath) // Clean up temp file on error
		return fmt.Errorf("failed to write temp file: %w", writeErr)
	}
	if syncErr != nil {
		os.Remove(tmpPath)
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to sync temp file: %w", syncErr)
	}
	if closeErr != nil {
		os.Remove(tmpPath) // Clean up temp file on error
		return fmt.Errorf("failed to close temp file: %w", closeErr)
	}

	// Atomic rename, then make the name durable (local_durable.go)
	if err := os.Rename(tmpPath, fullPath); err != nil {
		os.Remove(tmpPath) // Clean up temp file on error
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to rename temp file: %w", err)
	}
	if err := b.syncDir(dir); err != nil {
		// Kept in place: see local_durable.go for why Write never unpublishes.
		b.notDurable(fullPath, err)
		metrics.Get().IncStorageErrors()
		return err
	}

	// Record metrics
	metrics.Get().IncStorageWrites()
	metrics.Get().IncStorageWriteBytes(int64(len(data)))

	b.logger.Debug().
		Str("path", path).
		Int("size", len(data)).
		Msg("Wrote file")

	return nil
}

// WriteIfAbsent writes data at path unless a file is already there
// (ConditionalWriter). The bytes go to a temporary file first and are linked
// into place: link fails when the target exists and never exposes a partial
// file, which a plain O_EXCL create of the target would.
//
// Unlike Write it does not recreate a directory removed under it (#1804).
// Directory removers take only empty directories, and its callers write into
// one that is not: the Iceberg publish puts vN.metadata.json beside the
// metadata file it just read, and the link cannot be struck because the
// temporary file is already in the directory. The edgesync relay falls back
// to Write on any error. A backup restore writes a table's discovery files
// with it (#1813) after the table's 000NN-<uuid>.metadata.json, which sort
// first, so the directory is not empty either. A new caller writing into a directory that can be
// empty needs the retry Write has.
func (b *LocalBackend) WriteIfAbsent(ctx context.Context, path string, data []byte) (_ bool, retErr error) {
	fullPath, err := b.validatePath(path)
	if err != nil {
		return false, fmt.Errorf("invalid path: %w", err)
	}
	// Past validation every failure is the disk's (#2055); a file already in
	// place is an answer, not a failure. ctx is not honoured here either.
	attempt := b.writes.begin(context.Background(), true)
	defer func() { attempt.done(retErr) }()
	dir := filepath.Dir(fullPath)
	if err := b.ensureDir(dir); err != nil {
		return false, err
	}
	tmpFile, err := os.CreateTemp(dir, ".arc-*.tmp")
	if err != nil {
		return false, fmt.Errorf("failed to create temp file: %w", err)
	}
	tmpPath := tmpFile.Name()
	defer os.Remove(tmpPath)
	_, writeErr := tmpFile.Write(data)
	var syncErr error
	if writeErr == nil {
		syncErr = syncFileFn(tmpFile)
	}
	closeErr := tmpFile.Close()
	if writeErr != nil {
		return false, fmt.Errorf("failed to write temp file: %w", writeErr)
	}
	if syncErr != nil {
		metrics.Get().IncStorageErrors()
		return false, fmt.Errorf("failed to sync temp file: %w", syncErr)
	}
	if closeErr != nil {
		return false, fmt.Errorf("failed to close temp file: %w", closeErr)
	}
	if err := os.Link(tmpPath, fullPath); err != nil {
		if errors.Is(err, os.ErrExist) {
			// The file in place may be this caller's own, linked by an
			// attempt whose directory sync failed: sync it now, so the
			// retry that lands here returns only once the name is durable.
			if err := b.syncDir(dir); err != nil {
				metrics.Get().IncStorageErrors()
				return false, err
			}
			return false, nil
		}
		metrics.Get().IncStorageErrors()
		return false, fmt.Errorf("failed to link file into place: %w", err)
	}
	// Unlike the other writes, a failure here does not unpublish: this is the
	// Iceberg publish fence, and a reader may already have adopted the
	// version. The caller's retry finds the file in place.
	if err := b.syncDir(dir); err != nil {
		metrics.Get().IncStorageErrors()
		return false, err
	}
	metrics.Get().IncStorageWrites()
	metrics.Get().IncStorageWriteBytes(int64(len(data)))
	return true, nil
}

// partPath returns the persistent in-progress path for a file being written by
// WriteReader or AppendReader. Using a deterministic name (rather than a
// random .tmp) means a partial write that survives a crash or transport error
// is discoverable through StagingInspector, enabling the puller to resume from
// the last staged byte on the next attempt.
func partPath(fullPath string) string {
	return fullPath + PartSuffix
}

// WriteReader writes data from a reader to the specified path (for large files).
//
// Writes proceed to a deterministic "<path>.part" staging file so that a
// partial transfer interrupted by a transport error leaves recoverable bytes
// on disk. On success the staging file is fsynced and atomically renamed to the
// final path, and the directory is fsynced (local_durable.go). On a copy error
// the staging file is left in place so the puller can resume from it; on an
// fsync error it is removed (see below).
func (b *LocalBackend) WriteReader(ctx context.Context, path string, reader io.Reader, size int64) (retErr error) {
	fullPath, err := b.validatePath(path)
	if err != nil {
		return fmt.Errorf("invalid path: %w", err)
	}
	// Past validation a failure is the disk's, except a copy error that did
	// not come from the staging file: a peer fetch or an edge upload cut
	// short is the caller's (#2055). The body is not wrapped, so io.Copy
	// keeps WriterTo/ReaderFrom.
	attempt := b.writes.begin(context.Background(), isSeekable(reader))
	defer func() { attempt.done(retErr) }()

	dir := filepath.Dir(fullPath)
	if err := b.ensureDir(dir); err != nil {
		return err
	}

	stagingPath := partPath(fullPath)
	stagingFile, err := createStagingFn(stagingPath)
	if err != nil {
		if dirGone(err) {
			b.forgetDir(dir)
			if err := b.ensureDir(dir); err != nil {
				return err
			}
			stagingFile, err = createStagingFn(stagingPath)
			if err != nil {
				return fmt.Errorf("failed to create staging file: %w", err)
			}
		} else {
			return fmt.Errorf("failed to create staging file: %w", err)
		}
	}

	written, copyErr := io.Copy(stagingFile, reader)
	if copyErr != nil && !diskError(copyErr, stagingPath) {
		attempt.blameCaller()
	}
	var syncErr error
	if copyErr == nil {
		syncErr = syncFileFn(stagingFile)
	}
	closeErr := stagingFile.Close()

	if copyErr != nil {
		// Leave staging file in place — puller can resume from it.
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to write data: %w", copyErr)
	}
	if syncErr != nil {
		// Unlike a copy error, remove the staging file: after a failed fsync
		// the page cache can still hold bytes the disk does not, so a resume
		// that hashes them back proves nothing. The puller restarts a missing
		// .part from offset zero.
		os.Remove(stagingPath)
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to sync staging file: %w", syncErr)
	}
	if closeErr != nil {
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to close staging file: %w", closeErr)
	}

	// Atomic promotion: rename staging → final, then make the name durable.
	existed := keyExists(fullPath)
	if err := os.Rename(stagingPath, fullPath); err != nil {
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to promote staging file: %w", err)
	}
	if err := b.syncDir(dir); err != nil {
		b.unpublish(fullPath, existed, err)
		metrics.Get().IncStorageErrors()
		return err
	}

	metrics.Get().IncStorageWrites()
	metrics.Get().IncStorageWriteBytes(written)

	b.logger.Debug().
		Str("path", path).
		Int64("size", written).
		Msg("Wrote file from reader")

	return nil
}

// renameFile is the rename AdoptFile promotes with. It is a variable so a test
// can force EXDEV without needing two real filesystems. Deliberately scoped to
// AdoptFile: WriteReader keeps calling os.Rename directly, so a test that
// disables the adopt path still exercises a real promotion in the copy
// fallback it is checking.
var renameFile = os.Rename

// chmodFile is the mode normalization AdoptFile applies, a variable for the
// same reason: a filesystem that refuses chmod is hard to arrange in a test.
var chmodFile = os.Chmod

// createTempFn and createStagingFn create the temporary file Write and the
// staging file WriteReader write into. Variables so a test can return the
// error a directory removed under the call produces on another platform
// (#1767: EINVAL on macOS), which CI cannot arrange on Linux.
var (
	createTempFn    = os.CreateTemp
	createStagingFn = func(path string) (*os.File, error) {
		return os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0600)
	}
)

// AdoptFile implements FileAdopter: it moves an already-written local file into
// the backend instead of copying it, which is what makes compaction output cost
// one pass over the bytes instead of two.
//
// The source file is CONSUMED on success, and also when the directory sync
// after the rename fails (the adopted file is then removed, see
// local_durable.go). On ErrAdoptUnsupported it is still
// there with its contents intact -- though possibly with its mode set to 0600,
// see below -- and the caller must copy it through WriteReader instead. That is
// the normal outcome when compaction.temp_directory sits on a different
// filesystem from storage.local_path, which operators configure deliberately.
//
// Unlike WriteReader this does not stage through a ".part" name. The staging
// name exists so an interrupted copy leaves resumable bytes on disk; a rename
// has no partial state, so renaming straight to the final path is strictly
// stronger -- there is no window in which a reader can observe a short object.
//
// ctx is accepted for symmetry with the rest of the interface and is ignored:
// as with every other LocalBackend write, the operation is not cancellable.
func (b *LocalBackend) AdoptFile(ctx context.Context, path, localPath string) error {
	fullPath, err := b.validatePath(path)
	if err != nil {
		return fmt.Errorf("invalid path: %w", err)
	}

	// Only a regular file can become an object. The interface is exported, so
	// this belongs here rather than in one caller: a directory or a device node
	// renamed into the storage root would be listed as data.
	info, err := os.Lstat(localPath)
	if err != nil {
		return fmt.Errorf("failed to stat local file: %w", err)
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("refusing to adopt %s: not a regular file", localPath)
	}

	dir := filepath.Dir(fullPath)
	if err := b.ensureDir(dir); err != nil {
		return err
	}

	// Mode parity with WriteReader, which stages at 0600 (and Write, which uses
	// os.CreateTemp). A rename preserves the SOURCE mode, and the compaction
	// output carries whatever umask DuckDB wrote it under, so without this the
	// adopted object would be more permissive than every object beside it.
	//
	// A chmod failure is ErrAdoptUnsupported rather than a hard error, for the
	// same reason the rename refusals below are: a filesystem that cannot give
	// Arc 0600 is one to copy out of, and failing the job instead would break a
	// configuration where WriteReader succeeds today. Note this runs BEFORE the
	// rename, so a refused adopt can leave the source at 0600; the contract on
	// ErrAdoptUnsupported says so.
	if err := chmodFile(localPath, 0600); err != nil {
		return fmt.Errorf("%w: cannot set mode 0600 on %s: %w", ErrAdoptUnsupported, localPath, err)
	}

	// The source was written by DuckDB, which does not fsync it. Make the
	// bytes durable before the rename publishes them, or a power loss after
	// the job deletes its inputs could leave neither (#1618). A hard error,
	// not ErrAdoptUnsupported: after a failed fsync the page cache can hold
	// bytes the disk does not, and copying them out through WriteReader would
	// publish whatever the cache says, the reason WriteReader drops its .part
	// on a failed sync. The sync is wasted when the rename below turns out
	// to be cross-filesystem (compaction.temp_directory on another mount);
	// the copy then syncs its own destination.
	if err := syncFileAt(localPath); err != nil {
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to sync %s before adopting it: %w", localPath, err)
	}

	existed := keyExists(fullPath)
	if err := renameFile(localPath, fullPath); err != nil {
		// A directory removed under us first, the one cause worth retrying,
		// and the one WriteReader retries too: a cached directory an operator,
		// retention or a database delete removed. dirGone is ENOENT, and on
		// macOS also EINVAL, which APFS returns for the same race (#1767).
		// ENOENT from rename is ambiguous in a way it is not from OpenFile,
		// because the SOURCE may be the missing path, so the message below
		// asserts only what is known.
		if dirGone(err) {
			b.forgetDir(dir)
			if mkErr := b.ensureDir(dir); mkErr != nil {
				metrics.Get().IncStorageErrors()
				return mkErr
			}
			if retryErr := renameFile(localPath, fullPath); retryErr != nil {
				if !errors.Is(err, fs.ErrNotExist) {
					// The first refusal was EINVAL, which is also a plain
					// refusal from a filesystem that will not take this
					// rename. That one still means "copy instead" (below),
					// as before the retry existed.
					return fmt.Errorf("%w: cannot rename %s to %s (refused with %v, then again after re-creating its directory): %w",
						ErrAdoptUnsupported, localPath, fullPath, err, retryErr)
				}
				metrics.Get().IncStorageErrors()
				return fmt.Errorf("failed to adopt local file into %s after re-creating its parent directory: %w",
					fullPath, retryErr)
			}
			// fall through to the directory sync below
		} else {
			// Every other refusal means "copy instead", not "fail". EXDEV is
			// the common one -- Linux rename returns it for any cross-MOUNT
			// rename even on a single superblock (bind mounts, Docker volumes,
			// overlay-upper to tmpfs) and macOS returns it across APFS volumes
			// -- but a filesystem that refuses a cross-directory rename for
			// some other reason would otherwise go from "compacts, slowly" to
			// "compaction fails every cycle", which is strictly worse than what
			// Arc did before this fast path existed. Falling back is safe for
			// any rename error because rename is atomic: a failed one moved
			// nothing, and WriteReader reads the source that is still there.
			return fmt.Errorf("%w: cannot rename %s to %s: %w",
				ErrAdoptUnsupported, localPath, fullPath, err)
		}
	}

	// The rename is a new name in dir; make it durable too. A failure removes
	// a newly adopted file, consuming the source: the caller fails the job and
	// the next cycle compacts again from the inputs, which are untouched.
	if err := b.syncDir(dir); err != nil {
		b.unpublish(fullPath, existed, err)
		metrics.Get().IncStorageErrors()
		return err
	}

	// Accounting parity with WriteReader. These bytes were committed to the
	// backend even though no copy happened, so the counters must advance or
	// arc_storage_write_bytes_total would stop reporting compaction output on
	// local backends. The size comes from the Lstat above rather than from the
	// caller, so the counter cannot disagree with the file.
	metrics.Get().IncStorageWrites()
	metrics.Get().IncStorageWriteBytes(info.Size())

	b.logger.Debug().
		Str("path", path).
		Str("local_path", localPath).
		Int64("size", info.Size()).
		Msg("Adopted local file in place")

	return nil
}

// Read reads data from the specified path
func (b *LocalBackend) Read(ctx context.Context, path string) ([]byte, error) {
	// Reject the key unless it names something inside the root
	fullPath, err := b.validatePath(path)
	if err != nil {
		return nil, fmt.Errorf("invalid path: %w", err)
	}

	data, err := os.ReadFile(fullPath)
	// os.ReadFile returns the data read so far alongside an error — count
	// bytes read even on mid-read failure, for parity with the cloud
	// backends' partial-transfer accounting.
	if len(data) > 0 {
		metrics.Get().IncStorageReadBytes(int64(len(data)))
	}
	if err != nil {
		if os.IsNotExist(err) {
			metrics.Get().IncStorageErrors()
			// Wraps ErrObjectNotFound so a caller can classify with
			// errors.Is instead of a second round trip. The message is
			// byte-for-byte what it was.
			return nil, fmt.Errorf("%w: %s", ErrObjectNotFound, path)
		}
		metrics.Get().IncStorageErrors()
		return nil, fmt.Errorf("failed to read file: %w", err)
	}

	// Record metrics
	metrics.Get().IncStorageReads()

	return data, nil
}

// ReadTo reads data from the specified path and writes it to the writer
func (b *LocalBackend) ReadTo(ctx context.Context, path string, writer io.Writer) error {
	// Reject the key unless it names something inside the root
	fullPath, err := b.validatePath(path)
	if err != nil {
		return fmt.Errorf("invalid path: %w", err)
	}

	file, err := os.Open(fullPath)
	if err != nil {
		metrics.Get().IncStorageErrors()
		if os.IsNotExist(err) {
			return fmt.Errorf("%w: %s", ErrObjectNotFound, path)
		}
		return fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	bytesRead, err := io.Copy(writer, file)
	// Count bytes delivered to the writer even when the copy fails mid-stream
	// (parity with the S3/Azure backends, where partial transfers are real
	// network egress).
	if bytesRead > 0 {
		metrics.Get().IncStorageReadBytes(bytesRead)
	}
	if err != nil {
		// The writer may be a network connection (HTTP response stream): a
		// client disconnect fails the copy with EPIPE/connection-reset, which
		// is not a storage failure — recordStorageError filters those.
		recordStorageError(ctx, err)
		return fmt.Errorf("failed to copy file data: %w", err)
	}

	// Record metrics
	metrics.Get().IncStorageReads()

	return nil
}

// ReadToAt reads the committed file at path starting at the given byte offset
// and writes to writer. offset=0 starts at the beginning.
func (b *LocalBackend) ReadToAt(ctx context.Context, path string, writer io.Writer, offset int64) error {
	fullPath, err := b.validatePath(path)
	if err != nil {
		return fmt.Errorf("invalid path: %w", err)
	}
	if offset < 0 {
		return fmt.Errorf("negative offset: %d", offset)
	}

	file, err := os.Open(fullPath)
	if err != nil {
		metrics.Get().IncStorageErrors()
		if os.IsNotExist(err) {
			return fmt.Errorf("%w: %s", ErrObjectNotFound, path)
		}
		return fmt.Errorf("failed to open file: %w", err)
	}
	defer file.Close()

	if offset > 0 {
		if _, err := file.Seek(offset, io.SeekStart); err != nil {
			return fmt.Errorf("seek to offset %d: %w", offset, err)
		}
	}

	bytesRead, err := io.Copy(writer, file)
	// Count bytes delivered to the writer even when the copy fails mid-stream
	// (parity with the S3/Azure backends, where partial transfers are real
	// network egress).
	if bytesRead > 0 {
		metrics.Get().IncStorageReadBytes(bytesRead)
	}
	if err != nil {
		// The writer may be a network connection (HTTP response stream): a
		// client disconnect fails the copy with EPIPE/connection-reset, which
		// is not a storage failure — recordStorageError filters those.
		recordStorageError(ctx, err)
		return fmt.Errorf("failed to copy file data: %w", err)
	}

	metrics.Get().IncStorageReads()
	return nil
}

// StatFile returns the byte size of the committed file at path, or -1 if it
// does not exist.
// Returns a non-nil error only for unexpected failures.
//
// Staged partials are exposed by StagingInspector.StagedSize; they are not
// committed objects and must not be reported as present files.
func (b *LocalBackend) StatFile(ctx context.Context, path string) (int64, error) {
	fullPath, err := b.validatePath(path)
	if err != nil {
		return -1, fmt.Errorf("invalid path: %w", err)
	}
	info, err := os.Stat(fullPath)
	if os.IsNotExist(err) {
		return -1, nil
	}
	if err != nil {
		return -1, fmt.Errorf("stat %s: %w", path, err)
	}
	return info.Size(), nil
}

// AppendReader appends bytes from reader to the ".part" staging file at path.
// When all bytes have been appended (the transfer is complete), the caller
// must call WriteReader (or the coordinator renames the file externally).
//
// This satisfies AppendingBackend, which the puller type-asserts before calling.
func (b *LocalBackend) AppendReader(ctx context.Context, path string, reader io.Reader, appendSize int64) (retErr error) {
	fullPath, err := b.validatePath(path)
	if err != nil {
		return fmt.Errorf("invalid path: %w", err)
	}

	// Recorded past validation (#2055): a missing .part is the caller's stale
	// offset, and a copy error that did not come from the .part is the
	// body's (a resumed peer fetch), the caller's too. Any other failure to
	// open the .part is the disk's.
	attempt := b.writes.begin(context.Background(), false)
	defer func() { attempt.done(retErr) }()

	stagingPath := partPath(fullPath)
	file, err := os.OpenFile(stagingPath, os.O_WRONLY|os.O_APPEND, 0600)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			attempt.blameCaller()
		}
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to open staging file for append: %w", err)
	}
	// Close exactly once on every path, including a failed copy. Closing
	// before promotion also makes close errors visible to the caller.
	written, copyErr := io.Copy(file, reader)
	if copyErr != nil && !diskError(copyErr, stagingPath) {
		attempt.blameCaller()
	}
	promote := copyErr == nil && written == appendSize
	var syncErr error
	if promote {
		// fsync is per inode, so this also covers the bytes earlier
		// WriteReader/AppendReader calls wrote through other descriptors.
		// Appends that do not promote are resumable staging, not data, and
		// are not synced.
		syncErr = syncFileFn(file)
	}
	closeErr := file.Close()
	if copyErr != nil {
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to append file data: %w", copyErr)
	}
	if syncErr != nil {
		// Removed for the reason WriteReader removes it on a failed fsync.
		os.Remove(stagingPath)
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to sync staging file: %w", syncErr)
	}
	if closeErr != nil {
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to close staging file: %w", closeErr)
	}

	// Promote only after a successful copy, sync and close, then make the
	// name durable.
	if promote {
		existed := keyExists(fullPath)
		if err := os.Rename(stagingPath, fullPath); err != nil {
			metrics.Get().IncStorageErrors()
			return fmt.Errorf("failed to promote staging file after append: %w", err)
		}
		if err := b.syncDir(filepath.Dir(fullPath)); err != nil {
			b.unpublish(fullPath, existed, err)
			metrics.Get().IncStorageErrors()
			return err
		}
	}

	metrics.Get().IncStorageWrites()
	metrics.Get().IncStorageWriteBytes(written)
	return nil
}

// List lists all objects with the given prefix
func (b *LocalBackend) List(ctx context.Context, prefix string) ([]string, error) {
	return b.list(ctx, prefix, "", nil)
}

// ListWithOddities is List that also reports, among entries whose name ends in
// suffix, every one a glob reader may treat differently from List: one List drops
// (a dot-prefixed name, a key ValidateKey refuses), a symlink of any kind, and a
// directory or other non-regular file. The keys are exactly List's. The arcx router
// uses it to refuse a read whose file set it cannot match to DuckDB's glob.
func (b *LocalBackend) ListWithOddities(ctx context.Context, prefix, suffix string) (keys, odd []string, err error) {
	keys, err = b.list(ctx, prefix, suffix, func(rel string) { odd = append(odd, rel) })
	return keys, odd, err
}

// list is List's walk. With report set it also reports the entries
// ListWithOddities documents; it never changes what is listed.
func (b *LocalBackend) list(ctx context.Context, prefix, suffix string, report func(rel string)) ([]string, error) {
	// Reject the prefix unless it names something inside the root
	searchPath, err := b.validateListPath(prefix)
	if err != nil {
		return nil, fmt.Errorf("invalid prefix: %w", err)
	}
	var results []string

	// Use filepath.WalkDir to recursively list files. WalkDir passes an
	// fs.DirEntry (from the directory read) instead of an os.FileInfo, so it
	// avoids an lstat(2) per entry — this path only needs the name and
	// is-dir bit, both available on DirEntry, so no per-entry Info() call.
	err = filepath.WalkDir(searchPath, func(path string, d os.DirEntry, err error) error {
		// Respect context cancellation (important for large directory trees)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if onLocalListingEntry != nil {
			onLocalListingEntry(path)
		}

		if err != nil {
			// Skip directories that don't exist
			if os.IsNotExist(err) {
				return vanishedDuringListing(ctx, path, searchPath)
			}
			return err
		}

		// A symlink is reported whatever its name: a symlinked DIRECTORY (WalkDir does
		// not follow it, a glob's `*` component does) can hold matching files.
		if report != nil && path != searchPath && d.Type()&os.ModeSymlink != 0 {
			report(b.relSlash(path))
		}
		odd := report != nil && strings.HasSuffix(d.Name(), suffix) && path != searchPath &&
			d.Type()&os.ModeSymlink == 0
		// Skip directories
		if d.IsDir() {
			if odd {
				report(b.relSlash(path))
			}
			return nil
		}

		// Get relative path from base
		relPath, err := filepath.Rel(b.basePath, path)
		if err != nil {
			return err
		}

		relPath = filepath.ToSlash(relPath)
		// A listing never returns a key this backend would refuse (#743), and
		// since #744 that includes write-staging partials: they are not
		// objects, and returning one gave every List-then-Read caller a key
		// that fails. StagingInspector.ListStaged is how an abandoned partial
		// is found, and ListUnusable is how everything else dropped here is
		// found (#756).
		if omittedFromListing(d.Name(), relPath) != nil {
			if odd {
				report(relPath)
			}
			return nil
		}
		if odd && !d.Type().IsRegular() {
			// A device, pipe or socket named like a data file.
			report(relPath)
		}

		results = append(results, relPath)
		return nil
	})

	if err != nil {
		// If the directory doesn't exist, return empty list
		if os.IsNotExist(err) {
			return []string{}, nil
		}
		return nil, fmt.Errorf("failed to list files: %w", err)
	}

	return results, nil
}

// relSlash is path relative to the root in slash form, or path itself if that fails.
func (b *LocalBackend) relSlash(path string) string {
	rel, err := filepath.Rel(b.basePath, path)
	if err != nil {
		return path
	}
	return filepath.ToSlash(rel)
}

// Delete deletes the object at the specified path
func (b *LocalBackend) Delete(ctx context.Context, path string) error {
	// Reject the key unless it names something inside the root
	fullPath, err := b.validatePath(path)
	if err != nil {
		return fmt.Errorf("invalid path: %w", err)
	}

	// Remove the key's staged partial alongside it. Deleting an object should
	// not leave its half-written staging file behind, and since #744 that file
	// is invisible to List, so nothing else would ever find it. Best-effort:
	// the object is what the caller asked about.
	_ = os.Remove(partPath(fullPath))

	if err := os.Remove(fullPath); err != nil {
		if os.IsNotExist(err) {
			return nil // Already deleted, not an error
		}
		return fmt.Errorf("failed to delete file: %w", err)
	}

	b.logger.Debug().
		Str("path", path).
		Msg("Deleted file")

	return nil
}

// Exists checks if an object exists at the specified path
func (b *LocalBackend) Exists(ctx context.Context, path string) (bool, error) {
	// Reject the key unless it names something inside the root
	fullPath, err := b.validatePath(path)
	if err != nil {
		return false, fmt.Errorf("invalid path: %w", err)
	}

	_, err = os.Stat(fullPath)
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("failed to check file existence: %w", err)
	}

	return true, nil
}

// Close closes any resources held by the backend (no-op for local storage)
func (b *LocalBackend) Close() error {
	return nil
}

// GetBasePath returns the base path for the local storage
func (b *LocalBackend) GetBasePath() string {
	return b.basePath
}

// Type returns the storage type identifier
func (b *LocalBackend) Type() string {
	return "local"
}

// ConfigJSON returns the configuration as JSON for subprocess recreation
func (b *LocalBackend) ConfigJSON() string {
	config := map[string]string{"base_path": b.basePath}
	data, _ := json.Marshal(config)
	return string(data)
}

// ListDirectories lists immediate subdirectories at a prefix.
// Implements the DirectoryLister interface.
func (b *LocalBackend) ListDirectories(ctx context.Context, prefix string) ([]string, error) {
	dirs, _, err := b.ListLevel(ctx, prefix)
	return dirs, err
}

var _ LevelLister = (*LocalBackend)(nil)

// ListLevel implements LevelLister: one directory read, returning the
// directories directly under prefix and the files directly in it.
func (b *LocalBackend) ListLevel(ctx context.Context, prefix string) ([]string, []string, error) {
	// Reject the prefix unless it names something inside the root
	searchPath, err := b.validateListPath(prefix)
	if err != nil {
		return nil, nil, fmt.Errorf("invalid prefix: %w", err)
	}

	entries, err := os.ReadDir(searchPath)
	if err != nil {
		if os.IsNotExist(err) {
			return []string{}, nil, nil
		}
		return nil, nil, fmt.Errorf("failed to read directory: %w", err)
	}

	var dirs, files []string
	for _, entry := range entries {
		// Callers join this name into a key, so a name the contract would
		// refuse produces an unusable key. Same rule as List (#743), and
		// the same function, so the listings cannot drift apart about
		// what they drop (#756). A name here is one segment, so it is
		// both the base name and the relative path.
		if omittedFromListing(entry.Name(), entry.Name()) != nil {
			continue
		}
		if entry.IsDir() {
			dirs = append(dirs, entry.Name())
		} else {
			files = append(files, entry.Name())
		}
	}

	return dirs, files, nil
}

// DeleteBatch deletes multiple objects at the specified paths.
// Implements the BatchDeleter interface.
func (b *LocalBackend) DeleteBatch(ctx context.Context, paths []string) error {
	var errs []error
	for _, path := range paths {
		if err := b.Delete(ctx, path); err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", path, err))
			b.logger.Error().Err(err).Str("path", path).Msg("Failed to delete file in batch")
		}
	}
	return errors.Join(errs...)
}

// RemoveDirectory removes an empty directory.
// Implements the DirectoryRemover interface.
func (b *LocalBackend) RemoveDirectory(ctx context.Context, path string) error {
	fullPath, err := b.validatePath(path)
	if err != nil {
		return fmt.Errorf("invalid path: %w", err)
	}

	// os.Remove only removes empty directories
	if err := os.Remove(fullPath); err != nil {
		if os.IsNotExist(err) {
			return nil // Already removed, not an error
		}
		return fmt.Errorf("failed to remove directory: %w", err)
	}

	// Invalidate from directory cache
	b.dirMu.Lock()
	delete(b.dirCache, fullPath)
	b.dirGen++
	b.dirMu.Unlock()

	b.logger.Debug().
		Str("path", path).
		Msg("Removed directory")

	return nil
}

// ListObjects lists objects with their metadata at a prefix.
// Implements the ObjectLister interface.
func (b *LocalBackend) ListObjects(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	// Reject the prefix unless it names something inside the root
	searchPath, err := b.validateListPath(prefix)
	if err != nil {
		return nil, fmt.Errorf("invalid prefix: %w", err)
	}

	var results []ObjectInfo

	// Use filepath.WalkDir: it avoids an lstat(2) per entry by passing an
	// fs.DirEntry. This path needs per-file size/mod-time, but only for files
	// we keep — so we skip dirs and hidden files first (name + is-dir come from
	// the DirEntry with no stat) and call d.Info() only on the surviving files.
	// Net: no stat on directories or hidden files, one stat per kept file.
	err = filepath.WalkDir(searchPath, func(path string, d os.DirEntry, err error) error {
		// Respect context cancellation (important for large directory trees)
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if onLocalListingEntry != nil {
			onLocalListingEntry(path)
		}

		if err != nil {
			if os.IsNotExist(err) {
				return vanishedDuringListing(ctx, path, searchPath)
			}
			return err
		}

		// Skip directories
		if d.IsDir() {
			return nil
		}

		// Get relative path from base
		relPath, err := filepath.Rel(b.basePath, path)
		if err != nil {
			return err
		}
		relPath = filepath.ToSlash(relPath)
		// See List: a listing never returns a key this backend would refuse,
		// which since #744 includes write-staging partials.
		if omittedFromListing(d.Name(), relPath) != nil {
			return nil
		}

		// Metadata (size, mod-time) is not on DirEntry — stat the kept file.
		info, err := d.Info()
		if err != nil {
			// Race: the file was removed between the dir read and Info().
			// Skip it rather than failing the whole listing.
			if os.IsNotExist(err) {
				return vanishedDuringListing(ctx, path, searchPath)
			}
			return err
		}

		results = append(results, ObjectInfo{
			Path:         relPath,
			Size:         info.Size(),
			LastModified: info.ModTime(),
		})
		return nil
	})

	if err != nil {
		if os.IsNotExist(err) {
			return []ObjectInfo{}, nil
		}
		return nil, fmt.Errorf("failed to list objects: %w", err)
	}

	return results, nil
}

// errPrefixProbeHit is the sentinel HasObjectsUnderPrefix returns from its walk
// callback to stop filepath.WalkDir at the first listable file. Never returned
// to callers.
var errPrefixProbeHit = errors.New("storage: prefix probe found a listable object")

// HasObjectsUnderPrefix implements PrefixProber: it walks the directory the
// prefix names and stops at the first file ListObjects would return. A prefix
// whose directory does not exist is false with a nil error; a directory
// holding only entries a listing hides (dot-prefixed names, keys the contract
// refuses, staging partials) is false too, because omittedFromListing is the
// one rule both share.
func (b *LocalBackend) HasObjectsUnderPrefix(ctx context.Context, prefix string) (bool, error) {
	searchPath, err := b.validateListPath(prefix)
	if err != nil {
		return false, fmt.Errorf("invalid prefix: %w", err)
	}
	err = filepath.WalkDir(searchPath, func(path string, d os.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		if d.IsDir() {
			return nil
		}
		relPath, err := filepath.Rel(b.basePath, path)
		if err != nil {
			return err
		}
		if omittedFromListing(d.Name(), filepath.ToSlash(relPath)) != nil {
			return nil
		}
		return errPrefixProbeHit
	})
	if errors.Is(err, errPrefixProbeHit) {
		return true, nil
	}
	if err != nil {
		if os.IsNotExist(err) {
			return false, nil
		}
		return false, fmt.Errorf("failed to probe prefix: %w", err)
	}
	return false, nil
}

// errHiddenName marks an entry a listing skips because its name is
// dot-prefixed. Not an ErrInvalidPath: the key contract accepts leading dots
// (ValidateKeySegment does so deliberately), so this is a listing convention
// rather than a property of the key.
var errHiddenName = errors.New("storage: name is dot-prefixed")

// omittedFromListing reports why a walked file is NOT returned by List and
// ListObjects, or nil when it is returned.
//
// List, ListObjects, ListDirectories and ListUnusable all consult this one
// function, so a listing and the enumeration of what that listing hid cannot
// disagree about which entries were dropped. Deriving the hidden set from ValidateKey instead
// would miss everything skipped for another reason, and would drift again the
// next time a listing grows a filter (#756).
func omittedFromListing(base, relPath string) error {
	// Dot-prefixed names cover Arc's own in-flight ".arc-*.tmp" writes and OS
	// debris such as .DS_Store. Note it also covers dot-prefixed DATA files,
	// which the key contract accepts, which is why this is part of the
	// definition rather than a special case of it.
	if strings.HasPrefix(base, ".") {
		return errHiddenName
	}
	return ValidateKey(relPath)
}

// isInFlightWrite reports whether base is a temp file an in-progress Write owns.
// Write creates these with os.CreateTemp(dir, ".arc-*.tmp"), so that is the
// pattern, not the ".tmp.*" spelling some older comments in the tree use. They
// are not objects and must never be reported as data an operator lost.
func isInFlightWrite(base string) bool {
	return strings.HasPrefix(base, ".arc-") && strings.HasSuffix(base, ".tmp")
}

// PartSuffix is appended to build the staging file a local write lands in
// before being renamed into place. Exported so validators that bound a key's
// length can leave headroom for it (#743).
const PartSuffix = ".part"

// ErrInvalidPath marks a key that names nothing inside the backend root. It is
// permanent: retrying with the same key can never succeed, so callers driving
// cleanup or reconciliation loops should quarantine the entry rather than
// treat it as the transient I/O failure a bare error would look like.
var ErrInvalidPath = errors.New("storage: invalid path")

// storagePathSeparator is what joins the root to a storage key. Keys are
// "/"-separated by contract on every backend; this is the on-disk separator.
const storagePathSeparator = string(filepath.Separator)

// MaxKeyLen bounds a storage key. 1024 bytes is the S3 object-key limit, which
// is the tightest of the three backends at whole-key granularity.
const MaxKeyLen = 1024

// MaxKeySegmentLen bounds one "/"-separated component. 255 bytes is the POSIX
// filename limit, so a longer segment cannot be stored locally at all and a key
// carrying one is refused with a message instead of ENAMETOOLONG from the
// syscall.
const MaxKeySegmentLen = 255

// MaxUsableKeyLen and MaxUsableKeySegmentLen are what ValidateKey actually
// enforces. They are the raw limits minus PartSuffix, because LocalBackend
// appends it to build the staging file a write lands in, so a key at the raw
// limit passes validation and then fails the write with ENAMETOOLONG (#744).
//
// Exported because callers that BUILD a key have to bound it by the same
// number. Computing MaxKeySegmentLen themselves is the mistake: it leaves a
// five-byte window in which the caller believes the name fits and every write
// of it is refused. GenerateManifestPath had exactly that window.
const (
	MaxUsableKeyLen        = MaxKeyLen - len(PartSuffix)
	MaxUsableKeySegmentLen = MaxKeySegmentLen - len(PartSuffix)
)

// LongestBackupKeySuffix is the longest key a backup appends under a
// destination's own object-key prefix: a generated backup ID plus the longest
// FIXED file name a backup writes, "manifest-files.json" — the file sidecar.
//
// It lives here, beside the limit it is subtracted from, for the reason
// MaxUsableKeyLen is exported at all: a caller that BUILDS keys under a
// configured prefix has to bound the prefix by the same arithmetic, and
// computing it independently is how a five-byte window opens. ValidateObjectPrefix
// bounds a prefix on its own; object-store backends also validate the complete
// prefixed name in prefixObjectKey so the combined length stays within this
// limit (#1121).
const LongestBackupKeySuffix = len("backup-20060102-150405-12345678/manifest-files.json")

// MaxBackupTargetPrefixLen is the longest object-key prefix a backup
// destination may carry: past it, the backup's own manifest and file sidecar
// cannot be stored at all, and the operator-facing "max_source_key_bytes"
// figure goes negative.
//
// Derived, not chosen. At 1019 usable key bytes it is 968, which no real
// prefix approaches; the value is in the failure being a refusal that names
// the prefix rather than a feature that silently disappears.
const MaxBackupTargetPrefixLen = MaxUsableKeyLen - LongestBackupKeySuffix

// CheckBackupTargetPrefix reports whether a backup destination's object-key
// prefix leaves room for the keys a backup writes under it. key is the
// operator-facing configuration key, so the refusal names the line to edit.
func CheckBackupTargetPrefix(key, prefix string) error {
	if len(prefix) <= MaxBackupTargetPrefixLen {
		return nil
	}
	return fmt.Errorf(
		"%s is %d bytes, over the %d-byte maximum: a backup writes keys of up to %d bytes under the prefix, so the %d-byte object name limit would reject the backup own manifest and file sidecar",
		key, len(prefix), MaxBackupTargetPrefixLen, LongestBackupKeySuffix, MaxUsableKeyLen)
}

// ValidateKey reports whether key names exactly one object.
//
// This is the contract every Backend implementation enforces, and it exists so
// the mapping from key to stored object is INJECTIVE: two different keys must
// never name one object. Non-injective mappings are what produced #574 (source
// paths), #737 (spoke IDs) and #741 (the local ".."-to-"_" fold), each closed
// by teaching one caller to behave and each leaving the next caller to
// rediscover it.
//
// Rejected, and why each is two spellings of one location rather than mere
// tidiness:
//
//   - "" and a trailing "/". "coll" and "coll/" resolve to one file on local
//     storage, and on S3 a trailing slash is a distinct "directory marker"
//     object, so the two backends disagree about which it even is. Use
//     ValidateListPrefix for list prefixes, which is where those spellings are
//     legitimate.
//   - A leading "/". MinIO strips it, so "/a/x" and "a/x" are one object there,
//     while S3 and Azure keep them distinct. Same key, three outcomes.
//   - "." and ".." segments, and an empty interior segment ("a//b"). MinIO
//     refuses all three with a 400; Azure stores them literally; local resolved
//     them by folding until #741.
//   - A backslash. On Azure "a\b" and "a/b" are ONE blob, verified against
//     Azurite, so this is a live collision rather than a Windows-separator
//     precaution.
//   - NUL bytes, and lengths past MaxKeyLen or MaxKeySegmentLen.
//
// Deliberately ACCEPTED: segments that merely contain dots, such as "..foo" or
// "a..b". They name one object on every backend. The old local fold collapsed
// "..foo" onto "_foo", which was the same collision one level down.
//
// One pass, no allocation, no strings.Split.
func ValidateKey(key string) error {
	if key == "" {
		return fmt.Errorf("%w: key is empty", ErrInvalidPath)
	}
	if key[len(key)-1] == '/' {
		return fmt.Errorf("%w: key ends in a separator, which names the same object as the key without it", ErrInvalidPath)
	}
	// PartSuffix is reserved because LocalBackend stages every write at
	// key+PartSuffix. Without this the staging file of key "x" IS the
	// committed object "x.part", and the two destroy each other: opening
	// staging with O_TRUNC wipes a committed object whose write already
	// returned success, and AppendReader's promote renames it over a third
	// key (#744). Callers that legitimately need the staged partial use
	// StagingInspector rather than spelling the suffix themselves.
	//
	// Reserved in the shared contract rather than only in LocalBackend so a
	// key remains portable between backends, which is the property #743
	// established.
	if strings.HasSuffix(key, PartSuffix) {
		return fmt.Errorf("%w: key ends in %s, which is reserved for write staging", ErrInvalidPath, PartSuffix)
	}
	return validateKeyBody(key)
}

// ValidateListPrefix reports whether prefix is usable to enumerate keys.
//
// Looser than ValidateKey in exactly three ways, all of which callers rely on:
// "" means "everything"; a single trailing "/" scopes to a directory
// ("databases/", database+"/"); and PartSuffix is not reserved here. None of
// the three can name an object, so none threatens injectivity.
//
// The PartSuffix relaxation is required rather than incidental: a prefix is a
// string prefix on S3, so refusing one that happens to end in ".part" would
// make the staged partials #744 reserved that suffix for unlistable, which is
// the opposite of the point. TestListPrefixIsLooserThanKeyOnlyWhereDocumented
// pins this list against the two functions.
//
// Note the backends disagree about what a prefix means, and this does not
// change that: on S3 it is a true string prefix, so "default/cp" is meaningful,
// while on local it selects a directory to walk.
func ValidateListPrefix(prefix string) error {
	if prefix == "" {
		return nil
	}
	if prefix == "/" {
		return fmt.Errorf("%w: root separator is not a relative prefix; use an empty prefix for everything", ErrInvalidPath)
	}
	if prefix[len(prefix)-1] == '/' {
		prefix = prefix[:len(prefix)-1]
	}
	return validateKeyBody(prefix)
}

// validateKeyBody holds the rules common to keys and list prefixes. Callers
// have already dealt with emptiness and any trailing separator.
func validateKeyBody(p string) error {
	// The bounds subtract PartSuffix because LocalBackend appends it to build
	// the staging file. A key at exactly the limit passes the contract and
	// then fails the write with ENAMETOOLONG, which is the same
	// blessed-but-unstorable shape the manifest half of #744 fixes.
	if len(p) > MaxUsableKeyLen {
		return fmt.Errorf("%w: key is %d bytes, over the %d-byte limit", ErrInvalidPath, len(p), MaxUsableKeyLen)
	}
	if p[0] == '/' {
		return fmt.Errorf("%w: path must be relative to the backend root", ErrInvalidPath)
	}
	start := 0
	for i := 0; i <= len(p); i++ {
		if i < len(p) {
			c := p[i]
			if c == 0 {
				return fmt.Errorf("%w: contains a NUL byte", ErrInvalidPath)
			}
			if c == '\\' {
				return fmt.Errorf("%w: path contains a backslash, which Azure treats as a separator", ErrInvalidPath)
			}
			if c != '/' {
				continue
			}
		}
		if err := checkSegment(p[start:i]); err != nil {
			return err
		}
		start = i + 1
	}
	return nil
}

// checkSegment holds the per-component rules shared by validateKeyBody and
// ValidateKeySegment. Separator and NUL scanning stays in the callers: the
// whole-key walk already has the bytes in hand, and ValidateKeySegment has to
// reject a separator outright rather than split on it.
func checkSegment(seg string) error {
	switch seg {
	case "":
		return fmt.Errorf("%w: contains an empty segment", ErrInvalidPath)
	case ".":
		return fmt.Errorf("%w: contains a single-dot segment", ErrInvalidPath)
	case "..":
		return fmt.Errorf("%w: contains a double-dot segment", ErrInvalidPath)
	}
	if len(seg) > MaxUsableKeySegmentLen {
		return fmt.Errorf("%w: has a %d-byte segment, over the %d-byte limit", ErrInvalidPath, len(seg), MaxUsableKeySegmentLen)
	}
	return nil
}

// ValidateKeySegment reports whether seg is usable as ONE "/"-separated
// component of a storage key.
//
// This is the same rule ValidateKey applies to each component of a whole key,
// exported because several callers hold a single name (a database, a
// measurement, an edge-sync spoke ID) rather than a key, and need to know it
// will survive being joined into one. Its absence is why there were five
// spellings of "is this name safe" (#746): every caller that needed a segment
// rule and found none in this package wrote its own, and they disagreed.
//
// A segment may not contain a separator at all, which is the part callers
// most often get wrong: validating database+"/"+measurement as a KEY accepts a
// measurement of "a/b" and silently reads from a different directory.
//
// Note this is the STORAGE rule, not a name-format rule. It deliberately
// accepts leading dots (".hidden"), because Arc's own storage root holds
// dot-prefixed entries and because a create-time name rule is not a property
// of the storage layer. Callers that additionally want to hide dot-prefixed
// names apply that on top; see api.isSafeStoragePathSegment.
func ValidateKeySegment(seg string) error {
	for i := 0; i < len(seg); i++ {
		switch seg[i] {
		case 0:
			return fmt.Errorf("%w: segment contains a NUL byte", ErrInvalidPath)
		case '\\':
			return fmt.Errorf("%w: segment contains a backslash, which Azure treats as a separator", ErrInvalidPath)
		case '/':
			return fmt.Errorf("%w: segment contains a separator, so it names more than one path component", ErrInvalidPath)
		}
	}
	return checkSegment(seg)
}

// globMetacharacters are the pattern operators DuckDB's read_parquet applies to
// a path. See ValidateGlobSafe.
const globMetacharacters = `*?[]{}`

// ValidateGlobSafe reports whether s can be interpolated into a DuckDB path
// without changing which files that path names.
//
// Apply it at the SINK, next to the read_parquet interpolation, not in the
// location builder: the same key handed to iceberg-go's FileIO or to os.Open is
// read literally and needs no such rule.
//
// This is deliberately NOT part of the key contract, and the distinction is the
// whole point of #746. ValidateKey guarantees INJECTIVITY: one key names one
// object, which is what a write needs. The read path needs strictly more,
// because its argument is a PATTERN, not a key. "cpu*" names exactly one object
// to Write and every measurement starting with "cpu" to read_parquet.
//
// Reachable rather than theoretical: validateSpokeID (internal/edgesync/
// receive.go) has no character allowlist, and a spoke ID becomes the first path
// segment of everything that spoke writes into the hub's storage root.
func ValidateGlobSafe(s string) error {
	if i := strings.IndexAny(s, globMetacharacters); i >= 0 {
		return fmt.Errorf("%w: contains the glob metacharacter %U, which would match more than one path", ErrInvalidPath, rune(s[i]))
	}
	return nil
}

// stagedPath resolves the staging location for a key. Separate from
// validatePath because the staging suffix is reserved, so the staging path is
// deliberately not a valid key and cannot be reached through the normal
// methods.
func (b *LocalBackend) stagedPath(key string) (string, error) {
	// Validated WITHOUT the reserved-suffix rule. A partial left by an older
	// version can belong to a key that the contract now refuses, such as the
	// staging file of the once-legal key "x.part". Refusing to address it
	// would leave it hidden from List and unreclaimable forever, which is the
	// opposite of the point (#744).
	if key == "" {
		return "", fmt.Errorf("%w: key is empty", ErrInvalidPath)
	}
	if key[len(key)-1] == '/' {
		return "", fmt.Errorf("%w: key ends in a separator", ErrInvalidPath)
	}
	if err := validateKeyBody(key); err != nil {
		return "", err
	}
	return partPath(b.pathPrefix + key), nil
}

// StagedSize implements StagingInspector.
func (b *LocalBackend) StagedSize(ctx context.Context, key string) (int64, error) {
	staged, err := b.stagedPath(key)
	if err != nil {
		return 0, err
	}
	info, err := os.Stat(staged)
	if os.IsNotExist(err) {
		return -1, nil
	}
	if err != nil {
		metrics.Get().IncStorageErrors()
		return 0, fmt.Errorf("failed to stat staged file: %w", err)
	}
	return info.Size(), nil
}

// ReadStaged implements StagingInspector.
func (b *LocalBackend) ReadStaged(ctx context.Context, key string, writer io.Writer) error {
	staged, err := b.stagedPath(key)
	if err != nil {
		return err
	}
	file, err := os.Open(staged)
	if err != nil {
		metrics.Get().IncStorageErrors()
		if os.IsNotExist(err) {
			return fmt.Errorf("%w: %s", ErrObjectNotFound, key)
		}
		return fmt.Errorf("failed to open staged file: %w", err)
	}
	defer file.Close()
	if _, err := io.Copy(writer, file); err != nil {
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to read staged file: %w", err)
	}
	metrics.Get().IncStorageReads()
	return nil
}

// DeleteStaged implements StagingInspector.
func (b *LocalBackend) DeleteStaged(ctx context.Context, key string) error {
	staged, err := b.stagedPath(key)
	if err != nil {
		return err
	}
	if err := os.Remove(staged); err != nil && !os.IsNotExist(err) {
		metrics.Get().IncStorageErrors()
		return fmt.Errorf("failed to delete staged file: %w", err)
	}
	return nil
}

// ListUnusable implements UnusableLister.
//
// It walks the same tree ListObjects walks and returns exactly what ListObjects
// drops, so the two partition the store between them. On local these entries
// are real files holding real rows: the query path still serves them because
// read_parquet globs the filesystem, but no Backend method can address one and
// no listing names one, so a backup omits them and reports success (#756).
func (b *LocalBackend) ListUnusable(ctx context.Context, prefix string) ([]UnusableObject, error) {
	searchPath, err := b.validateListPath(prefix)
	if err != nil {
		return nil, fmt.Errorf("invalid prefix: %w", err)
	}

	var results []UnusableObject

	err = filepath.WalkDir(searchPath, func(path string, d os.DirEntry, err error) error {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		// Directories are not objects. Skipping them also keeps Path from ever
		// being "" or ".", which for the root would name the data directory.
		if d.IsDir() {
			return nil
		}

		relPath, err := filepath.Rel(b.basePath, path)
		if err != nil {
			return err
		}
		relPath = filepath.ToSlash(relPath)

		reason := omittedFromListing(d.Name(), relPath)
		if reason == nil {
			return nil // ListObjects returns it; not our business
		}
		// A write in progress owns this file and will rename it away.
		if isInFlightWrite(d.Name()) {
			return nil
		}
		// A staging path for an addressable key, which is where WriteReader
		// parks bytes until the final rename. Excluded, and the test is the
		// base KEY rather than whether a file currently sits at it: an
		// in-flight compaction output and an abandoned partial both have no
		// committed base yet, and reporting either as data an operator lost
		// would be a permanent false alarm attached to advice ("rename it")
		// that would publish a truncated Parquet as a committed object.
		//
		// The directory case is the exception. If the base name is occupied by
		// a directory then no write to that key can ever stage here, so this is
		// not a partial at all: it is a committed object that merely looks like
		// one, and it is reported.
		//
		// Everything else with the suffix IS reported, because the base is not
		// a key any write could use: "x.part.part" (base still ends in the
		// reserved suffix) and ".part" alone (base is a directory prefix).
		//
		// The trade-off, stated plainly: a committed object written before #744
		// reserved the suffix, whose real name is "X.part" for some valid key
		// X, is indistinguishable from a partial for X and is excluded here.
		// That is deliberate. The alternative reports every in-progress
		// compaction output as data an operator lost, on every backup, forever,
		// which is both a constant false alarm and dangerous advice. Such an
		// object is the staging namespace collision #744 exists to prevent, and
		// it is reachable through StagingInspector. ListStaged reports staged
		// partials only when DeleteStaged accepts their stripped key (#772);
		// database-drop and edge-sync reclaim loops consume that list. Partials
		// with rejected keys are reported here.
		if committed, ok := strings.CutSuffix(relPath, PartSuffix); ok && ValidateKey(committed) == nil {
			if fi, statErr := os.Stat(b.pathPrefix + committed); statErr != nil || !fi.IsDir() {
				return nil
			}
		}

		info, err := d.Info()
		if err != nil {
			if os.IsNotExist(err) {
				return nil
			}
			return err
		}
		results = append(results, UnusableObject{
			Path:         relPath,
			Size:         info.Size(),
			LastModified: info.ModTime(),
			Err:          reason,
		})
		return nil
	})
	if err != nil {
		if os.IsNotExist(err) {
			return []UnusableObject{}, nil
		}
		return nil, fmt.Errorf("failed to list unusable objects: %w", err)
	}
	return results, nil
}

// ListStaged implements StagingInspector.
//
// Staged partials are filtered out of List and ListObjects, so this is the way
// to find an abandoned one. Without it a spoke that keeps abandoning transfers
// would fill the disk with files nothing could see. Every key it returns is
// one DeleteStaged accepts; a partial whose stripped key fails that rule is
// omitted here and reported by ListUnusable instead (#772).
func (b *LocalBackend) ListStaged(ctx context.Context, prefix string) ([]ObjectInfo, error) {
	searchPath, err := b.validateListPath(prefix)
	if err != nil {
		return nil, err
	}
	var results []ObjectInfo
	err = filepath.WalkDir(searchPath, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			if os.IsNotExist(walkErr) {
				return nil
			}
			return walkErr
		}
		// Checked per entry, as List does: with an empty prefix this walks the
		// whole data root, and the sweep's shutdown hook cancels its context
		// expecting the walk to stop.
		if err := ctx.Err(); err != nil {
			return err
		}
		if d.IsDir() || !strings.HasSuffix(d.Name(), PartSuffix) {
			return nil
		}
		rel, relErr := filepath.Rel(b.basePath, path)
		if relErr != nil {
			return nil
		}
		// Reported WITHOUT the suffix: the caller addresses a partial by
		// the key it belongs to, never by the staging spelling.
		key := strings.TrimSuffix(filepath.ToSlash(rel), PartSuffix)
		// stagedPath applies the same validation DeleteStaged will apply to
		// this key. A partial whose stripped key fails it (a legacy partial
		// of a key that is illegal today) must not be reported here: nothing
		// could ever delete it, and reclaimStagedPartials would just log the
		// same refusal on every run forever. ListUnusable reports it instead.
		if _, err := b.stagedPath(key); err != nil {
			return nil
		}
		info, infoErr := d.Info()
		if infoErr != nil {
			return nil
		}
		results = append(results, ObjectInfo{
			Path:         key,
			Size:         info.Size(),
			LastModified: info.ModTime(),
		})
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("failed to list staged files: %w", err)
	}
	return results, nil
}

// validatePath resolves a storage key to its absolute location, rejecting any
// key that does not name something inside the backend root.
//
// There is no filepath.Join, Abs or Rel here, and that is safe rather than
// merely fast. The validator has already established that the key is relative,
// clean and free of ".." segments, and basePath is absolute and clean
// (NewLocalBackend applies filepath.Abs). Join's only contribution was Clean,
// on input proven not to need it; Abs re-cleaned an already absolute path; and
// Rel recomputed a containment property that concatenation now guarantees by
// construction. Dropping all three takes the hot path from ~600ns to ~100ns
// with the same single allocation, on a function that runs for every local read
// and write.
//
// The containment proof is asserted as a property test rather than paid for on
// every call: see TestValidatePathNeverEscapesRoot.
//
// Symlinks are not resolved, exactly as before. A symlink inside the root that
// points outside it escapes, and did under the previous implementation too.
func (b *LocalBackend) validatePath(key string) (string, error) {
	if err := ValidateKey(key); err != nil {
		return "", err
	}
	return b.pathPrefix + key, nil
}

// validateListPath resolves a list prefix to the directory it names.
func (b *LocalBackend) validateListPath(prefix string) (string, error) {
	if err := ValidateListPrefix(prefix); err != nil {
		return "", err
	}
	if prefix == "" {
		return b.basePath, nil
	}
	if prefix[len(prefix)-1] == '/' {
		prefix = prefix[:len(prefix)-1]
	}
	// The prefix names a directory; its database and measurement segments
	// must have their on-disk spelling on a volume that folds names, or
	// a delete or retention pass under `CPU` would act on `cpu` (#1509).
	if b.spelling.armed {
		segs := strings.SplitN(prefix, "/", 3)
		if len(segs) > 2 {
			segs = segs[:2]
		}
		if _, err := b.checkSpelling(segs); err != nil {
			return "", err
		}
	}
	return b.pathPrefix + prefix, nil
}
