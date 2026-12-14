package compaction

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// ManifestStatus represents the state of a compaction manifest
type ManifestStatus string

const (
	// ManifestStatusPending indicates the compaction is in progress
	ManifestStatusPending ManifestStatus = "pending"
)

// ManifestBasePath is the base directory for storing compaction manifests
const ManifestBasePath = "_compaction_state"

// ManifestQuarantineSuffix is appended to a manifest recovery can never act
// on: one whose contents name a storage key no backend can address (#747),
// or one whose body does not decode at all (#915). ListManifests selects on
// a ".json" suffix, so a parked manifest leaves the recovery work set and
// stops excluding its inputs from compaction, while the record of which
// output and inputs were involved (or, for an undecodable body, at least the
// path naming the tier, database and job) survives for an operator to act on.
const ManifestQuarantineSuffix = ".quarantined"

// ManifestMaxAge is the age threshold for a stale-manifest investigation warning.
// Age alone does not delete a manifest; normal recovery still validates the
// output and applies its cleanup and retry rules.
const ManifestMaxAge = 7 * 24 * time.Hour // 7 days

// ErrManifestUnparseable marks a manifest whose bytes were read but do not
// decode. It is distinct from a read failure on purpose: a read failure is
// transient and the manifest must be retained, while an undecodable body
// (typically a zero-length file left by a crash before the rename was
// durable) will never decode on any later pass.
var ErrManifestUnparseable = errors.New("compaction manifest cannot be parsed")

// Manifest tracks the state of a compaction operation for crash recovery.
// If a pod crashes after uploading the compacted file but before deleting
// source files, the manifest allows recovery to complete the deletion.
type Manifest struct {
	// Output file information
	OutputPath string `json:"output_path"` // Full storage path of compacted file
	OutputSize int64  `json:"output_size"` // Expected size of output file (for validation)

	// Input files that were compacted
	InputFiles []string `json:"input_files"`

	// Metadata
	Database      string         `json:"database"`
	Measurement   string         `json:"measurement"`
	PartitionPath string         `json:"partition_path"`
	PartitionTime time.Time      `json:"partition_time,omitempty"` // authoritative scanner timestamp for cluster registration
	Tier          string         `json:"tier"`
	Status        ManifestStatus `json:"status"`
	CreatedAt     time.Time      `json:"created_at"`
	JobID         string         `json:"job_id"`
}

// ManifestManager handles reading, writing, and recovering from compaction manifests
type ManifestManager struct {
	backend storage.Backend
	logger  zerolog.Logger
	mu      sync.Mutex

	// Cache of manifest paths to input files for quick lookup during candidate filtering
	// Key: manifest path, Value: set of input file paths
	manifestCache     map[string]map[string]struct{}
	manifestCacheMu   sync.RWMutex
	manifestCacheTime time.Time
	cacheTTL          time.Duration

	// unparseableLogged records manifest paths already reported as
	// unparseable, so a lingering bad file logs once per site rather than
	// once per measurement per pass. PendingOutputsUnder keys by bare path,
	// GetFilesInManifests by "cache:"+path; their messages differ.
	unparseableLogged sync.Map
}

// NewManifestManager creates a new manifest manager
func NewManifestManager(backend storage.Backend, logger zerolog.Logger) *ManifestManager {
	return &ManifestManager{
		backend:       backend,
		logger:        logger.With().Str("component", "manifest-manager").Logger(),
		manifestCache: make(map[string]map[string]struct{}),
		cacheTTL:      30 * time.Second,
	}
}

// GenerateManifestPath generates a unique manifest path for a compaction job.
//
// Path format: _compaction_state/{tier}/{database}/{jobID}.json
//
// The partition path is NOT repeated in the filename. jobID already embeds the
// sanitized database and the folded partition path (manager.go), and the
// database is a path segment here besides, so the old
// "{folded_partition}_{jobID}.json" carried the partition twice and the
// database three times. That pushed ordinary names past the 255-byte segment
// limit: a 30-character database with a 60-character measurement produced a
// 270-byte filename, which the storage key contract refuses, so WriteManifest
// failed and compaction for that partition failed on every cycle (#744).
//
// Nothing parses this name for recovery decisions. ListManifests filters on
// the ".json" suffix and recovery drives every decision off the unmarshalled
// body, so the format is free to change and old manifests stay discoverable.
// The one exception is manifestPathDatabase, which reads the database segment
// back out of the path for a manifest whose body cannot be decoded.
//
// The hash fallback covers the remaining tail: at the maximum permitted
// database (64) and measurement (128) lengths even the jobID alone exceeds the
// segment limit. It is deterministic, so a retry of the same job addresses the
// same manifest.
func (m *ManifestManager) GenerateManifestPath(tier, database, partitionPath, jobID string) string {
	// An empty jobID would give ".json", which LocalBackend's hidden-file
	// filter drops from List, so the manifest would be written and then never
	// discovered or deleted. The old format always had a partition prefix in
	// front; this one does not, so the guard is explicit.
	if jobID == "" {
		jobID = "unidentified-job"
	}
	name := jobID + ".json"
	// MaxUsableKeySegmentLen, not MaxKeySegmentLen: ValidateKey subtracts
	// PartSuffix from the bound, so comparing against the raw limit left names
	// of 251 to 255 bytes passing this check and then being refused by every
	// write, which is the failure #744 set out to remove.
	if len(name) > storage.MaxUsableKeySegmentLen {
		sum := sha256.Sum256([]byte(jobID))
		name = hex.EncodeToString(sum[:16]) + ".json"
	}
	return filepath.Join(ManifestBasePath, tier, database, name)
}

// WriteManifest writes a manifest to storage
func (m *ManifestManager) WriteManifest(ctx context.Context, manifest *Manifest) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	manifestPath := m.GenerateManifestPath(manifest.Tier, manifest.Database, manifest.PartitionPath, manifest.JobID)

	data, err := json.MarshalIndent(manifest, "", "  ")
	if err != nil {
		return "", fmt.Errorf("failed to marshal manifest: %w", err)
	}

	if err := m.backend.Write(ctx, manifestPath, data); err != nil {
		return "", fmt.Errorf("failed to write manifest to %s: %w", manifestPath, err)
	}

	m.logger.Debug().
		Str("path", manifestPath).
		Str("output", manifest.OutputPath).
		Int("input_count", len(manifest.InputFiles)).
		Msg("Wrote compaction manifest")

	// Invalidate cache
	m.invalidateCache()

	return manifestPath, nil
}

// DeleteManifest removes a manifest from storage
func (m *ManifestManager) DeleteManifest(ctx context.Context, manifestPath string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	if err := m.backend.Delete(ctx, manifestPath); err != nil {
		return fmt.Errorf("failed to delete manifest %s: %w", manifestPath, err)
	}

	m.logger.Debug().Str("path", manifestPath).Msg("Deleted compaction manifest")

	// Invalidate cache
	m.invalidateCache()

	return nil
}

// ReadManifest reads a manifest from storage
func (m *ManifestManager) ReadManifest(ctx context.Context, manifestPath string) (*Manifest, error) {
	data, err := m.backend.Read(ctx, manifestPath)
	if err != nil {
		return nil, fmt.Errorf("failed to read manifest %s: %w", manifestPath, err)
	}

	var manifest Manifest
	if err := json.Unmarshal(data, &manifest); err != nil {
		return nil, fmt.Errorf("failed to unmarshal manifest %s: %w: %w", manifestPath, ErrManifestUnparseable, err)
	}

	return &manifest, nil
}

// ListManifests lists all manifest files in storage.
//
// Errors are returned rather than reported as an empty list. "No manifests
// exist" and "storage is unreachable" mean opposite things to the caller:
// filterCandidateFiles treats an empty manifest set as "nothing is being
// compacted, proceed" but has an explicit guard that skips the partition when
// the lookup fails. Collapsing the error into an empty slice made that guard
// unreachable, so a transient List failure (S3 throttling, expired
// credentials, a network blip) let Arc re-compact files another job already
// had in flight.
//
// A missing manifest directory is not an error at this layer: LocalBackend.List
// skips directories that do not exist, and the object-store backends return an
// empty result for a prefix with no objects. So any error arriving here is a
// real failure.
func (m *ManifestManager) ListManifests(ctx context.Context) ([]string, error) {
	objects, err := m.backend.List(ctx, ManifestBasePath+"/")
	if err != nil {
		return nil, fmt.Errorf("failed to list manifests: %w", err)
	}

	var manifests []string
	for _, obj := range objects {
		if strings.HasSuffix(obj, ".json") {
			manifests = append(manifests, obj)
		}
	}

	return manifests, nil
}

// recoveryScope limits mutations, including recovery, to the selected
// database and measurement. A nil Databases slice means unrestricted; a
// non-nil empty slice selects nothing. Databases holds the names the cycle
// iterates, so for a spoke namespace it is the expanded pseudo-database
// ("spoke/child"), which is also what the job writes into the manifest.
//
// Recovery is deliberately NOT scoped by tier. Each scheduler runs a single
// tier, so a tier-scoped recovery would leave a daily orphan waiting for the
// daily tick (up to a day, or forever once that tier is disabled) while its
// output and inputs coexist in the partition. #915 asks manual targeting to
// isolate a database/measurement, not a tier, and orphans are few, so every
// cycle recovers across all tiers as it did before the scope existed.
type recoveryScope struct {
	Databases   []string
	Measurement string
}

func (scope recoveryScope) matches(manifest *Manifest) bool {
	return (scope.Databases == nil || slices.Contains(scope.Databases, manifest.Database)) &&
		(scope.Measurement == "" || scope.Measurement == manifest.Measurement)
}

// matchesPath is the database-only check for a manifest whose body cannot be
// decoded: the measurement lives in the body, the database in the path.
func (scope recoveryScope) matchesPath(manifestPath string) bool {
	return scope.Databases == nil || slices.Contains(scope.Databases, manifestPathDatabase(manifestPath))
}

// manifestPathDatabase returns the database segment(s) of a manifest path,
// "_compaction_state/{tier}/{database}/{name}.json", where database may itself
// contain a slash for a spoke pseudo-database. Empty when the path does not
// have that shape.
func manifestPathDatabase(manifestPath string) string {
	rest, ok := strings.CutPrefix(filepath.ToSlash(manifestPath), ManifestBasePath+"/")
	if !ok {
		return ""
	}
	_, rest, ok = strings.Cut(rest, "/") // drop the tier
	if !ok {
		return ""
	}
	i := strings.LastIndex(rest, "/")
	if i < 0 {
		return ""
	}
	return rest[:i]
}

func (m *ManifestManager) recoveryManifestPaths(ctx context.Context, scope recoveryScope) ([]string, error) {
	if scope.Databases != nil && len(scope.Databases) == 0 {
		return nil, nil
	}
	// Every manifest is listed and matched on its metadata. Orphans are
	// bounded by crashed jobs, so the read cost of the unselected ones is
	// small, and a single listing is what every other reader of this prefix
	// does.
	return m.ListManifests(ctx)
}

// RecoverOrphanedManifests finds and processes orphaned manifests from interrupted compactions.
// Returns the number of manifests recovered and any error encountered.
// onKeptOutput, when non-nil, receives the storage key of every compacted
// output recovery decides to KEEP (issue #610): recovery completes
// compactions outside CompactPartition, so without it the edge sync ledger
// would never learn about the output. Passed as an argument rather than
// stored on the struct — the caller (Manager) copies it under its own mutex,
// which keeps the scheduler-goroutine read free of the wiring race a stored
// field would have (main.go wires observers after the schedulers start).
// onConsumedInputs, when non-nil, receives manifest.InputFiles once their
// deletion has fully succeeded on the KEPT-output branch — never on the
// output-missing branch, whose inputs were not consumed (#619 review F5).
// Fired BEFORE the manifest is deleted; a returned ERROR keeps the manifest
// so the next recovery pass re-fires the marks (consumers are idempotent) —
// deleting it despite a failed mark would silently lose them (B1).
func (m *ManifestManager) RecoverOrphanedManifests(ctx context.Context, onKeptOutput func(string), onConsumedInputs func([]string) error) (int, error) {
	return m.recoverOrphanedManifests(ctx, recoveryScope{}, onKeptOutput, onConsumedInputs)
}

func (m *ManifestManager) recoverOrphanedManifests(ctx context.Context, scope recoveryScope, onKeptOutput func(string), onConsumedInputs func([]string) error) (recovered int, recoveryErr error) {
	return m.recoverOrphanedManifestsWithHooks(ctx, scope, onKeptOutput, onConsumedInputs, recoveryHooks{})
}

type recoveryHooks struct {
	// stop, when set and returning an error, ends recovery before the next
	// manifest with that error (#1887: shutdown). The manifests not reached
	// stay for the next cycle.
	stop func() error
	// beforeInputDelete records the kept output before recovery removes sources.
	beforeInputDelete func(context.Context, *Manifest) error
	// afterInputDelete advances completion state after all source removals.
	afterInputDelete func(context.Context, *Manifest) error
	// consumedInto runs after onConsumedInputs succeeded, with the output
	// (#1683). Its error keeps the manifest, as onConsumedInputs's does.
	consumedInto func(inputs []string, output string) error
	// beforeOutputGone un-registers the output from the cluster before
	// recovery removes it from storage (a mismatched output) or gives the
	// job up with its output already missing (#1811): cluster manifest
	// first, storage second. Its error keeps the output, the inputs and the
	// recovery manifest; only a later cycle with this manifest in its scope
	// tries again. Nil on a node with no completion watcher.
	beforeOutputGone func(context.Context, *Manifest) error
}

func (m *ManifestManager) recoverOrphanedManifestsWithHooks(ctx context.Context, scope recoveryScope, onKeptOutput func(string), onConsumedInputs func([]string) error, hooks recoveryHooks) (recovered int, recoveryErr error) {
	defer func() {
		// A cancellation may arrive after some manifests were completed.
		if recovered > 0 {
			metrics.Get().IncCompactionManifestsRecovered(int64(recovered))
		}
	}()
	paths, err := m.recoveryManifestPaths(ctx, scope)
	if err != nil {
		return 0, err
	}
	for _, path := range paths {
		if hooks.stop != nil {
			if err := hooks.stop(); err != nil {
				return recovered, errors.Join(recoveryErr, err)
			}
		}
		if err := ctx.Err(); err != nil {
			return recovered, errors.Join(recoveryErr, err)
		}
		manifest, err := m.ReadManifest(ctx, path)
		if storage.IsNotFound(err) {
			// Removed since the listing, by its job or by another node's
			// recovery (#2041): there is nothing left to recover, and
			// reporting it as a failure would mark the cycle failed for a
			// manifest that is simply done. Not counted in recovered.
			continue
		}
		if errors.Is(err, ErrManifestUnparseable) {
			// The body will never decode on a later pass either, so retaining
			// it would hold this file in the work set forever, and because
			// GetFilesInManifests must fail closed on anything it cannot read,
			// every candidate on the node would be skipped until an operator
			// found it. Park it under the quarantine suffix instead: that
			// removes it from the ".json" work set like a delete would, but
			// keeps the path, which is the only pointer to the partition an
			// operator should inspect. Only the database can be honored for
			// scope here; the measurement lives in the undecodable body.
			if !scope.matchesPath(path) {
				continue
			}
			parkErr := m.parkUnparseableManifest(ctx, path, err)
			if errors.Is(parkErr, errManifestGone) {
				m.logger.Debug().Str("manifest", path).Msg("Compaction manifest was removed before it could be parked; nothing to do")
			} else if parkErr != nil {
				if ctx.Err() != nil {
					return recovered, errors.Join(recoveryErr, parkErr, ctx.Err())
				}
				m.logger.Error().Err(parkErr).Str("manifest", path).Msg("Failed to park unparseable manifest; retrying next cycle")
				recoveryErr = errors.Join(recoveryErr, fmt.Errorf("park %s: %w", path, parkErr))
			}
			// Not counted in recovered: nothing was recovered, only removed
			// from the work set. (An invalid-output-key park below still
			// counts, as it did before this branch existed.)
			continue
		}
		if err == nil && !scope.matches(manifest) {
			continue
		}
		if err == nil {
			err = m.recoverLoadedManifest(ctx, path, manifest, onKeptOutput, onConsumedInputs, hooks)
		}
		if errors.Is(err, errManifestGone) {
			// Removed between the read above and the park's own read (#2044):
			// someone else finished with it. Not a failure, not a recovery.
			m.logger.Debug().Str("manifest", path).Msg("Compaction manifest was removed before it could be parked; nothing to do")
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return recovered, errors.Join(recoveryErr, err, ctx.Err())
			}
			m.logger.Error().Err(err).Str("manifest", path).Msg("Failed to recover manifest; retaining recovery state")
			recoveryErr = errors.Join(recoveryErr, fmt.Errorf("recover %s: %w", path, err))
			continue
		}
		recovered++
	}
	return recovered, recoveryErr
}

func (m *ManifestManager) recoverLoadedManifest(ctx context.Context, manifestPath string, manifest *Manifest, onKeptOutput func(string), onConsumedInputs func([]string) error, hooks recoveryHooks) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Age is diagnostic only: warn, then process the manifest normally.
	manifestAge := time.Since(manifest.CreatedAt)
	isStale := manifestAge > ManifestMaxAge
	if isStale {
		m.logger.Warn().
			Str("manifest", manifestPath).
			Dur("age", manifestAge).
			Time("created_at", manifest.CreatedAt).
			Msg("Processing stale manifest (older than 7 days) - investigate root cause")
	}

	m.logger.Info().
		Str("manifest", manifestPath).
		Str("output", manifest.OutputPath).
		Int("inputs", len(manifest.InputFiles)).
		Msg("Processing orphaned manifest")

	// Check if output file exists
	exists, err := m.backend.Exists(ctx, manifest.OutputPath)
	if errors.Is(err, storage.ErrInvalidPath) {
		// The output key names nothing any backend can address, so Exists,
		// Delete and Read all fail the same way every cycle and this manifest
		// would be retried forever (#747). Park it rather than process it.
		//
		// Parked rather than deleted, and the difference is narrower than it
		// looks: the consumed-inputs marks do NOT survive either way, because
		// this returns before the deletion loop and a parked manifest is
		// invisible to every later pass. What parking buys is that the record
		// of which output and which inputs were involved still exists, and an
		// operator is the only party who can act on it.
		//
		// That matters here because the inputs may already be gone. An older
		// binary that folded the key is the only thing that could have written
		// this manifest, and that same binary's upload and source deletion both
		// SUCCEEDED. Job.Run leaves the manifest behind on purpose when the
		// parent finalizes it (job.go), so a live manifest whose inputs are
		// already deleted is a designed state, not a corruption.
		//
		// Nothing sweeps a parked manifest, which is deliberate rather than an
		// oversight: it is a small JSON file, each affected manifest parks
		// exactly once (a later pass cannot see it), so the count is bounded by
		// how many bad manifests an earlier version wrote and cannot grow from
		// a loop.
		return m.quarantineManifest(ctx, manifestPath, manifest.OutputPath, err)
	}
	if err != nil {
		return fmt.Errorf("failed to check output file existence: %w", err)
	}

	if !exists {
		// Output file doesn't exist - compaction was interrupted before upload completed
		// Delete manifest and let compaction retry
		// The output may have been registered before it went missing, and
		// a completion record may still be waiting to register it: it is
		// un-registered first. Only when every input is known to be in
		// storage, as for a mismatched output (discardPartialOutput). A
		// manifest can outlive a job that finished, and then the inputs are
		// gone and the output is the data: on a cluster with per-node
		// storage this node's copy may be the only one missing, and
		// un-registering would make every node that holds a good copy drop
		// it. There the manifest goes, as it always did, and the cluster
		// manifest is left alone.
		if hooks.beforeOutputGone != nil {
			missing, err := m.missingInputs(ctx, manifest)
			if err != nil {
				return fmt.Errorf("output %s is missing; could not confirm its inputs are still stored, manifest kept: %w", manifest.OutputPath, err)
			}
			if len(missing) > 0 || len(manifest.InputFiles) == 0 {
				m.logger.Warn().
					Str("manifest", manifestPath).
					Str("output", manifest.OutputPath).
					Strs("missing_inputs", missing).
					Msg("Compaction output is missing from this node's storage and its inputs are not all stored either; removing the recovery manifest without un-registering the output from the cluster, since other nodes may hold it")
			} else {
				if err := hooks.beforeOutputGone(ctx, manifest); err != nil {
					return fmt.Errorf("output %s is missing but could not be un-registered from the cluster; manifest kept: %w", manifest.OutputPath, err)
				}
				// The job may still be running on another node, and have
				// uploaded and registered the output in the meantime. Then
				// this is not an abandoned job: keep the manifest and let a
				// later pass complete it normally.
				appeared, err := m.backend.Exists(ctx, manifest.OutputPath)
				if err != nil {
					return fmt.Errorf("could not re-check output %s after un-registering it; manifest kept: %w", manifest.OutputPath, err)
				}
				if appeared {
					return fmt.Errorf("output %s; manifest kept: %w", manifest.OutputPath, errOutputAppeared)
				}
			}
		}
		m.logger.Info().
			Str("manifest", manifestPath).
			Str("output", manifest.OutputPath).
			Msg("Output file missing, deleting manifest for retry")
		return m.DeleteManifest(ctx, manifestPath)
	}

	// The output exists. Its stored size must be CONFIRMED equal to the size
	// the job recorded before any input is deleted: this is the only check
	// between a short upload and the removal of the rows it was meant to
	// replace. StatFile is on storage.Backend, so every backend can answer;
	// "could not find out" keeps the manifest and the inputs and is retried
	// next cycle. Until it clears, the inputs and the output both stay in
	// storage and stay out of compaction (GetFilesInManifests).
	if manifest.OutputSize <= 0 {
		// Arc's jobs always record the size of the file they uploaded, and
		// no Parquet file is empty. Without it there is nothing to confirm
		// the output against, so the inputs are not deleted on its account.
		return fmt.Errorf("manifest %s records no size for output %s; inputs kept, remove the manifest by hand once the output is checked", manifestPath, manifest.OutputPath)
	}
	actualSize, err := m.backend.StatFile(ctx, manifest.OutputPath)
	if err != nil {
		return fmt.Errorf("failed to read the size of output %s; manifest and inputs kept: %w", manifest.OutputPath, err)
	}
	if actualSize < 0 {
		// StatFile's "no such object", after Exists said it was there: the
		// output went away in between. Not the partial-upload case, so
		// nothing is deleted on this pass; the next one sees it missing.
		return fmt.Errorf("output %s disappeared between the existence check and the size check; manifest and inputs kept", manifest.OutputPath)
	}
	if actualSize != manifest.OutputSize {
		return m.discardPartialOutput(ctx, manifestPath, manifest, actualSize, hooks)
	}

	// Record the kept output for the cluster BEFORE deleting the inputs, so a
	// crash between the two leaves a completion manifest the watcher can still
	// turn into a Raft RegisterFile. Without this the inputs went and the
	// output was never registered (#1155).
	//
	// How a failure here is handled depends on whether it can ever clear:
	//
	//   - permanent (the stored output disagrees with the manifest, the
	//     completion manifest describes a different job, a tier whose
	//     partition time cannot be derived): park the manifest. A plain error
	//     would retain it, and recovery would re-read and re-hash the whole
	//     output every cycle forever -- the #747 shape this file already
	//     guards against above.
	//   - a short output: hand it to the same partial-upload path the
	//     size check above uses.
	//   - anything else is transient: return it and retry next cycle.
	if hooks.beforeInputDelete != nil {
		if err := hooks.beforeInputDelete(ctx, manifest); err != nil {
			var short *shortOutputError
			switch {
			case errors.As(err, &short):
				return m.discardPartialOutput(ctx, manifestPath, manifest, short.actual, hooks)
			case errors.Is(err, errRecoveryPermanent):
				return m.quarantineManifest(ctx, manifestPath, manifest.OutputPath, err)
			default:
				return fmt.Errorf("failed to record kept output before deleting inputs: %w", err)
			}
		}
	}

	// Output file exists and is valid — the output is being KEPT, so tell
	// the edge sync observer now, before input deletion: a partial deletion
	// failure retries this manifest next cycle, and the consumer is
	// idempotent, so firing early is safe while firing late risks a window
	// where discovery syncs the output.
	if onKeptOutput != nil {
		onKeptOutput(manifest.OutputPath)
	}

	// Output file exists and is valid - complete the deletion of input files
	m.logger.Info().
		Str("manifest", manifestPath).
		Int("inputs", len(manifest.InputFiles)).
		Msg("Output file valid, completing input file deletion")

	var deleteErrors int
	for _, inputFile := range manifest.InputFiles {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := m.backend.Delete(ctx, inputFile); err != nil {
			if errors.Is(err, storage.ErrInvalidPath) {
				// Permanent: this input cannot be deleted by this key, now or
				// ever, so counting it as a delete error would keep the whole
				// manifest for a retry that can only fail again (#747). Drop it
				// from the work set and let the rest of the recovery finish.
				//
				// The file is NOT reclaimable by anything downstream: the
				// reconciler's storage sweep addresses files by the same kind of
				// key and fails identically. It needs operator action, and
				// urgently, because this is the one site where the undeleted
				// file's rows are CERTAINLY also in the output: InputFiles holds
				// the keys DuckDB actually read. Whether the query path serves
				// both copies depends on the backend, and the log line says so
				// rather than assuming local.
				metrics.Get().IncStorageInvalidPathQuarantined()
				m.logger.Error().Err(err).
					Str("file", inputFile).
					Str("manifest", manifestPath).
					Msg("Compaction input cannot be deleted: its key is permanently unusable. Skipping it so recovery can finish. Its rows are already in the compacted output, so wherever the query path can still reach this file it is now serving them twice: on Azure a backslash key IS the separator-spelled blob, and on local disk the file is a normal filename inside the partition glob. Remove it by hand")
				continue
			}
			// Check if file already deleted
			exists, checkErr := m.backend.Exists(ctx, inputFile)
			if checkErr == nil && !exists {
				// File already deleted, continue
				continue
			}
			m.logger.Warn().Err(err).Str("file", inputFile).Msg("Failed to delete input file during recovery")
			deleteErrors++
		}
	}

	if deleteErrors > 0 {
		m.logger.Warn().
			Int("errors", deleteErrors).
			Int("total", len(manifest.InputFiles)).
			Msg("Some input files could not be deleted during recovery, keeping manifest for retry")
		return fmt.Errorf("failed to delete %d of %d input files", deleteErrors, len(manifest.InputFiles))
	}
	if hooks.afterInputDelete != nil {
		if err := hooks.afterInputDelete(ctx, manifest); err != nil {
			return fmt.Errorf("failed to record deleted inputs: %w", err)
		}
	}

	// All input files deleted. Fire the consumed-inputs observer BEFORE
	// removing the manifest: if the marks (or this process) die here, the
	// surviving manifest re-runs this branch and re-fires them (#619). A
	// mark failure KEEPS the manifest for the same reason (B1).
	if onConsumedInputs != nil {
		if err := onConsumedInputs(manifest.InputFiles); err != nil {
			return fmt.Errorf("receipt marking incomplete; keeping manifest for re-fire: %w", err)
		}
	}
	if hooks.consumedInto != nil {
		if err := hooks.consumedInto(manifest.InputFiles, manifest.OutputPath); err != nil {
			return fmt.Errorf("receipt holder marking incomplete; keeping manifest for re-fire: %w", err)
		}
	}

	// All input files deleted — safe to remove manifest
	return m.DeleteManifest(ctx, manifestPath)
}

// quarantinePathFor derives the parked name for a manifest, alongside it and
// out of the ".json" suffix ListManifests selects on.
//
// Appending can overflow: GenerateManifestPath allows a filename right up to
// the 255-byte segment limit (#744), and the suffix pushes those past it.
// Rather than give up on parking for exactly the manifests with the longest
// names, fall back to the same deterministic hash that function uses, so a
// record always survives and a repeated pass addresses the same parked object.
func quarantinePathFor(manifestPath string) (string, error) {
	parked := manifestPath + ManifestQuarantineSuffix
	if storage.ValidateKey(parked) == nil {
		return parked, nil
	}
	dir, name := filepath.Split(manifestPath)
	sum := sha256.Sum256([]byte(name))
	parked = filepath.Join(dir, hex.EncodeToString(sum[:16])+ManifestQuarantineSuffix)
	if err := storage.ValidateKey(parked); err != nil {
		return "", err
	}
	return parked, nil
}

// discardPartialOutput handles an output whose stored size disagrees with the
// manifest: a partial upload. The output and the manifest both go, so the next
// cycle rediscovers the inputs and redoes the job from scratch.
//
// Shared by the size check in recoverLoadedManifest and the recovery
// completion hook, which reports the same condition when a read of the output
// ends before the recorded size.
//
// Two things must hold before anything is deleted, because the output may be
// the only copy of the rows:
//
//   - every input is known to be in storage. A manifest can outlive some or
//     all of its inputs (a partial source deletion is the usual reason one
//     lingers, and Job.Run leaves it for the parent to finalize after
//     deleting them), and then the output, whatever its size, is all that is
//     left. A manifest naming no inputs, or an input whose presence cannot
//     be established, is treated the same way. Nothing is deleted and the
//     manifest is KEPT, not parked: while it exists the output and the
//     surviving inputs stay out of compaction, queries keep reading one copy
//     of the rows (OpenJobs) and the Iceberg export keeps skipping the
//     output (PendingOutputsUnder). Parking would release all three. The
//     price is this error on every cycle, for a few existence checks, until
//     the manifest is removed by hand.
//   - the output is really gone before the manifest is. A manifest removed
//     while its output remains leaves the output and the inputs side by side
//     with nothing keeping them out of the next compaction, which would
//     merge them into duplicate rows.
func (m *ManifestManager) discardPartialOutput(ctx context.Context, manifestPath string, manifest *Manifest, actualSize int64, hooks recoveryHooks) error {
	missing, err := m.missingInputs(ctx, manifest)
	if err != nil {
		return fmt.Errorf("output %s has size %d, manifest records %d; nothing deleted: %w",
			manifest.OutputPath, actualSize, manifest.OutputSize, err)
	}
	if len(missing) > 0 || len(manifest.InputFiles) == 0 {
		m.logger.Error().
			Str("manifest", manifestPath).
			Str("job_id", manifest.JobID).
			Str("output", manifest.OutputPath).
			Int64("expected_size", manifest.OutputSize).
			Int64("actual_size", actualSize).
			Int("inputs", len(manifest.InputFiles)).
			Strs("missing_inputs", missing).
			Msg("Compaction output size differs from its manifest and its inputs are not all in storage. Nothing was deleted: the output may be the only copy of those rows. The manifest is kept, so the output and the remaining inputs stay out of compaction, and this is reported again on every compaction cycle. Compare the output with the remaining inputs, then remove the manifest by hand")
		return fmt.Errorf("output %s has size %d, manifest records %d, and %d of %d inputs are not in storage; nothing deleted, manifest kept",
			manifest.OutputPath, actualSize, manifest.OutputSize, len(missing), len(manifest.InputFiles))
	}

	// Cluster manifest before storage: an output the completion watcher
	// registered must leave the cluster manifest before its file goes, or
	// the manifest keeps an entry no node can serve (#1811).
	if hooks.beforeOutputGone != nil {
		if err := hooks.beforeOutputGone(ctx, manifest); err != nil {
			return fmt.Errorf("output %s has size %d, manifest records %d, but it could not be un-registered from the cluster; nothing deleted: %w",
				manifest.OutputPath, actualSize, manifest.OutputSize, err)
		}
	}

	m.logger.Warn().
		Str("manifest", manifestPath).
		Int64("expected_size", manifest.OutputSize).
		Int64("actual_size", actualSize).
		Msg("Output file size mismatch, deleting for retry")

	if err := m.backend.Delete(ctx, manifest.OutputPath); err != nil {
		// Already gone counts as deleted; anything else keeps the manifest.
		if exists, checkErr := m.backend.Exists(ctx, manifest.OutputPath); checkErr != nil || exists {
			return fmt.Errorf("failed to delete partial output %s; manifest kept: %w", manifest.OutputPath, err)
		}
	}
	return m.DeleteManifest(ctx, manifestPath)
}

// errOutputAppeared marks a recovery pass that found the output missing and
// then present: the job is still running on another node.
var errOutputAppeared = errors.New("compaction output appeared during recovery")

// missingInputs returns the manifest's inputs that are not known to be in
// storage. An error means one of them could not be checked this time. An
// input whose key no backend can address (storage.ErrInvalidPath, #747) can
// never be checked, so it counts as not known to be stored rather than as an
// error that would repeat on every cycle.
func (m *ManifestManager) missingInputs(ctx context.Context, manifest *Manifest) ([]string, error) {
	var missing []string
	for _, inputFile := range manifest.InputFiles {
		exists, err := m.backend.Exists(ctx, inputFile)
		if errors.Is(err, storage.ErrInvalidPath) {
			missing = append(missing, inputFile)
			continue
		}
		if err != nil {
			return nil, fmt.Errorf("could not confirm input %s is still stored: %w", inputFile, err)
		}
		if !exists {
			missing = append(missing, inputFile)
		}
	}
	return missing, nil
}

// quarantineManifest parks a manifest whose contents name a permanently
// unusable storage key, so recovery stops retrying work that cannot succeed
// (#747) without discarding the record of what the manifest described. The
// copy-then-delete mechanics and their ordering live in parkManifestCopy.
//
// A failure here returns an error, which keeps the manifest for the next cycle.
// errManifestGone is not a failure: the manifest was already removed, and the
// recovery loop treats it as done (#2044).
// That is right for the transient case (the backend is down). The one way it
// could loop forever, the parked name being too long to be a valid key itself,
// is removed by quarantinePathFor falling back to a hashed name.
func (m *ManifestManager) quarantineManifest(ctx context.Context, manifestPath, badKey string, cause error) error {
	parkedPath, err := quarantinePathFor(manifestPath)
	if err != nil {
		// Unreachable in practice: quarantinePathFor falls back to a fixed-size
		// hashed name that cannot overflow. Kept because the only alternative
		// to handling it is a manifest retried forever, which is the bug being
		// fixed. Delete rather than loop, and let the log line be the record.
		if delErr := m.DeleteManifest(ctx, manifestPath); delErr != nil {
			return delErr
		}
		metrics.Get().IncStorageInvalidPathQuarantined()
		m.logger.Error().
			Err(cause).
			Str("manifest", manifestPath).
			Str("output", badKey).
			AnErr("park_error", err).
			Msg("Compaction manifest names an unusable output key and could not be parked under any name; deleted it to stop an endless retry. This line is the only surviving record of the paths involved")
		return nil
	}

	if err := m.parkManifestCopy(ctx, manifestPath, parkedPath); err != nil {
		return err
	}

	// Counted here, not on entry: every step above can fail transiently, and
	// each failure keeps the manifest for the next cycle. Counting earlier
	// would report a drop from the work set that did not happen, once per
	// cycle, for an entry still being retried.
	metrics.Get().IncStorageInvalidPathQuarantined()

	m.logger.Error().
		Err(cause).
		Str("manifest", manifestPath).
		Str("parked_to", parkedPath).
		Str("output", badKey).
		Msg("Compaction manifest names an output key no storage backend can address; parked instead of retried. Its inputs are no longer held back from compaction. The output may still exist and still be served by the query path even though storage cannot address it: on Azure a backslash key IS the separator-spelled blob, and on local disk it is a normal filename inside the partition glob. Check that partition for duplicate rows")

	return nil
}

// errManifestGone is parkManifestCopy finding the manifest already removed
// when it reads it to make the copy: another node's recovery or job (during a
// compactor handoff), or an operator, took it out of the work set between
// recovery's first read and this one (#2044). Nothing was parked and nothing
// needs to be. The park functions return it before counting or logging a
// park, and the recovery loop treats it as done: not an error, not a
// recovery. It is safe even if the read's not-found were wrong: this path
// writes and deletes nothing, so a manifest that still exists is listed and
// parked by the next cycle.
var errManifestGone = errors.New("compaction manifest removed before it could be parked")

// parkManifestCopy is the copy-then-delete that moves a manifest out of the
// ".json" work set while keeping its raw bytes under parkedPath. It is a copy
// rather than a rename because the Backend interface has no rename, and it
// copies the raw bytes rather than re-marshalling so a manifest written by a
// different version keeps fields this binary does not know about. Write
// first, delete second: a crash between the two leaves both, and the next
// pass re-parks idempotently, whereas the reverse order could lose the record.
func (m *ManifestManager) parkManifestCopy(ctx context.Context, manifestPath, parkedPath string) error {
	raw, err := m.backend.Read(ctx, manifestPath)
	if storage.IsNotFound(err) {
		return fmt.Errorf("quarantine manifest %s: %w", manifestPath, errManifestGone)
	}
	if err != nil {
		return fmt.Errorf("quarantine manifest %s: read: %w", manifestPath, err)
	}
	if err := m.backend.Write(ctx, parkedPath, raw); err != nil {
		return fmt.Errorf("quarantine manifest %s: park to %s: %w", manifestPath, parkedPath, err)
	}
	if err := m.DeleteManifest(ctx, manifestPath); err != nil {
		return fmt.Errorf("quarantine manifest %s: remove original after parking: %w", manifestPath, err)
	}
	return nil
}

// parkUnparseableManifest parks a manifest whose body does not decode. The
// bytes are copied as-is (a zero-length file parks as a zero-length file) so
// whatever an operator can still learn from them survives, and the parked
// name keeps the tier, database and job ID that GenerateManifestPath encodes,
// which is the only remaining pointer to the partition to inspect.
//
// It is parked rather than deleted because the manifest's absence is not
// proof that nothing happened: a manifest written before LocalBackend fsynced
// its writes (#1618), or by a filesystem that loses a write some other way,
// can be empty after a power loss while the output rename and some input
// unlinks that followed it are already journaled. A decodable manifest would
// repair either state (delete a short output, finish the input deletes); an
// undecodable one cannot, and the log line plus the parked path are what an
// operator has to go on.
func (m *ManifestManager) parkUnparseableManifest(ctx context.Context, manifestPath string, cause error) error {
	parkedPath, err := quarantinePathFor(manifestPath)
	if err != nil {
		// Unreachable in practice (quarantinePathFor hashes overlong names).
		// The alternative to handling it is a file that blocks every cycle.
		if delErr := m.DeleteManifest(ctx, manifestPath); delErr != nil {
			return delErr
		}
		metrics.Get().IncCompactionManifestParkedUnparseable()
		m.logger.Error().
			Err(cause).
			Str("manifest", manifestPath).
			AnErr("park_error", err).
			Msg("Compaction manifest cannot be parsed and could not be parked under any name; deleted it so compaction can proceed. This line is the only surviving record of the path")
		return nil
	}
	if err := m.parkManifestCopy(ctx, manifestPath, parkedPath); err != nil {
		return err
	}
	// Counted here, after the copy and the delete both landed (#926): a
	// failed park keeps the manifest for the next cycle and must not report
	// a drop from the work set that did not happen.
	metrics.Get().IncCompactionManifestParkedUnparseable()
	m.logger.Error().
		Err(cause).
		Str("manifest", manifestPath).
		Str("parked_to", parkedPath).
		Msg("Compaction manifest cannot be parsed; parked so it no longer blocks compaction. Its inputs are no longer held back. If the crash it records happened after the output upload, that partition may hold a short output or both the output and its inputs: check it for a zero-length _compacted file and for duplicate rows")
	return nil
}

// GetFilesInManifests returns a set of all input files currently tracked by manifests.
// This is used to exclude files from compaction candidate scans.
func (m *ManifestManager) GetFilesInManifests(ctx context.Context) (map[string]struct{}, error) {
	m.manifestCacheMu.RLock()
	if time.Since(m.manifestCacheTime) < m.cacheTTL && len(m.manifestCache) > 0 {
		// Return cached result
		result := make(map[string]struct{})
		for _, files := range m.manifestCache {
			for f := range files {
				result[f] = struct{}{}
			}
		}
		m.manifestCacheMu.RUnlock()
		return result, nil
	}
	m.manifestCacheMu.RUnlock()

	// Rebuild cache
	m.manifestCacheMu.Lock()
	defer m.manifestCacheMu.Unlock()

	// Double-check after acquiring write lock
	if time.Since(m.manifestCacheTime) < m.cacheTTL && len(m.manifestCache) > 0 {
		result := make(map[string]struct{})
		for _, files := range m.manifestCache {
			for f := range files {
				result[f] = struct{}{}
			}
		}
		return result, nil
	}

	manifests, err := m.ListManifests(ctx)
	if err != nil {
		return nil, err
	}

	newCache := make(map[string]map[string]struct{})
	result := make(map[string]struct{})

	for _, manifestPath := range manifests {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		manifest, err := m.ReadManifest(ctx, manifestPath)
		if errors.Is(err, ErrManifestUnparseable) {
			// Names no input this binary can act on, and recovery parks it on
			// the next cycle whose database scope includes it (a scheduled
			// cycle is unscoped). Failing closed on it would skip every
			// candidate on the node until then. Logged once per path; the key
			// is prefixed so PendingOutputsUnder's own once-per-path message
			// is not suppressed by this one.
			if _, seen := m.unparseableLogged.LoadOrStore("cache:"+manifestPath, struct{}{}); !seen {
				m.logger.Warn().Err(err).Str("manifest", manifestPath).
					Msg("Compaction manifest cannot be parsed; candidate filtering ignores it until recovery parks it")
			}
			continue
		}
		if storage.IsNotFound(err) {
			// Removed since the listing (#2041): a job of this cycle finished
			// or failed, or recovery or parking removed it. Whoever removed
			// it, a listing taken now would not name it either, so skipping
			// it is the answer the next cycle gives; it exposes nothing that
			// the delete had not already exposed. The one case this trusts
			// the store for is a 404 for a key that exists, which none of
			// the backends' read-after-write consistent stores answer, but a
			// multi-site replica that lags (Ceph RGW across zones) can: there
			// a live manifest's files become candidates for this cycle.
			continue
		}
		if err != nil {
			// A transient read failure hides inputs of an in-flight job.
			// Keep the previous cache untouched and fail closed this cycle.
			return nil, fmt.Errorf("read manifest for cache %s: %w", manifestPath, err)
		}

		files := make(map[string]struct{})
		for _, f := range manifest.InputFiles {
			files[f] = struct{}{}
			result[f] = struct{}{}
		}
		// Also protect outputs on both a cache miss and a cache hit.
		files[manifest.OutputPath] = struct{}{}
		result[manifest.OutputPath] = struct{}{}
		newCache[manifestPath] = files
	}

	m.manifestCache = newCache
	m.manifestCacheTime = time.Now()

	return result, nil
}

// invalidateCache clears the manifest cache
func (m *ManifestManager) invalidateCache() {
	m.manifestCacheMu.Lock()
	defer m.manifestCacheMu.Unlock()
	m.manifestCache = make(map[string]map[string]struct{})
	m.manifestCacheTime = time.Time{}
}

// IsFileInManifest checks if a file is tracked by any manifest
func (m *ManifestManager) IsFileInManifest(ctx context.Context, filePath string) (bool, error) {
	files, err := m.GetFilesInManifests(ctx)
	if err != nil {
		return false, err
	}
	_, exists := files[filePath]
	return exists, nil
}

// PendingOutputsUnder returns the storage keys of compaction outputs that are
// not yet committed and lie under prefix (a "{database}/{measurement}/" storage
// prefix): every manifest under _compaction_state/ whose OutputPath starts with
// the prefix and at least one of whose InputFiles still exists.
//
// The Iceberg exporter (#638) uses it to keep a compacted file out of the
// exported table until the compaction has replaced its sources: the job
// uploads the output before it deletes the inputs, and a pass listing the
// partition in between would otherwise register both, doubling the rows for
// external readers. An output whose inputs are all gone is committed for the
// exporter's purposes even if the manifest lingers (deletion failed, or the
// hub has not marked its receipts yet), so it is not excluded — otherwise a
// bookkeeping failure would turn into an export outage.
//
// Fresh listing and reads every call, never manifestCache: manifests are
// written and deleted by the compaction subprocess's own ManifestManager, so
// the parent's cache can be 30 s stale, and staleness here is exactly the
// window this exists to close. A manifest listed but gone by the time it is
// read was deleted by a compaction that just committed; that is the normal
// case and is treated as absent. A storage read failure is returned, so the
// caller fails closed on a transient outage. A manifest that reads but does
// not parse (a zero-length file left by a crash before the rename was
// durable) is skipped and reported once per path: recovery parks such a
// manifest under ManifestQuarantineSuffix, and failing every measurement on
// every pass until then (or forever, when compaction is disabled and
// recovery never runs) would be an outage over a file that names nothing.
//
// Keys are compared in slash form: OutputPath is written with filepath.Join,
// the listing the exporter compares against is ToSlash'ed.
func (m *ManifestManager) PendingOutputsUnder(ctx context.Context, prefix string) (map[string]struct{}, error) {
	manifests, err := m.ListManifests(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]struct{})
	for _, path := range manifests {
		data, err := m.backend.Read(ctx, path)
		if err != nil {
			exists, existsErr := m.backend.Exists(ctx, path)
			if existsErr == nil && !exists {
				continue // deleted between the listing and the read: committed
			}
			return nil, fmt.Errorf("read compaction manifest %s: %w", path, err)
		}
		var manifest Manifest
		if err := json.Unmarshal(data, &manifest); err != nil {
			if _, seen := m.unparseableLogged.LoadOrStore(path, struct{}{}); !seen {
				m.logger.Error().Err(err).Str("manifest", path).
					Msg("Compaction manifest cannot be parsed; the Iceberg export ignores it (compaction's next recovery cycle parks it under the .quarantined suffix; park or delete it by hand if compaction is disabled)")
			}
			continue
		}
		output := filepath.ToSlash(manifest.OutputPath)
		if !strings.HasPrefix(output, prefix) {
			continue
		}
		pending := false
		for _, input := range manifest.InputFiles {
			exists, err := m.backend.Exists(ctx, filepath.ToSlash(input))
			if err != nil {
				return nil, fmt.Errorf("check compaction input %s: %w", input, err)
			}
			if exists {
				pending = true
				break
			}
		}
		if pending {
			out[output] = struct{}{}
		}
	}
	return out, nil
}
