package compaction

import (
	"context"
	"encoding/json"
	"fmt"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/basekick-labs/arc/internal/storage"
)

// OpenJobs is the set of compaction jobs whose output and inputs can both
// be in storage at once, so that queries can read exactly one of them.
//
// A legacy (non-staged) job writes its output to its final key in the
// partition and only then deletes its inputs (Job.Run). A query between the
// two reads every row twice; a continuous query in that window writes the
// doubled aggregate back for good. If the delete fails, the window lasts until
// the next cycle's recovery. The parent registers a job before its subprocess
// can write the output (it chooses the output name), and keeps the entry
// until the inputs are known to be gone: the subprocess reports
// SourcesDeleted, or the job's crash-recovery manifest no longer exists.
//
// Once a job's output is in storage, a query leaves its inputs out
// (ExcludedFor): the output holds their rows, and it never disappears while
// they exist. Before the output exists nothing is left out. That keeps one
// race of the original bug: a query planned before the upload whose read
// lists the partition after it and before the inputs are deleted still sees
// both (milliseconds normally). Leaving the output out instead would drop the
// job's rows for a query whose read lands after the inputs are gone, which is
// worse than the original.
type OpenJobs struct {
	backend storage.Backend
	mu      sync.Mutex
	jobs    map[string]*openJob // by output key
	gen     atomic.Uint64
	// onOutputSeen runs the first time a job's output is seen in storage: a
	// cached listing taken before it would lack the output while the inputs
	// are already left out (SetOnOutputSeen).
	onOutputSeen atomic.Pointer[func()]
	// unresolved holds crash-recovery manifests that could not be read since
	// startup, by path, each with the database its path names (#2043); the
	// job each one records is missing from jobs. unresolvedAll is set while
	// the manifest listing itself fails, which leaves every database unknown.
	// Both are guarded by mu.
	unresolved    map[string]string
	unresolvedAll bool
}

// SetOnOutputSeen sets what runs the first time a job's output is seen in
// storage (main.go: drop DuckDB's object-store listing cache when it is on).
func (a *OpenJobs) SetOnOutputSeen(fn func()) {
	if a != nil && fn != nil {
		a.onOutputSeen.Store(&fn)
	}
}

type openJob struct {
	output       string   // storage key of the output
	manifestPath string   // the job's crash-recovery manifest
	candidates   []string // the parent's input list (a superset of what the output holds)
	inputs       []string // the manifest's input list, once read
	running      bool     // the subprocess has not reported yet
	seen         bool     // its output has been seen in storage
}

// NewOpenJobs returns an empty registry over backend.
func NewOpenJobs(backend storage.Backend) *OpenJobs {
	return &OpenJobs{backend: backend, jobs: map[string]*openJob{}}
}

// Generation changes whenever the set of jobs changes; a cache of SQL built
// with the exclusions keys on it.
func (a *OpenJobs) Generation() uint64 {
	if a == nil {
		return 0
	}
	return a.gen.Load()
}

func (a *OpenJobs) register(output, manifestPath string, candidates []string) {
	a.mu.Lock()
	a.jobs[output] = &openJob{output: output, manifestPath: manifestPath, candidates: candidates, running: true}
	a.mu.Unlock()
	a.gen.Add(1)
}

// finish records the subprocess's report. With its inputs deleted the job is
// over; otherwise the entry stays until its manifest is gone (pruneFinished).
func (a *OpenJobs) finish(output string, sourcesDeleted bool) {
	a.mu.Lock()
	j, ok := a.jobs[output]
	if ok {
		if sourcesDeleted {
			delete(a.jobs, output)
		} else {
			j.running = false
		}
	}
	a.mu.Unlock()
	if ok && sourcesDeleted {
		a.gen.Add(1)
	}
}

// adopt registers the jobs recorded by crash-recovery manifests read from
// storage: each one is a job whose output and inputs may both be in storage.
// It only adds. An output already registered keeps its entry (a job this
// process is running, or one an earlier adoption added), taking the
// manifest's input list, and nothing is removed: entries leave through drop,
// finish and pruneFinished, which check the job itself. Removing an entry
// because a listing lacked its manifest is how a startup pass would drop a
// job a cycle registered meanwhile, or one whose manifest it could not read
// (#2043). It reports the outputs it added.
func (a *OpenJobs) adopt(manifests map[string]*Manifest) []string {
	a.mu.Lock()
	var added []string
	for path, man := range manifests {
		if man == nil || man.OutputPath == "" {
			continue
		}
		out := filepath.ToSlash(man.OutputPath)
		if j, ok := a.jobs[out]; ok {
			j.inputs, j.manifestPath = man.InputFiles, path
			continue
		}
		a.jobs[out] = &openJob{output: out, manifestPath: path, inputs: man.InputFiles}
		added = append(added, out)
	}
	a.mu.Unlock()
	if len(added) > 0 {
		a.gen.Add(1)
	}
	return added
}

// setUnresolved records which crash-recovery manifests could not be read
// (path -> database), and whether the listing itself failed. Open reports
// those databases open until a later call clears them.
func (a *OpenJobs) setUnresolved(paths map[string]string, all bool) {
	a.mu.Lock()
	changed := all != a.unresolvedAll || len(paths) != len(a.unresolved)
	for p := range paths {
		if _, ok := a.unresolved[p]; !ok {
			changed = true
		}
	}
	a.unresolved, a.unresolvedAll = paths, all
	a.mu.Unlock()
	if changed {
		a.gen.Add(1)
	}
}

// dropIfManifestGone drops the job with this output when its manifest no
// longer exists: an adoption that raced with recovery completing the job
// (it read the manifest, then recovery deleted the inputs and the manifest)
// must not leave an entry nothing on this node may ever prune.
func (a *OpenJobs) dropIfManifestGone(ctx context.Context, output string) {
	a.mu.Lock()
	j, ok := a.jobs[output]
	var path string
	if ok {
		path = j.manifestPath
	}
	a.mu.Unlock()
	if path == "" {
		return
	}
	if exists, err := a.backend.Exists(ctx, path); err == nil && !exists {
		a.drop(j)
	}
}

// pruneFinished drops finished jobs whose manifest no longer exists: their
// inputs were deleted (by recovery, after a failed delete). One existence
// check per finished job, so a cycle lists nothing.
func (a *OpenJobs) pruneFinished(ctx context.Context) {
	a.mu.Lock()
	type pending struct {
		j    *openJob
		path string
	}
	var check []pending
	for _, j := range a.jobs {
		if !j.running {
			// The path is copied under mu: adopt may rewrite it.
			check = append(check, pending{j, j.manifestPath})
		}
	}
	a.mu.Unlock()
	for _, c := range check {
		if c.path == "" {
			continue
		}
		exists, err := a.backend.Exists(ctx, c.path)
		if err != nil || exists {
			continue
		}
		a.drop(c.j)
	}
}

// Open reports whether any job under prefix is open. A read planned while one
// is must not be cached: its output can appear (and its inputs become ones to
// leave out) without anything else changing.
func (a *OpenJobs) Open(prefix string) bool {
	if a == nil {
		return false
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	for out := range a.jobs {
		if strings.HasPrefix(out, prefix) {
			return true
		}
	}
	// A job whose manifest could not be read is not in jobs, but it may be
	// open under any measurement of its database (#2043): a read there must
	// not be cached, and a re-home there must wait.
	if a.unresolvedAll {
		return true
	}
	for _, db := range a.unresolved {
		if db == "" || strings.HasPrefix(prefix, db+"/") {
			return true
		}
	}
	return false
}

// ExcludedFor returns the storage keys under prefix ("db/measurement/") that
// a read must leave out so it sees each open job's rows once: the inputs of
// every job whose output is in storage. Empty in the common case.
func (a *OpenJobs) ExcludedFor(ctx context.Context, prefix string) []string {
	out, _, _ := a.excludedFor(ctx, prefix, false)
	return out
}

// ExcludedForStrict is ExcludedFor for a reader that must not guess (the
// Iceberg export): an output it cannot stat, or a manifest it cannot read,
// is an error instead of a read as main does.
func (a *OpenJobs) ExcludedForStrict(ctx context.Context, prefix string) ([]string, error) {
	out, _, err := a.excludedFor(ctx, prefix, true)
	return out, err
}

// ExcludedWithOutputsStrict is ExcludedForStrict that also names the outputs
// whose inputs it leaves out: for each of them the output holds every row of
// the inputs left out, so an export that leaves those inputs out must keep
// the output, whatever its crash-recovery manifest says (#1722).
func (a *OpenJobs) ExcludedWithOutputsStrict(ctx context.Context, prefix string) (excluded, outputs []string, err error) {
	return a.excludedFor(ctx, prefix, true)
}

func (a *OpenJobs) excludedFor(ctx context.Context, prefix string, strict bool) (excluded, outputs []string, err error) {
	if a == nil {
		return nil, nil, nil
	}
	a.mu.Lock()
	var jobs []*openJob
	for out, j := range a.jobs {
		if strings.HasPrefix(out, prefix) {
			jobs = append(jobs, j)
		}
	}
	a.mu.Unlock()
	var out, outs []string
	for _, j := range jobs {
		size, err := a.backend.StatFile(ctx, j.output)
		if err != nil && strict {
			return nil, nil, fmt.Errorf("stat compaction output %s: %w", j.output, err)
		}
		if err != nil || size < 0 {
			// Absent (or unknown): read as main does; see the type comment.
			continue
		}
		a.mu.Lock()
		first := !j.seen
		j.seen = true
		a.mu.Unlock()
		if first {
			if fn := a.onOutputSeen.Load(); fn != nil {
				(*fn)()
			}
		}
		in, err := a.inputsOf(ctx, j)
		if err != nil && strict {
			return nil, nil, err
		}
		if len(in) > 0 {
			out = append(out, in...)
			outs = append(outs, j.output)
		}
	}
	return out, outs, nil
}

// inputsOf is the job's input list from its manifest, read once. A manifest
// gone with the output in place means the inputs were deleted: the job is
// over and its entry goes. An unreadable or unparsable manifest falls back to
// the parent's candidates; only the unreadable one is reported, as the other
// will not change by asking again.
func (a *OpenJobs) inputsOf(ctx context.Context, j *openJob) ([]string, error) {
	a.mu.Lock()
	if j.inputs != nil {
		in := j.inputs
		a.mu.Unlock()
		return in, nil
	}
	path, cand := j.manifestPath, j.candidates
	a.mu.Unlock()
	data, err := a.backend.Read(ctx, path)
	if err != nil {
		if storage.IsNotFound(err) {
			a.drop(j)
			return nil, nil
		}
		return cand, fmt.Errorf("read compaction manifest %s: %w", path, err)
	}
	var man Manifest
	if json.Unmarshal(data, &man) != nil {
		return cand, nil
	}
	a.mu.Lock()
	j.inputs = man.InputFiles
	a.mu.Unlock()
	return man.InputFiles, nil
}

// drop removes j if it is still the entry for its output and not running.
func (a *OpenJobs) drop(j *openJob) {
	a.mu.Lock()
	cur, ok := a.jobs[j.output]
	removed := ok && cur == j && !cur.running
	if removed {
		delete(a.jobs, j.output)
	}
	a.mu.Unlock()
	if removed {
		a.gen.Add(1)
	}
}
