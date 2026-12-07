package compaction

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// #2011: a staged backlog far larger than the cluster's staged cap drains in
// a number of polls proportional to backlog/cap, with one manifest barrier
// per poll and no Stage the cluster has no slot for.

// capCluster is a fake cluster with a staged cap: per-job state, holders
// arrive at once (MinHolders 0), and Stage answers StagedFull at the cap.
type capCluster struct {
	cap        int
	staged     map[string]bool
	committed  map[string]bool
	registered map[string]bool
	// stolen: slots another node holds (count against the cap, never
	// committed here).
	stolen  int
	syncs   int
	stages  int
	fulls   int
	commits int
	// stageHook runs before a Stage applies.
	stageHook func()
	// retry: Stage answers not-now (no leader, a timeout).
	retry bool
	// unlink: InputUnlink's answer per path (absent: DeleteHere); every
	// question is recorded in asked.
	unlink map[string]InputUnlinkDecision
	asked  []string
}

func newCapCluster(capacity int) *capCluster {
	return &capCluster{cap: capacity, staged: map[string]bool{}, committed: map[string]bool{}, registered: map[string]bool{}}
}

func (c *capCluster) Stage(_ context.Context, job StagedJob) (StagedOutcome, error) {
	if c.stageHook != nil {
		c.stageHook()
	}
	c.stages++
	if c.retry {
		return StagedRetry, fmt.Errorf("no leader")
	}
	if c.committed[job.JobID] {
		return StagedCommitted, nil
	}
	if len(c.staged)+c.stolen >= c.cap {
		c.fulls++
		return StagedFull, fmt.Errorf("full")
	}
	for _, in := range job.Inputs {
		if !c.registered[in.Path] {
			return StagedRefused, fmt.Errorf("inputs-changed")
		}
	}
	c.staged[job.JobID] = true
	return StagedOK, nil
}
func (c *capCluster) Commit(_ context.Context, job StagedJob) (StagedOutcome, error) {
	c.commits++
	delete(c.staged, job.JobID)
	c.committed[job.JobID] = true
	for _, in := range job.Inputs {
		delete(c.registered, in.Path)
	}
	return StagedOK, nil
}
func (c *capCluster) Abort(_ context.Context, job, _ string) error { delete(c.staged, job); return nil }
func (c *capCluster) Status(job StagedJob) StagedStatus {
	return StagedStatus{Staged: c.staged[job.JobID], Committed: c.committed[job.JobID]}
}
func (c *capCluster) SyncManifest(context.Context) error { c.syncs++; return nil }
func (c *capCluster) Registered(p string) bool           { return c.registered[p] }
func (c *capCluster) HoldsRegistration(string) bool      { return false }
func (c *capCluster) InputUnlink(_ context.Context, p string) InputUnlinkDecision {
	c.asked = append(c.asked, p)
	return c.unlink[p]
}
func (c *capCluster) Adopt(context.Context, StagedJob) error {
	return fmt.Errorf("no adopt in this fake")
}
func (c *capCluster) ForcePull(StagedJob) {}
func (c *capCluster) OwnStaged() []string {
	var out []string
	for j := range c.staged {
		out = append(out, j)
	}
	sort.Strings(out)
	return out
}
func (c *capCluster) WakeFinisher()   {}
func (c *capCluster) StagedFree() int { return c.cap - len(c.staged) - c.stolen }

type backlogRig struct {
	t       *testing.T
	dir     string
	backend *storage.LocalBackend
	c       *capCluster
	w       *CompletionWatcher
	paused  bool
	jobs    []StagedJob
}

func newBacklogRig(t *testing.T, capacity, jobs int) *backlogRig {
	t.Helper()
	r := &backlogRig{t: t, dir: t.TempDir(), c: newCapCluster(capacity)}
	b, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = b.Close() })
	r.backend = b
	r.w = r.newWatcher()
	for i := 0; i < jobs; i++ {
		r.addJob(fmt.Sprintf("db_cpu_2026_10_13_%05d_b1", i))
	}
	return r
}

func (r *backlogRig) newWatcher() *CompletionWatcher {
	r.t.Helper()
	w, err := NewCompletionWatcher(CompletionWatcherConfig{
		Dir: r.dir, Bridge: &fakeBridge{}, PollInterval: time.Hour, Logger: zerolog.Nop(),
		PauseGate: func() bool { return r.paused }, Staged: r.c, Storage: r.backend,
	})
	if err != nil {
		r.t.Fatal(err)
	}
	return w
}

// addJob writes one job: two inputs registered in the cluster, its staged
// output at the staged key (and, committed, at its final path too, so the
// commit branch finds it in place), and its manifest.
func (r *backlogRig) addJob(id string) StagedJob {
	r.t.Helper()
	ctx := context.Background()
	var inputs []StagedInput
	for _, n := range []string{"a", "b"} {
		p := "db/cpu/2026/10/13/10/" + id + "_" + n + ".parquet"
		if err := r.backend.Write(ctx, p, []byte("in")); err != nil {
			r.t.Fatal(err)
		}
		inputs = append(inputs, StagedInput{Path: p, SizeBytes: 2, SHA256: "x"})
		r.c.registered[p] = true
	}
	out := "db/cpu/2026/10/13/10/" + id + "_out.parquet"
	body := []byte("out " + id)
	key := StagedKey(id, out)
	if err := r.backend.Write(ctx, key, body); err != nil {
		r.t.Fatal(err)
	}
	if err := r.backend.Write(ctx, out, body); err != nil { // as adopted
		r.t.Fatal(err)
	}
	sum := sha256.Sum256(body)
	job := StagedJob{JobID: id, StagedKey: key, Inputs: inputs, Output: CompactedOutput{
		Path: out, SHA256: hex.EncodeToString(sum[:]), SizeBytes: int64(len(body)), Database: "db", Measurement: "cpu"}}
	o := job.Output
	if err := writeCompletionManifest(r.dir, &CompletionManifest{JobID: id, State: CompletionStateStaged,
		StagedKey: key, StagedOutput: &o, Inputs: inputs, CreatedAt: time.Now(), UpdatedAt: time.Now()}); err != nil {
		r.t.Fatal(err)
	}
	r.jobs = append(r.jobs, job)
	return job
}

func (r *backlogRig) left() int {
	r.t.Helper()
	paths, err := listPendingCompletionManifests(r.dir)
	if err != nil {
		r.t.Fatal(err)
	}
	return len(paths)
}

func (r *backlogRig) poll() { r.w.poll(context.Background()) }

func TestBacklogDrainsInPassesNotPerJob(t *testing.T) {
	const capacity, jobs = 12, 120
	r := newBacklogRig(t, capacity, jobs)
	polls := 0
	for r.left() > 0 {
		polls++
		if polls > 2*(jobs/capacity)+4 {
			t.Fatalf("%d manifests left after %d polls (cap %d)", r.left(), polls, capacity)
		}
		syncs, fulls := r.c.syncs, r.c.fulls
		commits := r.c.commits
		r.poll()
		// One pass barrier, plus one per job that committed (commitStaged's,
		// before it removes local input copies).
		if got, want := r.c.syncs-syncs, 1+(r.c.commits-commits); got != want {
			t.Fatalf("poll %d: %d manifest barriers, want %d", polls, got, want)
		}
		if r.c.fulls != fulls {
			t.Fatalf("poll %d: a Stage sent with no free slot", polls)
		}
	}
	if r.c.commits != jobs {
		t.Fatalf("%d of %d jobs committed", r.c.commits, jobs)
	}
	r.poll() // the count follows the listing, one poll behind
	if n := r.w.StagedBacklog(); n != 0 {
		t.Fatalf("backlog %d after the drain", n)
	}
}

// Another node holds slots the local view did not show: the first full
// answer stops further Stage requests for the rest of the pass.
func TestBacklogStopsAskingAfterAFullAnswer(t *testing.T) {
	r := newBacklogRig(t, 16, 40)
	r.c.stageHook = func() { r.c.stolen = 16 } // taken between the view and the Stage
	r.poll()
	if r.c.fulls != 1 || r.c.stages != 1 {
		t.Fatalf("%d stages, %d full answers in one pass; want 1 and 1", r.c.stages, r.c.fulls)
	}
	if got := r.w.Stats()["staged_waiting_slot"]; got != 39 {
		t.Fatalf("staged_waiting_slot = %d, want 39", got)
	}
	// Jobs that waited keep no in-memory state.
	if len(r.w.stagedJobs) != 0 {
		t.Fatalf("%d job states kept for jobs that did not stage", len(r.w.stagedJobs))
	}
}

// After a restart, a job the cluster already committed is finished on the
// first poll even with no free slot: it is not queued behind jobs waiting
// for one.
func TestBacklogFinishesCommittedJobsWithNoFreeSlot(t *testing.T) {
	r := newBacklogRig(t, 4, 20)
	r.c.stolen = 4
	r.poll() // every job waits; the input check ran (next due in a minute)
	last := r.jobs[len(r.jobs)-1]
	r.c.committed[last.JobID] = true
	for _, in := range last.Inputs {
		delete(r.c.registered, in.Path)
	}
	r.poll()
	if r.left() != 19 {
		t.Fatalf("%d manifests left; the committed job was not finished", r.left())
	}
	if r.c.stages != 0 {
		t.Fatalf("%d stages with no free slot", r.c.stages)
	}
	for _, in := range last.Inputs {
		if ok, _ := r.backend.Exists(context.Background(), in.Path); ok {
			t.Fatalf("committed job's input %s still on disk", in.Path)
		}
	}
}

// Under a pause, jobs the cluster staged end; the rest wait, untouched, with
// no Raft traffic of their own.
func TestBacklogPauseEndsOnlyStagedJobs(t *testing.T) {
	r := newBacklogRig(t, 16, 30)
	r.c.staged[r.jobs[3].JobID] = true
	r.paused = true
	r.poll()
	if r.left() != 29 {
		t.Fatalf("%d manifests left, want 29", r.left())
	}
	if r.c.staged[r.jobs[3].JobID] {
		t.Fatal("the staged job was not aborted under the pause")
	}
	if r.c.stages != 0 {
		t.Fatalf("%d stages under a pause", r.c.stages)
	}
	// The pass barrier, and the ended job's own.
	if r.c.syncs != 2 {
		t.Fatalf("%d barriers under a pause, want 2", r.c.syncs)
	}
}

// A waiting job whose input left the cluster manifest can never stage: it
// ends while it waits, and stops holding its inputs out of compaction.
func TestBacklogEndsAJobThatCanNeverStage(t *testing.T) {
	r := newBacklogRig(t, 4, 10)
	r.c.stolen = 4
	dead := r.jobs[7]
	delete(r.c.registered, dead.Inputs[0].Path)
	r.poll()
	if r.left() != 9 {
		t.Fatalf("%d manifests left, want 9", r.left())
	}
	r.poll() // the next poll drops it from the cache
	if r.w.LocallyStagedInput(dead.Inputs[1].Path) {
		t.Fatal("an ended job still holds its input out of compaction")
	}
	if !r.w.LocallyStagedInput(r.jobs[0].Inputs[0].Path) {
		t.Fatal("a waiting job's input is not held")
	}
}

// PendingCommits does not read the staged backlog and does not count it.
func TestBacklogPendingCommitsSkipsStagedManifests(t *testing.T) {
	r := newBacklogRig(t, 4, 10)
	r.c.stolen = 4
	r.poll()
	n, written, err := r.w.PendingCommits()
	if err != nil || n != 0 || len(written) != 0 {
		t.Fatalf("PendingCommits = %d, %v, %v", n, written, err)
	}
	if got := r.w.StagedBacklog(); got != 10 {
		t.Fatalf("StagedBacklog = %d, want 10", got)
	}
}

func TestManagerStartsNoStagedJobAtTheBacklogLimit(t *testing.T) {
	m := &Manager{logger: zerolog.Nop()}
	backlog, staged := stagedBacklogLimit, true
	m.SetStagedCommit(func() bool { return staged }, nil, nil)
	m.SetStagedBacklog(func() int { return backlog }, func() int { return 7 })
	if !m.stagedBacklogFull() {
		t.Fatal("a staged job starts at the backlog limit")
	}
	if st := m.Stats(); st["staged_backlog"] != stagedBacklogLimit || st["staged_waiting_slot"] != 7 {
		t.Fatalf("stats: staged_backlog %v, staged_waiting_slot %v", st["staged_backlog"], st["staged_waiting_slot"])
	}
	backlog = stagedBacklogLimit - 1
	if m.stagedBacklogFull() {
		t.Fatal("no staged job starts below the limit")
	}
	backlog, staged = stagedBacklogLimit, false
	if m.stagedBacklogFull() {
		t.Fatal("a legacy (not staged) job is held back by the staged backlog")
	}
}

// endStaged on a job its fresh view shows committed (a caller acting on an
// older view: Abort answers nil for a committed job) finishes it instead:
// its observers run, as a commit's do.
func TestEndStagedFinishesACommittedJob(t *testing.T) {
	r := newBacklogRig(t, 4, 1)
	var observed [][]string
	w, err := NewCompletionWatcher(CompletionWatcherConfig{
		Dir: r.dir, Bridge: &fakeBridge{}, PollInterval: time.Hour, Logger: zerolog.Nop(),
		PauseGate: func() bool { return false }, Staged: r.c, Storage: r.backend,
		OnCommitted: func(in []string) error { observed = append(observed, in); return nil },
	})
	if err != nil {
		t.Fatal(err)
	}
	job := r.jobs[0]
	r.c.committed[job.JobID] = true
	for _, in := range job.Inputs {
		delete(r.c.registered, in.Path)
	}
	w.endStaged(context.Background(), filepath.Join(r.dir, job.JobID+".json"), job, "a compaction pause started")
	if len(observed) != 1 {
		t.Fatalf("observers ran %d times; a committed job was ended, not finished", len(observed))
	}
	if r.left() != 0 {
		t.Fatal("manifest kept")
	}
}

// A manifest that became staged after the poll listed it reaches applyOne:
// with a staged commit wired it is left to the next poll's backlog pass,
// which syncs the manifest first.
func TestApplyOneLeavesStagedManifestsToTheBacklog(t *testing.T) {
	r := newBacklogRig(t, 4, 1)
	r.w.applyOne(context.Background(), filepath.Join(r.dir, r.jobs[0].JobID+".json"))
	if r.c.stages != 0 || r.c.syncs != 0 {
		t.Fatalf("applyOne drove a staged manifest: %d stages, %d barriers", r.c.stages, r.c.syncs)
	}
}

// A pause that starts during the pass: the jobs still waiting are left for
// it to end, not ended one by one (a barrier each).
func TestBacklogPauseMidPassLeavesTheRestWaiting(t *testing.T) {
	r := newBacklogRig(t, 64, 30)
	r.c.stageHook = func() { r.paused = true }
	r.poll()
	if r.c.stages != 1 || r.left() != 30 {
		t.Fatalf("%d stages, %d manifests left; want 1 and 30", r.c.stages, r.left())
	}
	if r.c.syncs != 1 {
		t.Fatalf("%d barriers; the waiting jobs were ended under the pause", r.c.syncs)
	}
	if got := r.w.StagedWaiting(); got != 29 {
		t.Fatalf("StagedWaiting = %d, want 29", got)
	}
}

// A Stage answered not-now (no leader, a timeout) stops further Stage
// requests for the pass, like a full answer.
func TestBacklogStopsAskingAfterARetryAnswer(t *testing.T) {
	r := newBacklogRig(t, 64, 30)
	r.c.retry = true
	r.poll()
	if r.c.stages != 1 {
		t.Fatalf("%d Stage requests after a not-now answer, want 1", r.c.stages)
	}
	if got := r.w.StagedWaiting(); got != 29 {
		t.Fatalf("StagedWaiting = %d, want 29", got)
	}
}

// The waiting count does not outlive the backlog.
func TestBacklogWaitingResetsWhenTheBacklogEmpties(t *testing.T) {
	r := newBacklogRig(t, 4, 6)
	r.c.stolen = 4
	r.poll()
	if r.w.StagedWaiting() == 0 {
		t.Fatal("no job waited")
	}
	// The manifests go while their jobs wait (an operator, a restore).
	for _, j := range r.jobs {
		if err := os.Remove(filepath.Join(r.dir, j.JobID+".json")); err != nil {
			t.Fatal(err)
		}
	}
	r.poll()
	if got := r.w.StagedWaiting(); got != 0 || r.left() != 0 {
		t.Fatalf("StagedWaiting = %d with %d manifests left", got, r.left())
	}
}

// Waiting jobs whose inputs left the manifest are dropped on the pass's
// barrier, not one barrier each.
func TestBacklogDropsDeadJobsOnThePassBarrier(t *testing.T) {
	r := newBacklogRig(t, 4, 30)
	for _, j := range r.jobs {
		delete(r.c.registered, j.Inputs[0].Path)
	}
	r.poll()
	if r.left() != 0 {
		t.Fatalf("%d manifests left", r.left())
	}
	if r.c.syncs != 1 {
		t.Fatalf("%d barriers for 30 dead jobs, want 1 (the pass's)", r.c.syncs)
	}
	if got := r.w.StagedDeadDropped(); got != 30 {
		t.Fatalf("StagedDeadDropped = %d, want 30", got)
	}
	for _, j := range r.jobs {
		if ok, _ := r.backend.Exists(context.Background(), j.Inputs[0].Path); ok {
			t.Fatalf("local copy of a removed input kept: %s", j.Inputs[0].Path)
		}
	}
}

// The drop budget bounds a pass: past it, dead jobs wait for the next pass,
// which checks inputs again at once; a job after them that can stage still
// stages in the first pass.
func TestBacklogDropBudgetSpreadsDropsAcrossPasses(t *testing.T) {
	old := backlogDropBudget
	backlogDropBudget = time.Nanosecond // one drop per pass
	t.Cleanup(func() { backlogDropBudget = old })
	r := newBacklogRig(t, 64, 6)
	for _, j := range r.jobs[:5] {
		delete(r.c.registered, j.Inputs[0].Path)
	}
	live := r.jobs[5]
	r.poll()
	if !r.c.staged[live.JobID] {
		t.Fatal("a job after the dead ones did not stage in the pass that hit the budget")
	}
	if got := r.w.StagedDeadDropped(); got != 1 {
		t.Fatalf("dropped %d in the first pass, want 1", got)
	}
	for i := 2; i <= 5; i++ {
		r.poll()
		if got := r.w.StagedDeadDropped(); got != i {
			t.Fatalf("after pass %d: dropped %d; the next pass did not continue", i, got)
		}
	}
}

// A pause that starts after the pass looked: a dead job is not ended on the
// pass's view (a restore could put its inputs back).
func TestBacklogDeadDropStopsAtAPause(t *testing.T) {
	r := newBacklogRig(t, 4, 3)
	for _, j := range r.jobs {
		delete(r.c.registered, j.Inputs[0].Path)
	}
	m, err := readCompletionManifest(filepath.Join(r.dir, r.jobs[0].JobID+".json"))
	if err != nil {
		t.Fatal(err)
	}
	job, _ := stagedJobOf(m)
	r.paused = true
	if r.w.endStagedAs(context.Background(), filepath.Join(r.dir, job.JobID+".json"), job, "test", true) {
		t.Fatal("ended under a pause")
	}
	if ok, _ := r.backend.Exists(context.Background(), job.Inputs[0].Path); !ok {
		t.Fatal("an input removed under a pause")
	}
}

// Dead jobs met between the minute's input checks: the first one's Stage is
// refused (its input changed); the pass then checks the rest on its own view
// and drops them within the budget, instead of a Stage and a barrier each.
func TestBacklogRefusedStageSwitchesTheRestToTheDropPath(t *testing.T) {
	r := newBacklogRig(t, 64, 30)
	for _, j := range r.jobs {
		delete(r.c.registered, j.Inputs[0].Path)
	}
	r.w.lastBacklogInputCheck = time.Now() // the minute's check just ran
	r.poll()
	if r.left() != 0 {
		t.Fatalf("%d manifests left", r.left())
	}
	if r.c.stages != 1 {
		t.Fatalf("%d Stage requests for 30 dead jobs, want 1", r.c.stages)
	}
	// The pass's barrier and the refused job's own.
	if r.c.syncs != 2 {
		t.Fatalf("%d barriers, want 2", r.c.syncs)
	}
	if got := r.w.StagedDeadDropped(); got != 29 {
		t.Fatalf("StagedDeadDropped = %d, want 29", got)
	}
}
