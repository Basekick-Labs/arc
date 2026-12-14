package compaction

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// flakyManifestBackend fails List and Read of chosen manifest paths with a
// transient error until told to recover, standing in for throttling, a
// timeout or expired credentials at boot (#2043).
type flakyManifestBackend struct {
	storage.Backend
	mu        sync.Mutex
	listFails int             // List calls left to fail
	readFails map[string]int  // path -> Read calls left to fail; -1 = until healed
	vanish    map[string]bool // path -> delete the manifest right after a successful Read
}

var errTransient = errors.New("connection reset by peer")

func (b *flakyManifestBackend) List(ctx context.Context, prefix string) ([]string, error) {
	b.mu.Lock()
	fail := prefix == ManifestBasePath+"/" && b.listFails != 0
	if fail && b.listFails > 0 {
		b.listFails--
	}
	b.mu.Unlock()
	if fail {
		return nil, errTransient
	}
	return b.Backend.List(ctx, prefix)
}

func (b *flakyManifestBackend) Read(ctx context.Context, path string) ([]byte, error) {
	b.mu.Lock()
	n := b.readFails[path]
	if n > 0 {
		b.readFails[path] = n - 1
	}
	vanish := b.vanish[path]
	b.mu.Unlock()
	if n != 0 {
		return nil, errTransient
	}
	data, err := b.Backend.Read(ctx, path)
	if err == nil && vanish {
		// Recovery completes the job between this read and the adoption.
		_ = b.Backend.Delete(ctx, path)
	}
	return data, err
}

func (b *flakyManifestBackend) heal() {
	b.mu.Lock()
	b.listFails = 0
	for p := range b.readFails {
		b.readFails[p] = 0
	}
	b.mu.Unlock()
}

// fastOpenJobsRetries shortens the retry pacing for a test.
func fastOpenJobsRetries(t *testing.T, budget time.Duration) {
	t.Helper()
	saved := []time.Duration{openJobsStartupRetryBudget, openJobsStartupBackoff, openJobsStartupBackoffMax, openJobsResolveBackoff, openJobsResolveBackoffMax}
	openJobsStartupRetryBudget = budget
	openJobsStartupBackoff, openJobsStartupBackoffMax = time.Millisecond, 5*time.Millisecond
	openJobsResolveBackoff, openJobsResolveBackoffMax = time.Millisecond, 5*time.Millisecond
	t.Cleanup(func() {
		openJobsStartupRetryBudget, openJobsStartupBackoff, openJobsStartupBackoffMax, openJobsResolveBackoff, openJobsResolveBackoffMax =
			saved[0], saved[1], saved[2], saved[3], saved[4]
	})
}

type openJobsSyncRig struct {
	m       *Manager
	b       *flakyManifestBackend
	path    string // the surviving manifest
	output  string
	input   string
	ctx     context.Context
	cleanup func()
}

// newOpenJobsSyncRig leaves what a crash between a legacy job's upload and
// its input delete leaves: the output, the input and the manifest.
func newOpenJobsSyncRig(t *testing.T) *openJobsSyncRig {
	t.Helper()
	local, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	b := &flakyManifestBackend{Backend: local, readFails: map[string]int{}, vanish: map[string]bool{}}
	m := &Manager{OpenJobs: NewOpenJobs(b), ManifestManager: NewManifestManager(b, zerolog.Nop()), logger: zerolog.Nop()}
	ctx := context.Background()
	r := &openJobsSyncRig{m: m, b: b, ctx: ctx,
		output: "db/m/2026/10/20/10/m_crash_b1_compacted.parquet",
		input:  "db/m/2026/10/20/10/a.parquet"}
	for _, k := range []string{r.output, r.input} {
		if err := local.Write(ctx, k, []byte("parquet")); err != nil {
			t.Fatal(err)
		}
	}
	r.path, err = m.ManifestManager.WriteManifest(ctx, &Manifest{
		OutputPath: r.output, InputFiles: []string{r.input},
		Database: "db", Measurement: "m", Tier: "hourly", JobID: "crash",
	})
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func (r *openJobsSyncRig) excludesInput(t *testing.T) bool {
	t.Helper()
	got := excluded(r.m.OpenJobs, "db/m/")
	return len(got) == 1 && got[0] == r.input
}

func TestSyncOpenJobsSeedsASurvivingManifest(t *testing.T) {
	fastOpenJobsRetries(t, time.Second)
	r := newOpenJobsSyncRig(t)
	if !r.m.SyncOpenJobs(r.ctx) {
		t.Fatal("SyncOpenJobs reported unread manifests on a healthy store")
	}
	if !r.excludesInput(t) {
		t.Fatalf("excluded %v, want the interrupted job's input", excluded(r.m.OpenJobs, "db/m/"))
	}
}

// A read that fails for a moment at boot is retried before queries are
// served, instead of leaving the job out (#2043).
func TestSyncOpenJobsRetriesATransientRead(t *testing.T) {
	fastOpenJobsRetries(t, time.Second)
	r := newOpenJobsSyncRig(t)
	r.b.readFails[r.path] = 3
	if !r.m.SyncOpenJobs(r.ctx) {
		t.Fatal("a read that recovers within the retry budget was left unresolved")
	}
	if !r.excludesInput(t) {
		t.Fatalf("excluded %v, want the interrupted job's input", excluded(r.m.OpenJobs, "db/m/"))
	}
}

// A manifest still unreadable when the startup budget runs out keeps its
// database open (reads there are not cached, a re-home there waits), and the
// background resolver adopts the job once the manifest reads.
func TestSyncOpenJobsLeavesAnUnreadableManifestToTheResolver(t *testing.T) {
	fastOpenJobsRetries(t, 20*time.Millisecond)
	r := newOpenJobsSyncRig(t)
	r.b.readFails[r.path] = -1
	if r.m.SyncOpenJobs(r.ctx) {
		t.Fatal("SyncOpenJobs reported everything read while a manifest is unreadable")
	}
	if len(r.m.OpenJobs.jobs) != 0 {
		t.Fatal("a job was registered from a manifest that was never read")
	}
	if !r.m.OpenJobs.Open("db/m/") {
		t.Error("the unreadable manifest's database is not reported open")
	}
	if r.m.OpenJobs.Open("db2/m/") {
		t.Error("a sibling database (db2) is reported open for db's manifest")
	}

	r.b.heal()
	r.m.ResolveOpenJobs(r.ctx)
	if !r.excludesInput(t) {
		t.Fatalf("after the resolver: excluded %v, want the interrupted job's input", excluded(r.m.OpenJobs, "db/m/"))
	}
	if !r.m.openJobsPending.empty() || r.m.OpenJobs.unresolved != nil && len(r.m.OpenJobs.unresolved) != 0 {
		t.Error("the manifest is still recorded as unresolved after it was read")
	}
}

// With the listing failing, no database is known to be safe.
func TestSyncOpenJobsListingFailureOpensEveryDatabase(t *testing.T) {
	fastOpenJobsRetries(t, 20*time.Millisecond)
	r := newOpenJobsSyncRig(t)
	r.b.listFails = -1
	if r.m.SyncOpenJobs(r.ctx) {
		t.Fatal("SyncOpenJobs reported everything read while the listing fails")
	}
	if !r.m.OpenJobs.Open("other/m/") {
		t.Error("a failed listing must report every database open")
	}
	r.b.heal()
	r.m.ResolveOpenJobs(r.ctx)
	if !r.excludesInput(t) {
		t.Fatalf("after the listing recovered: excluded %v, want the input", excluded(r.m.OpenJobs, "db/m/"))
	}
	if r.m.OpenJobs.Open("other/m/") {
		t.Error("every database still reported open after the listing recovered")
	}
}

// A manifest that is gone or unparseable is done with, not unresolved.
func TestSyncOpenJobsSkipsGoneAndUnparseableManifests(t *testing.T) {
	fastOpenJobsRetries(t, 20*time.Millisecond)
	r := newOpenJobsSyncRig(t)
	bad := ManifestBasePath + "/hourly/db/torn.json"
	if err := r.b.Backend.Write(r.ctx, bad, []byte("{not json")); err != nil {
		t.Fatal(err)
	}
	if !r.m.SyncOpenJobs(r.ctx) {
		t.Fatalf("pending %+v: an unparseable manifest is not a transient failure", r.m.openJobsPending)
	}
}

// The startup pass only adds: a finished job a cycle registered meanwhile
// (the schedulers start before SyncOpenJobs) keeps its entry even though the
// pass could not read its manifest.
func TestSyncOpenJobsKeepsACycleRegisteredJob(t *testing.T) {
	fastOpenJobsRetries(t, 20*time.Millisecond)
	r := newOpenJobsSyncRig(t)
	r.m.OpenJobs.register(r.output, r.path, []string{r.input})
	r.m.OpenJobs.finish(r.output, false) // its inputs are not all deleted
	r.b.readFails[r.path] = -1
	r.m.SyncOpenJobs(r.ctx)
	if _, ok := r.m.OpenJobs.jobs[r.output]; !ok {
		t.Fatal("the startup pass dropped a job a cycle had registered")
	}
}

// Read, then recovery completed the job before the adoption: the entry is
// dropped at once, not left for a prune this node may never run.
func TestSyncOpenJobsDropsAJobRecoveryCompletedBeforeTheAdoption(t *testing.T) {
	fastOpenJobsRetries(t, 20*time.Millisecond)
	r := newOpenJobsSyncRig(t)
	r.b.vanish[r.path] = true
	r.m.SyncOpenJobs(r.ctx)
	if _, ok := r.m.OpenJobs.jobs[r.output]; ok {
		t.Fatal("an adoption whose manifest was deleted meanwhile left an entry")
	}
}

// Manifests not even attempted before the startup context ended are
// unresolved, not skipped: the bare continue that dropped them is the bug.
func TestSyncOpenJobsCountsManifestsNotReachedAsUnresolved(t *testing.T) {
	fastOpenJobsRetries(t, 20*time.Millisecond)
	r := newOpenJobsSyncRig(t)
	paths, err := r.m.ManifestManager.ListManifests(r.ctx)
	if err != nil || len(paths) != 1 {
		t.Fatalf("listing: %v %v", paths, err)
	}
	ctx, cancel := context.WithCancel(r.ctx)
	cancel()
	// The listing must succeed for the reads to be the ones cut short.
	pending := r.m.openJobsPass(ctx, openJobsPending{paths: map[string]string{r.path: "db"}})
	if _, ok := pending.paths[r.path]; !ok {
		t.Fatalf("a manifest not read before the context ended was dropped: %+v", pending)
	}
}

// Shutdown: the resolver returns promptly once its context is cancelled.
func TestResolveOpenJobsStopsOnCancel(t *testing.T) {
	fastOpenJobsRetries(t, 20*time.Millisecond)
	r := newOpenJobsSyncRig(t)
	r.b.readFails[r.path] = -1
	r.m.SyncOpenJobs(r.ctx)
	ctx, cancel := context.WithCancel(r.ctx)
	done := make(chan struct{})
	go func() { r.m.ResolveOpenJobs(ctx); close(done) }()
	time.Sleep(20 * time.Millisecond)
	cancel()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("ResolveOpenJobs did not return after its context was cancelled")
	}
}

// The resolver adopts while cycles prune: adopt rewrites an entry's manifest
// path under mu, so pruneFinished and dropIfManifestGone must read it under
// mu too (go test -race).
func TestAdoptRacesPruneFinishedSafely(t *testing.T) {
	r := newOpenJobsSyncRig(t)
	o := r.m.OpenJobs
	o.register(r.output, r.path, []string{r.input})
	o.finish(r.output, false)
	man := &Manifest{OutputPath: r.output, InputFiles: []string{r.input}}
	var wg sync.WaitGroup
	wg.Add(3)
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			o.adopt(map[string]*Manifest{r.path: man})
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			o.pruneFinished(r.ctx)
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 500; i++ {
			o.dropIfManifestGone(r.ctx, r.output)
		}
	}()
	wg.Wait()
}
