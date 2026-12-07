package compaction

import (
	"context"
	"path/filepath"
	"testing"
)

// #2022: a job that ends without a commit removes this node's copy of an
// input the manifest no longer lists only when the cluster says nothing else
// owns that removal. A re-home job's source (Kept) waits for this node's
// reads from before its latch; a DELETE rewrite's old file (Queued) waits in
// the delete workers for its rewrite. Both were unlinked at once before.

func (r *backlogRig) exists(p string) bool {
	r.t.Helper()
	ok, err := r.backend.Exists(context.Background(), p)
	if err != nil {
		r.t.Fatal(err)
	}
	return ok
}

// The backlog pass drops a waiting job whose input left the manifest (the
// synced route): its inputs are removed or left as InputUnlink answers, and
// the job is dropped either way.
func TestBacklogDeadDropAsksBeforeUnlinking2022(t *testing.T) {
	r := newBacklogRig(t, 4, 3)
	kept, queued, here := r.jobs[0].Inputs[0].Path, r.jobs[1].Inputs[0].Path, r.jobs[2].Inputs[0].Path
	r.c.unlink = map[string]InputUnlinkDecision{kept: InputKept, queued: InputQueued}
	for _, j := range r.jobs {
		delete(r.c.registered, j.Inputs[0].Path)
	}
	r.poll()
	if r.left() != 0 {
		t.Fatalf("%d manifests left; a job whose input is held elsewhere must still be dropped", r.left())
	}
	if got := r.w.StagedDeadDropped(); got != 3 {
		t.Fatalf("StagedDeadDropped = %d, want 3", got)
	}
	if !r.exists(kept) {
		t.Fatal("a re-home job's source was unlinked by the compactor, before this node's reads from before its latch ended")
	}
	if !r.exists(queued) {
		t.Fatal("a DELETE rewrite's old file was unlinked by the compactor, before its rewrite reached this node")
	}
	if r.exists(here) {
		t.Fatal("an input nothing else holds was kept")
	}
	for _, j := range r.jobs {
		if !r.exists(j.Inputs[1].Path) {
			t.Fatalf("a registered input was removed: %s", j.Inputs[1].Path)
		}
	}
}

// endStaged on its own barrier (a refused stage or commit, an abort): the
// same answer decides.
func TestEndStagedAsksBeforeUnlinking2022(t *testing.T) {
	r := newBacklogRig(t, 4, 1)
	job := r.jobs[0]
	kept, here := job.Inputs[0].Path, job.Inputs[1].Path
	r.c.unlink = map[string]InputUnlinkDecision{kept: InputKept}
	delete(r.c.registered, kept)
	delete(r.c.registered, here)
	if !r.w.endStagedAs(context.Background(), filepath.Join(r.dir, job.JobID+".json"), job, "commit refused: inputs-changed", false) {
		t.Fatal("job not ended")
	}
	if r.left() != 0 {
		t.Fatal("manifest kept")
	}
	if !r.exists(kept) {
		t.Fatal("an input the cluster keeps was unlinked")
	}
	if r.exists(here) {
		t.Fatal("an input nothing else holds was kept")
	}
}

// The question is asked only for an input that left the manifest: a
// registered input is never this job's to remove.
func TestEndStagedAsksOnlyForUnlistedInputs2022(t *testing.T) {
	r := newBacklogRig(t, 4, 1)
	job := r.jobs[0]
	delete(r.c.registered, job.Inputs[1].Path)
	r.w.endStagedAs(context.Background(), filepath.Join(r.dir, job.JobID+".json"), job, "test", false)
	if len(r.c.asked) != 1 || r.c.asked[0] != job.Inputs[1].Path {
		t.Fatalf("asked about %v, want only the unlisted input %s", r.c.asked, job.Inputs[1].Path)
	}
}
