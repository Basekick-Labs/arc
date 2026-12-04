package cluster

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/compaction"
)

// #2024: an input another compaction job committed is left to the delete
// workers while they still hold its unlink for that job's output
// (waitStagedAdoption: this node keeps the job's staged copy, and its wait
// has not run out). Reads count the input until the output is in place.
func TestStagedInputUnlinkKeepsACompactionInputWhileTheWorkerWaits2024(t *testing.T) {
	r := newRewriteUnlinkRig(t) // the stale-local journal is running
	ctx := context.Background()
	sc := r.c.StagedCommitter()
	job := r.job("j9") // its output staged here: StagedJobDir("j9") exists
	in := stHour + "in.parquet"
	r.write(in, "rows")

	if got := sc.InputUnlink(ctx, in); got != compaction.InputDeleteHere {
		t.Fatalf("no recorded manifest delete: %v, want DeleteHere", got)
	}
	r.c.noteLocalDeleted(in, "retention:cpu")
	if got := sc.InputUnlink(ctx, in); got != compaction.InputDeleteHere {
		t.Fatalf("a retention removal: %v, want DeleteHere", got)
	}
	r.c.noteLocalDeleted(in, "compaction:j8") // no staged copy of j8 here
	if got := sc.InputUnlink(ctx, in); got != compaction.InputDeleteHere {
		t.Fatalf("a job whose output this node does not stage: %v, want DeleteHere", got)
	}
	r.c.noteLocalDeleted(in, "compaction:j9")
	if got := sc.InputUnlink(ctx, in); got != compaction.InputKept {
		t.Fatalf("the worker has not reached it yet: %v, want Kept", got)
	}
	r.c.staged.waitUntil.Store("j9", time.Now().Add(time.Minute))
	if got := sc.InputUnlink(ctx, in); got != compaction.InputKept {
		t.Fatalf("the worker is waiting: %v, want Kept", got)
	}
	r.c.staged.waitUntil.Store("j9", time.Now().Add(-time.Second))
	if got := sc.InputUnlink(ctx, in); got != compaction.InputDeleteHere {
		t.Fatalf("the worker's wait ran out: %v, want DeleteHere", got)
	}
	r.c.staged.waitUntil.Delete("j9")

	// Without the journal a crash leftover would never be swept.
	seen := r.c.stale.seen.Load()
	r.c.stale.seen.Store(nil)
	if got := sc.InputUnlink(ctx, in); got != compaction.InputDeleteHere {
		t.Fatalf("no journal: %v, want DeleteHere", got)
	}
	r.c.stale.seen.Store(seen)

	// The output moved into place: no staged copy, nothing to wait for.
	if err := os.RemoveAll(filepath.Join(r.root, compaction.StagedJobDir(job.JobID))); err != nil {
		t.Fatal(err)
	}
	if got := sc.InputUnlink(ctx, in); got != compaction.InputDeleteHere {
		t.Fatalf("staged copy gone: %v, want DeleteHere", got)
	}
}

// Only a compaction's input is left to the workers this way: a DELETE
// rewrite's old file recorded by its delete callback is still queued with the
// rewrite's wait (#2022), which a restart re-derives.
func TestStagedInputUnlinkRewriteStaysQueued2024(t *testing.T) {
	r := newRewriteUnlinkRig(t)
	startedDeleteWorkers(r.c)
	r.c.noteLocalDeleted(r.old, deleteRewriteReason)
	if got := r.c.StagedCommitter().InputUnlink(context.Background(), r.old); got != compaction.InputQueued {
		t.Fatalf("%v, want Queued", got)
	}
}
