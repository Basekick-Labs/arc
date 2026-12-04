package cluster

import (
	"context"
	"testing"

	"github.com/basekick-labs/arc/internal/compaction"
)

// #2024: an input another compaction job committed is left to the delete
// workers while that job's output is not readable on this node: reads count
// the input until then, and the queued unlink waits for the output.
func TestStagedInputUnlinkKeepsACompactionInputUntilItsOutputIsHere2024(t *testing.T) {
	r := stagedRig(t)
	ctx := context.Background()
	sc := r.c.StagedCommitter()
	job := r.job("j9") // its output staged here, not yet at its final path
	r.commitJob(job)
	in := job.Inputs[0].Path
	if sc.Registered(in) || !r.exists(in) {
		t.Fatal("setup: the input should have left the manifest and still be on disk")
	}

	if got := sc.InputUnlink(ctx, in); got != compaction.InputDeleteHere {
		t.Fatalf("no recorded manifest delete: %v, want DeleteHere", got)
	}
	r.c.noteLocalDeleted(in, "retention:cpu")
	if got := sc.InputUnlink(ctx, in); got != compaction.InputDeleteHere {
		t.Fatalf("a retention removal: %v, want DeleteHere", got)
	}
	r.c.noteLocalDeleted(in, "compaction:j8")
	if got := sc.InputUnlink(ctx, in); got != compaction.InputKept {
		t.Fatalf("a job with no output registered: %v, want Kept", got)
	}
	r.c.noteLocalDeleted(in, "compaction:j9")
	if got := sc.InputUnlink(ctx, in); got != compaction.InputKept {
		t.Fatalf("output not here yet: %v, want Kept", got)
	}
	r.write(job.Output.Path, "short")
	if got := sc.InputUnlink(ctx, in); got != compaction.InputKept {
		t.Fatalf("output here at another size: %v, want Kept", got)
	}
	r.write(job.Output.Path, "output of j9")
	if got := sc.InputUnlink(ctx, in); got != compaction.InputDeleteHere {
		t.Fatalf("output here: %v, want DeleteHere", got)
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
