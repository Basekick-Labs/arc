package cluster

import (
	"context"
	"testing"
	"time"

	"github.com/basekick-labs/arc/internal/cluster/raft"
	"github.com/basekick-labs/arc/internal/compaction"
)

// #2022: the compactor asks before it unlinks an input of a job that ended
// without a commit.

// startedDeleteWorkers marks the delete workers as running without starting
// them: the test runs unlinkOne itself.
func startedDeleteWorkers(c *Coordinator) {
	c.deletePendingMu.Lock()
	c.deleteWake = make(chan struct{}, 1)
	c.deletePendingMu.Unlock()
}

// A DELETE rewrite's old file whose rewrite is not here yet is queued with
// the rewrite's reason, so the workers keep it until the rewrite lands, and
// is tracked for reads, as rederiveRewriteUnlinks does after a restart.
func TestStagedInputUnlinkQueuesARewritesOldFile2022(t *testing.T) {
	r := newRewriteUnlinkRig(t)
	ctx := context.Background()
	sc := r.c.StagedCommitter()

	// Without the delete workers nothing would take a queued unlink.
	if got := sc.InputUnlink(ctx, r.old); got != compaction.InputDeleteHere {
		t.Fatalf("no workers: %v, want DeleteHere", got)
	}

	startedDeleteWorkers(r.c)
	if got := sc.InputUnlink(ctx, r.old); got != compaction.InputQueued {
		t.Fatalf("%v, want Queued", got)
	}
	if got := r.pending(); len(got) != 1 || got[0] != r.old {
		t.Fatalf("pending %v", got)
	}
	r.c.open.mu.Lock()
	d, tracked := r.c.open.localDeleted[r.old]
	r.c.open.mu.Unlock()
	if !tracked || d.reason != deleteRewriteReason {
		t.Fatalf("not tracked for reads as a rewrite's old file: %v %+v", tracked, d)
	}
	// The worker takes it with the rewrite's reason and parks it.
	r.c.deletePendingMu.Lock()
	item := r.c.deletePending[0]
	r.c.deletePending = nil
	r.c.deletePendingMu.Unlock()
	r.c.unlinkOne(item, nil)
	if !r.exists(r.old) || !r.c.unlinkDeferred(r.old) {
		t.Fatal("the old file was unlinked before its rewrite arrived")
	}

	// Once the rewrite is here, nothing holds it: the compactor removes it.
	r.write(r.rw, r.rwBody)
	if got := sc.InputUnlink(ctx, r.old); got != compaction.InputDeleteHere {
		t.Fatalf("rewrite here: %v, want DeleteHere", got)
	}
}

// An input with no rewrite family, or one the manifest no longer has a
// rewrite for, is the compactor's to remove.
func TestStagedInputUnlinkDeletesHereWithoutAHold2022(t *testing.T) {
	r := newRewriteUnlinkRig(t)
	startedDeleteWorkers(r.c)
	ctx := context.Background()
	plain := stHour + "cpu_7.parquet"
	r.write(plain, "rows")
	if got := r.c.StagedCommitter().InputUnlink(ctx, plain); got != compaction.InputDeleteHere {
		t.Fatalf("plain input: %v, want DeleteHere", got)
	}
	// Newer than the registered member of its family: not the file a
	// DELETE rewrite replaced (rederiveRewriteUnlinks' rule).
	newer := stHour + "cpu_1_rewrite_9.parquet"
	r.write(newer, "rows")
	if got := r.c.StagedCommitter().InputUnlink(ctx, newer); got != compaction.InputDeleteHere {
		t.Fatalf("newer than its rewrite family: %v, want DeleteHere", got)
	}
	if err := r.c.raftNode.DeleteFile(r.rw, "compaction:j9", 5*time.Second); err != nil {
		t.Fatal(err)
	}
	if got := r.c.StagedCommitter().InputUnlink(ctx, r.old); got != compaction.InputDeleteHere {
		t.Fatalf("rewrite no longer registered: %v, want DeleteHere", got)
	}
	if got := r.pending(); len(got) != 0 {
		t.Fatalf("queued %v", got)
	}
}

// A re-home job's source is kept for the job, which unlinks it once this
// node's reads from before its latch end; so is the source of a job this
// node records. A staged job cannot be written over a source a job owns.
func TestStagedInputUnlinkKeepsARehomeSource2022(t *testing.T) {
	c := originRig(t, "writer-1", RoleWriter)
	inScope := append([]string{raft.CapabilityRehomeInScope}, rhList...)
	capNodes(t, c, map[string][]string{"raft-1": inScope, "writer-1": inScope, "writer-2": inScope, "reader-1": inScope})
	c.maybeEnableCompactionCommit()
	waitFSM(t, c.CompactionCommitActive)
	c.maybeEnableRehome()
	waitFSM(t, c.raftNode.FSM().RehomeEnabled)
	in := makeFileEntry("testdb/cpu/2026/10/12/10/x.parquet", []byte("x"), "writer-1")
	in.CreatedAt = time.Now()
	if err := c.raftNode.RegisterFile(in, 5*time.Second); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	sc := c.StagedCommitter()
	if _, _, ok := c.CompactionInputLookup(in.Path); !ok {
		t.Fatal("a registered hot file is not a compaction input")
	}
	if got := sc.InputUnlink(ctx, in.Path); got != compaction.InputDeleteHere {
		t.Fatalf("before the job: %v, want DeleteHere", got)
	}
	if err := c.RehomeStage(ctx, raft.StageRehomePayload{Job: "ab12", Database: "testdb", Measurement: "cpu",
		Source:  raft.CompactionInput{Path: in.Path, SizeBytes: in.SizeBytes, SHA256: in.SHA256},
		Outputs: []raft.RehomeOutput{{Key: "testdb/cpu/2026/10/11/10/o.parquet", StagedKey: raft.RehomeStagedKey("ab12", 0), SizeBytes: 1, SHA256: "s"}},
		Now:     time.Now()}); err != nil {
		t.Fatal(err)
	}
	if got := sc.InputUnlink(ctx, in.Path); got != compaction.InputKept {
		t.Fatalf("a live job's source: %v, want Kept", got)
	}
	if _, _, ok := c.CompactionInputLookup(in.Path); ok {
		t.Fatal("a re-home job's source offered as a compaction input")
	}
	other := "testdb/cpu/2026/10/12/10/y.parquet"
	c.SetRehomeLocalSources(func(p string) bool { return p == other })
	if got := sc.InputUnlink(ctx, other); got != compaction.InputKept {
		t.Fatalf("a recorded job's source: %v, want Kept", got)
	}
}
