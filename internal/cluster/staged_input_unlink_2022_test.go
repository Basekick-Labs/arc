package cluster

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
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

// Without the stale-local journal (cluster.replication_catchup_enabled off,
// or before it opens) a queued unlink could not be found again after a
// restart, and the delete workers do not hold a rewrite's old file either:
// the compactor removes it, nothing is queued.
func TestStagedInputUnlinkNeedsTheJournal2022(t *testing.T) {
	r := newRewriteUnlinkRig(t)
	startedDeleteWorkers(r.c)
	r.c.stale.seen.Store(nil)
	if got := r.c.StagedCommitter().InputUnlink(context.Background(), r.old); got != compaction.InputDeleteHere {
		t.Fatalf("no journal: %v, want DeleteHere", got)
	}
	if got := r.pending(); len(got) != 0 {
		t.Fatalf("queued %v", got)
	}
}

// The route #2022 names for a DELETE: a local job is staged, a DELETE then
// rewrites one of its inputs (the FSM fences only re-home and finalizing
// object jobs' paths), its commit is refused, and the input the watcher
// would unlink on the abort is held for the rewrite instead.
func TestStagedJobInputRewrittenByADeleteIsQueued2022(t *testing.T) {
	r := newRewriteUnlinkRig(t)
	startedDeleteWorkers(r.c)
	sc := r.c.StagedCommitter()
	ctx := context.Background()
	job := r.job("j1")
	if out, err := sc.Stage(ctx, job); out != compaction.StagedOK {
		t.Fatalf("stage: %v %v", out, err)
	}
	in := job.Inputs[0]
	rw := stHour + "j1-a_rewrite_7.parquet"
	body := "the rows the DELETE kept"
	sum := sha256.Sum256([]byte(body))
	reg, _ := json.Marshal(raft.RegisterFilePayload{File: raft.FileEntry{Path: rw, SHA256: hex.EncodeToString(sum[:]),
		SizeBytes: int64(len(body)), Database: "testdb", Measurement: "cpu", OriginNodeID: "writer-1", Tier: "hot",
		CreatedAt: time.Now()}, InheritFrom: in.Path, InheritSHA: in.SHA256})
	del, _ := json.Marshal(raft.DeleteFilePayload{Path: in.Path, Reason: deleteRewriteReason, ExpectSHA: in.SHA256})
	if err := r.c.BatchFileOpsInManifest([]raft.BatchFileOp{{Type: raft.CommandRegisterFile, Payload: reg},
		{Type: raft.CommandDeleteFile, Payload: del}}); err != nil {
		t.Fatalf("the DELETE's manifest batch was refused: %v", err)
	}
	r.held("j1", "reader-1", job.Output.SHA256)
	if out, _ := sc.Commit(ctx, job); out == compaction.StagedOK || out == compaction.StagedCommitted {
		t.Fatalf("a job whose input a DELETE rewrote committed: %v", out)
	}
	if err := sc.Abort(ctx, job.JobID, "commit refused"); err != nil {
		t.Fatal(err)
	}
	if sc.Registered(in.Path) {
		t.Fatal("the rewritten input is still registered")
	}
	if got := sc.InputUnlink(ctx, in.Path); got != compaction.InputQueued {
		t.Fatalf("%v, want Queued (its rewrite is not on this node)", got)
	}
	if !r.exists(in.Path) {
		t.Fatal("the old file is gone before its rewrite arrived")
	}
}
