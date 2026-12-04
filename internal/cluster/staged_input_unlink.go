package cluster

import (
	"context"

	"github.com/basekick-labs/arc/internal/compaction"
)

// InputUnlink answers the CompletionWatcher for an input of a staged job that
// ended without a commit, once the manifest no longer lists it (#2022). The
// watcher used to unlink every such copy itself, past the holds the delete
// workers keep for the same file:
//
//   - a re-home job's source, unlinked by this node's part of the job once
//     its reads from before the latch end (rehome_local.go). The job may have
//     taken the file while a waiting staged job still listed it: re-home's
//     stage refuses only what the cluster has staged.
//   - a DELETE rewrite's old file, kept until its rewrite is on this node or
//     this node reads neither (rewrite_unlink.go). A DELETE can rewrite the
//     input of a waiting job, and of a staged local job (only re-home and
//     finalizing object jobs fence a path), whose commit is then refused.
//
// The watcher still removes everything else itself, before the job's
// manifest, so a failed removal is retried with the job and a crash does not
// lose it.
func (s stagedCommitter) InputUnlink(ctx context.Context, path string) compaction.InputUnlinkDecision {
	return s.c.stagedInputUnlink(ctx, path)
}

func (c *Coordinator) stagedInputUnlink(ctx context.Context, path string) compaction.InputUnlinkDecision {
	// The job's participant (settleEndedLocal) or, on a node that does not
	// record it, rehomeEndedUnlink at the job's end removes it. Broader than
	// deferRehomeUnlink, which holds a delete for its rehome: reason or a
	// path this node records: here any path a live job owns is kept, outputs
	// too; the manifest delete's own unlink still runs through the workers.
	if c.rehomeOwnsLocal(path) {
		return compaction.InputKept
	}
	if p := c.rehomeLocalSources.Load(); p != nil && (*p)(path) {
		return compaction.InputKept
	}
	if c.rewriteUnlinkWaits(ctx, path) && c.deleteWorkersStarted() {
		// What rederiveRewriteUnlinks does for a copy a restart left
		// behind: tracked for reads, and queued with the rewrite's reason,
		// so deferRewriteUnlink parks it until the rewrite lands. A crash
		// before then is covered by that same rederive, by the rule below,
		// for a copy the journal records (a registered input this node
		// held normally is; the delete workers' own wait relies on the
		// same).
		c.noteLocalDeleted(path, deleteRewriteReason)
		c.enqueueLocalDelete(path, deleteRewriteReason)
		return compaction.InputQueued
	}
	return compaction.InputDeleteHere
}

// rewriteUnlinkWaits reports whether path is a DELETE rewrite's old file
// whose rewrite is not on this node yet, by rederiveRewriteUnlinks' rule:
// compaction commit on, the stale-local journal running (it re-derives the
// unlink after a restart), the copy here, and the file older than every
// registered member of its rewrite family, none of which is here at its
// registered size.
func (c *Coordinator) rewriteUnlinkWaits(ctx context.Context, path string) bool {
	if !c.StagedCompactionMode() || !c.rewriteJournalRunning() || c.raftNode == nil {
		return false
	}
	fsm := c.raftNode.FSM()
	if fsm == nil {
		return false
	}
	sibs := fsm.RewriteSiblings(path)
	if len(sibs) == 0 || !olderThanAll(path, sibs) {
		return false
	}
	if n, err := c.storage.StatFile(ctx, path); err != nil || n < 0 {
		return false
	}
	return !c.rewriteArrived(ctx, path)
}

// deleteWorkersStarted: the delete workers run on this node (local storage
// with replication), so a queued unlink is taken.
func (c *Coordinator) deleteWorkersStarted() bool {
	c.deletePendingMu.Lock()
	defer c.deletePendingMu.Unlock()
	return c.deleteWake != nil
}
