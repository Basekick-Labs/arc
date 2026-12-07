package cluster

import (
	"context"
	"strings"
	"time"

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
//   - an input another compaction job committed, kept while this node's
//     copy of that job's output is not in place yet (#2024; see
//     compactionInputAwaitsOutput).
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
	// Another compaction job committed it, and the delete workers still
	// hold its unlink for that job's output (#2024).
	if c.compactionInputAwaitsOutput(ctx, path) {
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

// compactionInputAwaitsOutput reports whether the delete workers are still
// holding path's unlink for another compaction job J's output (#2024): this
// process recorded its manifest delete as J's (the FSM delete callback, which
// queued the unlink with that reason too), and the worker's own hold,
// waitStagedAdoption, still applies: this node keeps J's staged directory
// (its copy of the output, not yet moved into place) and J's wait has not
// run out. Until the output is here, this node's reads count the input
// (localDeleteExcludable); unlinking it first would leave them with neither.
//
// It asks only what the worker asks, so a hold that has lapsed for the
// worker (no staged copy here, the wait over, an unlink that failed after
// it) lapses here too, and the job removes the input itself as before.
// Like Queued it needs the stale-local journal: the job's record is removed
// before the worker's unlink, and a crash in between leaves the input on
// disk, unlisted and read next to J's output, until the stale-local sweep
// removes it. After a restart the record of the delete may be gone, and the
// job removes the input, as before.
func (c *Coordinator) compactionInputAwaitsOutput(ctx context.Context, path string) bool {
	if c.storage == nil || !c.rewriteJournalRunning() {
		return false
	}
	c.open.mu.Lock()
	cur := c.open.localDeleted[path]
	var reason string
	if cur != nil {
		reason = cur.reason
	}
	c.open.mu.Unlock()
	job, ok := strings.CutPrefix(reason, "compaction:")
	if !ok || job == "" {
		return false
	}
	if v, ok := c.staged.waitUntil.Load(job); ok && !time.Now().Before(v.(time.Time)) {
		return false
	}
	held, err := c.storage.Exists(ctx, compaction.StagedJobDir(job))
	return err == nil && held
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
