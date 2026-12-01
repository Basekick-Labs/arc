package auth

import (
	"context"
	"database/sql"
	"errors"
	"fmt"
)

// A cluster token whose name or ID a local row holds on this node (#1987).
//
// The FSM checks a new or renamed token's name against the cluster's tokens
// only. A row the cluster does not manage (a node-local token, #1630) is
// invisible to it, so a create of that row's name committed, answered 201
// with a secret, and then failed UNIQUE(name) in this node's SQLite: the
// cluster token was never usable here, and its name could not be taken again.
// Rows without the raft_materialised marker are never changed by the cluster
// (operations/pre-26.06.1-token-upgrade.md), so the cluster token never
// displaces them. Instead:
//
//   - a create or rename whose name a row the cluster does not manage holds
//     here is refused before anything is proposed (localNameRefusal);
//   - a create that committed but could not be stored here (an ID collision,
//     which nothing can see before the commit picks the ID) is withdrawn
//     from the cluster and answered "retry" (confirmMaterialised);
//   - when an operator frees such a name on this node (a ?node= delete or
//     rename), the cluster state is reconciled at once, so the cluster token
//     waiting for that name is written here then (reconcileFreedName).
//
// A row holding the name on another node is not visible here: that node
// logs the collision, as before, and the token works there once its row is
// removed.

// clusterTokenReconcileNow is ClusterFSM.ReconcileAuthNow, installed once
// this node's boot reconcile has run (SetClusterReconcileNow). Before that
// the FSM may hold a snapshot older than SQLite, and the boot reconcile
// writes every cluster token itself.
type clusterTokenReconcileNow func() bool

// SetClusterReconcileNow installs the reconcile a freed name triggers.
func (am *AuthManager) SetClusterReconcileNow(fn func() bool) {
	if fn == nil {
		am.reconcileNow.Store(nil)
		return
	}
	f := clusterTokenReconcileNow(fn)
	am.reconcileNow.Store(&f)
}

// localNameRefusal says why name cannot be given to a cluster token from this
// node, or nil. exceptID is the token being renamed (0 for a create): its own
// row holding the name is no collision.
func (am *AuthManager) localNameRefusal(p RaftProposer, name string, exceptID int64) error {
	view, _ := p.(ClusterTokenView)
	var applied uint64
	nodeID := ""
	if view != nil {
		nodeID = view.LocalNodeID()
		applied = view.AppliedDone()
	}
	var id int64
	err := am.db.QueryRow(`SELECT id FROM api_tokens WHERE name = ?`, name).Scan(&id)
	if errors.Is(err, sql.ErrNoRows) || (err == nil && id == exceptID) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("failed to look up token name: %w", err)
	}
	row, err := am.getTokenRowForWrite(id)
	if err != nil {
		return err
	}
	if row == nil {
		return nil // removed meanwhile
	}
	class, _, caughtUp := rowClass(view, applied, row)
	if !caughtUp {
		return &TokenScopeError{Code: TokenCodeNotCaughtUp, TokenID: id, NodeID: nodeID,
			Message: "This node has not caught up with the cluster state yet. Nothing was changed; retry shortly."}
	}
	on, param := nodeLabel(nodeID)
	switch class {
	case classCluster:
		if view == nil {
			return nil
		}
		// The cluster's own token by this name: the FSM refuses the
		// duplicate itself (409).
		if cid, held := view.ClusterTokenIDByName(name); held && cid == id {
			return nil
		}
		// A cluster token renamed away from this name: in flight while this
		// node has not applied the rename, stuck here after that (its rename
		// failed on this node) until the next reconcile.
		if e, ok := view.ClusterToken(id); ok && applied < e.LSN {
			return nil
		}
		return &TokenScopeError{Code: TokenCodeNameHeldByNodeLocal, TokenID: id, NodeID: nodeID,
			Message: fmt.Sprintf("token with name '%s' already exists on %s: this node's copy of cluster token %d still has that name (its rename did not apply here). Nothing was changed; use another name, or retry after this node restarts and reconciles.", name, on, id)}
	case classNotInClusterState:
		return &TokenScopeError{Code: TokenCodeNameHeldByNodeLocal, TokenID: id, NodeID: nodeID,
			Message: fmt.Sprintf("token with name '%s' already exists on %s as token %d, which the cluster state no longer holds; a cluster token could not be stored there under that name. Nothing was changed. Delete it on that node with ?node=%s, or use another name.", name, on, id, param)}
	case classHistoryMismatch:
		return &TokenScopeError{Code: TokenCodeNameHeldByNodeLocal, TokenID: id, NodeID: nodeID,
			Message: fmt.Sprintf("token with name '%s' already exists on %s as token %d, from another cluster history; a cluster token could not be stored there under that name. Nothing was changed. Delete it on that node with ?node=%s (only a delete is possible), or use another name.", name, on, id, param)}
	default:
		return &TokenScopeError{Code: TokenCodeNameHeldByNodeLocal, TokenID: id, NodeID: nodeID,
			Message: fmt.Sprintf("token with name '%s' already exists on %s as token %d, which the cluster does not manage; a cluster token could not be stored there under that name. Nothing was changed. Delete or rename it on that node with ?node=%s, or use another name.", name, on, id, param)}
	}
}

// confirmMaterialised checks, after a create committed, that this node stored
// the token (its hash, marked). The proposer waits for this node's apply, so
// a missing row once the apply ran is a collision a local row caused: most
// often its ID, which the commit chose. The token is then withdrawn from the
// cluster and the caller answers "retry": a retry commits at another ID, and
// nobody holds a secret for a token this node cannot use. Returns nil when
// the token is here, or when this node cannot tell (no cluster view, its
// apply not run yet). withdraw false only reports (the bootstrap admin token,
// whose secret is printed for the nodes where it works).
func (am *AuthManager) confirmMaterialised(ctx context.Context, p RaftProposer, name, hash string, withdraw bool) error {
	view, ok := p.(ClusterTokenView)
	if !ok {
		return nil
	}
	var one int
	err := am.db.QueryRow(`SELECT 1 FROM api_tokens WHERE token_hash = ? AND raft_materialised = 1`, hash).Scan(&one)
	if err == nil {
		return nil
	}
	if !errors.Is(err, sql.ErrNoRows) {
		am.logger.Warn().Err(err).Str("name", name).Msg("Could not confirm that a new cluster token was stored on this node")
		return nil
	}
	cid, held := view.ClusterTokenIDByName(name)
	if !held {
		return nil
	}
	e, ok := view.ClusterToken(cid)
	if !ok || e.TokenHash != hash || view.AppliedDone() < uint64(cid) {
		return nil
	}
	nodeID := view.LocalNodeID()
	on, param := nodeLabel(nodeID)
	if !withdraw {
		am.logger.Error().Int64("token_id", cid).Str("name", name).Str("node_id", nodeID).
			Msg("Cluster token created but not usable on this node: a token the cluster does not manage holds its ID or name here. Remove that token on this node with DELETE /api/v1/auth/tokens/<id>?node=" + param + "; the cluster token is then written here at once")
		return nil
	}
	payload := struct {
		ID int64 `json:"id"`
	}{ID: cid}
	if derr := am.proposeCommand(ctx, ProposalCommandDeleteToken, payload); derr != nil {
		am.logger.Error().Err(derr).Int64("token_id", cid).Str("name", name).Str("node_id", nodeID).
			Msg("Cluster token created but not usable on this node, and withdrawing it failed: it works on the other nodes only. Remove the local token holding its ID or name here with ?node=" + param)
		return nil
	}
	am.logger.Warn().Int64("token_id", cid).Str("name", name).Str("node_id", nodeID).
		Msg("Cluster token could not be stored on this node (a token the cluster does not manage holds its ID or name) and was withdrawn; the client is asked to retry")
	return &TokenScopeError{Code: TokenCodeNotMaterialised, TokenID: cid, NodeID: nodeID,
		Message: fmt.Sprintf("The token could not be stored on %s: a token the cluster does not manage holds its ID (%d) or name there. It was withdrawn and nothing was created; retry (a retry is given another ID).", on, cid)}
}

// reconcileFreedName runs the cluster auth reconcile when a ?node= delete or
// rename on this node freed a name a cluster token holds: that token's row
// (and its team memberships, which could not be written without it) is
// written here at once instead of at the next restart. The write it follows
// has succeeded; nothing here can fail it.
func (am *AuthManager) reconcileFreedName(name string) {
	p := am.getProposer()
	view, ok := p.(ClusterTokenView)
	if !ok {
		return
	}
	if _, held := view.ClusterTokenIDByName(name); !held {
		return
	}
	fn := am.reconcileNow.Load()
	if fn == nil {
		return // the boot reconcile has not run yet; it writes the token
	}
	if (*fn)() {
		am.logger.Info().Str("name", name).Msg("A name a cluster token holds was freed on this node; reconciled the cluster tokens here")
	}
}
