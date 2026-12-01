package auth

import (
	"context"
	"database/sql"
	"fmt"
)

// Publishing this node's node-local token names to the cluster (#1992), auth
// side: the list, and the refusal the cluster then gives a create or rename
// of one of them. See internal/cluster/raft/node_local_tokens.go.

// NodeLocalTokenView is the cluster-state read a refusal consults to name the
// node holding a name (*cluster.CoordinatorAuthProposer).
type NodeLocalTokenView interface {
	NodeLocalTokenHolder(name string) (nodeID string, tokenID int64, ok bool)
	// NodeIsMember: the holder is a current member (else it left, perhaps
	// under another node ID, and only removing it releases the name).
	NodeIsMember(nodeID string) bool
}

// LocalOnlyToken is a token this node holds outside the cluster state.
type LocalOnlyToken struct {
	ID   int64
	Name string
}

// LocalOnlyTokens lists this node's rows the cluster does not manage (any
// class but cluster: unmarked, not in the cluster state, another history),
// for publication. ready is false until the boot reconcile has run: before
// that the cluster state this node holds may be older than its SQLite. A
// marked row above the applied index is left out: it is a cluster token in
// flight.
func (am *AuthManager) LocalOnlyTokens(ctx context.Context) ([]LocalOnlyToken, bool, error) {
	p := am.getProposer()
	view, ok := p.(ClusterTokenView)
	if !ok || !am.ClusterReconcileNowInstalled() {
		return nil, false, nil
	}
	applied := view.AppliedDone()
	// One listing, read in full before anything else touches the database
	// (it has a single connection), classified in memory.
	rows, err := am.db.QueryContext(ctx, `SELECT id, name, token_hash, created_at, enabled, raft_materialised FROM api_tokens ORDER BY id`)
	if err != nil {
		return nil, false, fmt.Errorf("list tokens: %w", err)
	}
	var all []tokenWriteRow
	for rows.Next() {
		var r tokenWriteRow
		var marked sql.NullInt64
		if err := rows.Scan(&r.id, &r.name, &r.hash, &r.createdAt, &r.enabled, &marked); err != nil {
			rows.Close()
			return nil, false, err
		}
		r.marked = marked.Int64 == 1
		all = append(all, r)
	}
	if err := rows.Close(); err != nil {
		return nil, false, err
	}
	out := make([]LocalOnlyToken, 0)
	for i := range all {
		class, adopt, caughtUp := rowClass(view, applied, &all[i])
		if !caughtUp || adopt || class == classCluster {
			continue
		}
		out = append(out, LocalOnlyToken{ID: all[i].id, Name: all[i].name})
	}
	return out, true, nil
}

// SetNodeLocalTokensChanged installs the publisher's nudge.
func (am *AuthManager) SetNodeLocalTokensChanged(fn func()) {
	if fn == nil {
		am.nodeLocalChanged.Store(nil)
		return
	}
	am.nodeLocalChanged.Store(&fn)
}

// NotifyNodeLocalTokensChanged nudges the publisher: this node's node-local
// tokens may have changed (a ?node= write, a reconcile).
func (am *AuthManager) NotifyNodeLocalTokensChanged() {
	if fn := am.nodeLocalChanged.Load(); fn != nil {
		(*fn)()
	}
}

// nodeLocalNameRefusal turns the cluster's refusal of a name a node-local
// token holds on some node into the 409 that names it, when this node's
// cluster state knows which. Otherwise (a follower that has not applied the
// publication yet) the plain name conflict stands.
func nodeLocalNameRefusal(p RaftProposer, name string) error {
	// A cluster token holding the name is the plain duplicate: deleting a
	// node-local copy elsewhere would not free it.
	if cv, ok := p.(ClusterTokenView); ok {
		if _, held := cv.ClusterTokenIDByName(name); held {
			return nil
		}
	}
	view, ok := p.(NodeLocalTokenView)
	if !ok {
		return nil
	}
	node, id, held := view.NodeLocalTokenHolder(name)
	if !held {
		return nil
	}
	if !view.NodeIsMember(node) {
		return &TokenScopeError{Code: TokenCodeNameHeldByNodeLocal, TokenID: id, NodeID: node,
			Message: fmt.Sprintf("token with name '%s' is reserved by node %s, which is no longer a member of the cluster (it left, perhaps restarting under another node ID), for its token %d the cluster does not manage. Nothing was changed. If that node is not coming back under this ID, remove it with DELETE /api/v1/cluster/nodes/%s to release the name, or use another name.", name, node, id, node)}
	}
	return &TokenScopeError{Code: TokenCodeNameHeldByNodeLocal, TokenID: id, NodeID: node,
		Message: fmt.Sprintf("token with name '%s' already exists on node %s as token %d, which the cluster does not manage; a cluster token could not be stored there under that name. Nothing was changed. Delete or rename it on that node with ?node=%s, or use another name.", name, node, id, node)}
}
