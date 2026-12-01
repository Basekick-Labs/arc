package auth

import (
	"context"
	"fmt"
)

// Publishing this node's node-local token names to the cluster (#1992), auth
// side: the list, and the refusal the cluster then gives a create or rename
// of one of them. See internal/cluster/raft/node_local_tokens.go.

// NodeLocalTokenView is the cluster-state read a refusal consults to name the
// node holding a name (*cluster.CoordinatorAuthProposer).
type NodeLocalTokenView interface {
	NodeLocalTokenHolder(name string) (nodeID string, tokenID int64, ok bool)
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
	rows, err := am.db.QueryContext(ctx, `SELECT id FROM api_tokens ORDER BY id`)
	if err != nil {
		return nil, false, fmt.Errorf("list tokens: %w", err)
	}
	var ids []int64
	for rows.Next() {
		var id int64
		if err := rows.Scan(&id); err != nil {
			rows.Close()
			return nil, false, err
		}
		ids = append(ids, id)
	}
	if err := rows.Close(); err != nil {
		return nil, false, err
	}
	// Rows read one at a time, outside the listing: the auth database has a
	// single connection.
	out := make([]LocalOnlyToken, 0)
	for _, id := range ids {
		row, err := am.getTokenRowForWrite(id)
		if err != nil {
			return nil, false, err
		}
		if row == nil {
			continue
		}
		class, adopt, caughtUp := rowClass(view, applied, row)
		if !caughtUp || adopt || class == classCluster {
			continue
		}
		out = append(out, LocalOnlyToken{ID: row.id, Name: row.name})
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
	view, ok := p.(NodeLocalTokenView)
	if !ok {
		return nil
	}
	node, id, held := view.NodeLocalTokenHolder(name)
	if !held {
		return nil
	}
	return &TokenScopeError{Code: TokenCodeNameHeldByNodeLocal, TokenID: id, NodeID: node,
		Message: fmt.Sprintf("token with name '%s' already exists on node %s as token %d, which the cluster does not manage; a cluster token could not be stored there under that name. Nothing was changed. Delete or rename it on that node with ?node=%s, or use another name.", name, node, id, node)}
}
