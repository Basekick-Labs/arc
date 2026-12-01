package auth

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"
)

// applyingProposer is a cluster proposer that applies what it commits, as the
// FSM does: a create gets the next ID (a log index) and is applied to this
// node's SQLite; a delete removes it. The FSM's duplicate-name refusal covers
// cluster tokens only, as in production.
type applyingProposer struct {
	*viewProposer
	am   *AuthManager
	next int64
}

func newApplyingProposer(am *AuthManager) *applyingProposer {
	v := newViewProposer()
	return &applyingProposer{viewProposer: v, am: am, next: 5000}
}

func (p *applyingProposer) Propose(ctx context.Context, cmdType uint8, payload []byte, timeout time.Duration) error {
	_ = p.fsmLikeTokenProposer.Propose(ctx, cmdType, payload, timeout) // records it
	switch cmdType {
	case ProposalCommandCreateToken:
		var w struct {
			Token clusterTokenEntryWire `json:"token"`
		}
		if err := json.Unmarshal(payload, &w); err != nil {
			return err
		}
		if _, dup := p.ClusterTokenIDByName(w.Token.Name); dup {
			return nameRefusal("create", w.Token.Name)
		}
		p.vmu.Lock()
		id := p.next
		p.next++
		e := ClusterTokenEntry{ID: id, Name: w.Token.Name, Description: w.Token.Description, Permissions: w.Token.Permissions,
			TokenHash: w.Token.TokenHash, TokenPrefix: w.Token.TokenPrefix, CreatedAtUnixNano: w.Token.CreatedAtUnixNano,
			Enabled: true, LSN: uint64(id)}
		p.tokens[id] = e
		p.applied = uint64(id)
		p.vmu.Unlock()
		_ = p.am.ApplyCreateToken(e) // a failure is logged by the FSM, not returned
	case ProposalCommandDeleteToken:
		var d struct {
			ID int64 `json:"id"`
		}
		if err := json.Unmarshal(payload, &d); err != nil {
			return err
		}
		p.vmu.Lock()
		delete(p.tokens, d.ID)
		p.vmu.Unlock()
		_ = p.am.ApplyDeleteToken(d.ID)
	}
	return nil
}

func proposedOf(p *applyingProposer, cmd uint8) int {
	n := 0
	for _, c := range p.proposals() {
		if c == cmd {
			n++
		}
	}
	return n
}

// The #1987 bug: a create of a name a node-local token holds here committed,
// answered with a secret, and was never usable on this node. It is refused
// before anything is proposed.
func TestCreateRefusesANameANodeLocalTokenHolds(t *testing.T) {
	am := newTokenWriteTestManager(t)
	localID, _ := legacyToken(t, am, "adopt-tok")
	p := newApplyingProposer(am)
	am.SetRaftProposer(p)
	ctx := context.Background()

	_, err := am.CreateToken(ctx, "adopt-tok", "", "read", nil)
	requireScopeCode(t, "create", err, TokenCodeNameHeldByNodeLocal)
	if !errors.Is(err, ErrNameConflict) {
		t.Fatal("the refusal is not a name conflict")
	}
	var se *TokenScopeError
	errors.As(err, &se)
	if se.TokenID != localID || se.NodeID != "n2" {
		t.Fatalf("refusal names token %d on %q", se.TokenID, se.NodeID)
	}
	if len(p.proposals()) != 0 {
		t.Fatalf("proposed %v", p.proposals())
	}
	_, err = am.CreateTokenWithValue(ctx, "0123456789abcdef0123456789abcdef-x", "adopt-tok", "", "read", nil)
	requireScopeCode(t, "create with value", err, TokenCodeNameHeldByNodeLocal)

	// A free name: created, and usable here.
	secret, err := am.CreateToken(ctx, "fresh", "", "read", nil)
	if err != nil {
		t.Fatal(err)
	}
	if am.VerifyToken(secret) == nil {
		t.Fatal("the new cluster token does not authenticate here")
	}
	// The cluster's own token by that name: the FSM refuses it, as before.
	if _, err := am.CreateToken(ctx, "fresh", "", "read", nil); err == nil || !errors.Is(err, ErrNameConflict) {
		t.Fatalf("duplicate cluster name: %v", err)
	}
}

// A rename of a cluster token to a name a node-local token holds here is
// refused likewise; to its own name or another free name it goes through.
func TestRenameRefusesANameANodeLocalTokenHolds(t *testing.T) {
	am := newTokenWriteTestManager(t)
	legacyToken(t, am, "taken")
	p := newApplyingProposer(am)
	am.SetRaftProposer(p)
	ctx := context.Background()
	if _, err := am.CreateToken(ctx, "mine", "", "read", nil); err != nil {
		t.Fatal(err)
	}
	cid := tokenIDByName(t, am, "mine")
	taken := "taken"
	_, err := am.UpdateTokenScoped(ctx, cid, &taken, nil, nil, nil, TokenWriteOptions{})
	requireScopeCode(t, "rename", err, TokenCodeNameHeldByNodeLocal)
	if n := proposedOf(p, ProposalCommandUpdateToken); n != 0 {
		t.Fatalf("%d updates proposed", n)
	}
	same := "mine"
	if _, err := am.UpdateTokenScoped(ctx, cid, &same, nil, nil, nil, TokenWriteOptions{}); err != nil {
		t.Fatalf("rename to its own name: %v", err)
	}
}

// A create that committed at an ID a local row holds (legacy IDs are 1..N,
// cluster IDs log indexes) cannot be stored here; nothing could see that
// before the commit. It is withdrawn and the client told to retry.
func TestCreateWithdrawnWhenThisNodeCannotStoreIt(t *testing.T) {
	am := newTokenWriteTestManager(t)
	localID, localSecret := legacyToken(t, am, "legacy")
	p := newApplyingProposer(am)
	p.next = localID // the commit lands on the legacy row's ID
	am.SetRaftProposer(p)
	ctx := context.Background()

	_, err := am.CreateToken(ctx, "newname", "", "read", nil)
	requireScopeCode(t, "create", err, TokenCodeNotMaterialised)
	if _, held := p.ClusterTokenIDByName("newname"); held {
		t.Fatal("the unusable token stayed in the cluster")
	}
	if n := proposedOf(p, ProposalCommandDeleteToken); n != 1 {
		t.Fatalf("%d withdrawals", n)
	}
	if am.VerifyToken(localSecret) == nil {
		t.Fatal("the withdrawal touched the local token")
	}
	// The retry commits at another ID and works.
	secret, err := am.CreateToken(ctx, "newname", "", "read", nil)
	if err != nil || am.VerifyToken(secret) == nil {
		t.Fatalf("retry: %v", err)
	}
}

// The bootstrap admin token is reported, not withdrawn: its secret works on
// the other nodes, and here once the local row is removed.
func TestFirstTokenReportedNotWithdrawn(t *testing.T) {
	am := newTokenWriteTestManager(t)
	localID, _ := legacyToken(t, am, "x")
	p := newApplyingProposer(am)
	p.next = localID
	am.SetRaftProposer(p)
	v, err := am.ensureFirstToken(context.Background(), "0123456789abcdef0123456789abcdef-admin", "bootstrap")
	if err != nil || v == "" {
		t.Fatalf("ensureFirstToken: %q %v", v, err)
	}
	if n := proposedOf(p, ProposalCommandDeleteToken); n != 0 {
		t.Fatal("the bootstrap admin token was withdrawn")
	}
}

// Freeing, on this node, a name a cluster token holds reconciles at once, once
// the boot reconcile has run; otherwise it waits for it.
func TestFreedNameReconcilesTheClusterToken(t *testing.T) {
	am := newTokenWriteTestManager(t)
	delID, _ := legacyToken(t, am, "adopt-tok")
	renID, _ := legacyToken(t, am, "other-tok")
	p := newApplyingProposer(am)
	am.SetRaftProposer(p)
	ctx := context.Background()
	// Cluster tokens by those names, committed elsewhere, not stored here.
	p.vmu.Lock()
	p.tokens[9001] = ClusterTokenEntry{ID: 9001, Name: "adopt-tok", Enabled: true}
	p.tokens[9002] = ClusterTokenEntry{ID: 9002, Name: "other-tok", Enabled: true}
	p.applied = 9002
	p.vmu.Unlock()

	calls := 0
	// Before the boot reconcile: nothing.
	if _, err := am.DeleteTokenScoped(ctx, delID, here); err != nil {
		t.Fatal(err)
	}
	am.SetClusterReconcileNow(func() bool { calls++; return true })
	newName := "renamed-away"
	if _, err := am.UpdateTokenScoped(ctx, renID, &newName, nil, nil, nil, here); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("rename away: %d reconciles, want 1", calls)
	}
	// A name no cluster token holds: no reconcile.
	lid, _ := func() (int64, string) {
		am.SetRaftProposer(nil)
		defer am.SetRaftProposer(p)
		return legacyToken(t, am, "nobody")
	}()
	if _, err := am.DeleteTokenScoped(ctx, lid, here); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatalf("%d reconciles after freeing a name no cluster token holds", calls)
	}
	// A revoke frees no name.
	rid, _ := func() (int64, string) {
		am.SetRaftProposer(nil)
		defer am.SetRaftProposer(p)
		return legacyToken(t, am, "adopt-tok")
	}()
	if _, err := am.RevokeTokenScoped(ctx, rid, here); err != nil {
		t.Fatal(err)
	}
	if calls != 1 {
		t.Fatal("a revoke reconciled")
	}
	if _, err := am.DeleteTokenScoped(ctx, rid, here); err != nil {
		t.Fatal(err)
	}
	if calls != 2 {
		t.Fatalf("delete of the name's holder: %d reconciles, want 2", calls)
	}
}
