package auth

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"
	"time"
)

// holderProposer is a cluster that refuses a create or rename of a name a
// node-local token holds on another node, and says which (#1992).
type holderProposer struct {
	*viewProposer
	held     map[string]string // name -> node
	payloads [][]byte
}

func (p *holderProposer) Propose(ctx context.Context, cmdType uint8, payload []byte, timeout time.Duration) error {
	p.payloads = append(p.payloads, append([]byte(nil), payload...))
	if cmdType == ProposalCommandCreateToken {
		var w struct {
			Token           clusterTokenEntryWire `json:"token"`
			ExemptNodeLocal bool                  `json:"exempt_node_local"`
		}
		_ = json.Unmarshal(payload, &w)
		if _, ok := p.held[w.Token.Name]; ok && !w.ExemptNodeLocal {
			return nameRefusal("create", w.Token.Name)
		}
	}
	return p.viewProposer.Propose(ctx, cmdType, payload, timeout)
}

func (p *holderProposer) NodeLocalTokenHolder(name string) (string, int64, bool) {
	node, ok := p.held[name]
	return node, 7, ok
}

func (p *holderProposer) NodeIsMember(node string) bool { return node != "gone" }

// The cluster's refusal of a name a node-local token holds on another node is
// answered with the code and that node.
func TestCreateRefusedForAnotherNodesLocalName(t *testing.T) {
	am := newTokenWriteTestManager(t)
	p := &holderProposer{viewProposer: newViewProposer(), held: map[string]string{"xnode": "A"}}
	am.SetRaftProposer(p)
	_, err := am.CreateToken(context.Background(), "xnode", "", "read", nil)
	requireScopeCode(t, "create", err, TokenCodeNameHeldByNodeLocal)
	var se *TokenScopeError
	if !asScope(err, &se) || se.NodeID != "A" || se.TokenID != 7 {
		t.Fatalf("refusal names %+v", se)
	}
	// A conflict with a cluster token stays the plain one.
	p.held = map[string]string{}
	p.viewProposer.fsmLikeTokenProposer.refuse = nameRefusal("create", "dup")
	_, err = am.CreateToken(context.Background(), "dup", "", "read", nil)
	var se2 *TokenScopeError
	if err == nil || asScope(err, &se2) {
		t.Fatalf("a cluster duplicate: %v", err)
	}
}

func asScope(err error, out **TokenScopeError) bool {
	se, ok := err.(*TokenScopeError)
	if ok {
		*out = se
	}
	return ok
}

// The bootstrap admin and recovery tokens carry the exemption; a plain create
// does not.
func TestBootstrapAndRecoveryTokensAreExempt(t *testing.T) {
	am := newTokenWriteTestManager(t)
	p := &holderProposer{viewProposer: newViewProposer(), held: map[string]string{"admin": "A", "arc-recovery": "A"}}
	am.SetRaftProposer(p)
	ctx := context.Background()
	if v, err := am.ensureFirstToken(ctx, "0123456789abcdef0123456789abcdef-admin", "bootstrap"); err != nil || v == "" {
		t.Fatalf("bootstrap admin: %q %v", v, err)
	}
	if v, err := am.ForceAddRecoveryToken(ctx, "0123456789abcdef0123456789abcdef-rec"); err != nil || v == "" {
		t.Fatalf("recovery: %q %v", v, err)
	}
	// The exported create-with-value is not exempt: only the recovery path.
	if _, err := am.CreateTokenWithValue(ctx, "0123456789abcdef0123456789abcdef-x", "arc-recovery", "", "admin", nil); err == nil {
		t.Fatal("CreateTokenWithValue skipped the node-local name check")
	}
	if _, err := am.CreateToken(ctx, "plain", "", "read", nil); err != nil {
		t.Fatal(err)
	}
	exempt := 0
	for _, raw := range p.payloads {
		var w struct {
			ExemptNodeLocal bool `json:"exempt_node_local"`
		}
		_ = json.Unmarshal(raw, &w)
		if w.ExemptNodeLocal {
			exempt++
		}
	}
	if exempt != 2 {
		t.Fatalf("%d exempt creates, want 2 (admin, recovery)", exempt)
	}
}

// LocalOnlyTokens lists the rows the cluster does not manage, and nothing
// until the boot reconcile has run.
func TestLocalOnlyTokens(t *testing.T) {
	am := newTokenWriteTestManager(t)
	legacyID, _ := legacyToken(t, am, "legacy")
	p := newApplyingProposer(am)
	am.SetRaftProposer(p)
	ctx := context.Background()
	if _, err := am.CreateToken(ctx, "cluster-tok", "", "read", nil); err != nil {
		t.Fatal(err)
	}
	if toks, ready, err := am.LocalOnlyTokens(ctx); err != nil || ready || toks != nil {
		t.Fatalf("before the boot reconcile: %v %v %v", toks, ready, err)
	}
	am.SetClusterReconcileNow(func() bool { return true })
	toks, ready, err := am.LocalOnlyTokens(ctx)
	if err != nil || !ready || len(toks) != 1 || toks[0].ID != legacyID || toks[0].Name != "legacy" {
		t.Fatalf("listed %v ready=%v err=%v", toks, ready, err)
	}
}

// A ?node= delete or rename of a local token nudges the publisher.
func TestNodeLocalWriteNudgesThePublisher(t *testing.T) {
	am := newTokenWriteTestManager(t)
	delID, _ := legacyToken(t, am, "gone")
	renID, _ := legacyToken(t, am, "old")
	am.SetRaftProposer(newApplyingProposer(am))
	nudges := 0
	am.SetNodeLocalTokensChanged(func() { nudges++ })
	ctx := context.Background()
	if _, err := am.RevokeTokenScoped(ctx, renID, here); err != nil {
		t.Fatal(err)
	}
	if nudges != 0 {
		t.Fatal("a revoke nudged")
	}
	if _, err := am.DeleteTokenScoped(ctx, delID, here); err != nil {
		t.Fatal(err)
	}
	newName := "new"
	if _, err := am.UpdateTokenScoped(ctx, renID, &newName, nil, nil, nil, here); err != nil {
		t.Fatal(err)
	}
	if nudges != 2 {
		t.Fatalf("%d nudges, want 2 (delete, rename)", nudges)
	}
}

// A holder that left (perhaps under another node ID) is named as such, with
// the node removal that releases the name; a name a cluster token holds is
// the plain duplicate, whatever a node published.
func TestNodeLocalRefusalWording(t *testing.T) {
	am := newTokenWriteTestManager(t)
	p := &holderProposer{viewProposer: newViewProposer(), held: map[string]string{"ghost-name": "gone", "admin": "C"}}
	am.SetRaftProposer(p)
	ctx := context.Background()
	_, err := am.CreateToken(ctx, "ghost-name", "", "read", nil)
	var se *TokenScopeError
	if !asScope(err, &se) || se.NodeID != "gone" || !strings.Contains(se.Message, "DELETE /api/v1/cluster/nodes/gone") {
		t.Fatalf("left holder: %v", err)
	}
	p.vmu.Lock()
	p.tokens[100] = ClusterTokenEntry{ID: 100, Name: "admin", Enabled: true}
	p.vmu.Unlock()
	p.held["admin"] = "C"
	_, err = am.CreateToken(ctx, "admin", "", "read", nil)
	if err == nil || asScope(err, &se) || !errors.Is(err, ErrNameConflict) {
		t.Fatalf("a cluster token's name: %v", err)
	}
}
