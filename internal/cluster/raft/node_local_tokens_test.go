package raft

import (
	"bytes"
	"errors"
	"io"
	"strings"
	"testing"
)

// nlFSM: cluster policies and the node-local token names flag on.
func nlFSM(t *testing.T) *tkFSM {
	t.Helper()
	x := cpFSM(t)
	x.ok(CommandEnableNodeLocalTokens, EnablePolicyKindPayload{Nodes: allNodes, Now: t0})
	return x
}

func nlSet(node string, toks ...NodeLocalToken) SetNodeLocalTokensPayload {
	return SetNodeLocalTokensPayload{NodeID: node, Tokens: toks}
}

func createTok(name string) CreateTokenPayload {
	return CreateTokenPayload{Token: makeTokenEntry(name)}
}

// Before the flag nothing applies and nothing is checked; the flag needs every
// node.
func TestNodeLocalTokensNeedTheirFlag(t *testing.T) {
	x := cpFSM(t)
	x.refused(CommandSetNodeLocalTokens, nlSet("w2", NodeLocalToken{ID: 3, Name: "x"}))
	x.refused(CommandEnableNodeLocalTokens, EnablePolicyKindPayload{Nodes: []string{"w1"}, Now: t0})
	x.ok(CommandCreateToken, createTok("x")) // no check before the flag
	x.ok(CommandEnableNodeLocalTokens, EnablePolicyKindPayload{Nodes: allNodes, Now: t0})
	if !x.f.NodeLocalTokensEnabled() {
		t.Fatal("flag not on")
	}
	x.refused(CommandCollectPolicies, CollectPoliciesPayload{Kind: PolicyKindNodeLocalTokens, Leader: "w1", Now: t0})
	x.refused(CommandChoosePolicyAdoption, ChoosePolicyAdoptionPayload{Kind: PolicyKindNodeLocalTokens, Node: "w1", Hash: "h"})
}

// A create or rename of a name some node published is refused with a 409
// text; the bootstrap and recovery tokens are exempt; an unchanged name is no
// rename.
func TestNodeLocalNameRefusesCreateAndRename(t *testing.T) {
	x := nlFSM(t)
	x.ok(CommandSetNodeLocalTokens, nlSet("w2", NodeLocalToken{ID: 3, Name: "taken"}))
	res := x.apply(CommandCreateToken, createTok("taken"))
	err, _ := res.(error)
	if err == nil || !errors.Is(err, ErrTokenNameExists) || !strings.Contains(err.Error(), `token name "taken" already exists`) || !strings.Contains(err.Error(), `node "w2"`) {
		t.Fatalf("create of a node-local name: %v", res)
	}
	if node, id, ok := x.f.NodeLocalTokenHolder("taken"); !ok || node != "w2" || id != 3 {
		t.Fatalf("holder %q %d %v", node, id, ok)
	}
	// Exempt: the bootstrap admin and the recovery token.
	exempt := createTok("taken")
	exempt.ExemptNodeLocal = true
	x.ok(CommandCreateToken, exempt)

	x.ok(CommandCreateToken, createTok("mine"))
	mineID, _ := x.f.TokenIDByName("mine")
	res = x.apply(CommandUpdateToken, UpdateTokenPayload{ID: mineID, Name: "taken2", ChangedFields: []string{"name"}})
	if res != nil {
		t.Fatalf("rename to a free name: %v", res)
	}
	x.ok(CommandSetNodeLocalTokens, nlSet("w3", NodeLocalToken{ID: 4, Name: "held"}, NodeLocalToken{ID: 5, Name: "taken2"}))
	if res := x.apply(CommandUpdateToken, UpdateTokenPayload{ID: mineID, Name: "held", ChangedFields: []string{"name"}}); res == nil || !errors.Is(res.(error), ErrTokenNameExists) {
		t.Fatalf("rename to a node-local name: %v", res)
	}
	// Its own (unchanged) name, now also published by w3: not a rename.
	x.ok(CommandUpdateToken, UpdateTokenPayload{ID: mineID, Name: "taken2", Description: "d", ChangedFields: []string{"name", "description"}})
}

// An identical replay of a create that committed before a node published the
// name still applies (the duplicate check runs first).
func TestNodeLocalNameKeepsIdenticalReplay(t *testing.T) {
	x := nlFSM(t)
	x.ok(CommandCreateToken, createTok("early"))
	x.ok(CommandSetNodeLocalTokens, nlSet("w2", NodeLocalToken{ID: 3, Name: "early"}))
	x.ok(CommandCreateToken, createTok("early"))
}

// A publication replaces the node's whole set; an empty one clears it; a
// non-member, another node's oversize or invalid set is refused.
func TestNodeLocalTokensSetRules(t *testing.T) {
	x := nlFSM(t)
	x.ok(CommandSetNodeLocalTokens, nlSet("w2", NodeLocalToken{ID: 3, Name: "a"}, NodeLocalToken{ID: 4, Name: "b"}))
	x.ok(CommandSetNodeLocalTokens, nlSet("w2", NodeLocalToken{ID: 4, Name: "b"}))
	if _, _, ok := x.f.NodeLocalTokenHolder("a"); ok {
		t.Fatal("replaced set kept a name")
	}
	x.ok(CommandSetNodeLocalTokens, nlSet("w2"))
	if x.f.NodeLocalTokensOf("w2") != nil {
		t.Fatal("empty set kept an entry")
	}
	x.refused(CommandSetNodeLocalTokens, nlSet("ghost", NodeLocalToken{ID: 1, Name: "z"}))
	x.refused(CommandSetNodeLocalTokens, nlSet("", NodeLocalToken{ID: 1, Name: "z"}))
	x.refused(CommandSetNodeLocalTokens, nlSet("w2", NodeLocalToken{ID: 0, Name: "z"}))
	x.refused(CommandSetNodeLocalTokens, nlSet("w2", NodeLocalToken{ID: 1, Name: strings.Repeat("n", 257)}))
	x.refused(CommandSetNodeLocalTokens, nlSet("w2", NodeLocalToken{ID: 1, Name: "d"}, NodeLocalToken{ID: 2, Name: "d"}))
	big := make([]NodeLocalToken, 0, 2000)
	for i := 0; i < 2000; i++ {
		big = append(big, NodeLocalToken{ID: int64(i + 1), Name: strings.Repeat("<", 200) + string(rune('a'+i%26)) + strings.Repeat("x", i%50) + string(rune(0x4e00+i))})
	}
	x.refused(CommandSetNodeLocalTokens, nlSet("w2", big...))
}

// A leave (a restart) keeps the node's set; an operator removal drops it,
// and ReferencesNode counts it until then (#1619).
func TestNodeLocalTokensSurviveALeave(t *testing.T) {
	x := nlFSM(t)
	x.ok(CommandSetNodeLocalTokens, nlSet("w2", NodeLocalToken{ID: 3, Name: "kept"}))
	x.ok(CommandRemoveNode, RemoveNodePayload{NodeID: "w2", Reason: RemoveReasonLeave, At: t0})
	if _, _, ok := x.f.NodeLocalTokenHolder("kept"); !ok {
		t.Fatal("a leave dropped the node's names")
	}
	if !x.f.ReferencesNode("w2") {
		t.Fatal("ReferencesNode does not count the set")
	}
	x.ok(CommandRemoveNode, RemoveNodePayload{NodeID: "w2"})
	if _, _, ok := x.f.NodeLocalTokenHolder("kept"); ok {
		t.Fatal("an operator removal kept the node's names")
	}
}

func TestNodeLocalTokensSnapshot(t *testing.T) {
	x := nlFSM(t)
	x.ok(CommandSetNodeLocalTokens, nlSet("w2", NodeLocalToken{ID: 3, Name: "a"}))
	x.ok(CommandSetNodeLocalTokens, nlSet("w3", NodeLocalToken{ID: 7, Name: "a"}, NodeLocalToken{ID: 8, Name: "b"}))
	snap := persistFSM(t, x.f)
	f2 := newTestFSM()
	if err := f2.Restore(io.NopCloser(bytes.NewReader(snap))); err != nil {
		t.Fatal(err)
	}
	if !f2.NodeLocalTokensEnabled() {
		t.Fatal("flag lost")
	}
	if node, id, ok := f2.NodeLocalTokenHolder("a"); !ok || node != "w2" || id != 3 {
		t.Fatalf("holder after restore: %q %d %v", node, id, ok)
	}
	if _, _, ok := f2.NodeLocalTokenHolder("b"); !ok {
		t.Fatal("name index not rebuilt")
	}
	if err := f2.Restore(io.NopCloser(bytes.NewReader(persistFSM(t, newTestFSM())))); err != nil {
		t.Fatal(err)
	}
	if f2.NodeLocalTokensEnabled() {
		t.Fatal("an older snapshot left the flag on")
	}
	if _, _, ok := f2.NodeLocalTokenHolder("a"); ok {
		t.Fatal("an older snapshot kept names")
	}
}
