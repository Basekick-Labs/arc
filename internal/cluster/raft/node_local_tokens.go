package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
)

// Node-local token names in the cluster state (#1992).
//
// A token a cluster node holds outside the cluster state (a node-local token,
// #1630) keeps its row, and its name, in that node's SQLite. The FSM checked a
// new or renamed token's name against the cluster's tokens only, so a name a
// node-local token held on another node committed and then failed
// UNIQUE(name) on that node: the token worked everywhere but there (#1987 only
// covered the node taking the request).
//
// Each node publishes the names of its node-local tokens (CommandSetNode-
// LocalTokens, its whole set each time), and a create or rename of a name any
// node published is refused here, deterministically, from the state alone.
// A set is kept when its node leaves (a restart, under the same node ID), and
// dropped when an operator removes the node (DELETE /api/v1/cluster/nodes/:id),
// or when a writer's departure expires with stream claims on. A node that
// came back under another ID (the default hostname-PID one) leaves its old
// set until it is removed; the refusal then says so. The bootstrap admin token and the
// recovery token are exempt (CreateTokenPayload.ExemptNodeLocal): a converted
// cluster nearly always holds a local "admin", and refusing either would lock
// an operator out; #1987's report covers them.
//
// A policy kind with a flag of its own, like the database registry: published
// and enforced only once every node applies the commands, and from then on a
// build that does not cannot join.

// PolicyKindNodeLocalTokens is the kind's flag key; not adopted.
const PolicyKindNodeLocalTokens = "node_local_tokens"

// CapabilityNodeLocalTokens is advertised by builds that apply these commands
// and checks.
const CapabilityNodeLocalTokens = "node_local_tokens_v1"

// MaxNodeLocalTokensPayloadBytes bounds a published set's encoded payload: a
// forwarded command is base64-encoded twice on its way to the leader (about
// 1.8x), and the frame is 1 MiB. A larger set is trimmed by the publisher.
const MaxNodeLocalTokensPayloadBytes = 300 << 10

// NodeLocalToken is one token a node holds outside the cluster state.
type NodeLocalToken struct {
	ID   int64  `json:"id"`
	Name string `json:"name"`
}

// SetNodeLocalTokensPayload replaces one node's published set.
type SetNodeLocalTokensPayload struct {
	NodeID string           `json:"node_id"`
	Tokens []NodeLocalToken `json:"tokens,omitempty"`
}

// ErrNodeLocalTokensNotEnabled: the kind's flag is not on.
var ErrNodeLocalTokensNotEnabled = errors.New("node-local token names are not enabled")

// nodeLocalNameError refuses a create or rename of a name a node-local token
// holds on some node. Is(ErrTokenNameExists), and its text keeps the
// duplicate-name refusal's `token name "x" already exists`, which followers
// and older matchers recognise as a 409.
type nodeLocalNameError struct {
	name, node string
	id         int64
}

func (e *nodeLocalNameError) Error() string {
	return fmt.Sprintf("token name %q already exists as a token node %q does not share with the cluster (id %d)", e.name, e.node, e.id)
}

func (e *nodeLocalNameError) Is(target error) bool { return target == ErrTokenNameExists }

// ValidNodeLocalToken reports whether one entry may be published: a positive
// ID and a name of 1..256 bytes (a token name's bound in the cluster state).
func ValidNodeLocalToken(t NodeLocalToken) bool {
	return t.ID > 0 && t.Name != "" && len(t.Name) <= 256
}

func validateNodeLocalTokens(p *SetNodeLocalTokensPayload) error {
	if p.NodeID == "" {
		return errors.New("node-local tokens: node_id is required")
	}
	if raw, err := json.Marshal(p); err != nil || len(raw) > MaxNodeLocalTokensPayloadBytes {
		return fmt.Errorf("node-local tokens: payload over %d bytes", MaxNodeLocalTokensPayloadBytes)
	}
	seen := make(map[string]bool, len(p.Tokens))
	for _, t := range p.Tokens {
		if !ValidNodeLocalToken(t) || seen[t.Name] {
			return fmt.Errorf("node-local tokens: invalid or repeated entry %d %q", t.ID, t.Name)
		}
		seen[t.Name] = true
	}
	return nil
}

func (f *ClusterFSM) nodeLocalTokensOnLocked() bool {
	return f.clusterPolicies && f.nodeLocalTokensEnabled
}

func (f *ClusterFSM) applySetNodeLocalTokens(payload []byte) interface{} {
	var p SetNodeLocalTokensPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal node-local tokens payload: %w", err)
	}
	if err := validateNodeLocalTokens(&p); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.nodeLocalTokensOnLocked() {
		return ErrNodeLocalTokensNotEnabled
	}
	// Only a member publishes: an invented node ID would reserve names
	// nothing ever releases.
	if _, member := f.nodes[p.NodeID]; !member {
		return fmt.Errorf("node-local tokens: node %q is not a member", p.NodeID)
	}
	f.dropNodeLocalTokensLocked(p.NodeID)
	if len(p.Tokens) == 0 {
		return nil
	}
	set := make(map[string]int64, len(p.Tokens))
	for _, t := range p.Tokens {
		set[t.Name] = t.ID
		holders := f.nodeLocalNames[t.Name]
		if holders == nil {
			holders = map[string]int64{}
			f.nodeLocalNames[t.Name] = holders
		}
		holders[p.NodeID] = t.ID
	}
	f.nodeLocalTokens[p.NodeID] = set
	return nil
}

// dropNodeLocalTokensLocked removes node's set and its name index entries.
func (f *ClusterFSM) dropNodeLocalTokensLocked(node string) {
	for name := range f.nodeLocalTokens[node] {
		if holders := f.nodeLocalNames[name]; holders != nil {
			delete(holders, node)
			if len(holders) == 0 {
				delete(f.nodeLocalNames, name)
			}
		}
	}
	delete(f.nodeLocalTokens, node)
}

// nodeLocalHolderLocked returns the node and token ID of a node-local token
// holding name, when the kind is on: a current member first (an operator can
// reach it with ?node=), then a node that left; lowest ID within each, so the
// answer is the same on every node.
func (f *ClusterFSM) nodeLocalHolderLocked(name string) (string, int64, bool) {
	if !f.nodeLocalTokensOnLocked() {
		return "", 0, false
	}
	holders := f.nodeLocalNames[name]
	if len(holders) == 0 {
		return "", 0, false
	}
	nodes := make([]string, 0, len(holders))
	for n := range holders {
		nodes = append(nodes, n)
	}
	sort.Slice(nodes, func(i, j int) bool {
		_, mi := f.nodes[nodes[i]]
		_, mj := f.nodes[nodes[j]]
		if mi != mj {
			return mi
		}
		return nodes[i] < nodes[j]
	})
	return nodes[0], holders[nodes[0]], true
}

// NodeIsMember reports whether node is in the cluster's node table.
func (f *ClusterFSM) NodeIsMember(node string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	_, ok := f.nodes[node]
	return ok
}

// NodeLocalTokenHolder names a node holding name in a node-local token.
func (f *ClusterFSM) NodeLocalTokenHolder(name string) (string, int64, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.nodeLocalHolderLocked(name)
}

// NodeLocalTokensOf returns node's published set (name -> ID); nil if none.
func (f *ClusterFSM) NodeLocalTokensOf(node string) map[string]int64 {
	f.mu.RLock()
	defer f.mu.RUnlock()
	set := f.nodeLocalTokens[node]
	if set == nil {
		return nil
	}
	out := make(map[string]int64, len(set))
	for k, v := range set {
		out[k] = v
	}
	return out
}

// NodeLocalTokensEnabled reports whether the kind's flag is applied.
func (f *ClusterFSM) NodeLocalTokensEnabled() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.nodeLocalTokensOnLocked()
}

func (f *ClusterFSM) snapshotNodeLocalTokensLocked(st *clusterPoliciesState) {
	if !f.nodeLocalTokensEnabled {
		return
	}
	st.NodeLocalTokensEnabled = true
	if len(f.nodeLocalTokens) == 0 {
		return
	}
	st.NodeLocalTokens = make(map[string][]NodeLocalToken, len(f.nodeLocalTokens))
	for node, set := range f.nodeLocalTokens {
		list := make([]NodeLocalToken, 0, len(set))
		for name, id := range set {
			list = append(list, NodeLocalToken{ID: id, Name: name})
		}
		sort.Slice(list, func(i, j int) bool { return list[i].Name < list[j].Name })
		st.NodeLocalTokens[node] = list
	}
}

func (f *ClusterFSM) restoreNodeLocalTokensLocked(st *clusterPoliciesState) {
	f.nodeLocalTokensEnabled = false
	f.nodeLocalTokens = map[string]map[string]int64{}
	f.nodeLocalNames = map[string]map[string]int64{}
	if st == nil {
		return
	}
	f.nodeLocalTokensEnabled = st.NodeLocalTokensEnabled
	for node, list := range st.NodeLocalTokens {
		set := make(map[string]int64, len(list))
		for _, t := range list {
			set[t.Name] = t.ID
			holders := f.nodeLocalNames[t.Name]
			if holders == nil {
				holders = map[string]int64{}
				f.nodeLocalNames[t.Name] = holders
			}
			holders[node] = t.ID
		}
		f.nodeLocalTokens[node] = set
	}
}
