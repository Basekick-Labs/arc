package cluster

import (
	"context"
	"encoding/json"
	"errors"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/cluster/raft"
)

// Node-local token names (#1992), coordinator side; the state and its checks
// are in raft/node_local_tokens.go.

// ErrNodeLocalTokensNotEnabled: the kind's flag is not on yet.
var ErrNodeLocalTokensNotEnabled = errors.New("cluster-wide node-local token names are not enabled yet: every node must run a release that supports them")

// LocalTokenLister returns this node's tokens the cluster does not manage.
// ready is false while this node cannot classify its rows against the
// cluster state yet (its boot auth reconcile has not run).
type LocalTokenLister func(ctx context.Context) (tokens []raft.NodeLocalToken, ready bool, err error)

// nodeLocalTokensPublishEvery spaces the publisher's passes once this node's
// set is in the cluster state; until then (the flag just turned on, the boot
// reconcile not run yet) nodeLocalTokensPublishFast does, so the names are
// reserved within seconds of the flag. A nudge runs a pass at once.
var (
	nodeLocalTokensPublishEvery = 30 * time.Second
	nodeLocalTokensPublishFast  = 2 * time.Second
)

type nodeLocalTokensState struct {
	mu           sync.Mutex
	lister       LocalTokenLister
	nudge        chan struct{}
	lastWarn     atomic.Int64
	lastTrimWarn atomic.Int64
}

// SetLocalTokenLister installs the reader of this node's node-local tokens.
func (c *Coordinator) SetLocalTokenLister(fn LocalTokenLister) {
	c.nodeLocalTokens.mu.Lock()
	defer c.nodeLocalTokens.mu.Unlock()
	c.nodeLocalTokens.lister = fn
}

// NudgeNodeLocalTokens asks the publisher to run now: this node's node-local
// tokens changed (a ?node= delete or rename, a reconcile). Never blocks.
func (c *Coordinator) NudgeNodeLocalTokens() {
	if c == nil {
		return
	}
	select {
	case c.nodeLocalTokensNudge() <- struct{}{}:
	default:
	}
}

func (c *Coordinator) nodeLocalTokensNudge() chan struct{} {
	c.nodeLocalTokens.mu.Lock()
	defer c.nodeLocalTokens.mu.Unlock()
	if c.nodeLocalTokens.nudge == nil {
		c.nodeLocalTokens.nudge = make(chan struct{}, 1)
	}
	return c.nodeLocalTokens.nudge
}

// NodeLocalTokenHolder names a node holding name in a node-local token, as
// this node's cluster state has it.
func (c *Coordinator) NodeLocalTokenHolder(name string) (string, int64, bool) {
	fsm := c.fsmOrNil()
	if fsm == nil {
		return "", 0, false
	}
	return fsm.NodeLocalTokenHolder(name)
}

// nodeLocalTokensLoop is the publisher: one goroutine, so a pass's compute and
// proposal are never interleaved with another's. Each pass republishes when
// this node's set differs from its entry in the cluster state, so a stale
// replacement that committed late is corrected by the next pass.
func (c *Coordinator) nodeLocalTokensLoop(ctx context.Context) {
	nudge := c.nodeLocalTokensNudge()
	for {
		wait := nodeLocalTokensPublishFast
		if c.publishNodeLocalTokens(ctx) {
			wait = nodeLocalTokensPublishEvery
		}
		t := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			t.Stop()
			return
		case <-t.C:
		case <-nudge:
			t.Stop()
		}
	}
}

// publishNodeLocalTokens is one pass. It reports whether this node's set is
// in the cluster state now; false keeps the publisher on its fast pace.
func (c *Coordinator) publishNodeLocalTokens(ctx context.Context) bool {
	if c.raftNode == nil || c.localNode == nil {
		return false
	}
	fsm := c.raftNode.FSM()
	if fsm == nil || !fsm.NodeLocalTokensEnabled() {
		return false
	}
	c.nodeLocalTokens.mu.Lock()
	lister := c.nodeLocalTokens.lister
	c.nodeLocalTokens.mu.Unlock()
	if lister == nil {
		return false
	}
	tokens, ready, err := lister(ctx)
	if err != nil || !ready {
		c.warnNodeLocalTokens(err, "this node's node-local token names are not published yet, so other nodes may still issue a token under one of them")
		return false
	}
	tokens = c.dropUnpublishableTokens(tokens)
	tokens = trimNodeLocalTokens(c.localNode.ID, tokens, c.warnNodeLocalTrim)
	if sameNodeLocalSet(fsm.NodeLocalTokensOf(c.localNode.ID), tokens) {
		return true
	}
	p := raft.SetNodeLocalTokensPayload{NodeID: c.localNode.ID, Tokens: tokens}
	if err := c.proposePolicy(ctx, raft.CommandSetNodeLocalTokens, p); err != nil {
		c.warnNodeLocalTokens(err, "publishing this node's node-local token names failed; retrying")
		return false
	}
	c.logger.Info().Int("tokens", len(tokens)).Msg("Published this node's node-local token names to the cluster")
	return true
}

func (c *Coordinator) warnNodeLocalTokens(err error, msg string) {
	warnEveryMinute(&c.nodeLocalTokens.lastWarn, func() { c.logger.Warn().Err(err).Msg(msg + " (logged at most once a minute)") })
}

// warnNodeLocalTrim is warnNodeLocalTokens for names left out of a
// publication, on a limiter of its own so it never hides a failing publish.
func (c *Coordinator) warnNodeLocalTrim(err error, msg string) {
	warnEveryMinute(&c.nodeLocalTokens.lastTrimWarn, func() { c.logger.Warn().Err(err).Msg(msg + " (logged at most once a minute)") })
}

func warnEveryMinute(last *atomic.Int64, log func()) {
	now := time.Now().UnixNano()
	prev := last.Load()
	if now-prev < int64(time.Minute) || !last.CompareAndSwap(prev, now) {
		return
	}
	log()
}

// dropUnpublishableTokens leaves out the entries the cluster would refuse
// (raft.ValidNodeLocalToken): one would make it refuse the whole set.
func (c *Coordinator) dropUnpublishableTokens(tokens []raft.NodeLocalToken) []raft.NodeLocalToken {
	kept := tokens[:0]
	dropped := 0
	for _, t := range tokens {
		if raft.ValidNodeLocalToken(t) {
			kept = append(kept, t)
		} else {
			dropped++
		}
	}
	if dropped > 0 {
		c.warnNodeLocalTrim(nil, "this node holds node-local tokens whose names cannot be published (empty or over 256 bytes); "+strconv.Itoa(dropped)+" such name(s) are not reserved cluster-wide")
	}
	return kept
}

// trimNodeLocalTokens sorts the set by name and keeps the longest prefix whose
// payload fits MaxNodeLocalTokensPayloadBytes; the names left out are not
// reserved, and that is logged.
func trimNodeLocalTokens(node string, tokens []raft.NodeLocalToken, warn func(error, string)) []raft.NodeLocalToken {
	sort.Slice(tokens, func(i, j int) bool { return tokens[i].Name < tokens[j].Name })
	fits := func(n int) bool {
		raw, err := json.Marshal(raft.SetNodeLocalTokensPayload{NodeID: node, Tokens: tokens[:n]})
		return err == nil && len(raw) <= raft.MaxNodeLocalTokensPayloadBytes
	}
	if fits(len(tokens)) {
		return tokens
	}
	lo, hi := 0, len(tokens) // fits(lo), !fits(hi)
	for hi-lo > 1 {
		mid := (lo + hi) / 2
		if fits(mid) {
			lo = mid
		} else {
			hi = mid
		}
	}
	warn(nil, "this node holds more node-local tokens than one publication carries; the names after the first "+
		strconv.Itoa(lo)+" (by name) are not reserved cluster-wide")
	return tokens[:lo]
}

func sameNodeLocalSet(have map[string]int64, want []raft.NodeLocalToken) bool {
	if len(have) != len(want) {
		return false
	}
	for _, t := range want {
		if id, ok := have[t.Name]; !ok || id != t.ID {
			return false
		}
	}
	return true
}
