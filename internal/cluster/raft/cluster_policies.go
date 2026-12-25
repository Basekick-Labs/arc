package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// Cluster policies (#1324).
//
// Tiering policies, retention policies and continuous queries were stored
// only in the SQLite of the node that took the API call, while only the
// primary writer runs them. A policy created anywhere else never ran, and a
// failover left the new primary with none of them. With the flag on, the
// definitions live here: every node materialises them into its own SQLite,
// and execution stays primary-only. Query governance policies (#1627) join
// them, enforced by every node rather than the primary: see
// governance_policies.go.
//
// The flag is applied only when every node supports it: an older build skips
// the new commands and drops the new snapshot field, so its policies would
// differ from every other node's.

// CapabilityClusterPolicies is advertised at join by every build that applies
// the policy commands.
const CapabilityClusterPolicies = "cluster_policies_v1"

// Policy kinds. Each is seeded once from the nodes' existing rows; until
// then that kind stays in each node's own SQLite exactly as before.
const (
	PolicyKindTiering   = "tiering"
	PolicyKindRetention = "retention"
)

// maxPolicyDatabaseLen bounds a policy's database name.
const maxPolicyDatabaseLen = 256

// MaxSeedTieringPolicies bounds the tiering policies one seed installs (a few
// MB at the longest names, in one entry the leader proposes itself).
const MaxSeedTieringPolicies = 10000

// TieringPolicyEntry is one database's tiering policy. ID is the log index
// that created it.
type TieringPolicyEntry struct {
	ID            int64     `json:"id"`
	Database      string    `json:"database"`
	HotOnly       bool      `json:"hot_only"`
	HotMaxAgeDays *int      `json:"hot_max_age_days,omitempty"`
	CreatedAt     time.Time `json:"created_at"`
	UpdatedAt     time.Time `json:"updated_at"`
}

// SetTieringPolicyPayload creates or replaces a database's tiering policy.
type SetTieringPolicyPayload struct {
	Database      string    `json:"database"`
	HotOnly       bool      `json:"hot_only"`
	HotMaxAgeDays *int      `json:"hot_max_age_days,omitempty"`
	Now           time.Time `json:"now"`
}

// DeleteTieringPolicyPayload removes a database's tiering policy.
type DeleteTieringPolicyPayload struct {
	Database string `json:"database"`
}

// SeedPoliciesPayload installs a kind's adopted policies, once, for the
// collect at Epoch. Proposed by the leader only.
type SeedPoliciesPayload struct {
	Kind    string               `json:"kind"`
	Epoch   uint64               `json:"epoch"`
	Tiering []TieringPolicyEntry `json:"tiering,omitempty"`
	// Retention: the adopted retention policies, each with the node rows it
	// was built from. RetentionKeepIDs keeps their IDs (one source node, no
	// other node using any of them); otherwise every policy is numbered from
	// RetentionFloor, above every ID any node holds.
	Retention        []RetentionPolicyEntry `json:"retention,omitempty"`
	RetentionKeepIDs bool                   `json:"retention_keep_ids,omitempty"`
	// CQ, CQKeepIDs, CQFloor: the adopted continuous queries, as Retention.
	CQ             []CQEntry `json:"cq,omitempty"`
	CQKeepIDs      bool      `json:"cq_keep_ids,omitempty"`
	CQFloor        int64     `json:"cq_floor,omitempty"`
	RetentionFloor int64     `json:"retention_floor,omitempty"`
	// Governance, GovernanceKeepIDs, GovernanceFloor: the adopted governance
	// policies (#1627), one per token, with IDs kept or renumbered as
	// Retention's.
	Governance        []GovernancePolicyEntry `json:"governance,omitempty"`
	GovernanceKeepIDs bool                    `json:"governance_keep_ids,omitempty"`
	GovernanceFloor   int64                   `json:"governance_floor,omitempty"`
	Now               time.Time               `json:"now"`
}

// CollectPoliciesPayload opens a collect of a kind: until it ends (a seed, or
// AwaitAdoption) no node takes a write of that kind into its own SQLite, so
// the rows the leader reads from every node are the rows that exist. The
// collect's epoch is its log index. Proposed by the leader only.
type CollectPoliciesPayload struct {
	Kind   string    `json:"kind"`
	Leader string    `json:"leader"`
	Now    time.Time `json:"now"`
}

// AwaitAdoptionPayload records an adoption attempt that could not seed:
// Missing names the nodes that did not answer, LastError why it failed
// otherwise. With the Epoch of the open collect it also ends that collect
// (writes of the kind go to each node's SQLite again); with Epoch zero it
// records an attempt that never opened one (a node unreachable before it).
// Proposed by the leader only.
type AwaitAdoptionPayload struct {
	Kind      string   `json:"kind"`
	Epoch     uint64   `json:"epoch"`
	Missing   []string `json:"missing,omitempty"`
	LastError string   `json:"last_error,omitempty"`
	// ChoiceNode / ChoiceHash: the admin's choice this attempt acted on, which
	// it ends. An attempt that did not act on a choice leaves a pending one
	// alone (it may have been made while the attempt ran).
	ChoiceNode string    `json:"choice_node,omitempty"`
	ChoiceHash string    `json:"choice_hash,omitempty"`
	Now        time.Time `json:"now"`
}

// PolicyCollect is an open collect of a kind.
type PolicyCollect struct {
	Kind   string    `json:"kind"`
	Epoch  uint64    `json:"epoch"`
	Leader string    `json:"leader"`
	At     time.Time `json:"at"`
}

// PolicyAwaiting is a kind whose last adoption attempt could not seed.
// Attempts counts the consecutive failed attempts (the leader backs off on
// it).
type PolicyAwaiting struct {
	Kind      string    `json:"kind"`
	Missing   []string  `json:"missing,omitempty"`
	LastError string    `json:"last_error,omitempty"`
	Attempts  int       `json:"attempts"`
	At        time.Time `json:"at"`
}

// maxAwaitingError bounds an AwaitAdoption's error text.
const maxAwaitingError = 512

// maxAwaitingMissing bounds the nodes an AwaitAdoption names.
const maxAwaitingMissing = 256

// knownPolicyKind reports a kind this build can seed.
func knownPolicyKind(kind string) bool {
	return kind == PolicyKindTiering || kind == PolicyKindRetention || kind == PolicyKindCQ || kind == PolicyKindGovernance
}

// policyKindFlagSpec is a kind with a flag of its own on top of the cluster
// policies flag (#1324 stages 2 and 3, #1627): the field holding the flag,
// what its enable command's refusals call it and what the apply logs.
type policyKindFlagSpec struct {
	flag    func(f *ClusterFSM) *bool
	noun    string
	enabled string
}

var policyKindFlags = map[string]policyKindFlagSpec{
	PolicyKindRetention: {func(f *ClusterFSM) *bool { return &f.retentionEnabled },
		"retention policies", "Cluster-wide retention policies enabled"},
	PolicyKindCQ: {func(f *ClusterFSM) *bool { return &f.cqEnabled },
		"continuous query policies", "Cluster-wide continuous queries enabled"},
	PolicyKindGovernance: {func(f *ClusterFSM) *bool { return &f.governanceEnabled },
		"governance policies", "Cluster-wide governance policies enabled"},
	// Not adopted (knownPolicyKind does not list it): see database_registry.go.
	PolicyKindDatabases: {func(f *ClusterFSM) *bool { return &f.databasesEnabled },
		"the database registry", "Cluster database registry enabled"},
	// Not adopted: see node_local_tokens.go.
	PolicyKindNodeLocalTokens: {func(f *ClusterFSM) *bool { return &f.nodeLocalTokensEnabled },
		"node-local token names", "Cluster node-local token names enabled"},
	// Not adopted: see delete_keyword_columns.go.
	PolicyKindDeleteKeywordColumns: {func(f *ClusterFSM) *bool { return &f.deleteKeywordColumnsEnabled },
		"DELETE records with time-keyword columns", "DELETE records with time-keyword columns enabled"},
}

// policyKindFlag returns the field holding kind's own flag, or nil for a kind
// without one (tiering, which needs only the cluster policies flag) or an
// unknown kind. It reads nothing: callers read the field under f.mu.
func (f *ClusterFSM) policyKindFlag(kind string) *bool {
	if spec, ok := policyKindFlags[kind]; ok {
		return spec.flag(f)
	}
	return nil
}

// policyKindEnabledLocked reports whether kind may be collected and seeded:
// tiering with the flag, a kind with a flag of its own once that flag is on
// too (a build without that kind can no longer be in the cluster). An unknown
// kind never is.
func (f *ClusterFSM) policyKindEnabledLocked(kind string) bool {
	if !f.clusterPolicies {
		return false
	}
	if kind == PolicyKindTiering {
		return true
	}
	if flag := f.policyKindFlag(kind); flag != nil {
		return *flag
	}
	return false
}

// EnablePolicyKindPayload turns one kind's own flag on (retention, cq,
// governance); Nodes as in EnableClusterPoliciesPayload.
type EnablePolicyKindPayload struct {
	Nodes []string  `json:"nodes"`
	Now   time.Time `json:"now"`
}

// applyEnablePolicyKind is the enable command of every kind with a flag of
// its own: once the cluster policies flag is on, and only with every node in
// the FSM listed as supporting the kind.
func (f *ClusterFSM) applyEnablePolicyKind(kind string, payload []byte) interface{} {
	spec, ok := policyKindFlags[kind]
	if !ok {
		return fmt.Errorf("enable policies: kind %q has no flag of its own", kind)
	}
	var p EnablePolicyKindPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal enable %s payload: %w", spec.noun, err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.clusterPolicies {
		return fmt.Errorf("enable %s: cluster policies are not enabled", spec.noun)
	}
	flag := spec.flag(f)
	if *flag {
		return nil
	}
	listed := map[string]bool{}
	for _, n := range p.Nodes {
		listed[n] = true
	}
	var missing []string
	for id := range f.nodes {
		if !listed[id] {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Errorf("enable %s: nodes %v are not known to support it", spec.noun, missing)
	}
	*flag = true
	f.logger.Info().Int("nodes", len(f.nodes)).Msg(spec.enabled)
	return nil
}

// ErrPolicyNotFound: a delete of a policy that does not exist.
var ErrPolicyNotFound = errors.New("policy not found")

// ErrPoliciesNotSeeded: a policy command for a kind not yet seeded. Until a
// kind is seeded its policies live in each node's SQLite.
var ErrPoliciesNotSeeded = errors.New("cluster policies are not in effect for this kind yet")

// IsPolicyNotFound reports ErrPolicyNotFound, typed or as text (a refusal
// forwarded from the leader arrives as text).
func IsPolicyNotFound(err error) bool {
	return err != nil && (errors.Is(err, ErrPolicyNotFound) || strings.Contains(err.Error(), ErrPolicyNotFound.Error()))
}

// clusterPoliciesState is the snapshot form of the flag and the policies. nil
// in an older snapshot, or before the flag was applied.
type clusterPoliciesState struct {
	Enabled    bool                  `json:"enabled"`
	TieringSeq int64                 `json:"tiering_seq,omitempty"`
	Seeded     []string              `json:"seeded,omitempty"`
	Tiering    []*TieringPolicyEntry `json:"tiering,omitempty"`
	Collecting []*PolicyCollect      `json:"collecting,omitempty"`
	Awaiting   []*PolicyAwaiting     `json:"awaiting,omitempty"`
	// Retention (stage 2). Written only once its own flag is on.
	RetentionEnabled   bool                    `json:"retention_enabled,omitempty"`
	RetentionSeq       int64                   `json:"retention_seq,omitempty"`
	RetentionFloor     int64                   `json:"retention_floor,omitempty"`
	RetentionSeededIDs []int64                 `json:"retention_seeded_ids,omitempty"`
	Retention          []*RetentionPolicyEntry `json:"retention,omitempty"`
	Choices            []*PolicyAdoptChoice    `json:"choices,omitempty"`
	// Continuous queries (stage 3). Written only once their flag is on.
	CQEnabled bool       `json:"cq_enabled,omitempty"`
	CQSeq     int64      `json:"cq_seq,omitempty"`
	CQs       []*CQEntry `json:"cqs,omitempty"`
	// Governance policies (#1627). Written only once their flag is on.
	GovernanceEnabled bool                     `json:"governance_enabled,omitempty"`
	GovernanceSeq     int64                    `json:"governance_seq,omitempty"`
	Governance        []*GovernancePolicyEntry `json:"governance,omitempty"`
	// The database registry (#1988). Written only once its flag is on.
	DatabasesEnabled    bool                     `json:"databases_enabled,omitempty"`
	DatabasesBackfilled bool                     `json:"databases_backfilled,omitempty"`
	Databases           []*DatabaseRegistryEntry `json:"databases,omitempty"`
	DatabaseTombstones  map[string]uint64        `json:"database_tombstones,omitempty"`
	// Node-local token names (#1992). Written only once their flag is on.
	NodeLocalTokensEnabled bool                        `json:"node_local_tokens_enabled,omitempty"`
	NodeLocalTokens        map[string][]NodeLocalToken `json:"node_local_tokens,omitempty"`
	// DELETE records with time-keyword columns (pr-ct).
	DeleteKeywordColumnsEnabled bool `json:"delete_keyword_columns_enabled,omitempty"`
}

// EnableClusterPoliciesPayload turns the flag on; see
// EnableStreamClaimsPayload for the Nodes rule.
type EnableClusterPoliciesPayload struct {
	Nodes []string  `json:"nodes"`
	Now   time.Time `json:"now"`
}

// ClusterPoliciesEnabled reports whether the flag is applied.
func (f *ClusterFSM) ClusterPoliciesEnabled() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.clusterPolicies
}

func (f *ClusterFSM) applyEnableClusterPolicies(payload []byte) interface{} {
	var p EnableClusterPoliciesPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal enable cluster policies payload: %w", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.clusterPolicies {
		return nil
	}
	listed := map[string]bool{}
	for _, n := range p.Nodes {
		listed[n] = true
	}
	var missing []string
	for id := range f.nodes {
		if !listed[id] {
			missing = append(missing, id)
		}
	}
	if len(missing) > 0 {
		sort.Strings(missing)
		return fmt.Errorf("enable cluster policies: nodes %v are not known to support it", missing)
	}
	f.clusterPolicies = true
	f.logger.Info().Int("nodes", len(f.nodes)).Msg("Cluster policies enabled")
	return nil
}

// AddPoliciesChangedCallback adds a function called, without the FSM's lock,
// after any policy changes: a set, a delete, a seed, or a snapshot restore.
// It runs on the FSM goroutine and must not block (signal a worker). Each
// kind's mirror adds its own.
func (f *ClusterFSM) AddPoliciesChangedCallback(cb func()) {
	if cb == nil {
		return
	}
	f.onPoliciesChangedMu.Lock()
	defer f.onPoliciesChangedMu.Unlock()
	var next []func()
	if cur := f.onPoliciesChanged.Load(); cur != nil {
		next = append(next, *cur...)
	}
	next = append(next, cb)
	f.onPoliciesChanged.Store(&next)
}

func (f *ClusterFSM) firePoliciesChanged() {
	if cbs := f.onPoliciesChanged.Load(); cbs != nil {
		for _, cb := range *cbs {
			cb()
		}
	}
}

// PoliciesSeeded reports whether kind has been seeded: its policies live here
// from then on.
func (f *ClusterFSM) PoliciesSeeded(kind string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.policiesSeeded[kind]
}

// TieringPolicy returns a copy of database's tiering policy.
func (f *ClusterFSM) TieringPolicy(database string) (TieringPolicyEntry, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	e, ok := f.tieringPolicies[database]
	if !ok {
		return TieringPolicyEntry{}, false
	}
	return copyTieringPolicy(e), true
}

// TieringPolicies returns a copy of every tiering policy, by database.
func (f *ClusterFSM) TieringPolicies() []TieringPolicyEntry {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.tieringPoliciesLocked()
}

func copyTieringPolicy(e *TieringPolicyEntry) TieringPolicyEntry {
	c := *e
	if e.HotMaxAgeDays != nil {
		v := *e.HotMaxAgeDays
		c.HotMaxAgeDays = &v
	}
	return c
}

// policyKindReadyLocked refuses a policy command before the flag is on or
// before its kind is seeded.
func (f *ClusterFSM) policyKindReadyLocked(kind string) error {
	if !f.clusterPolicies {
		return errors.New("cluster policies are not enabled")
	}
	if !f.policiesSeeded[kind] {
		return fmt.Errorf("%w: %s", ErrPoliciesNotSeeded, kind)
	}
	return nil
}

func validPolicyDatabase(db string) error {
	if db == "" || len(db) > maxPolicyDatabaseLen {
		return fmt.Errorf("a database name of 1 to %d bytes is required", maxPolicyDatabaseLen)
	}
	return nil
}

func (f *ClusterFSM) applySetTieringPolicy(payload []byte) interface{} {
	var p SetTieringPolicyPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal set tiering policy payload: %w", err)
	}
	if err := validPolicyDatabase(p.Database); err != nil {
		return fmt.Errorf("set tiering policy: %w", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.policyKindReadyLocked(PolicyKindTiering); err != nil {
		return fmt.Errorf("set tiering policy: %w", err)
	}
	e := &TieringPolicyEntry{
		Database: p.Database, HotOnly: p.HotOnly, HotMaxAgeDays: p.HotMaxAgeDays,
		CreatedAt: p.Now, UpdatedAt: p.Now,
	}
	if prev, ok := f.tieringPolicies[p.Database]; ok {
		// A replace keeps the policy's identity.
		e.ID, e.CreatedAt = prev.ID, prev.CreatedAt
	} else {
		f.tieringPolicySeq++
		e.ID = f.tieringPolicySeq
	}
	f.tieringPolicies[p.Database] = e
	return nil
}

func (f *ClusterFSM) applyDeleteTieringPolicy(payload []byte) interface{} {
	var p DeleteTieringPolicyPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal delete tiering policy payload: %w", err)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.policyKindReadyLocked(PolicyKindTiering); err != nil {
		return fmt.Errorf("delete tiering policy: %w", err)
	}
	if _, ok := f.tieringPolicies[p.Database]; !ok {
		return fmt.Errorf("delete tiering policy for %q: %w", p.Database, ErrPolicyNotFound)
	}
	delete(f.tieringPolicies, p.Database)
	return nil
}

// PolicyCollecting returns kind's open collect.
func (f *ClusterFSM) PolicyCollecting(kind string) (PolicyCollect, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	c, ok := f.policyCollecting[kind]
	if !ok {
		return PolicyCollect{}, false
	}
	return *c, true
}

// PolicyAwaitingAdoption returns kind's state when its last collect could not
// seed.
func (f *ClusterFSM) PolicyAwaitingAdoption(kind string) (PolicyAwaiting, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	a, ok := f.policyAwaiting[kind]
	if !ok {
		return PolicyAwaiting{}, false
	}
	c := *a
	c.Missing = append([]string(nil), a.Missing...)
	return c, true
}

func (f *ClusterFSM) applyCollectPolicies(payload []byte, logIndex uint64) interface{} {
	var p CollectPoliciesPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal collect policies payload: %w", err)
	}
	if !knownPolicyKind(p.Kind) || p.Leader == "" {
		return fmt.Errorf("collect policies: a known kind and the leader are required (kind %q)", p.Kind)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.policyKindEnabledLocked(p.Kind) {
		return fmt.Errorf("collect policies: %s policies are not enabled", p.Kind)
	}
	if f.policiesSeeded[p.Kind] {
		return nil
	}
	// A newer collect replaces an open one (a leader that changed mid-collect
	// starts over): the older one can no longer seed.
	f.policyCollecting[p.Kind] = &PolicyCollect{Kind: p.Kind, Epoch: logIndex, Leader: p.Leader, At: p.Now}
	return nil
}

func (f *ClusterFSM) applyAwaitAdoption(payload []byte) interface{} {
	var p AwaitAdoptionPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal await adoption payload: %w", err)
	}
	if !knownPolicyKind(p.Kind) {
		return fmt.Errorf("await adoption: unknown kind %q", p.Kind)
	}
	if len(p.Missing) > maxAwaitingMissing {
		p.Missing = p.Missing[:maxAwaitingMissing]
	}
	if len(p.LastError) > maxAwaitingError {
		p.LastError = p.LastError[:maxAwaitingError]
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.policyKindEnabledLocked(p.Kind) {
		return fmt.Errorf("await adoption: %s policies are not enabled", p.Kind)
	}
	if f.policiesSeeded[p.Kind] {
		return nil
	}
	if p.Epoch != 0 {
		c, ok := f.policyCollecting[p.Kind]
		if !ok || c.Epoch != p.Epoch {
			return fmt.Errorf("await adoption: no open collect of %q at epoch %d", p.Kind, p.Epoch)
		}
		delete(f.policyCollecting, p.Kind)
	} else if _, open := f.policyCollecting[p.Kind]; open {
		// Without an epoch it cannot speak for an open collect.
		return fmt.Errorf("await adoption: a collect of %q is open", p.Kind)
	}
	missing := append([]string(nil), p.Missing...)
	sort.Strings(missing)
	attempts := 1
	if prev, ok := f.policyAwaiting[p.Kind]; ok {
		attempts = prev.Attempts + 1
	}
	f.policyAwaiting[p.Kind] = &PolicyAwaiting{Kind: p.Kind, Missing: missing, LastError: p.LastError, Attempts: attempts, At: p.Now}
	// An admin's choice is tried once: whatever stopped it, they look again.
	if c, ok := f.policyAdoptChoice[p.Kind]; ok && p.ChoiceNode != "" && c.Node == p.ChoiceNode && c.Hash == p.ChoiceHash {
		delete(f.policyAdoptChoice, p.Kind)
	}
	return nil
}

func (f *ClusterFSM) applySeedPolicies(payload []byte) interface{} {
	var p SeedPoliciesPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal seed policies payload: %w", err)
	}
	if !knownPolicyKind(p.Kind) {
		return fmt.Errorf("seed policies: unknown kind %q", p.Kind)
	}
	if len(p.Tiering) > MaxSeedTieringPolicies {
		return fmt.Errorf("seed policies: %d tiering policies exceed %d", len(p.Tiering), MaxSeedTieringPolicies)
	}
	switch p.Kind {
	case PolicyKindRetention:
		if err := validRetentionSeed(&p); err != nil {
			return fmt.Errorf("seed policies: %w", err)
		}
	case PolicyKindCQ:
		if err := validCQSeed(&p); err != nil {
			return fmt.Errorf("seed policies: %w", err)
		}
	case PolicyKindGovernance:
		if err := validGovernanceSeed(&p); err != nil {
			return fmt.Errorf("seed policies: %w", err)
		}
	default:
		if len(p.Retention) > 0 || len(p.CQ) > 0 || len(p.Governance) > 0 {
			return fmt.Errorf("seed policies: retention, continuous query or governance rows in a %s seed", p.Kind)
		}
	}
	seen := make(map[string]bool, len(p.Tiering))
	for _, e := range p.Tiering {
		if err := validPolicyDatabase(e.Database); err != nil {
			return fmt.Errorf("seed policies: %w", err)
		}
		if seen[e.Database] {
			return fmt.Errorf("seed policies: database %q listed twice", e.Database)
		}
		seen[e.Database] = true
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.policyKindEnabledLocked(p.Kind) {
		return fmt.Errorf("seed policies: %s policies are not enabled", p.Kind)
	}
	if f.policiesSeeded[p.Kind] {
		// Seeded once: a second seed (a leader change mid-seed) is a no-op.
		return nil
	}
	// Only the open collect's own rows: an older leader's seed, from rows
	// read before a newer collect, is refused.
	if c, ok := f.policyCollecting[p.Kind]; !ok || c.Epoch != p.Epoch {
		return fmt.Errorf("seed policies: no open collect of %q at epoch %d", p.Kind, p.Epoch)
	}
	for i := range p.Tiering {
		e := p.Tiering[i]
		c := copyTieringPolicy(&e)
		f.tieringPolicySeq++
		c.ID = f.tieringPolicySeq
		if c.CreatedAt.IsZero() {
			c.CreatedAt = p.Now
		}
		if c.UpdatedAt.IsZero() {
			c.UpdatedAt = p.Now
		}
		f.tieringPolicies[c.Database] = &c
	}
	if p.Kind == PolicyKindRetention {
		f.seedRetentionLocked(&p)
	}
	if p.Kind == PolicyKindCQ {
		f.seedCQLocked(&p)
	}
	if p.Kind == PolicyKindGovernance {
		f.seedGovernanceLocked(&p)
	}
	f.policiesSeeded[p.Kind] = true
	delete(f.policyCollecting, p.Kind)
	delete(f.policyAwaiting, p.Kind)
	delete(f.policyAdoptChoice, p.Kind)
	f.logger.Info().Str("kind", p.Kind).Int("policies", len(p.Tiering)+len(p.Retention)+len(p.CQ)+len(p.Governance)).Msg("Cluster policies seeded")
	return nil
}

func (f *ClusterFSM) snapshotClusterPoliciesLocked() *clusterPoliciesState {
	if !f.clusterPolicies {
		return nil
	}
	st := &clusterPoliciesState{Enabled: true, TieringSeq: f.tieringPolicySeq}
	for kind, ok := range f.policiesSeeded {
		if ok {
			st.Seeded = append(st.Seeded, kind)
		}
	}
	sort.Strings(st.Seeded)
	for _, e := range f.tieringPoliciesLocked() {
		c := e
		st.Tiering = append(st.Tiering, &c)
	}
	for _, c := range f.policyCollecting {
		cc := *c
		st.Collecting = append(st.Collecting, &cc)
	}
	sort.Slice(st.Collecting, func(i, j int) bool { return st.Collecting[i].Kind < st.Collecting[j].Kind })
	for _, a := range f.policyAwaiting {
		ac := *a
		ac.Missing = append([]string(nil), a.Missing...)
		st.Awaiting = append(st.Awaiting, &ac)
	}
	sort.Slice(st.Awaiting, func(i, j int) bool { return st.Awaiting[i].Kind < st.Awaiting[j].Kind })
	f.snapshotRetentionLocked(st)
	f.snapshotCQLocked(st)
	f.snapshotGovernanceLocked(st)
	f.snapshotDatabasesLocked(st)
	f.snapshotNodeLocalTokensLocked(st)
	f.snapshotDeleteKeywordColumnsLocked(st)
	return st
}

// tieringPoliciesLocked is TieringPolicies with f.mu already held.
func (f *ClusterFSM) tieringPoliciesLocked() []TieringPolicyEntry {
	out := make([]TieringPolicyEntry, 0, len(f.tieringPolicies))
	for _, e := range f.tieringPolicies {
		out = append(out, copyTieringPolicy(e))
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Database < out[j].Database })
	return out
}

func (f *ClusterFSM) restoreClusterPoliciesLocked(st *clusterPoliciesState) {
	f.clusterPolicies = st != nil && st.Enabled
	f.policiesSeeded = map[string]bool{}
	f.tieringPolicies = map[string]*TieringPolicyEntry{}
	f.policyCollecting = map[string]*PolicyCollect{}
	f.policyAwaiting = map[string]*PolicyAwaiting{}
	f.tieringPolicySeq = 0
	f.restoreRetentionLocked(st)
	f.restoreCQLocked(st)
	f.restoreGovernanceLocked(st)
	f.restoreDatabasesLocked(st)
	f.restoreNodeLocalTokensLocked(st)
	f.restoreDeleteKeywordColumnsLocked(st)
	if st == nil {
		return
	}
	f.tieringPolicySeq = st.TieringSeq
	for _, c := range st.Collecting {
		if c != nil && c.Kind != "" {
			cc := *c
			f.policyCollecting[c.Kind] = &cc
		}
	}
	for _, a := range st.Awaiting {
		if a != nil && a.Kind != "" {
			ac := *a
			ac.Missing = append([]string(nil), a.Missing...)
			f.policyAwaiting[a.Kind] = &ac
		}
	}
	for _, kind := range st.Seeded {
		f.policiesSeeded[kind] = true
	}
	for _, e := range st.Tiering {
		if e != nil && e.Database != "" {
			c := copyTieringPolicy(e)
			f.tieringPolicies[c.Database] = &c
		}
	}
}

// policiesChangedIfApplied announces a policy change when the command applied.
func (f *ClusterFSM) policiesChangedIfApplied(res interface{}) interface{} {
	if res == nil {
		f.firePoliciesChanged()
	}
	return res
}
