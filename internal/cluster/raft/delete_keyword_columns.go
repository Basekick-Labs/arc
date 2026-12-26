package raft

// DELETE records holding a time-keyword column spelling (pr-ct).
//
// Such a record's WHERE reads a keyword as a column that files without it
// get as a typed NULL. A build without that rule reads the spelling as
// unbindable on such a file and skips the record there, keeping rows every
// other node deleted. The flag is a policy kind (cluster_policies.go): the
// leader turns it on once every node advertises the capability, it never
// turns off, and from then on a join without the capability is refused. A
// DELETE recording such a WHERE runs only once it is on.
//
// What the join gate does not do: a member rolled back to an older build while
// it was down never left the Raft configuration, and its Raft node, outbox
// hand-off and DELETE rewriter start whatever its join's outcome, so it can
// replay records with the older rule and keep rows the other nodes deleted
// (rows come back; none are lost). Every capability flag has that residual;
// the release notes say not to downgrade a node once it is on.

// PolicyKindDeleteKeywordColumns is the flag's key; not a policy, not adopted.
const PolicyKindDeleteKeywordColumns = "delete_keyword_columns"

// CapabilityDeleteKeywordColumns is advertised by every build that replays
// such a record with the rule above.
const CapabilityDeleteKeywordColumns = "delete_keyword_columns_v1"

// DeleteKeywordColumnsEnabled reports whether the flag is applied.
func (f *ClusterFSM) DeleteKeywordColumnsEnabled() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.clusterPolicies && f.deleteKeywordColumnsEnabled
}

func (f *ClusterFSM) snapshotDeleteKeywordColumnsLocked(st *clusterPoliciesState) {
	st.DeleteKeywordColumnsEnabled = f.deleteKeywordColumnsEnabled
}

func (f *ClusterFSM) restoreDeleteKeywordColumnsLocked(st *clusterPoliciesState) {
	f.deleteKeywordColumnsEnabled = st != nil && st.DeleteKeywordColumnsEnabled
}
