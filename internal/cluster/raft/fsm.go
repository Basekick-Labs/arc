package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/hashicorp/raft"
	"github.com/rs/zerolog"
)

// CommandType represents the type of FSM command.
type CommandType uint8

const (
	// CommandAddNode adds a node to the cluster.
	CommandAddNode CommandType = iota + 1
	// CommandRemoveNode removes a node from the cluster.
	CommandRemoveNode
	// CommandUpdateNode updates node information.
	CommandUpdateNode
	// CommandUpdateNodeState updates a node's state.
	CommandUpdateNodeState
	// CommandPromoteWriter promotes a writer node to primary.
	CommandPromoteWriter
	// CommandDemoteWriter demotes a writer node to standby.
	CommandDemoteWriter
	// CommandRegisterFile announces a newly written file to the cluster manifest.
	CommandRegisterFile
	// CommandDeleteFile removes a file from the cluster manifest.
	CommandDeleteFile
	// CommandAssignCompactor designates a node as the active compactor.
	// Used by the CompactorFailoverManager for automatic failover.
	CommandAssignCompactor
	// CommandBatchFileOps groups multiple RegisterFile and DeleteFile operations
	// into a single Raft log entry — one apply per compaction manifest instead of O(N).
	CommandBatchFileOps
	// CommandUpdateFile replaces an existing file's metadata in the cluster manifest.
	// Used after partial rewrites that change size/checksum but keep the same path.
	CommandUpdateFile
	// CommandCreateToken inserts a new API token into the cluster-wide auth state.
	// The payload carries the bcrypt hash and prefix only — plaintext token values
	// are NEVER written to the Raft log; the proposer returns the plaintext to its
	// caller out-of-band. See Phase A: Cluster Auth Convergence.
	CommandCreateToken
	// CommandUpdateToken updates mutable metadata (name, description, permissions,
	// expires_at) on an existing token. Does NOT change the token hash — use
	// CommandRotateToken for that.
	CommandUpdateToken
	// CommandRevokeToken flips enabled=0 on a token, blocking future Verify calls
	// without removing the row. Reversible.
	CommandRevokeToken
	// CommandDeleteToken hard-deletes a token row from the cluster-wide auth state.
	// Irreversible.
	CommandDeleteToken
	// CommandRotateToken replaces a token's hash + prefix with a fresh pair, while
	// preserving the row's identity (ID, name, permissions, etc.). Same plaintext-
	// secrecy invariant as CommandCreateToken: only the hash + prefix go through
	// Raft.
	CommandRotateToken

	// Phase A.1: Cluster Auth Convergence (RBAC)
	//
	// The RBAC command set extends Phase A's per-token replication to the five
	// RBAC tables: organizations, teams, roles, measurement_permissions, and
	// token_memberships. Each entity gets Create/Update/Delete applies (where
	// applicable) under the same FSM seam used by tokens. Delete commands
	// cascade in-apply across the in-memory maps under a single Raft log
	// entry — mirroring SQLite ON DELETE CASCADE semantics at the FSM level,
	// while the local SQLite materialise relies on its own FK cascade.

	// CommandCreateOrganization inserts a new RBAC organization into the
	// cluster-wide auth state. UNIQUE(name) is enforced applier-side via
	// the organizationsByName index.
	CommandCreateOrganization
	// CommandUpdateOrganization updates mutable metadata (name, description,
	// enabled) on an existing organization.
	CommandUpdateOrganization
	// CommandDeleteOrganization hard-deletes an organization. Cascades to
	// all child teams, roles, measurement_permissions, and token_memberships
	// under a single log entry. Irreversible.
	CommandDeleteOrganization
	// CommandCreateTeam inserts a new team scoped to an organization.
	// UNIQUE(organization_id, name) is enforced applier-side via the
	// teamsByOrg nested index.
	CommandCreateTeam
	// CommandUpdateTeam updates mutable metadata (name, description, enabled)
	// on an existing team.
	CommandUpdateTeam
	// CommandDeleteTeam hard-deletes a team. Cascades to child roles,
	// measurement_permissions, and token_memberships under a single log
	// entry. Irreversible.
	CommandDeleteTeam
	// CommandCreateRole inserts a new role bound to a team. No UNIQUE
	// constraint on (team_id, database_pattern) — same pattern in multiple
	// roles is allowed by design.
	CommandCreateRole
	// CommandUpdateRole updates a role's database_pattern and/or permissions.
	CommandUpdateRole
	// CommandDeleteRole hard-deletes a role. Cascades to child
	// measurement_permissions under a single log entry. Irreversible.
	CommandDeleteRole
	// CommandCreateMeasurementPermission inserts a measurement-level
	// permission scoped to a role. No UNIQUE constraint; multiple patterns
	// per role are allowed.
	CommandCreateMeasurementPermission
	// CommandDeleteMeasurementPermission hard-deletes a measurement
	// permission. Leaf entity — no further cascade.
	CommandDeleteMeasurementPermission
	// CommandAddTokenToTeam grants a token membership in a team.
	// UNIQUE(token_id, team_id) is enforced applier-side via the
	// tokenMembershipsByPair nested index.
	CommandAddTokenToTeam
	// CommandRemoveTokenFromTeam revokes a token's membership in a team.
	CommandRemoveTokenFromTeam
	// CommandBarrier is a no-op entry a follower forwards through the leader
	// so it can tell when its own FSM has applied everything the leader had
	// committed before it (#799). Raft applies the log in order on every
	// node, so once the follower sees the barrier's token it has applied the
	// whole backlog that preceded it. Mutates no cluster state; only the
	// bounded token→index map. Appended last: CommandType values are wire
	// numbers and the ones above must not move.
	CommandBarrier
	// CommandSetCompactionPause pauses, refreshes or resumes the cluster-wide
	// compaction pause a cluster restore takes (#1087). The proposer is the
	// restoring primary writer; see applySetCompactionPause for the
	// generation CAS and the takeover rules. Appended after CommandBarrier:
	// wire numbers above must not move.
	CommandSetCompactionPause
	// CommandAckCompactionPause is a node reporting that it has no compaction
	// batch in flight and no phase-2 manifest commit pending for the pause
	// generation it names (#1087). Every node acks, readers included; the
	// restore waits for the acks of the nodes in the FSM node table that the
	// registry does not positively mark unhealthy or dead, and for the
	// compactor lease holder (or every compactor-role node when no lease is
	// assigned) regardless (cluster.compactionPauseWaitSet).
	CommandAckCompactionPause
	// CommandEnableStreamClaims turns stream claims on, once, when every node
	// supports them (#1207). See stream_claims.go.
	CommandEnableStreamClaims
	// CommandTakeOverStream was the S4a watermark claim; never proposed and
	// now refused. See CommandTakeOverStreamV2.
	CommandTakeOverStream
	// Stream takeover (#1207 S4b), see takeover.go. Every one is refused
	// until the stream claims flag is applied.
	//
	// CommandAnnounceInstance: a writer starting a new process.
	CommandAnnounceInstance
	// CommandSettleCoverage: an origin raising its instance's settled floors.
	CommandSettleCoverage
	// CommandTakeOverStreamV2: a writer claiming batches of a dead writer.
	CommandTakeOverStreamV2
	// CommandClaimDone: a claimant finished publishing its claim.
	CommandClaimDone
	// CommandReleaseStreamClaim: an operator releasing a lost claimant's claim.
	CommandReleaseStreamClaim
	// CommandInstanceSettled: an origin with nothing left of an earlier process.
	CommandInstanceSettled
	// CommandExtendStreamClaim: a claimant adding keys to its unfinished claim.
	CommandExtendStreamClaim
	// CommandRecordDelete: the primary recording a row DELETE (#1207 d1).
	CommandRecordDelete
	// CommandRecordDeleteAck: a writer acknowledging a DELETE record that
	// names its current instance.
	CommandRecordDeleteAck
	// CommandSettleDeleted: a writer settling batches a DELETE removed every
	// row of.
	CommandSettleDeleted
	// Compaction commit (#1207 d2), see compaction_commit.go. Every one but
	// the enable is refused until the flag is applied.
	//
	// CommandEnableCompactionCommit turns the flag on, once, when every node
	// supports it.
	CommandEnableCompactionCommit
	// CommandStageCompaction: a compactor staging a job's output and inputs.
	CommandStageCompaction
	// CommandCompactionHeld: a node holding a staged output durably.
	CommandCompactionHeld
	// CommandCommitCompaction: a compactor registering a staged output and
	// deleting its inputs, if they are unchanged.
	CommandCommitCompaction
	// CommandAbortCompaction: dropping a staged job.
	CommandAbortCompaction
	// CommandFinalizeCompaction: an object-store job whose output is in the
	// bucket; its input objects are deleted next.
	CommandFinalizeCompaction
	// CommandRevertCompaction: an object-store job whose output never
	// reached the bucket; its inputs are registered again.
	CommandRevertCompaction
	// CommandCleanupCompaction: a finalized object-store job whose input
	// objects are gone.
	CommandCleanupCompaction
	// CommandClaimFinisher: a node taking (or renewing) the lease to finish
	// a committed object-store job (#1207 d2a2b).
	CommandClaimFinisher
	// CommandEnableClusterPolicies turns the cluster policies flag on, once,
	// when every node supports it (#1324).
	CommandEnableClusterPolicies
	// CommandSetTieringPolicy / CommandDeleteTieringPolicy: a database's
	// tiering policy, once tiering policies are seeded (#1324).
	CommandSetTieringPolicy
	CommandDeleteTieringPolicy
	// CommandSeedPolicies: the leader installing a kind's adopted policies,
	// once (#1324).
	CommandSeedPolicies
	// CommandCollectPolicies / CommandAwaitAdoption: the leader opening a
	// collect of a kind's rows from every node, and closing one that could
	// not seed (#1324).
	CommandCollectPolicies
	CommandAwaitAdoption
	// CommandEnableRetentionPolicies turns retention's own flag on, once,
	// when every node supports cluster-wide retention policies (#1324 stage
	// 2). A command of its own, so a build without it refuses it as unknown.
	CommandEnableRetentionPolicies
	// CommandCreateRetentionPolicy / CommandUpdateRetentionPolicy /
	// CommandDeleteRetentionPolicy: retention policies, once seeded.
	CommandCreateRetentionPolicy
	CommandUpdateRetentionPolicy
	CommandDeleteRetentionPolicy
	// CommandChoosePolicyAdoption: an admin choosing the node whose policies
	// of a kind the cluster adopts. Leader only.
	CommandChoosePolicyAdoption
	// CommandEnableCQPolicies turns the continuous query flag on (#1324
	// stage 3); CommandCreateCQ / CommandUpdateCQ / CommandDeleteCQ: the
	// definitions; CommandSetCQWatermark: the primary's compare-and-set of a
	// CQ's watermark.
	CommandEnableCQPolicies
	CommandCreateCQ
	CommandUpdateCQ
	CommandDeleteCQ
	CommandSetCQWatermark
	// Cold mark (#1552), see cold_mark.go. CommandEnableColdMark turns it
	// on once every node supports it; CommandColdMarkAdd raises marks before
	// a cold write; CommandColdMarkAck is a node's fence ack;
	// CommandColdMarkSeed folds a cold listing in.
	CommandEnableColdMark
	CommandColdMarkAdd
	CommandColdMarkAck
	CommandColdMarkSeed
	// CommandColdMarkAlive: a node confirming it maintains the cold mark.
	CommandColdMarkAlive
	// CommandColdMarkReset: an admin clearing the seed (and a backend
	// conflict) so the next cold listing seeds again.
	CommandColdMarkReset
	// Query governance policies (#1627), see governance_policies.go.
	// CommandEnableGovernancePolicies turns their flag on once every node
	// supports them; CommandSetGovernancePolicy creates or replaces a
	// token's policy and CommandDeleteGovernancePolicy removes it, once
	// seeded.
	CommandEnableGovernancePolicies
	CommandSetGovernancePolicy
	CommandDeleteGovernancePolicy
	// CommandIcebergPathsChanged: the primary writer naming directories whose
	// cold objects it removed, for the Iceberg export (#1728). No state; see
	// iceberg_notice.go.
	CommandIcebergPathsChanged
	// CommandIcebergDatabaseDropped: the primary writer saying a database
	// DELETE completed, so every node with a node-local Iceberg warehouse
	// drops its own tables of it (#1731). No state; see iceberg_notice.go.
	CommandIcebergDatabaseDropped
	// Re-home on a shared object store (#1825), see rehome.go.
	// CommandEnableRehome turns it on once every node supports it and
	// compaction commit is on; the others drive one job.
	CommandEnableRehome
	CommandStageRehome
	CommandAdvanceRehome
	CommandAckRehome
	CommandClaimRehomeFinisher
	CommandEndRehome
	// Read fences for staged compaction on a shared object store (#1852),
	// see compaction_fences.go.
	CommandEnableCompactionFences
	CommandReadFence
	CommandAdvanceCompaction
	// CommandBackupMark: a backup or restore running on a node (#1857), see
	// rehome_backup.go.
	CommandBackupMark
	// The cluster database registry (#1988), see database_registry.go.
	// CommandEnableDatabaseRegistry turns its flag on once every node
	// supports it; the others record, remove and backfill databases.
	CommandEnableDatabaseRegistry
	CommandRegisterDatabases
	CommandUnregisterDatabase
	CommandBackfillDatabases
	// Node-local token names (#1992), see node_local_tokens.go.
	CommandEnableNodeLocalTokens
	CommandSetNodeLocalTokens
	// CommandEnableDeleteKeywordColumns (pr-ct), see delete_keyword_columns.go.
	CommandEnableDeleteKeywordColumns
)

// Command represents a command to be applied to the FSM.
type Command struct {
	Type    CommandType `json:"type"`
	Payload []byte      `json:"payload"`
}

// NodeInfo represents node information stored in the FSM.
type NodeInfo struct {
	ID          string `json:"id"`
	Name        string `json:"name"`
	Role        string `json:"role"`
	ClusterName string `json:"cluster_name"`
	Address     string `json:"address"`
	APIAddress  string `json:"api_address"`
	State       string `json:"state"`
	Version     string `json:"version"`
	WriterState string `json:"writer_state,omitempty"` // "primary", "standby", or "" for non-writers
	CoreCount   int    `json:"core_count"`             // Number of CPU cores on this node
	// Capabilities advertised by the node's build at its last join (#1207).
	// Replaced on every join, so a node rolled back to an older build loses
	// them. Older builds ignore the field.
	Capabilities []string `json:"capabilities,omitempty"`
}

// AddNodePayload is the payload for CommandAddNode.
type AddNodePayload struct {
	Node NodeInfo `json:"node"`
}

// RemoveNodePayload is the payload for CommandRemoveNode.
type RemoveNodePayload struct {
	NodeID string `json:"node_id"`
	// Reason says why the node goes (#1207 S4b1c2): RemoveReasonLeave for a
	// graceful leave (usually a restart), RemoveReasonDepartedExpired for the
	// leader expiring a departure; empty for an operator removal.
	Reason string `json:"reason,omitempty"`
	// At is the departure time: set on a leave, and on an expiry it must equal
	// the recorded departure (a re-join in between makes the expiry a no-op).
	// Zero on an operator removal.
	At time.Time `json:"at"`
}

// Node removal reasons.
const (
	RemoveReasonLeave           = "leave"
	RemoveReasonDepartedExpired = "departed-expired"
)

// UpdateNodePayload is the payload for CommandUpdateNode.
type UpdateNodePayload struct {
	Node NodeInfo `json:"node"`
}

// UpdateNodeStatePayload is the payload for CommandUpdateNodeState.
type UpdateNodeStatePayload struct {
	NodeID   string `json:"node_id"`
	NewState string `json:"new_state"`
}

// PromoteWriterPayload is the payload for CommandPromoteWriter.
type PromoteWriterPayload struct {
	NodeID       string `json:"node_id"`        // Node to promote to primary
	OldPrimaryID string `json:"old_primary_id"` // Previous primary (to demote)
}

// DemoteWriterPayload is the payload for CommandDemoteWriter.
type DemoteWriterPayload struct {
	NodeID string `json:"node_id"` // Node to demote to standby
}

// FileEntry represents a single Parquet file in the cluster-wide manifest.
// This is the authoritative record of a file's existence, used by peer
// replication to decide what to pull from other nodes.
type FileEntry struct {
	Path          string    `json:"path"`           // Relative storage path (e.g. "db/measurement/2026/04/11/14/file.parquet")
	SHA256        string    `json:"sha256"`         // Content checksum for verification
	SizeBytes     int64     `json:"size_bytes"`     // File size
	Database      string    `json:"database"`       // Arc database name
	Measurement   string    `json:"measurement"`    // Arc measurement name
	PartitionTime time.Time `json:"partition_time"` // Partition time (for hot/cold routing)
	OriginNodeID  string    `json:"origin_node_id"` // Node that first wrote the file
	Tier          string    `json:"tier"`           // "hot" or "cold"
	CreatedAt     time.Time `json:"created_at"`     // When the file was first registered
	LSN           uint64    `json:"lsn"`            // Raft log index at registration (for ordering)
	// Coverage is the batches of each writer instance with rows in the file
	// (#1207 S4b). Set only by the FSM, from RegisterFilePayload.Cov2 while
	// stream takeover is enabled; a client-supplied value is ignored.
	Coverage []InstanceCoverage `json:"cov2,omitempty"`
	// CoverageInherited: Coverage came from the file a DELETE rewrite
	// replaced (rows of it were deleted): never republished from a standby
	// copy, which still holds the deleted rows.
	CoverageInherited bool `json:"cov2_inherited,omitempty"`
	// CompactionJob: the compaction job whose commit registered the file
	// (#1207 d2). Set only by the FSM; a client-supplied value is ignored.
	CompactionJob string `json:"compaction_job,omitempty"`
}

// HotTier reports whether a manifest tier is the hot (primary storage) tier:
// "" or "hot", or the compaction tier name ("hourly", "daily") that
// compaction registered its outputs with before #1207 (the bridge stamps
// "hot" now, and the leader moves older entries to "hot"). Tiering marks a
// file "cold". Not for FSM Apply: log replay must decide as it did when the
// entry was first applied.
func HotTier(tier string) bool {
	switch tier {
	case "", "hot", "hourly", "daily":
		return true
	}
	return false
}

// RegisterFilePayload is the payload for CommandRegisterFile.
type RegisterFilePayload struct {
	File FileEntry `json:"file"`
	// Cov2 is the file's exact batch coverage (#1207 S4b), sent whenever the
	// writer has it; an FSM without stream takeover enabled ignores it.
	Cov2 []InstanceCoverage `json:"cov2,omitempty"`
	// Supersedes names the file this registration replaces (a rewrite of a
	// file still pending registration). When that file is deleted in the
	// same batch, its batches move to this one instead of duplicating.
	Supersedes string `json:"supersedes,omitempty"`
	// InheritFrom names a registered file this one rewrites (a row DELETE):
	// the file takes over that file's coverage.
	InheritFrom string `json:"inherit_from,omitempty"`
	// InheritSHA is the checksum of InheritFrom the rewrite was made from.
	// With compaction commit on, the registration is refused unless
	// InheritFrom is still registered (at InheritSHA when set) (#1207 d2).
	InheritSHA string `json:"inherit_sha,omitempty"`
	// DeleteSeen is the newest DELETE record the file's rows were filtered
	// against (#1207 d1); 0 when none was applied to it.
	DeleteSeen uint64 `json:"delete_seen,omitempty"`
	// Adopt registers an object already in a shared object store that the
	// manifest lost (#1207: shared-storage compaction never registered its
	// outputs). With compaction commit on, it is refused if the path is
	// registered or a staged compaction owns it: a finalizing job's input
	// is out of the manifest on purpose, and the finisher deletes it.
	Adopt bool `json:"adopt,omitempty"`
}

// DeleteFilePayload is the payload for CommandDeleteFile.
type DeleteFilePayload struct {
	Path   string `json:"path"`
	Reason string `json:"reason,omitempty"` // "retention", "compaction", "manual"
	// ExpectSHA, with compaction commit on, refuses the delete unless the
	// file is registered with this checksum (#1207 d2): a row DELETE removes
	// the content it read, never a file that changed under it.
	ExpectSHA string `json:"expect_sha,omitempty"`
}

// BarrierPayload is the payload for CommandBarrier. Token is chosen by the
// node that wants to observe the barrier; NodeID is informational.
type BarrierPayload struct {
	Token  string `json:"token"`
	NodeID string `json:"node_id,omitempty"`
}

const (
	// MaxBarrierTokenLen bounds a token any authenticated peer can forward.
	// security.GenerateNonce produces 64 hex characters; keep headroom.
	MaxBarrierTokenLen = 128
	// maxBarriers bounds the token→index map; older barriers are evicted
	// first. A restarted follower needs only its own, most recent token.
	maxBarriers = 256
)

// SetCompactionPausePayload is the payload for CommandSetCompactionPause
// (#1087). Generation is a compare-and-swap: a new pause proposes the current
// generation plus one, a refresh or a resume proposes the current one. Now and
// ExpiresAt are the PROPOSER's clock: Apply never reads time.Now, because a
// clock read inside Apply would make replicas disagree on whether a pause had
// expired, and the proposer's clock is within security.HMACTimestampTolerance
// of every other node's or the cluster would not have formed.
type SetCompactionPausePayload struct {
	Paused      bool      `json:"paused"`
	Generation  uint64    `json:"generation"`
	RequestedBy string    `json:"requested_by"` // node ID of the proposer
	Reason      string    `json:"reason"`       // "restore <backup-id>"
	Now         time.Time `json:"now"`
	ExpiresAt   time.Time `json:"expires_at"`
}

// AckCompactionPausePayload is the payload for CommandAckCompactionPause.
type AckCompactionPausePayload struct {
	NodeID     string `json:"node_id"`
	Generation uint64 `json:"generation"`
}

// CompactionPauseState is the cluster-wide compaction pause as the FSM holds
// it (#1087). Generation is monotonic and survives a resume, so a stale
// refresh or resume from a requester whose pause ended can never act on a
// later one. Acks maps a node ID to the generation it last acknowledged.
type CompactionPauseState struct {
	Active      bool              `json:"active"`
	Generation  uint64            `json:"generation"`
	RequestedBy string            `json:"requested_by,omitempty"`
	Reason      string            `json:"reason,omitempty"`
	RequestedAt time.Time         `json:"requested_at"`
	ExpiresAt   time.Time         `json:"expires_at"`
	Acks        map[string]uint64 `json:"acks,omitempty"`
}

const (
	// MaxCompactionPauseFieldLen bounds the node IDs and the reason any
	// authenticated peer can put into the pause state (a node ID is at most a
	// 253-byte DNS name; a reason is "restore <backup-id>").
	MaxCompactionPauseFieldLen = 512
	// MaxCompactionPauseTTL bounds ExpiresAt minus Now in a pause or refresh
	// proposal, judged from the payload alone so every replica agrees: a
	// buggy or hostile proposer must not be able to wedge compaction until
	// someone resumes. The coordinator proposes a 6-minute TTL.
	MaxCompactionPauseTTL = time.Hour
	// maxCompactionPauseAcks bounds the ack map. A cluster has far fewer
	// nodes; acks beyond the cap are ignored rather than grow the snapshot.
	maxCompactionPauseAcks = 1024
	// compactionPauseConflictText is the stable prefix of the error
	// applySetCompactionPause returns for a generation CAS failure. A
	// follower sees it as the text of a forwarded apply failure, so the
	// proposer matches on it rather than on an error value.
	compactionPauseConflictText = "compaction pause generation conflict"
)

// IsCompactionPauseConflict reports whether err is a compaction pause
// generation conflict: the proposal named a generation other than the one the
// FSM expects, because the proposer was behind or another pause landed first.
// Works on the leader (the FSM error) and on a follower (the forwarded text).
func IsCompactionPauseConflict(err error) bool {
	return err != nil && strings.Contains(err.Error(), compactionPauseConflictText)
}

// UpdateFilePayload is the payload for CommandUpdateFile.
type UpdateFilePayload struct {
	File FileEntry `json:"file"`
	// ExpectSHA / ExpectTier, with compaction commit on, refuse the update
	// unless the file is registered with this checksum / in this tier
	// (#1207: the leader moving a file registered in a compaction tier to
	// "hot" must not undo a change made meanwhile, such as tiering).
	ExpectSHA  string `json:"expect_sha,omitempty"`
	ExpectTier string `json:"expect_tier,omitempty"`
}

// updateRefusedLocked reports whether an update's expectation fails.
func (f *ClusterFSM) updateRefusedLocked(p UpdateFilePayload) bool {
	if !f.compactionCommit || (p.ExpectSHA == "" && p.ExpectTier == "") {
		return false
	}
	e, ok := f.files[p.File.Path]
	return !ok || (p.ExpectSHA != "" && e.SHA256 != p.ExpectSHA) || (p.ExpectTier != "" && e.Tier != p.ExpectTier)
}

// adoptRefusedLocked reports whether an adoption (RegisterFilePayload.Adopt)
// is refused: the path is registered, or a staged compaction owns it.
func (f *ClusterFSM) adoptRefusedLocked(p RegisterFilePayload) bool {
	if !p.Adopt || !f.compactionCommit {
		return false
	}
	_, registered := f.files[p.File.Path]
	_, owned := f.stagedPaths[p.File.Path]
	return registered || owned
}

// AssignCompactorPayload is the payload for CommandAssignCompactor.
type AssignCompactorPayload struct {
	NodeID         string `json:"node_id"`
	OldCompactorID string `json:"old_compactor_id,omitempty"`
}

// BatchFileOp is a single operation within a CommandBatchFileOps command.
// Type must be CommandRegisterFile, CommandDeleteFile, or CommandUpdateFile;
// any other value causes the FSM to return an error when the batch is applied.
type BatchFileOp struct {
	Type    CommandType `json:"type"`    // CommandRegisterFile, CommandDeleteFile, or CommandUpdateFile
	Payload []byte      `json:"payload"` // Same payload shape as the corresponding single command
}

// BatchFileOpsPayload is the payload for CommandBatchFileOps.
type BatchFileOpsPayload struct {
	Ops []BatchFileOp `json:"ops"`
}

// TokenEntry represents a single API token in the cluster-wide auth state.
// This is the authoritative record of a token's existence, used by every node's
// AuthManager to materialise its local SQLite cache via the FSM apply callbacks.
//
// Plaintext secrecy invariant: only TokenHash (PBKDF2-HMAC-SHA256; or a legacy
// bcrypt/sha256 hash for tokens created before the FIPS migration) and
// TokenPrefix (SHA256 prefix used for the indexed lookup) are stored. The
// plaintext token value never lands in the Raft log — the proposer returns it
// directly to its caller before the command is marshalled. Same posture as
// today's CreateToken. The hash is an opaque string here (format not
// validated), so PBKDF2 and legacy hashes replicate identically; a FIPS node
// fails legacy-hash verification closed (see auth.verifyTokenHash).
type TokenEntry struct {
	ID                int64  `json:"id"`                             // Raft log index at create time (deterministic across nodes)
	Name              string `json:"name"`                           // Human-readable name; UNIQUE in api_tokens
	Description       string `json:"description,omitempty"`          // Optional free-text
	Permissions       string `json:"permissions"`                    // Comma-separated: "read,write,delete,admin"
	TokenHash         string `json:"token_hash"`                     // PBKDF2 hash (or legacy bcrypt/sha256) of the plaintext token
	TokenPrefix       string `json:"token_prefix"`                   // SHA256(token)[:16] for indexed lookup
	CreatedAtUnixNano int64  `json:"created_at_unix_nano"`           // Proposer-set; deterministic across log replay
	ExpiresAtUnixNano int64  `json:"expires_at_unix_nano,omitempty"` // 0 = no expiry
	Enabled           bool   `json:"enabled"`                        // false = revoked
	LSN               uint64 `json:"lsn"`                            // Raft log index at last mutation
}

// CreateTokenPayload is the payload for CommandCreateToken.
type CreateTokenPayload struct {
	Token TokenEntry `json:"token"`
	// ExemptNodeLocal skips the node-local name check (#1992): the
	// bootstrap admin and recovery tokens only.
	ExemptNodeLocal bool `json:"exempt_node_local,omitempty"`
}

// UpdateTokenPayload is the payload for CommandUpdateToken. Optional fields
// (nil-able pointers in the request) are encoded as zero values; the apply
// path treats empty strings as "leave unchanged" so that selective updates
// don't require sending the whole record. Only Permissions and ExpiresAt
// follow that rule because Name has a UNIQUE constraint and clobbering it
// from "" to "" is a no-op anyway. ChangedFields lists which fields the
// proposer intends to mutate so apply can distinguish "blank because empty"
// from "blank because not changing."
type UpdateTokenPayload struct {
	ID                int64    `json:"id"`
	Name              string   `json:"name,omitempty"`
	Description       string   `json:"description,omitempty"`
	Permissions       string   `json:"permissions,omitempty"`
	ExpiresAtUnixNano int64    `json:"expires_at_unix_nano,omitempty"`
	ChangedFields     []string `json:"changed_fields"` // subset of {"name","description","permissions","expires_at"}
}

// RevokeTokenPayload is the payload for CommandRevokeToken.
type RevokeTokenPayload struct {
	ID int64 `json:"id"`
}

// DeleteTokenPayload is the payload for CommandDeleteToken.
type DeleteTokenPayload struct {
	ID int64 `json:"id"`
}

// RotateTokenPayload is the payload for CommandRotateToken. The new plaintext
// is generated by the proposer and returned to the caller out of band; only
// the new hash + prefix go through Raft.
type RotateTokenPayload struct {
	ID        int64  `json:"id"`
	NewHash   string `json:"new_hash"`
	NewPrefix string `json:"new_prefix"`
}

// FSMSnapshot represents a snapshot of the FSM state.
//
// Backwards-compatibility note: every map field carries `omitempty`. A
// snapshot taken by an older binary that lacks one of the maps decodes into
// a nil map on the newer binary, and the Restore loop simply iterates zero
// entries — no version field required. The reverse (newer snapshot decoded
// by older binary) silently drops the unknown fields per encoding/json.
type FSMSnapshot struct {
	Nodes             map[string]*NodeInfo  `json:"nodes"`
	PrimaryWriterID   string                `json:"primary_writer_id,omitempty"`
	ActiveCompactorID string                `json:"active_compactor_id,omitempty"`
	Files             map[string]*FileEntry `json:"files,omitempty"`  // File manifest (peer replication)
	Tokens            map[int64]*TokenEntry `json:"tokens,omitempty"` // Cluster-wide auth tokens (Phase A)
	// Phase A.1: Cluster Auth Convergence (RBAC). Secondary indices
	// (organizationsByName, teamsByOrg, etc.) are intentionally NOT
	// persisted — Restore rebuilds them from the primary maps after the
	// JSON decode. This keeps the snapshot format index-agnostic so future
	// index additions don't break old-snapshot reads.
	Organizations          map[int64]*OrganizationEntry          `json:"organizations,omitempty"`
	Teams                  map[int64]*TeamEntry                  `json:"teams,omitempty"`
	Roles                  map[int64]*RoleEntry                  `json:"roles,omitempty"`
	MeasurementPermissions map[int64]*MeasurementPermissionEntry `json:"measurement_permissions,omitempty"`
	TokenMemberships       map[int64]*TokenMembershipEntry       `json:"token_memberships,omitempty"`
	// Barriers: CommandBarrier token → log index (#799). A deterministic
	// function of the log, so every node's snapshot agrees. Older binaries
	// ignore the field.
	Barriers map[string]uint64 `json:"barriers,omitempty"`
	// CompactionPause: the cluster-wide compaction pause (#1087). nil in a
	// snapshot taken by an older binary, which Restore reads as "no pause".
	CompactionPause *CompactionPauseState `json:"compaction_pause,omitempty"`
	// AppliedIndex: the last command applied when the snapshot was taken
	// (#1207). Zero in an older snapshot.
	AppliedIndex uint64 `json:"applied_index,omitempty"`
	// StreamClaims: the flag and the claims (#1207). nil in an older
	// snapshot, read as "off, none".
	StreamClaims *streamClaimsState `json:"stream_claims,omitempty"`
	// CompactionCommit: the flag and the staged jobs (#1207 d2). nil in an
	// older snapshot, or before the flag was applied.
	CompactionCommit *compactionCommitState `json:"compaction_commit,omitempty"`
	// ClusterPolicies: the flag and the policies (#1324). nil in an older
	// snapshot, or before the flag was applied.
	ClusterPolicies *clusterPoliciesState `json:"cluster_policies,omitempty"`
	// ColdMark: the #1552 cold mark. nil in an older snapshot.
	ColdMark *coldMarkState `json:"cold_mark,omitempty"`
	// Rehome: the #1825 flag and jobs. nil in an older snapshot, or before
	// the flag was applied.
	Rehome *rehomeState `json:"rehome,omitempty"`
	// CompactionFences: the #1852 flag and every node's read fence. nil in
	// an older snapshot, or before the flag was applied.
	CompactionFences *compactionFencesState `json:"compaction_fences,omitempty"`
}

// ClusterFSM implements the raft.FSM interface for cluster state management.
// It maintains the authoritative state of nodes in the cluster.
type ClusterFSM struct {
	// applyStarted and applyDone are the index of the last command Apply
	// began and finished (#1207). Only FSM commands count: hashicorp/raft's
	// AppliedIndex also counts barrier, no-op and configuration entries,
	// which never reach Apply, so one node's AppliedIndex is not a value
	// another node's FSM is guaranteed to reach. Everything up to applyDone
	// is visible to readers; anything visible is at or below applyStarted.
	// Both are carried in snapshots.
	applyStarted atomic.Uint64
	applyDone    atomic.Uint64

	// authMatMu serialises everything that writes the FSM's auth and RBAC
	// state into the local SQLite: the 18 apply callbacks and the reconcile
	// (#1336). Without it a reconcile could copy the maps, lose a race to an
	// apply's callback, and write the older copy over the newer row. Always
	// taken before f.mu, never while holding it.
	authMatMu sync.Mutex
	// authReconciler rewrites the local auth and RBAC tables from a copy of
	// the FSM (#1336). Set under f.mu; nil until cmd/arc wires it, so the
	// restore NewRaft performs at boot never reaches it.
	authReconciler func(AuthSnapshot)
	// authQuarantined holds the auth and RBAC ids the last snapshot restore
	// refused, per table. Under f.mu.
	authQuarantined map[string]map[int64]bool
	// authReconcileCopied is a test seam: it runs in ReconcileAuthNow after the
	// copy is taken and before the reconciler writes it.
	authReconcileCopied func()

	mu              sync.RWMutex
	nodes           map[string]*NodeInfo
	primaryWriterID string       // ID of the current primary writer node
	primaryFast     atomic.Value // string; mirror of primaryWriterID for lock-free reads (setPrimaryLocked)
	// unackedDeletes: the instances a live DELETE record names that have not
	// acknowledged it, for the lock-free ingest gate (delete_records.go).
	unackedDeletes    atomic.Pointer[map[uint64]bool]
	activeCompactorID string                // ID of the node currently holding the compactor lease
	files             map[string]*FileEntry // File manifest (path → entry) for peer replication
	// Secondary index: database → set of file paths. Maintained alongside
	// the primary `files` map on register/delete to avoid O(N) scans when
	// filtering by database.
	filesByDB map[string]map[string]struct{}
	// rewritesByFamily: registered row-DELETE rewrites by their family
	// (storage.RewriteFamily), for HasRewriteSibling. Added on every insert
	// and dropped on delete; a stale member is harmless (checked against
	// files).
	rewritesByFamily map[string]map[string]struct{}
	// keysGen counts changes to the SET of manifest keys: a path registered
	// that was not there, a path deleted, a Restore. A content update of a
	// path already present does not count, because pages read entries live.
	// keysRestoreGen counts Restores alone. Both guarded by mu (#1341).
	keysGen        uint64
	keysRestoreGen uint64
	// The sorted snapshot of f.files keys GetFilesPaginated pages through,
	// guarded by keysMu, never by mu: building it must not hold the FSM
	// write lock every apply needs (#1341). No apply takes keysMu, and it is
	// always taken before mu, never while holding it. A slice, once
	// installed, is never modified; a rebuild allocates a new one.
	keysMu              sync.Mutex
	keysCache           []string
	keysCacheValid      bool
	keysCacheGen        uint64
	keysCacheRestoreGen uint64
	// sortKeys sorts a key snapshot; nil means sort.Strings. A field so a
	// test can park the sort and prove no FSM lock is held across it.
	sortKeys func([]string)
	// tokens holds the cluster-wide API-token state (Phase A: Cluster Auth
	// Convergence). The map is the source of truth in memory; each node's
	// local SQLite `api_tokens` is a materialised cache rebuilt from
	// CommandCreateToken/Update/etc. callbacks. Keyed by the token's
	// cluster-wide ID (stamped from the Raft log index on create).
	tokens map[int64]*TokenEntry
	// tokensByPrefix is the secondary index used by AuthManager.VerifyToken
	// for O(1) lookup of "tokens with this SHA256(token)[:16] prefix". A
	// prefix collision is astronomically unlikely but the slice form keeps
	// the FSM robust against it. Maintained alongside `tokens`.
	tokensByPrefix map[string][]int64
	// tokensByName is the secondary index used to enforce the cluster-wide
	// UNIQUE(name) constraint that mirrors the SQLite api_tokens schema.
	// Without this index, applyCreateToken/applyUpdateToken would have to
	// scan f.tokens linearly on every apply — a problem because the FSM
	// apply path is single-threaded and blocks the Raft commit loop. Keyed
	// by Name → ID; the inverse mapping back to *TokenEntry goes through
	// f.tokens. Maintained alongside `tokens` and `tokensByPrefix`.
	// Phase A: Cluster Auth Convergence.
	tokensByName map[string]int64

	// -------------------------------------------------------------------
	// Phase A.1: Cluster Auth Convergence (RBAC).
	//
	// Five primary maps mirror the rbac_organizations, rbac_teams,
	// rbac_roles, rbac_measurement_permissions, and rbac_token_memberships
	// SQLite tables. Each map is the in-memory source of truth; the local
	// SQLite tables are materialised caches rebuilt from FSM apply
	// callbacks (same shape as Phase A tokens).
	//
	// Secondary indices serve two roles:
	//   - UNIQUE-constraint enforcement on the single-threaded apply
	//     path. Without them, applyCreateOrganization (and siblings)
	//     would have to scan the primary map linearly on every apply,
	//     blocking the Raft commit loop. Same reasoning as tokensByName.
	//   - Cascade traversal for ON DELETE CASCADE semantics at the FSM
	//     layer. applyDeleteOrganization walks teamsByOrg → rolesByTeam
	//     → measurementPermsByRole → tokenMembershipsByTeam under a
	//     single log entry. SQLite-side cascade fires naturally via FKs
	//     in the local materialise.
	// -------------------------------------------------------------------

	// organizations holds all RBAC organizations, keyed by Raft-stamped ID.
	organizations map[int64]*OrganizationEntry
	// organizationsByName enforces UNIQUE(name) cluster-wide. Keyed by
	// Name → ID; resolve back to *OrganizationEntry via organizations.
	organizationsByName map[string]int64

	// teams holds all RBAC teams, keyed by Raft-stamped ID.
	teams map[int64]*TeamEntry
	// teamsByOrg is the folded UNIQUE-and-traversal index: orgID → name →
	// teamID. Serves both UNIQUE(organization_id, name) enforcement and
	// the "all teams under this org" cascade query. Folded into one map
	// (vs. two separate maps) because the natural traversal key IS the
	// name — saves a map and prevents drift between two indices.
	teamsByOrg map[int64]map[string]int64

	// roles holds all RBAC roles, keyed by Raft-stamped ID.
	roles map[int64]*RoleEntry
	// rolesByTeam is the traversal-only index: teamID → set of roleIDs.
	// Used by applyDeleteTeam / applyDeleteOrganization to cascade.
	rolesByTeam map[int64]map[int64]struct{}

	// measurementPermissions holds all RBAC measurement permissions,
	// keyed by Raft-stamped ID.
	measurementPermissions map[int64]*MeasurementPermissionEntry
	// measurementPermsByRole is the traversal-only index: roleID → set
	// of measurement-permission IDs. Used by applyDeleteRole /
	// applyDeleteTeam / applyDeleteOrganization to cascade.
	measurementPermsByRole map[int64]map[int64]struct{}

	// tokenMemberships holds all RBAC token-team memberships, keyed by
	// Raft-stamped surrogate ID. The (token_id, team_id) pair is the
	// natural business key; the surrogate ID is retained for API parity.
	tokenMemberships map[int64]*TokenMembershipEntry
	// tokenMembershipsByPair enforces UNIQUE(token_id, team_id)
	// cluster-wide. Nested map: tokenID → teamID → membershipID. The
	// inner-map lookup is what every applyAddTokenToTeam does on the
	// UNIQUE-check fast path.
	tokenMembershipsByPair map[int64]map[int64]int64
	// tokenMembershipsByToken is the traversal-only index used by
	// applyDeleteToken to cascade memberships out of FSM state when a
	// token row is hard-deleted (mirrors SQLite FK rbac_token_memberships.
	// token_id REFERENCES api_tokens(id) ON DELETE CASCADE).
	tokenMembershipsByToken map[int64]map[int64]struct{}
	// tokenMembershipsByTeam is the traversal-only index used by
	// applyDeleteTeam / applyDeleteOrganization to cascade memberships
	// when a team is removed.
	tokenMembershipsByTeam map[int64]map[int64]struct{}

	logger zerolog.Logger

	// rejectedPaths counts manifest entries refused by path validation
	// across every code path that mutates the manifest: applyRegisterFile,
	// applyUpdateFile (steady-state runtime AND log replay), batch
	// pre-validation, and Restore (snapshot boot). A non-zero value —
	// or, more usefully, non-zero growth — is the load-bearing operator
	// signal that somebody proposed a path this FSM refused.
	//
	// Surfaced three ways:
	//   - RejectedPathsCount() Go-level getter (used by Node.Start's
	//     end-of-boot summary log).
	//   - The per-entry "manifest path validation failed" Error log lines.
	//   - The process-wide metrics package counter
	//     arc_cluster_manifest_rejected_paths_total, exported via
	//     /metrics (Prometheus) and /api/v1/metrics (JSON). Every
	//     rejectedPaths.Add(1) site also calls
	//     metrics.Get().IncClusterManifestRejectedPaths() so the two
	//     counters stay in sync.
	//
	// Atomic because /metrics scrapes read the (process-wide) sibling
	// counter concurrently with FSM Apply on the runFSM goroutine. See
	// GHSA-f85q-mvg8-qf37.
	rejectedPaths atomic.Int64

	// rejectedTokens counts token commands refused by applier-side
	// validation (empty name, missing hash, malformed permissions, etc.).
	// Same shape as rejectedPaths — atomic for /metrics scrape safety,
	// monotonic, accessed via RejectedTokensCount(). Phase A: Cluster
	// Auth Convergence.
	rejectedTokens atomic.Int64

	// rejectedRBAC counts RBAC commands refused by applier-side validation
	// across all 13 RBAC command types (validation failure, missing
	// parent FK target, UNIQUE constraint violation, etc.). Single
	// counter rather than per-command to keep the metric surface
	// manageable; the per-entry Error log line carries the specific
	// reason. Phase A.1: Cluster Auth Convergence (RBAC).
	rejectedRBAC atomic.Int64

	// barriers maps CommandBarrier tokens to the log index they were applied
	// at (#799). barrierOrder is the eviction queue, oldest first. Part of
	// the snapshot, so a follower that catches up by snapshot install still
	// sees a token that committed before the snapshot.
	barriers     map[string]uint64
	barrierOrder []string

	// compactionPause is the cluster-wide compaction pause (#1087). Part of
	// the snapshot. Acks is nil until the first pause.
	compactionPause CompactionPauseState

	// Stream claims (#1207), under mu. See stream_claims.go, takeover.go.
	streamClaims bool
	takeover     *takeoverState
	// compactionCommit is the #1207 d2 flag; staged holds the jobs between
	// StageCompaction and their end.
	compactionCommit bool
	staged           map[string]*StagedCompaction
	// stagedPaths: input and output paths of staged jobs -> job (derived).
	stagedPaths map[string]string
	// Re-home (#1825), under mu; see rehome.go. rehomePaths: source and
	// output paths of jobs -> job (derived); rehomeGen: the log index of the
	// last re-home change.
	rehomeEnabled bool
	rehomeJobs    map[string]*RehomeJob
	rehomePaths   map[string]string
	rehomeGen     uint64
	backupMarks   map[string]*BackupMark
	// Compaction read fences (#1852), under mu; see compaction_fences.go.
	compactionFences bool
	readFences       map[string]uint64
	lastWaiver       uint64
	// clusterPolicies is the #1324 flag; policiesSeeded the kinds whose
	// policies live here; tieringPolicies by database. See
	// cluster_policies.go.
	clusterPolicies bool
	// coldMark is the #1552 cold high-water mark; nil until a command
	// touches it. See cold_mark.go.
	coldMark        *coldMarkState
	policiesSeeded  map[string]bool
	tieringPolicies map[string]*TieringPolicyEntry
	// policyCollecting / policyAwaiting: kinds with an open collect, and
	// kinds whose last collect could not seed.
	policyCollecting map[string]*PolicyCollect
	policyAwaiting   map[string]*PolicyAwaiting
	// tieringPolicySeq numbers tiering policies (their IDs).
	tieringPolicySeq int64
	// Retention policies (#1324 stage 2), see retention_policies.go.
	retentionEnabled   bool
	retentionPolicies  map[int64]*RetentionPolicyEntry
	retentionSeq       int64
	retentionFloor     int64
	retentionSeededIDs map[int64]bool
	// Continuous queries (#1324 stage 3), see cq_policies.go.
	cqEnabled bool
	cqs       map[int64]*CQEntry
	cqSeq     int64
	// Governance policies (#1627) by token ID, see governance_policies.go.
	governanceEnabled  bool
	governancePolicies map[int64]*GovernancePolicyEntry
	governanceSeq      int64
	// The database registry (#1988), see database_registry.go.
	databasesEnabled    bool
	databasesBackfilled bool
	databases           map[string]time.Time
	databaseTombstones  map[string]uint64
	// Node-local token names (#1992), see node_local_tokens.go:
	// nodeLocalTokens node -> name -> id; nodeLocalNames name -> node -> id.
	nodeLocalTokensEnabled bool
	nodeLocalTokens        map[string]map[string]int64
	nodeLocalNames         map[string]map[string]int64
	// DELETE records with time-keyword columns (pr-ct), see
	// delete_keyword_columns.go.
	deleteKeywordColumnsEnabled bool
	// policyAdoptChoice: an admin's pending choice of node, per kind.
	policyAdoptChoice map[string]*PolicyAdoptChoice
	// onPoliciesChanged: AddPoliciesChangedCallback.
	onPoliciesChanged   atomic.Pointer[[]func()]
	onPoliciesChangedMu sync.Mutex
	// Staged-commit callbacks (#1207 d2a2a) and the events an apply queued
	// for them, delivered once f.mu is released.
	onCompactionStaged    func(StagedCompaction)
	onCompactionGone      func(StagedCompaction)
	onCompactionCommitted func(job string, output FileEntry)
	onRehomeChanged       func(RehomeJob)
	onRehomeEnded         func(RehomeJob)
	onReadFenceWaived     func(node string)
	pendingEvents         []func()

	// Callbacks for state changes
	onNodeAdded          func(*NodeInfo)
	onNodeRemoved        func(string)
	onNodeUpdated        func(*NodeInfo)
	onWriterPromoted     func(newPrimaryID, oldPrimaryID string)
	onWriterDemoted      func(nodeID string)
	onCompactorAssigned  func(newCompactorID, oldCompactorID string)
	onFileRegistered     func(*FileEntry)
	onFileContentChanged func(*FileEntry)
	onFileDeleted        func(path string, reason string)
	onIcebergPaths       func(keys []string)
	// onIcebergDatabaseDropped observes CommandIcebergDatabaseDropped (#1731).
	onIcebergDatabaseDropped func(database string)
	// Auth-state callbacks: invoked from every node's apply path so the
	// node's local AuthManager can materialise the change into its
	// SQLite cache (and invalidate the in-memory verify-token cache).
	// All five are wired together via SetAuthCallbacks; nil callbacks
	// are skipped, mirroring the file-manifest pattern.
	onTokenCreated func(*TokenEntry)
	onTokenUpdated func(*TokenEntry)
	onTokenRevoked func(id int64)
	onTokenDeleted func(id int64)
	onTokenRotated func(id int64, newHash, newPrefix string, lsn uint64)

	// RBAC-state callbacks: invoked from every node's apply path so the
	// node's local RBACManager can materialise the change into its SQLite
	// cache (and invalidate the relevant permission caches). All wired
	// together via SetRBACCallbacks; nil callbacks are skipped, mirroring
	// the auth-state pattern. Phase A.1: Cluster Auth Convergence.
	//
	// For Delete callbacks the cascade has already happened in-FSM under
	// the same log entry; the callback is fired ONCE for the top-level
	// deleted entity. Local SQLite cascade fires via FK ON DELETE CASCADE
	// inside the materialise — neither layer needs to enumerate the
	// affected children.
	onOrganizationCreated          func(*OrganizationEntry)
	onOrganizationUpdated          func(*OrganizationEntry)
	onOrganizationDeleted          func(id int64)
	onTeamCreated                  func(*TeamEntry)
	onTeamUpdated                  func(*TeamEntry)
	onTeamDeleted                  func(id int64)
	onRoleCreated                  func(*RoleEntry)
	onRoleUpdated                  func(*RoleEntry)
	onRoleDeleted                  func(id int64)
	onMeasurementPermissionCreated func(*MeasurementPermissionEntry)
	onMeasurementPermissionDeleted func(id int64)
	onTokenMembershipAdded         func(*TokenMembershipEntry)
	onTokenMembershipRemoved       func(tokenID, teamID int64)

	// onCompactionPauseChanged fires when the compaction pause becomes active
	// (a new generation) or inactive (a resume); refreshes and acks do not
	// fire it (#1087). Same rule as every other callback here: it runs on the
	// FSM goroutine and must not take coordinator or Raft locks.
	onCompactionPauseChanged func(paused bool, generation uint64)
}

// NewClusterFSM creates a new cluster FSM.
func NewClusterFSM(logger zerolog.Logger) *ClusterFSM {
	return &ClusterFSM{
		nodes:          make(map[string]*NodeInfo),
		barriers:       make(map[string]uint64),
		files:          make(map[string]*FileEntry),
		filesByDB:      make(map[string]map[string]struct{}),
		tokens:         make(map[int64]*TokenEntry),
		tokensByPrefix: make(map[string][]int64),
		tokensByName:   make(map[string]int64),

		// Phase A.1: RBAC primary maps + secondary indices.
		organizations:           make(map[int64]*OrganizationEntry),
		organizationsByName:     make(map[string]int64),
		teams:                   make(map[int64]*TeamEntry),
		teamsByOrg:              make(map[int64]map[string]int64),
		roles:                   make(map[int64]*RoleEntry),
		rolesByTeam:             make(map[int64]map[int64]struct{}),
		measurementPermissions:  make(map[int64]*MeasurementPermissionEntry),
		measurementPermsByRole:  make(map[int64]map[int64]struct{}),
		tokenMemberships:        make(map[int64]*TokenMembershipEntry),
		tokenMembershipsByPair:  make(map[int64]map[int64]int64),
		tokenMembershipsByToken: make(map[int64]map[int64]struct{}),
		tokenMembershipsByTeam:  make(map[int64]map[int64]struct{}),
		takeover:                newTakeoverState(),
		staged:                  map[string]*StagedCompaction{},
		stagedPaths:             map[string]string{},
		rehomeJobs:              map[string]*RehomeJob{},
		backupMarks:             map[string]*BackupMark{},
		readFences:              map[string]uint64{},
		rehomePaths:             map[string]string{},
		policiesSeeded:          map[string]bool{},
		tieringPolicies:         map[string]*TieringPolicyEntry{},
		policyCollecting:        map[string]*PolicyCollect{},
		policyAwaiting:          map[string]*PolicyAwaiting{},
		retentionPolicies:       map[int64]*RetentionPolicyEntry{},
		retentionSeededIDs:      map[int64]bool{},
		policyAdoptChoice:       map[string]*PolicyAdoptChoice{},
		cqs:                     map[int64]*CQEntry{},
		governancePolicies:      map[int64]*GovernancePolicyEntry{},
		databases:               map[string]time.Time{},
		databaseTombstones:      map[string]uint64{},
		nodeLocalTokens:         map[string]map[string]int64{},
		nodeLocalNames:          map[string]map[string]int64{},

		logger: logger.With().Str("component", "cluster-fsm").Logger(),
	}
}

// rejectManifestPath centralizes the FSM-side response to a path that
// failed ValidateManifestPath. Used by applyRegisterFile and
// applyUpdateFile.
//
// In every case: log at Error, increment the rejectedPaths counter,
// and return a wrapped validation error. The downstream behaviour
// then depends on whether Apply is being called by a proposer or by
// log replay — and crucially, the *security property* (entry does
// NOT land in f.files) holds in both cases because we return BEFORE
// any state mutation in the caller.
//
//   - Proposer path (Arc's Node.RegisterFile / .UpdateFile etc.):
//     hashicorp/raft delivers the error via future.Response(), and
//     Arc's node.go propagates it to the caller. The leader's
//     Register/Update API call returns the validation error.
//
//   - Log replay (hashicorp/raft runFSM goroutine processing committed
//     entries past the snapshot): the error is silently swallowed by
//     runFSM (req.future == nil for replayed entries) — boot
//     continues, the entry doesn't land, the counter is incremented,
//     and operators see the Error log line.
//
// Note: hashicorp/raft commits a proposed entry to the leader's log
// AND replicates it to followers BEFORE Apply runs. So a malicious
// path is briefly in every node's Raft log; the security property is
// that no node's FSM puts it in f.files. The Raft log is bounded by
// the snapshot rotation interval — eventually the malicious entry is
// garbage-collected when a snapshot is taken (Snapshot drains
// f.files, which never contained the malicious entry).
//
// op is "register" or "update" for log disambiguation. errors.Is(err,
// ErrPath*) gives the rejection reason. See GHSA-f85q-mvg8-qf37.
func (f *ClusterFSM) rejectManifestPath(op, path string, logIndex uint64, err error) error {
	f.incRejectedPaths()
	f.logger.Error().
		Err(err).
		Str("op", op).
		Str("path", path).
		Uint64("log_index", logIndex).
		Msg("manifest path validation failed — entry refused, not added to f.files")
	return fmt.Errorf("%s file: %w", op, err)
}

// incRejectedPaths increments both the per-FSM rejectedPaths counter
// (consumed by Node.Start's end-of-boot summary log + tests) and the
// process-wide metrics-package counter (exposed via /metrics and
// /api/v1/metrics as arc_cluster_manifest_rejected_paths_total).
// Every site that refuses a manifest entry — runtime apply, batch
// pre-pass, snapshot Restore — calls through here so the two
// counters stay in sync. See GHSA-f85q-mvg8-qf37.
func (f *ClusterFSM) incRejectedPaths() {
	f.rejectedPaths.Add(1)
	metrics.Get().IncClusterManifestRejectedPaths()
}

// RejectedPathsCount returns the count of manifest entries refused by
// path validation across every FSM code path (snapshot Restore +
// runtime Apply + log replay Apply). The counter is monotonic. A
// non-zero growth rate is the load-bearing operator signal that
// somebody — a peer, a stored snapshot, or a pre-validation Raft log
// entry — proposed a path this FSM refused. Scrape and alert on it.
// See GHSA-f85q-mvg8-qf37.
func (f *ClusterFSM) RejectedPathsCount() int64 {
	return f.rejectedPaths.Load()
}

// SetCallbacks sets the FSM callbacks for state changes.
func (f *ClusterFSM) SetCallbacks(onAdded func(*NodeInfo), onRemoved func(string), onUpdated func(*NodeInfo)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onNodeAdded = onAdded
	f.onNodeRemoved = onRemoved
	f.onNodeUpdated = onUpdated
}

// SetWriterDemotedCallback sets the callback for writer demotion events.
//
// Registry-only, like the other FSM callbacks: it runs on the Raft FSM
// goroutine, including inside raft.NewRaft during a restore, so it must not
// take the coordinator or Raft node locks (#797, #813).
func (f *ClusterFSM) SetWriterDemotedCallback(cb func(nodeID string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onWriterDemoted = cb
}

// SetWriterPromotedCallback sets the callback for writer promotion events.
func (f *ClusterFSM) SetWriterPromotedCallback(cb func(newPrimaryID, oldPrimaryID string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onWriterPromoted = cb
}

// SetCompactorAssignedCallback sets the callback for compactor assignment events.
func (f *ClusterFSM) SetCompactorAssignedCallback(cb func(newCompactorID, oldCompactorID string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onCompactorAssigned = cb
}

// GetActiveCompactorID returns the node ID currently holding the compactor lease.
func (f *ClusterFSM) GetActiveCompactorID() string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.activeCompactorID
}

// SetCompactionPauseCallback registers the callback fired when the
// cluster-wide compaction pause starts or ends (#1087).
//
// Registry-only, like the other FSM callbacks: it runs on the Raft FSM
// goroutine, including inside raft.NewRaft during a restore, so it must not
// take the coordinator or Raft node locks (#797, #813). The coordinator spawns
// a goroutine from it.
func (f *ClusterFSM) SetCompactionPauseCallback(cb func(paused bool, generation uint64)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onCompactionPauseChanged = cb
}

// GetCompactionPause returns a copy of the cluster-wide compaction pause
// state, acks included (#1087). Whether the pause is still in force is a local
// decision: compare ExpiresAt with the local clock, as
// Coordinator.CompactionPaused does.
func (f *ClusterFSM) GetCompactionPause() CompactionPauseState {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return copyCompactionPause(f.compactionPause)
}

// CompactionPauseBrief is GetCompactionPause without the ack map (Acks is
// nil in the result): a struct copy under the read lock and no allocation,
// for the readers on hot paths — the compaction gate before every batch, the
// scheduler tick, the restore's Lost check.
func (f *ClusterFSM) CompactionPauseBrief() CompactionPauseState {
	f.mu.RLock()
	defer f.mu.RUnlock()
	brief := f.compactionPause
	brief.Acks = nil
	return brief
}

func copyCompactionPause(s CompactionPauseState) CompactionPauseState {
	out := s
	if s.Acks != nil {
		out.Acks = make(map[string]uint64, len(s.Acks))
		for node, gen := range s.Acks {
			out.Acks[node] = gen
		}
	}
	return out
}

// SetFileCallbacks sets the callbacks for file manifest events (peer replication).
func (f *ClusterFSM) SetFileCallbacks(onRegistered func(*FileEntry), onDeleted func(path, reason string)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onFileRegistered = onRegistered
	f.onFileDeleted = onDeleted
}

// SetFileContentChangedCallback registers the callback used when a file's
// content identity changes (SHA256 or SizeBytes). LSN-only metadata changes
// do not fire it.
func (f *ClusterFSM) SetFileContentChangedCallback(callback func(*FileEntry)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onFileContentChanged = callback
}

// SetAuthCallbacks wires the cluster FSM into the local AuthManager so that
// every node's SQLite api_tokens table stays consistent with the Raft-
// replicated auth state. Callbacks fire after the FSM's in-memory tokens
// map has been mutated, on the runFSM goroutine. Each is allowed to take
// its time (the AuthManager methods do a single SQLite write + cache
// invalidate — sub-millisecond at typical token counts).
//
// Nil callbacks are tolerated; non-cluster (OSS) builds simply never
// register handlers and the FSM's apply path is the source of truth in
// memory without any SQLite mirror. Phase A: Cluster Auth Convergence.
func (f *ClusterFSM) SetAuthCallbacks(
	onCreated func(*TokenEntry),
	onUpdated func(*TokenEntry),
	onRevoked func(id int64),
	onDeleted func(id int64),
	onRotated func(id int64, newHash, newPrefix string, lsn uint64),
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onTokenCreated = onCreated
	f.onTokenUpdated = onUpdated
	f.onTokenRevoked = onRevoked
	f.onTokenDeleted = onDeleted
	f.onTokenRotated = onRotated
}

// RejectedTokensCount returns the count of token commands refused by
// applier-side validation (empty name, missing hash, malformed permissions,
// etc.). Same shape as RejectedPathsCount — monotonic, atomic, scraped by
// the test suite and the operator alerting playbook.
func (f *ClusterFSM) RejectedTokensCount() int64 {
	return f.rejectedTokens.Load()
}

// incRejectedTokens increments the local rejection counter. Mirrors
// incRejectedPaths in shape; if/when a process-wide metrics counter
// for auth rejections is added, this is the single site to wire it.
func (f *ClusterFSM) incRejectedTokens() {
	f.rejectedTokens.Add(1)
	metrics.Get().IncClusterAuthRejected()
}

// SetRBACCallbacks wires the cluster FSM into the local RBACManager so that
// every node's SQLite RBAC tables stay consistent with the Raft-replicated
// RBAC state. Same shape as SetAuthCallbacks but with 13 callback slots
// (matching the 13 RBAC command types). Each callback fires after the FSM's
// in-memory map mutation, on the runFSM goroutine.
//
// For Delete callbacks the FSM-side cascade has already happened under the
// same log entry; the callback is fired ONCE per top-level deleted entity
// and the local SQLite cascade fires via ON DELETE CASCADE inside the
// materialise. Phase A.1: Cluster Auth Convergence (RBAC).
func (f *ClusterFSM) SetRBACCallbacks(
	onOrgCreated func(*OrganizationEntry),
	onOrgUpdated func(*OrganizationEntry),
	onOrgDeleted func(id int64),
	onTeamCreated func(*TeamEntry),
	onTeamUpdated func(*TeamEntry),
	onTeamDeleted func(id int64),
	onRoleCreated func(*RoleEntry),
	onRoleUpdated func(*RoleEntry),
	onRoleDeleted func(id int64),
	onMeasurementPermissionCreated func(*MeasurementPermissionEntry),
	onMeasurementPermissionDeleted func(id int64),
	onTokenMembershipAdded func(*TokenMembershipEntry),
	onTokenMembershipRemoved func(tokenID, teamID int64),
) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.onOrganizationCreated = onOrgCreated
	f.onOrganizationUpdated = onOrgUpdated
	f.onOrganizationDeleted = onOrgDeleted
	f.onTeamCreated = onTeamCreated
	f.onTeamUpdated = onTeamUpdated
	f.onTeamDeleted = onTeamDeleted
	f.onRoleCreated = onRoleCreated
	f.onRoleUpdated = onRoleUpdated
	f.onRoleDeleted = onRoleDeleted
	f.onMeasurementPermissionCreated = onMeasurementPermissionCreated
	f.onMeasurementPermissionDeleted = onMeasurementPermissionDeleted
	f.onTokenMembershipAdded = onTokenMembershipAdded
	f.onTokenMembershipRemoved = onTokenMembershipRemoved
}

// RejectedRBACCount returns the count of RBAC commands refused by
// applier-side validation across all 13 RBAC command types. Single
// monotonic counter, atomic for /metrics scrape safety, mirrors
// RejectedTokensCount. Phase A.1: Cluster Auth Convergence (RBAC).
func (f *ClusterFSM) RejectedRBACCount() int64 {
	return f.rejectedRBAC.Load()
}

// GetTokenByID returns a copy of the token entry with the given ID, or
// nil if no such token exists in the FSM. Used by tests + by the
// AuthManager when a local SQLite materialise needs to reconcile with
// the cluster-authoritative state (rare path: a node booting from a
// stale local DB).
func (f *ClusterFSM) GetTokenByID(id int64) *TokenEntry {
	f.mu.RLock()
	defer f.mu.RUnlock()
	entry, ok := f.tokens[id]
	if !ok {
		return nil
	}
	copy := *entry
	return &copy
}

// TokenIDByName returns the ID of the token with this name, through the
// tokensByName index. #1630: a node-local rename must not take a cluster
// token's name.
func (f *ClusterFSM) TokenIDByName(name string) (int64, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	id, ok := f.tokensByName[name]
	return id, ok
}

// TokenCount returns the number of tokens currently in the FSM.
func (f *ClusterFSM) TokenCount() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.tokens)
}

// setPrimaryLocked assigns the designated primary and its lock-free mirror.
// Every assignment goes through it. Caller holds f.mu.
func (f *ClusterFSM) setPrimaryLocked(id string) {
	f.primaryWriterID = id
	f.primaryFast.Store(id)
}

// PrimaryWriterIDFast returns the designated primary without taking the FSM
// lock (the ingest gate reads it on every write).
func (f *ClusterFSM) PrimaryWriterIDFast() string {
	id, _ := f.primaryFast.Load().(string)
	return id
}

// GetPrimaryWriterID returns the current primary writer node ID.
func (f *ClusterFSM) GetPrimaryWriterID() string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.primaryWriterID
}

// Apply applies a Raft log entry to the FSM.
// This is called by Raft when a log entry is committed.
func (f *ClusterFSM) Apply(log *raft.Log) interface{} {
	f.applyStarted.Store(log.Index)
	// After the command has been applied, whatever its outcome: a reader of
	// AppliedDone can rely on every command up to it being visible.
	defer f.applyDone.Store(log.Index)
	var cmd Command
	if err := json.Unmarshal(log.Data, &cmd); err != nil {
		f.logger.Error().Err(err).Msg("Failed to unmarshal command")
		return fmt.Errorf("failed to unmarshal command: %w", err)
	}

	switch cmd.Type {
	case CommandAddNode:
		return f.applyAddNode(cmd.Payload)
	case CommandRemoveNode:
		defer f.deliverCompactionEvents()
		return f.applyRemoveNode(cmd.Payload)
	case CommandUpdateNode:
		return f.applyUpdateNode(cmd.Payload)
	case CommandUpdateNodeState:
		return f.applyUpdateNodeState(cmd.Payload)
	case CommandPromoteWriter:
		return f.applyPromoteWriter(cmd.Payload)
	case CommandDemoteWriter:
		return f.applyDemoteWriter(cmd.Payload)
	case CommandRegisterFile:
		return f.applyRegisterFile(cmd.Payload, log.Index)
	case CommandEnableStreamClaims:
		return f.applyEnableStreamClaims(cmd.Payload)
	case CommandTakeOverStream:
		return f.applyTakeOverStream(cmd.Payload)
	case CommandAnnounceInstance:
		defer f.bumpTakeoverGen()
		return f.applyAnnounceInstance(cmd.Payload, log.Index)
	case CommandSettleCoverage:
		defer f.bumpTakeoverGen()
		return f.applySettleCoverage(cmd.Payload)
	case CommandTakeOverStreamV2:
		defer f.bumpTakeoverGen()
		return f.applyTakeOverStreamV2(cmd.Payload, log.Index)
	case CommandClaimDone:
		defer f.bumpTakeoverGen()
		return f.applyClaimDone(cmd.Payload)
	case CommandReleaseStreamClaim:
		defer f.bumpTakeoverGen()
		return f.applyReleaseStreamClaim(cmd.Payload)
	case CommandInstanceSettled:
		defer f.bumpTakeoverGen()
		return f.applyInstanceSettled(cmd.Payload)
	case CommandExtendStreamClaim:
		defer f.bumpTakeoverGen()
		return f.applyExtendStreamClaim(cmd.Payload, log.Index)
	case CommandRecordDelete:
		defer f.bumpTakeoverGen()
		return f.applyRecordDelete(cmd.Payload, log.Index)
	case CommandRecordDeleteAck:
		defer f.bumpTakeoverGen()
		return f.applyRecordDeleteAck(cmd.Payload)
	case CommandSettleDeleted:
		defer f.bumpTakeoverGen()
		return f.applySettleDeleted(cmd.Payload)
	case CommandEnableCompactionCommit:
		return f.applyEnableCompactionCommit(cmd.Payload)
	case CommandStageCompaction:
		defer f.deliverCompactionEvents()
		return f.applyStageCompaction(cmd.Payload, log.Index)
	case CommandCompactionHeld:
		return f.applyCompactionHeld(cmd.Payload)
	case CommandCommitCompaction:
		return f.applyCommitCompaction(cmd.Payload, log.Index)
	case CommandAbortCompaction:
		defer f.deliverCompactionEvents()
		return f.applyAbortCompaction(cmd.Payload)
	case CommandFinalizeCompaction:
		return f.applyFinalizeCompaction(cmd.Payload)
	case CommandRevertCompaction:
		defer f.deliverCompactionEvents()
		return f.applyRevertCompaction(cmd.Payload, log.Index)
	case CommandCleanupCompaction:
		defer f.deliverCompactionEvents()
		return f.applyCleanupCompaction(cmd.Payload)
	case CommandClaimFinisher:
		return f.applyClaimFinisher(cmd.Payload)
	case CommandEnableClusterPolicies:
		return f.applyEnableClusterPolicies(cmd.Payload)
	case CommandSetTieringPolicy:
		return f.policiesChangedIfApplied(f.applySetTieringPolicy(cmd.Payload))
	case CommandDeleteTieringPolicy:
		return f.policiesChangedIfApplied(f.applyDeleteTieringPolicy(cmd.Payload))
	case CommandSeedPolicies:
		return f.policiesChangedIfApplied(f.applySeedPolicies(cmd.Payload))
	case CommandCollectPolicies:
		return f.applyCollectPolicies(cmd.Payload, log.Index)
	case CommandAwaitAdoption:
		return f.applyAwaitAdoption(cmd.Payload)
	case CommandEnableRetentionPolicies:
		return f.applyEnablePolicyKind(PolicyKindRetention, cmd.Payload)
	case CommandCreateRetentionPolicy:
		return f.policiesChangedIfApplied(f.applyCreateRetentionPolicy(cmd.Payload))
	case CommandUpdateRetentionPolicy:
		return f.policiesChangedIfApplied(f.applyUpdateRetentionPolicy(cmd.Payload))
	case CommandDeleteRetentionPolicy:
		return f.policiesChangedIfApplied(f.applyDeleteRetentionPolicy(cmd.Payload))
	case CommandChoosePolicyAdoption:
		return f.applyChoosePolicyAdoption(cmd.Payload)
	case CommandEnableCQPolicies:
		return f.applyEnablePolicyKind(PolicyKindCQ, cmd.Payload)
	case CommandCreateCQ:
		return f.policiesChangedIfApplied(f.applyCreateCQ(cmd.Payload))
	case CommandUpdateCQ:
		return f.policiesChangedIfApplied(f.applyUpdateCQ(cmd.Payload))
	case CommandDeleteCQ:
		return f.policiesChangedIfApplied(f.applyDeleteCQ(cmd.Payload))
	case CommandSetCQWatermark:
		// No mirror signal: a watermark moves at every run, and the mirrors
		// pick it up on their periodic pass.
		return f.applySetCQWatermark(cmd.Payload)
	case CommandEnableGovernancePolicies:
		return f.applyEnablePolicyKind(PolicyKindGovernance, cmd.Payload)
	case CommandSetGovernancePolicy:
		return f.policiesChangedIfApplied(f.applySetGovernancePolicy(cmd.Payload))
	case CommandDeleteGovernancePolicy:
		return f.policiesChangedIfApplied(f.applyDeleteGovernancePolicy(cmd.Payload))
	case CommandEnableNodeLocalTokens:
		return f.applyEnablePolicyKind(PolicyKindNodeLocalTokens, cmd.Payload)
	case CommandSetNodeLocalTokens:
		return f.applySetNodeLocalTokens(cmd.Payload)
	case CommandEnableDeleteKeywordColumns:
		return f.applyEnablePolicyKind(PolicyKindDeleteKeywordColumns, cmd.Payload)
	case CommandEnableDatabaseRegistry:
		return f.applyEnablePolicyKind(PolicyKindDatabases, cmd.Payload)
	case CommandRegisterDatabases:
		return f.applyRegisterDatabases(cmd.Payload)
	case CommandUnregisterDatabase:
		return f.applyUnregisterDatabase(cmd.Payload, log.Index)
	case CommandBackfillDatabases:
		return f.applyBackfillDatabases(cmd.Payload)
	case CommandIcebergPathsChanged:
		return f.applyIcebergPathsChanged(cmd.Payload)
	case CommandIcebergDatabaseDropped:
		return f.applyIcebergDatabaseDropped(cmd.Payload)
	case CommandEnableColdMark:
		return f.applyEnableColdMark(cmd.Payload)
	case CommandColdMarkAdd:
		return f.applyColdMarkAdd(cmd.Payload)
	case CommandColdMarkAck:
		return f.applyColdMarkAck(cmd.Payload)
	case CommandColdMarkSeed:
		return f.applyColdMarkSeed(cmd.Payload)
	case CommandColdMarkAlive:
		return f.applyColdMarkAlive(cmd.Payload)
	case CommandColdMarkReset:
		return f.applyColdMarkReset(cmd.Payload)
	case CommandDeleteFile:
		return f.applyDeleteFile(cmd.Payload)
	case CommandAssignCompactor:
		return f.applyAssignCompactor(cmd.Payload)
	case CommandBatchFileOps:
		return f.applyBatchFileOps(cmd.Payload, log.Index)
	case CommandUpdateFile:
		return f.applyUpdateFile(cmd.Payload, log.Index)
	case CommandCreateToken:
		return f.applyCreateToken(cmd.Payload, log.Index)
	case CommandUpdateToken:
		return f.applyUpdateToken(cmd.Payload, log.Index)
	case CommandRevokeToken:
		return f.applyRevokeToken(cmd.Payload, log.Index)
	case CommandDeleteToken:
		return f.applyDeleteToken(cmd.Payload, log.Index)
	case CommandRotateToken:
		return f.applyRotateToken(cmd.Payload, log.Index)

	// Phase A.1: RBAC dispatch (13 cases). All apply functions live in
	// fsm_rbac.go; the dispatch is here to keep the wire-format contract
	// (CommandType ↔ apply function) in one place.
	case CommandCreateOrganization:
		return f.applyCreateOrganization(cmd.Payload, log.Index)
	case CommandUpdateOrganization:
		return f.applyUpdateOrganization(cmd.Payload, log.Index)
	case CommandDeleteOrganization:
		return f.applyDeleteOrganization(cmd.Payload, log.Index)
	case CommandCreateTeam:
		return f.applyCreateTeam(cmd.Payload, log.Index)
	case CommandUpdateTeam:
		return f.applyUpdateTeam(cmd.Payload, log.Index)
	case CommandDeleteTeam:
		return f.applyDeleteTeam(cmd.Payload, log.Index)
	case CommandCreateRole:
		return f.applyCreateRole(cmd.Payload, log.Index)
	case CommandUpdateRole:
		return f.applyUpdateRole(cmd.Payload, log.Index)
	case CommandDeleteRole:
		return f.applyDeleteRole(cmd.Payload, log.Index)
	case CommandCreateMeasurementPermission:
		return f.applyCreateMeasurementPermission(cmd.Payload, log.Index)
	case CommandDeleteMeasurementPermission:
		return f.applyDeleteMeasurementPermission(cmd.Payload, log.Index)
	case CommandAddTokenToTeam:
		return f.applyAddTokenToTeam(cmd.Payload, log.Index)
	case CommandRemoveTokenFromTeam:
		return f.applyRemoveTokenFromTeam(cmd.Payload, log.Index)
	case CommandBarrier:
		return f.applyBarrier(cmd.Payload, log.Index)
	case CommandSetCompactionPause:
		return f.applySetCompactionPause(cmd.Payload)
	case CommandAckCompactionPause:
		return f.applyAckCompactionPause(cmd.Payload)
	case CommandEnableRehome:
		return f.applyEnableRehome(cmd.Payload, log.Index)
	case CommandStageRehome:
		defer f.deliverCompactionEvents()
		return f.applyStageRehome(cmd.Payload, log.Index)
	case CommandAdvanceRehome:
		defer f.deliverCompactionEvents()
		return f.applyAdvanceRehome(cmd.Payload, log.Index)
	case CommandAckRehome:
		defer f.deliverCompactionEvents()
		return f.applyAckRehome(cmd.Payload, log.Index)
	case CommandClaimRehomeFinisher:
		defer f.deliverCompactionEvents()
		return f.applyClaimRehomeFinisher(cmd.Payload, log.Index)
	case CommandEndRehome:
		defer f.deliverCompactionEvents()
		return f.applyEndRehome(cmd.Payload, log.Index)
	case CommandEnableCompactionFences:
		return f.applyEnableCompactionFences(cmd.Payload)
	case CommandReadFence:
		defer f.deliverCompactionEvents()
		return f.applyReadFence(cmd.Payload, log.Index)
	case CommandAdvanceCompaction:
		return f.applyAdvanceCompaction(cmd.Payload, log.Index)
	case CommandBackupMark:
		return f.applyBackupMark(cmd.Payload)

	default:
		return fmt.Errorf("unknown command type: %d", cmd.Type)
	}
}

// applySetCompactionPause pauses, refreshes or resumes the cluster-wide
// compaction pause (#1087). Deterministic: every decision is made from the
// payload and the current state, never from this node's clock.
//
//   - Paused, same generation, active, same requester: a REFRESH. ExpiresAt
//     moves, acks are kept, no callback.
//   - Paused, generation != current+1: a conflict; the proposer re-reads the
//     state and retries once.
//   - Paused, another requester holds a pause that has not expired by the
//     PROPOSER's clock: refused, naming the holder.
//   - Paused otherwise: a new generation. The same requester, or anyone once
//     the pause has expired, takes it over; acks start empty; callback(true).
//   - Not paused: a RESUME. Idempotent when nothing is active; refused when
//     the generation is stale (the pause it ends is not the one in force);
//     otherwise clears the pause and fires callback(false).
func (f *ClusterFSM) applySetCompactionPause(payload []byte) interface{} {
	var p SetCompactionPausePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal compaction pause payload: %w", err)
	}
	if p.RequestedBy == "" {
		return fmt.Errorf("compaction pause: requested_by is required")
	}
	if len(p.RequestedBy) > MaxCompactionPauseFieldLen || len(p.Reason) > MaxCompactionPauseFieldLen {
		return fmt.Errorf("compaction pause: requested_by or reason longer than %d bytes", MaxCompactionPauseFieldLen)
	}

	f.mu.Lock()
	cur := f.compactionPause
	callback := f.onCompactionPauseChanged
	if !p.Paused {
		if !cur.Active {
			f.mu.Unlock()
			return nil
		}
		if p.Generation != cur.Generation {
			f.mu.Unlock()
			return fmt.Errorf("compaction pause resume is stale: generation %d is not the active generation %d", p.Generation, cur.Generation)
		}
		f.compactionPause = CompactionPauseState{Active: false, Generation: cur.Generation}
		f.mu.Unlock()
		f.logger.Info().
			Uint64("generation", cur.Generation).
			Str("requested_by", cur.RequestedBy).
			Str("reason", cur.Reason).
			Msg("Cluster-wide compaction pause resumed")
		if callback != nil {
			callback(false, cur.Generation)
		}
		return nil
	}

	if p.Now.IsZero() || p.ExpiresAt.IsZero() {
		f.mu.Unlock()
		return fmt.Errorf("compaction pause: now and expires_at are required")
	}
	if !p.ExpiresAt.After(p.Now) || p.ExpiresAt.Sub(p.Now) > MaxCompactionPauseTTL {
		f.mu.Unlock()
		return fmt.Errorf("compaction pause: expires_at must be after now and at most %s later", MaxCompactionPauseTTL)
	}
	if cur.Active && p.Generation == cur.Generation && p.RequestedBy == cur.RequestedBy {
		f.compactionPause.ExpiresAt = p.ExpiresAt
		f.mu.Unlock()
		return nil
	}
	if p.Generation != cur.Generation+1 {
		f.mu.Unlock()
		return fmt.Errorf("%s (current %d, proposed %d)", compactionPauseConflictText, cur.Generation, p.Generation)
	}
	if cur.Active && p.Now.Before(cur.ExpiresAt) && cur.RequestedBy != p.RequestedBy {
		f.mu.Unlock()
		return fmt.Errorf("compaction is already paused by %s (%s) until %s", cur.RequestedBy, cur.Reason, cur.ExpiresAt.UTC().Format(time.RFC3339))
	}
	f.compactionPause = CompactionPauseState{
		Active:      true,
		Generation:  p.Generation,
		RequestedBy: p.RequestedBy,
		Reason:      p.Reason,
		RequestedAt: p.Now,
		ExpiresAt:   p.ExpiresAt,
		Acks:        make(map[string]uint64),
	}
	f.mu.Unlock()
	f.logger.Info().
		Uint64("generation", p.Generation).
		Str("requested_by", p.RequestedBy).
		Str("reason", p.Reason).
		Time("expires_at", p.ExpiresAt).
		Bool("took_over", cur.Active).
		Msg("Cluster-wide compaction pause active")
	if callback != nil {
		callback(true, p.Generation)
	}
	return nil
}

// applyAckCompactionPause records a node's ack for the active generation. An
// ack for an inactive or another generation is ignored, not an error: it is a
// late ack from a pause that has already ended, and the node will ack the
// current one from its own callback.
func (f *ClusterFSM) applyAckCompactionPause(payload []byte) interface{} {
	var p AckCompactionPausePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal compaction pause ack payload: %w", err)
	}
	if p.NodeID == "" {
		return fmt.Errorf("compaction pause ack: node_id is required")
	}
	if len(p.NodeID) > MaxCompactionPauseFieldLen {
		return fmt.Errorf("compaction pause ack: node_id longer than %d bytes", MaxCompactionPauseFieldLen)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	cur := &f.compactionPause
	if !cur.Active || cur.Generation != p.Generation {
		return nil
	}
	if cur.Acks == nil {
		cur.Acks = make(map[string]uint64)
	}
	if _, known := cur.Acks[p.NodeID]; !known && len(cur.Acks) >= maxCompactionPauseAcks {
		return nil
	}
	cur.Acks[p.NodeID] = p.Generation
	return nil
}

// applyBarrier records the barrier token at the index it was applied. No
// callbacks, no manifest change, keysGen untouched.
func (f *ClusterFSM) applyBarrier(payload []byte, logIndex uint64) interface{} {
	var p BarrierPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal barrier payload: %w", err)
	}
	if p.Token == "" {
		return fmt.Errorf("barrier: token is required")
	}
	if len(p.Token) > MaxBarrierTokenLen {
		return fmt.Errorf("barrier: token longer than %d bytes", MaxBarrierTokenLen)
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	f.recordBarrierLocked(p.Token, logIndex)
	return nil
}

func (f *ClusterFSM) recordBarrierLocked(token string, logIndex uint64) {
	if f.barriers == nil {
		f.barriers = make(map[string]uint64)
	}
	// A token re-applied after a lost ack keeps its first index: that is
	// the position every node agrees on, and it keeps replay and snapshot
	// restore (which orders by index) in agreement.
	if _, dup := f.barriers[token]; dup {
		return
	}
	f.barrierOrder = append(f.barrierOrder, token)
	f.barriers[token] = logIndex
	for len(f.barrierOrder) > maxBarriers {
		oldest := f.barrierOrder[0]
		f.barrierOrder = f.barrierOrder[1:]
		delete(f.barriers, oldest)
	}
}

// BarrierApplied reports whether a CommandBarrier carrying token has been
// applied on this node, and at which log index. Used by the startup catch-up
// walk on followers (#799).
func (f *ClusterFSM) BarrierApplied(token string) (uint64, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	idx, ok := f.barriers[token]
	return idx, ok
}

func (f *ClusterFSM) applyAddNode(payload []byte) interface{} {
	var p AddNodePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal add node payload: %w", err)
	}

	f.mu.Lock()
	// A re-join replaces the record wholesale, and the join payload carries no
	// writer state, so a writer that merely restarted used to come back
	// undesignated while primaryWriterID still named it. The failover manager
	// then saw no primary, took the failover branch, and excluded the only
	// writer from selection: the cluster never regained a primary and every
	// singleton task stayed off (#850). Keep the table self-consistent.
	if p.Node.WriterState == "" && f.primaryWriterID == p.Node.ID && p.Node.Role == "writer" {
		p.Node.WriterState = "primary"
	}
	f.nodes[p.Node.ID] = &p.Node
	f.takeoverNodeBackLocked(p.Node.ID, p.Node.Role)
	callback := f.onNodeAdded
	f.mu.Unlock()

	f.logger.Info().
		Str("node_id", p.Node.ID).
		Str("role", p.Node.Role).
		Msg("Node added to cluster state")

	if callback != nil {
		callback(&p.Node)
	}

	return nil
}

func (f *ClusterFSM) applyRemoveNode(payload []byte) interface{} {
	var p RemoveNodePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal remove node payload: %w", err)
	}

	f.mu.Lock()
	if p.Reason == RemoveReasonDepartedExpired {
		// Only the departure the leader saw: a writer that re-joined (or left
		// again) since is not expired.
		at, ok := f.takeover.departed[p.NodeID]
		if _, member := f.nodes[p.NodeID]; !ok || member || !at.Equal(p.At) {
			f.mu.Unlock()
			return nil
		}
	}
	if p.Reason == RemoveReasonLeave && f.streamClaims {
		// A second leave for a writer already departed (a duplicate, or an
		// apply that reported failure but committed): nothing changes.
		if _, member := f.nodes[p.NodeID]; !member {
			if _, gone := f.takeover.departed[p.NodeID]; gone {
				f.mu.Unlock()
				return nil
			}
		}
	}
	// Anything cleared here for p.NodeID must also be counted by
	// ReferencesNode, or the operator removal 404s for exactly the IDs this
	// would clean up (#1619; TestReferencesNodeFalseAfterRemoval).
	removed := f.nodes[p.NodeID]
	delete(f.nodes, p.NodeID)
	f.compactionNodeRemovedLocked(p.NodeID)
	f.rehomeNodeRemovedLocked(p.NodeID, f.applyStarted.Load())
	f.backupMarksNodeRemovedLocked(p.NodeID)
	delete(f.readFences, p.NodeID)
	// Its published node-local token names (#1992): kept when it leaves (a
	// restart, its rows are still there), dropped when an operator removes
	// it or its departure expires.
	if p.Reason != RemoveReasonLeave {
		f.dropNodeLocalTokensLocked(p.NodeID)
	}
	// A removed node no longer holds the cold mark fence or counts toward
	// its liveness (#1552).
	f.coldMarkNodeRemovedLocked(p.NodeID)
	// Removing the designated primary has to release the designation, or the
	// record names a node that no longer exists and the election — which only
	// runs when nothing is designated — never fires again. Removing the dead
	// primary is the obvious operator move, and before this it wedged the
	// cluster: no primary, no retention, no continuous queries, no deletes,
	// and nothing saying why (#872).
	if f.primaryWriterID == p.NodeID {
		f.setPrimaryLocked("")
	}
	if f.streamClaims {
		// A writer leaving gracefully is usually restarting: its instances and
		// claims stay, so it adopts its own instances first when it is back.
		// Only an operator removal (or an expired departure) gives them up.
		if p.Reason == RemoveReasonLeave && removed != nil && removed.Role == "writer" {
			f.takeoverNodeDepartedLocked(p.NodeID, p.At)
		} else {
			f.takeoverNodeRemovedLocked(p.NodeID)
		}
	}
	callback := f.onNodeRemoved
	f.mu.Unlock()

	f.logger.Info().
		Str("node_id", p.NodeID).
		Msg("Node removed from cluster state")

	if callback != nil {
		callback(p.NodeID)
	}

	return nil
}

// ReferencesNode reports whether the cluster state still names id as a node:
// the node table, a designation (primary writer, compactor lease), a map keyed
// by node ID, or anything applyRemoveNode and its helpers clear for a removed
// node. The operator removal (DELETE /api/v1/cluster/nodes/:id) answers 404
// only for an ID this returns false for and that the registry and the Raft
// configuration do not hold either (#1619), so the two must stay in step: a
// structure applyRemoveNode starts acting on belongs here too, or that removal
// is refused for exactly the IDs it would clean up.
//
// A departed writer is the case that needs this most: after a graceful leave
// it is in none of the node table, the registry or the Raft configuration, yet
// its instances and claims stay pinned to it until an operator removal (or the
// departed TTL) gives them up.
//
// Attribution kept as history is deliberately not membership, because a
// removal leaves it as it is and it outlives the node: FileEntry.OriginNodeID,
// a retired instance's Origin, an ended claim's By, ReportedBy, delete
// records, policy sources and adoption choices, the cold mark's AckWanted and
// the pause's RequestedBy. Counting those would keep every removed node a
// member forever. For the same reason an instance a removal already orphaned
// (OriginGone) does not count.
//
// Two sources are wider than the removal on purpose: the compactor lease and
// the pause acks are keyed by node ID but applyRemoveNode does not clear them,
// so a removed node that still holds either answers 200 (a no-op removal) on a
// retry until the lease moves or the pause ends. Counting them is the
// conservative side: the old behaviour. Do not "fix" that by dropping them
// unless applyRemoveNode starts clearing them.
func (f *ClusterFSM) ReferencesNode(id string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()

	if _, ok := f.nodes[id]; ok {
		return true
	}
	if id == f.primaryWriterID || id == f.activeCompactorID {
		return true
	}
	if _, ok := f.compactionPause.Acks[id]; ok {
		return true
	}
	// rehomeNodeRemovedLocked
	if f.rehomeReferencesLocked(id) {
		return true
	}
	// backupMarksNodeRemovedLocked
	for _, m := range f.backupMarks {
		if m.Node == id {
			return true
		}
	}
	// readFences (applyRemoveNode)
	if _, ok := f.readFences[id]; ok {
		return true
	}
	// node-local token names (applyRemoveNode, #1992)
	if _, ok := f.nodeLocalTokens[id]; ok {
		return true
	}
	// compactionNodeRemovedLocked
	for _, s := range f.staged {
		if s.Origin == id {
			return true
		}
		for _, h := range s.Holders {
			if h == id {
				return true
			}
		}
	}
	// coldMarkNodeRemovedLocked
	if st := f.coldMark; st != nil {
		if _, ok := st.Alive[id]; ok {
			return true
		}
		if _, ok := st.Acked[id]; ok {
			return true
		}
	}
	// takeoverNodeRemovedLocked
	if t := f.takeover; t != nil {
		if _, ok := t.departed[id]; ok {
			return true
		}
		if _, ok := t.current[id]; ok {
			return true
		}
		for _, in := range t.instances {
			if in.Origin == id && in.Status != InstanceRetired && !in.OriginGone {
				return true
			}
		}
		for _, c := range t.claims {
			if c.By == id && !c.Done && !c.Released {
				return true
			}
		}
	}
	return false
}

func (f *ClusterFSM) applyUpdateNode(payload []byte) interface{} {
	var p UpdateNodePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal update node payload: %w", err)
	}

	f.mu.Lock()
	f.nodes[p.Node.ID] = &p.Node
	f.takeoverNodeBackLocked(p.Node.ID, p.Node.Role)
	callback := f.onNodeUpdated
	f.mu.Unlock()

	f.logger.Debug().
		Str("node_id", p.Node.ID).
		Msg("Node updated in cluster state")

	if callback != nil {
		callback(&p.Node)
	}

	return nil
}

func (f *ClusterFSM) applyUpdateNodeState(payload []byte) interface{} {
	var p UpdateNodeStatePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal update node state payload: %w", err)
	}

	f.mu.Lock()
	node, exists := f.nodes[p.NodeID]
	if exists {
		node.State = p.NewState
	}
	callback := f.onNodeUpdated
	f.mu.Unlock()

	if !exists {
		return fmt.Errorf("node %s not found", p.NodeID)
	}

	f.logger.Debug().
		Str("node_id", p.NodeID).
		Str("new_state", p.NewState).
		Msg("Node state updated")

	if callback != nil {
		callback(node)
	}

	return nil
}

func (f *ClusterFSM) applyPromoteWriter(payload []byte) interface{} {
	var p PromoteWriterPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal promote writer payload: %w", err)
	}

	if p.NodeID == "" {
		return fmt.Errorf("promote writer: node_id is required")
	}

	f.mu.Lock()
	// Validate the node exists and is a writer. Both checks happen before any
	// mutation: demoting the old primary and then refusing the new one left
	// the table with a standby old primary and a designation naming a node
	// that is not there, which no callback ever announces.
	newNode, exists := f.nodes[p.NodeID]
	if !exists {
		f.mu.Unlock()
		return fmt.Errorf("node %s not found", p.NodeID)
	}
	if newNode.Role != "writer" {
		f.mu.Unlock()
		return fmt.Errorf("promote writer: node %s has role %s, expected writer", p.NodeID, newNode.Role)
	}

	// Warn if OldPrimaryID doesn't match actual primary (informational only — FSM uses its own tracking)
	oldPrimaryID := f.primaryWriterID
	if p.OldPrimaryID != "" && oldPrimaryID != "" && p.OldPrimaryID != oldPrimaryID {
		f.logger.Warn().
			Str("expected_old_primary", p.OldPrimaryID).
			Str("actual_old_primary", oldPrimaryID).
			Msg("OldPrimaryID mismatch during promotion")
	}
	if oldPrimaryID != "" && oldPrimaryID != p.NodeID {
		if oldNode, exists := f.nodes[oldPrimaryID]; exists {
			oldNode.WriterState = "standby"
		}
	}

	// Promote new primary
	newNode.WriterState = "primary"
	f.setPrimaryLocked(p.NodeID)
	callback := f.onWriterPromoted
	f.mu.Unlock()

	f.logger.Info().
		Str("new_primary", p.NodeID).
		Str("old_primary", oldPrimaryID).
		Msg("Writer promoted to primary")

	if callback != nil {
		callback(p.NodeID, oldPrimaryID)
	}

	return nil
}

func (f *ClusterFSM) applyDemoteWriter(payload []byte) interface{} {
	var p DemoteWriterPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal demote writer payload: %w", err)
	}

	if p.NodeID == "" {
		return fmt.Errorf("demote writer: node_id is required")
	}

	f.mu.Lock()
	node, exists := f.nodes[p.NodeID]
	if exists {
		node.WriterState = "standby"
	}
	// Clear the designation whether or not the node record survives: a
	// hand-over of a primary that has since been removed must still leave the
	// cluster free to elect, and the caller reads this field to decide.
	cleared := false
	if f.primaryWriterID == p.NodeID {
		f.setPrimaryLocked("")
		cleared = true
	}
	callback := f.onWriterDemoted
	f.mu.Unlock()

	f.logger.Info().
		Str("node_id", p.NodeID).
		Bool("was_primary", cleared).
		Bool("node_known", exists).
		Msg("Writer demoted to standby")

	// Announce it. A promotion has always had a callback; a demotion never
	// did, because until now one only ever happened as the back half of a
	// promotion, which announced itself. As a standalone operator action it
	// has to carry its own news: without this the demoted node's registry
	// entry and its own localNode still say "primary", so it goes on running
	// retention, continuous queries and deletes, and the leader still sees a
	// live primary so no election is ever triggered (#872).
	if callback != nil {
		callback(p.NodeID)
	}

	if !exists {
		return fmt.Errorf("node %s not found", p.NodeID)
	}

	return nil
}

func (f *ClusterFSM) applyRegisterFile(payload []byte, logIndex uint64) interface{} {
	var p RegisterFilePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal register file payload: %w", err)
	}
	sanitizeCoverage(&p)
	p.File.CompactionJob = ""
	return f.applyRegisterFileStruct(p, logIndex)
}

// applyRegisterFileStruct is the struct-taking variant of applyRegisterFile.
// Single-op callers validate here; batch callers use the shared locked
// mutation helper after validating every operation up front.
func (f *ClusterFSM) applyRegisterFileStruct(p RegisterFilePayload, logIndex uint64) interface{} {
	// Validate the path BEFORE any state mutation. See GHSA-f85q-mvg8-qf37:
	// historically the only check was empty-string, which let an attacker
	// register arbitrary paths (/etc/passwd, s3://attacker-bucket/..., etc.)
	// into the authoritative manifest. ValidateManifestPath rejects every
	// malicious shape from the audit (scheme, absolute, parent-traversal,
	// NUL, oversize) plus the historical empty-string case.
	if err := ValidateManifestPath(p.File.Path); err != nil {
		return f.rejectManifestPath("register", p.File.Path, logIndex, err)
	}
	if p.File.CreatedAt.IsZero() {
		// The creator is responsible for setting CreatedAt before appending
		// to Raft. We do NOT fill it in here because time.Now() inside Apply
		// is non-deterministic — log replay on other nodes would produce
		// different values and diverge FSM state.
		return fmt.Errorf("register file: created_at is required")
	}

	f.mu.Lock()
	if f.adoptRefusedLocked(p) || f.rehomeOwnsLocked(p.File.Path) || f.compactionFencedOwnsLocked(p.File.Path) {
		f.mu.Unlock()
		return &ManifestChangedError{Paths: []string{p.File.Path}}
	}
	if p.InheritFrom != "" && f.compactionCommit && !f.registeredAtLocked(p.InheritFrom, p.InheritSHA) {
		f.mu.Unlock()
		return &ManifestChangedError{Paths: []string{p.InheritFrom}}
	}
	if refused, ok := f.takeoverRefusalLocked(p, nil, nil); ok {
		f.mu.Unlock()
		return &StreamClaimConflictError{Ops: []RefusedOp{refused}}
	}
	emit := f.applyRegisterFileLocked(p, logIndex, f.inheritedCoverageLocked(p))
	f.mu.Unlock()

	if emit != nil {
		emit()
	}
	return nil
}

// applyRegisterFileLocked mutates the manifest with f.mu already held.
// Its returned event must be delivered only after unlocking.
func (f *ClusterFSM) applyRegisterFileLocked(p RegisterFilePayload, logIndex uint64, inherited []InstanceCoverage) func() {
	// Stamp the LSN from the Raft log index (deterministic across all nodes).
	p.File.LSN = logIndex
	entry := p.File
	f.takeoverRegisteredLocked(p, &entry, inherited)
	old, existed := f.files[entry.Path]
	contentChanged := existed && (old.SHA256 != entry.SHA256 || old.SizeBytes != entry.SizeBytes)
	if existed && (contentChanged || old.CompactionJob != entry.CompactionJob) {
		// A finalizing job's output replaced in place (#1207 d2a2b).
		f.noteStagedOutputGoneLocked(entry.Path, "replaced")
	}
	// If the file was already registered under a different database (unlikely
	// but possible if an operator moves a file across databases), remove the
	// old index entry first to keep filesByDB consistent.
	if existed && old.Database != entry.Database {
		if oldIdx, ok := f.filesByDB[old.Database]; ok {
			delete(oldIdx, old.Path)
			if len(oldIdx) == 0 {
				delete(f.filesByDB, old.Database)
			}
		}
	}
	f.files[entry.Path] = &entry
	f.indexRewriteLocked(entry.Path)
	// Maintain the database → files secondary index
	idx, ok := f.filesByDB[entry.Database]
	if !ok {
		idx = make(map[string]struct{})
		f.filesByDB[entry.Database] = idx
	}
	idx[entry.Path] = struct{}{}
	if !existed {
		f.keysGen++ // a new key for GetFilesPaginated
	}
	callback := f.onFileRegistered
	contentCallback := f.onFileContentChanged
	return func() {
		f.logger.Debug().
			Str("path", entry.Path).
			Str("database", entry.Database).
			Str("measurement", entry.Measurement).
			Str("origin", entry.OriginNodeID).
			Int64("size_bytes", entry.SizeBytes).
			Uint64("lsn", entry.LSN).
			Msg("File registered in cluster manifest")

		if callback != nil {
			entryCopy := entry
			callback(&entryCopy)
		}
		if contentChanged && contentCallback != nil {
			entryCopy := entry
			contentCallback(&entryCopy)
		}
	}
}

func (f *ClusterFSM) applyDeleteFile(payload []byte) interface{} {
	var p DeleteFilePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal delete file payload: %w", err)
	}
	return f.applyDeleteFileStruct(p)
}

// applyDeleteFileStruct is the struct-taking variant of applyDeleteFile.
// Single-op callers validate here; batch callers use the shared locked
// mutation helper after validating every operation up front.
func (f *ClusterFSM) applyDeleteFileStruct(p DeleteFilePayload) interface{} {
	if p.Path == "" {
		return fmt.Errorf("delete file: path is required")
	}

	f.mu.Lock()
	if (p.ExpectSHA != "" && f.compactionCommit && !f.registeredAtLocked(p.Path, p.ExpectSHA)) || f.rehomeOwnsLocked(p.Path) || f.compactionFencedOwnsLocked(p.Path) {
		f.mu.Unlock()
		return &ManifestChangedError{Paths: []string{p.Path}}
	}
	emit := f.applyDeleteFileLocked(p)
	f.mu.Unlock()

	if emit != nil {
		emit()
	}
	return nil
}

// applyDeleteFileLocked mutates the manifest with f.mu already held.
// Its returned event must be delivered only after unlocking; it is nil when
// the path was not in the manifest (idempotent delete, nothing to announce).
func (f *ClusterFSM) applyDeleteFileLocked(p DeleteFilePayload) func() {
	existing, existed := f.files[p.Path]
	if existed && f.streamClaims && p.Reason == DeleteReasonVanished {
		// No node can ever serve a file that vanished before it was
		// pulled: its batches are not settled (#1207 S4b). Every other
		// delete (compaction, retention, DELETE) keeps them settled.
		for _, c := range existing.Coverage {
			f.takeoverVanishedLocked(c, fileHour(*existing), f.applyStarted.Load())
		}
		f.takeoverNoteVanishedLocked(*existing)
	}
	delete(f.files, p.Path)
	f.unindexRewriteLocked(p.Path)
	if existed {
		f.noteStagedOutputGoneLocked(p.Path, p.Reason)
		// Remove from the database → files secondary index
		if idx, ok := f.filesByDB[existing.Database]; ok {
			delete(idx, p.Path)
			if len(idx) == 0 {
				delete(f.filesByDB, existing.Database)
			}
		}
	}
	if existed {
		f.keysGen++ // a key gone for GetFilesPaginated
	}
	if !existed {
		// Idempotent — deletion of a non-existent file is a no-op, and
		// there is nothing to announce.
		return nil
	}
	callback := f.onFileDeleted
	return func() {
		f.logger.Debug().
			Str("path", p.Path).
			Str("reason", p.Reason).
			Msg("File removed from cluster manifest")

		if callback != nil {
			callback(p.Path, p.Reason)
		}
	}
}

func (f *ClusterFSM) applyUpdateFile(payload []byte, logIndex uint64) interface{} {
	var p UpdateFilePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal update file payload: %w", err)
	}
	return f.applyUpdateFileStruct(p, logIndex)
}

// applyUpdateFileStruct is the struct-taking variant of applyUpdateFile.
// Single-op callers validate here; batch callers use the shared locked
// mutation helper after validating every operation up front.
func (f *ClusterFSM) applyUpdateFileStruct(p UpdateFilePayload, logIndex uint64) interface{} {
	// Same validation as applyRegisterFile — an attacker who can submit
	// Update commands could otherwise insert a new manifest entry at a
	// malicious path (Update writes f.files[entry.Path] = &entry, so a
	// payload with Path="/etc/passwd" would create a fresh entry at
	// that path rather than mutating any pre-existing one). The end
	// risk to operators is the same as in applyRegisterFile: a hostile
	// path in f.files. See GHSA-f85q-mvg8-qf37.
	if err := ValidateManifestPath(p.File.Path); err != nil {
		return f.rejectManifestPath("update", p.File.Path, logIndex, err)
	}
	if p.File.CreatedAt.IsZero() {
		// Same reasoning as applyRegisterFileStruct: the caller is
		// responsible for setting CreatedAt before appending to Raft.
		// Apply MUST NOT stamp it from time.Now() because that would
		// be non-deterministic across nodes during log replay. An
		// Update payload with a zero CreatedAt is a caller bug — it
		// would clobber the original entry's creation timestamp with
		// the JSON zero value.
		return fmt.Errorf("update file: created_at is required")
	}

	f.mu.Lock()
	if f.updateRefusedLocked(p) || f.rehomeOwnsLocked(p.File.Path) || f.compactionFencedOwnsLocked(p.File.Path) {
		f.mu.Unlock()
		return &ManifestChangedError{Paths: []string{p.File.Path}}
	}
	emit := f.applyUpdateFileLocked(p, logIndex)
	f.mu.Unlock()

	if emit != nil {
		emit()
	}
	return nil
}

// applyUpdateFileLocked mutates the manifest with f.mu already held.
// Its returned event must be delivered only after unlocking.
func (f *ClusterFSM) applyUpdateFileLocked(p UpdateFilePayload, logIndex uint64) func() {
	// Stamp the LSN from the current Raft log index so consumers that
	// watch f.files for "did this entry change" can detect the update.
	// Without this, an Update that mutates an existing entry would
	// leave the LSN at its registration-time value, and downstream
	// consumers (e.g. compaction watchers) couldn't distinguish a
	// fresh state from a stale one.
	p.File.LSN = logIndex
	entry := p.File
	old, existed := f.files[entry.Path]
	// Coverage is the FSM's own record of the file's batches: an update
	// keeps it, whatever the client sent (#1207 S4b).
	entry.Coverage = nil
	if existed {
		entry.Coverage = old.Coverage
	}
	// So is the compaction job that registered it (#1207 d2).
	entry.CompactionJob = ""
	if existed {
		entry.CompactionJob = old.CompactionJob
	}
	contentChanged := existed && (old.SHA256 != entry.SHA256 || old.SizeBytes != entry.SizeBytes)
	if contentChanged {
		f.noteStagedOutputGoneLocked(entry.Path, "replaced")
	}
	// If the database changed (defensive), remove the old secondary index entry first.
	if existed && old.Database != entry.Database {
		if oldIdx, ok := f.filesByDB[old.Database]; ok {
			delete(oldIdx, old.Path)
			if len(oldIdx) == 0 {
				delete(f.filesByDB, old.Database)
			}
		}
	}
	f.files[entry.Path] = &entry
	f.indexRewriteLocked(entry.Path)
	if entry.Database != "" {
		idx, ok := f.filesByDB[entry.Database]
		if !ok {
			idx = make(map[string]struct{})
			f.filesByDB[entry.Database] = idx
		}
		idx[entry.Path] = struct{}{}
	}
	if !existed {
		f.keysGen++ // a new key for GetFilesPaginated
	}
	callback := f.onFileRegistered
	contentCallback := f.onFileContentChanged
	return func() {
		f.logger.Debug().
			Str("path", entry.Path).
			Int64("size_bytes", entry.SizeBytes).
			Str("sha256", entry.SHA256).
			Msg("File updated in cluster manifest")

		// Trigger onFileRegistered so reader nodes detect the content change and
		// pull the updated file from the writer. The file path is the same but the
		// content (and checksum) changed, so readers must re-fetch it.
		if callback != nil {
			entryCopy := entry
			callback(&entryCopy)
		}
		if contentChanged && contentCallback != nil {
			entryCopy := entry
			contentCallback(&entryCopy)
		}
	}
}

func (f *ClusterFSM) applyAssignCompactor(payload []byte) interface{} {
	var p AssignCompactorPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal assign compactor payload: %w", err)
	}

	if p.NodeID == "" {
		return fmt.Errorf("assign compactor: node_id is required")
	}

	f.mu.Lock()
	oldCompactorID := f.activeCompactorID
	f.activeCompactorID = p.NodeID
	callback := f.onCompactorAssigned
	f.mu.Unlock()

	f.logger.Info().
		Str("new_compactor", p.NodeID).
		Str("old_compactor", oldCompactorID).
		Msg("Compactor lease assigned")

	if callback != nil {
		callback(p.NodeID, oldCompactorID)
	}

	return nil
}

func (f *ClusterFSM) applyBatchFileOps(payload []byte, logIndex uint64) interface{} {
	var p BatchFileOpsPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal batch file ops payload: %w", err)
	}

	// Pre-validate every Register/Update path BEFORE any state
	// mutation so the batch is atomic with respect to path validation:
	// if any op carries a malicious path, the whole batch is refused
	// and NO ops have side-effects. Without this pass, an attacker
	// could place a legitimate op first and a malicious op second —
	// the legitimate op would land before the loop hit the malicious
	// one. See GHSA-f85q-mvg8-qf37 review notes.
	//
	// Delete ops are checked for shape only (a decodable payload with a
	// non-empty path): applyDeleteFile uses the path as a map key and a
	// delete of a non-existent key is a no-op, so validating delete paths
	// against the manifest rules would change existing semantics for
	// callers that legitimately race delete-then-register.
	//
	// We store each decoded Register/Update payload in parallel slots
	// (decoded[i]) so the apply loop below can call the *Struct apply
	// variants directly without re-unmarshalling. Each payload is
	// decoded exactly once; all operation types retain decoded payloads.
	decoded := make([]any, len(p.Ops))
	for i, op := range p.Ops {
		switch op.Type {
		case CommandRegisterFile:
			var rp RegisterFilePayload
			if err := json.Unmarshal(op.Payload, &rp); err != nil {
				return fmt.Errorf("batch file ops: op[%d] unmarshal: %w", i, err)
			}
			if err := ValidateManifestPath(rp.File.Path); err != nil {
				f.incRejectedPaths()
				f.logger.Error().
					Err(err).
					Str("op", "batch-prevalidate").
					Str("path", rp.File.Path).
					Uint64("log_index", logIndex).
					Int("batch_index", i).
					Msg("manifest path validation failed during batch pre-check — entire batch refused")
				return fmt.Errorf("batch file ops: op[%d]: %w", i, err)
			}
			// Mirror applyRegisterFileStruct's CreatedAt requirement
			// in the pre-pass so a batch that would fail mid-apply on
			// this check is refused atomically up front.
			if rp.File.CreatedAt.IsZero() {
				return fmt.Errorf("batch file ops: op[%d]: register file: created_at is required", i)
			}
			sanitizeCoverage(&rp)
			rp.File.CompactionJob = ""
			decoded[i] = rp
		case CommandUpdateFile:
			var up UpdateFilePayload
			if err := json.Unmarshal(op.Payload, &up); err != nil {
				return fmt.Errorf("batch file ops: op[%d] unmarshal: %w", i, err)
			}
			if err := ValidateManifestPath(up.File.Path); err != nil {
				f.incRejectedPaths()
				f.logger.Error().
					Err(err).
					Str("op", "batch-prevalidate").
					Str("path", up.File.Path).
					Uint64("log_index", logIndex).
					Int("batch_index", i).
					Msg("manifest path validation failed during batch pre-check — entire batch refused")
				return fmt.Errorf("batch file ops: op[%d]: %w", i, err)
			}
			// Mirror applyUpdateFileStruct's CreatedAt requirement.
			if up.File.CreatedAt.IsZero() {
				return fmt.Errorf("batch file ops: op[%d]: update file: created_at is required", i)
			}
			decoded[i] = up
		case CommandDeleteFile:
			// Delete paths intentionally bypass ValidateManifestPath
			// (applyDeleteFile only uses the path as a map key — delete
			// of a non-existent key is a no-op). BUT we still pre-check
			// the structural invariants that applyDeleteFile enforces:
			// unmarshal success and non-empty path. Without this, a
			// malformed Delete payload would pass the pre-pass and fail
			// mid-apply, violating the batch atomicity invariant. The
			// decoded payload is stored in decoded[i] so the apply loop
			// reuses it (one unmarshal per Delete op instead of two).
			var dp DeleteFilePayload
			if err := json.Unmarshal(op.Payload, &dp); err != nil {
				return fmt.Errorf("batch file ops: op[%d] unmarshal: %w", i, err)
			}
			if dp.Path == "" {
				return fmt.Errorf("batch file ops: op[%d]: delete file: path is required", i)
			}
			decoded[i] = dp
		default:
			return fmt.Errorf("batch file ops: op[%d] unsupported type: %d", i, op.Type)
		}
	}

	// Stream takeover rules (#1207 S4b), after every op decoded. Collected,
	// not returned at once: the outbox settles every refused op in one round
	// instead of one per Raft entry.
	inherited := make([][]InstanceCoverage, len(p.Ops))
	f.mu.RLock()
	changed := f.manifestCASRefusalsLocked(p.Ops, decoded)
	refused := f.batchTakeoverRefusalsLocked(p.Ops, decoded, inherited)
	f.mu.RUnlock()
	if len(changed) > 0 {
		return &ManifestChangedError{Paths: changed}
	}
	if len(refused) > 0 {
		return &StreamClaimConflictError{Ops: refused}
	}

	// Every payload has already passed the complete pre-validation pass.
	// Hold a single write lock across the entire mutation sequence, so
	// readers see either the old manifest or the fully applied batch.
	// Capture callbacks while locked, but invoke them only after unlocking:
	// callbacks may themselves read the FSM or enqueue follow-up work.
	f.mu.Lock()
	events := make([]func(), 0, len(p.Ops))
	for i, op := range p.Ops {
		var emit func()
		switch op.Type {
		case CommandRegisterFile:
			emit = f.applyRegisterFileLocked(
				decoded[i].(RegisterFilePayload), logIndex, inherited[i],
			)
		case CommandDeleteFile:
			emit = f.applyDeleteFileLocked(
				decoded[i].(DeleteFilePayload),
			)
		case CommandUpdateFile:
			emit = f.applyUpdateFileLocked(
				decoded[i].(UpdateFilePayload), logIndex,
			)
		default:
			// Unreachable after pre-validation. Do not retain the lock
			// on this defensive error path.
			f.mu.Unlock()
			return fmt.Errorf(
				"batch file ops: op[%d] unsupported type: %d",
				i, op.Type,
			)
		}
		if emit != nil {
			events = append(events, emit)
		}
	}
	f.mu.Unlock()

	// Deliver in op order. Idempotent deletes contributed no event above.
	for _, emit := range events {
		emit()
	}
	return nil
}

// ErrTokenNameExists matches (errors.Is) the FSM's refusal of a token create
// or rename to a name another token holds. On the leader the refusal reaches
// the proposer typed; a follower gets only its text from the leader's
// forward-apply ack, which internal/cluster's wrapApplyError recognises. #1625.
var ErrTokenNameExists = errors.New("token name already exists")

// tokenNameExistsError is that refusal. Its text is the one the FSM has always
// returned, byte for byte: older followers, ensureFirstToken and the recovery
// token match "already exists" in it, so it must not change.
type tokenNameExistsError struct{ name string }

func (e *tokenNameExistsError) Error() string {
	return fmt.Sprintf("token name %q already exists", e.name)
}

func (e *tokenNameExistsError) Is(target error) bool { return target == ErrTokenNameExists }

// rejectToken centralises FSM-side rejection of a malformed token command.
// Same shape as rejectManifestPath: log at Error, bump counters, return a
// wrapped validation error. The security property — entry does NOT land in
// f.tokens — holds because callers return BEFORE any state mutation.
//
// op is one of "create", "update", "revoke", "delete", "rotate" for log
// disambiguation. Phase A: Cluster Auth Convergence.
func (f *ClusterFSM) rejectToken(op string, id int64, logIndex uint64, err error) error {
	f.incRejectedTokens()
	f.logger.Error().
		Err(err).
		Str("op", op).
		Int64("token_id", id).
		Uint64("log_index", logIndex).
		Msg("token command validation failed — entry refused, not added to f.tokens")
	return fmt.Errorf("%s token: %w", op, err)
}

// validateTokenEntry performs applier-side validation of a TokenEntry. Same
// design as ValidateManifestPath: every node runs this on apply, so a
// malformed entry never lands in f.tokens regardless of which node proposed
// it. Returns nil on success; any other return triggers rejectToken.
//
// Checks (cheapest first):
//   - Name non-empty and length-bounded (avoid a DOS via 1GB names).
//   - TokenHash non-empty (we never accept tokens without a hash —
//     the plaintext path is proposer-side only). Format is not checked here;
//     PBKDF2 and legacy bcrypt/sha256 hashes are all opaque to this validator.
//   - TokenPrefix non-empty (required for the indexed lookup).
//   - Permissions contains only the allowed verbs.
//
// Token field length caps. Legitimate hashes are small (bcrypt 60, legacy
// sha256 64, PBKDF2 ~80); the caps are generous headroom whose purpose is to
// stop a rogue Raft proposer from persisting a multi-megabyte hash/prefix into
// every node's FSM + SQLite (which would force large allocations on each
// matching auth verify and bloat snapshots). Enforced on BOTH the create and
// rotate apply paths via validateTokenHashAndPrefix.
const (
	maxTokenHashLen   = 512
	maxTokenPrefixLen = 256
)

// validateTokenHashAndPrefix enforces the non-empty + length-cap invariants for
// a token's hash and prefix. Shared by validateTokenEntry (create/restore) and
// applyRotateToken so the two paths cannot drift — a missing cap on rotate was
// a real gap (a rotate could replace a small hash with a 10MB one).
func validateTokenHashAndPrefix(hash, prefix string) error {
	if hash == "" {
		return fmt.Errorf("token hash is required")
	}
	if len(hash) > maxTokenHashLen {
		return fmt.Errorf("token hash too long: %d > %d", len(hash), maxTokenHashLen)
	}
	if prefix == "" {
		return fmt.Errorf("token prefix is required")
	}
	if len(prefix) > maxTokenPrefixLen {
		return fmt.Errorf("token prefix too long: %d > %d", len(prefix), maxTokenPrefixLen)
	}
	return nil
}

func validateTokenEntry(entry *TokenEntry) error {
	if entry == nil {
		return fmt.Errorf("token entry is nil")
	}
	if entry.Name == "" {
		return fmt.Errorf("token name is required")
	}
	if len(entry.Name) > 256 {
		return fmt.Errorf("token name too long: %d > 256", len(entry.Name))
	}
	if err := validateTokenHashAndPrefix(entry.TokenHash, entry.TokenPrefix); err != nil {
		return err
	}
	if err := validatePermissionString(entry.Permissions); err != nil {
		return err
	}
	return nil
}

// validatePermissionString rejects anything outside the documented verb set.
// The allowed verbs are "read", "write", "delete", "admin"; empty is allowed
// (means "no permissions"). Comma-separated. Tolerates ASCII whitespace
// around each verb (defensive normalisation via splitCSV) so a typo in the
// proposer's normalise step doesn't surface as a confusing " write"-is-not-
// allowed error.
func validatePermissionString(perms string) error {
	if perms == "" {
		return nil
	}
	allowed := map[string]bool{"read": true, "write": true, "delete": true, "admin": true}
	for _, p := range splitCSV(perms) {
		if !allowed[p] {
			return fmt.Errorf("invalid permission %q (allowed: read, write, delete, admin)", p)
		}
	}
	return nil
}

// splitCSV is a comma splitter that trims surrounding ASCII whitespace
// from each token. The proposer is expected to normalise input but we
// trim defensively here so a forgotten normalise step at the proposer
// surfaces as a clean validation error (the verb itself was unknown)
// rather than a confusing one (" write" vs "write"). Gemini #451
// round-2 review.
func splitCSV(s string) []string {
	if s == "" {
		return nil
	}
	out := make([]string, 0, 4)
	start := 0
	for i := 0; i < len(s); i++ {
		if s[i] == ',' {
			out = append(out, trimASCIISpace(s[start:i]))
			start = i + 1
		}
	}
	out = append(out, trimASCIISpace(s[start:]))
	return out
}

// trimASCIISpace strips leading/trailing spaces and tabs from s without
// allocating when there's nothing to trim. Cheaper than strings.TrimSpace
// (which handles full Unicode whitespace) for the permission-string use
// case where only ASCII space/tab can appear in legitimate input.
func trimASCIISpace(s string) string {
	lo, hi := 0, len(s)
	for lo < hi && (s[lo] == ' ' || s[lo] == '\t') {
		lo++
	}
	for hi > lo && (s[hi-1] == ' ' || s[hi-1] == '\t') {
		hi--
	}
	if lo == 0 && hi == len(s) {
		return s
	}
	return s[lo:hi]
}

func (f *ClusterFSM) applyCreateToken(payload []byte, logIndex uint64) interface{} {
	var p CreateTokenPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal create token payload: %w", err)
	}
	if err := validateTokenEntry(&p.Token); err != nil {
		return f.rejectToken("create", p.Token.ID, logIndex, err)
	}
	if p.Token.CreatedAtUnixNano == 0 {
		// Same reasoning as applyRegisterFileStruct: the proposer must set
		// CreatedAt before appending to Raft. Apply MUST NOT fill it in
		// from time.Now() because that would be non-deterministic during
		// log replay.
		return f.rejectToken("create", p.Token.ID, logIndex, fmt.Errorf("created_at is required"))
	}

	// Stamp the ID and LSN from the Raft log index (deterministic across
	// all nodes). The proposer leaves both at 0; apply assigns them.
	entry := p.Token
	entry.ID = int64(logIndex)
	entry.LSN = logIndex
	if !entry.Enabled {
		// New tokens default to enabled. The proposer should also set this
		// but apply enforces the invariant for older payloads / fuzz.
		entry.Enabled = true
	}

	f.mu.Lock()
	// Reject if a token with the same name already exists (mirrors the
	// SQLite UNIQUE constraint on api_tokens.name; without this check, two
	// concurrent proposers could each commit a CreateToken with the same
	// name and the slower node's SQLite write would fail with UNIQUE
	// violation while the FSM map happily holds both). O(1) via the
	// tokensByName secondary index — the apply path is single-threaded
	// and blocks the Raft commit loop, so a linear scan over all tokens
	// would bottleneck the cluster as the token count grows.
	if existingID, exists := f.tokensByName[entry.Name]; exists {
		existing := f.tokens[existingID]
		if existing != nil {
			existingContent := *existing
			entryContent := entry
			existingContent.ID = 0
			existingContent.LSN = 0
			entryContent.ID = 0
			entryContent.LSN = 0
			if existingContent == entryContent {
				f.mu.Unlock()
				f.logger.Debug().
					Str("name", entry.Name).
					Uint64("log_index", logIndex).
					Msg("Duplicate token create ignored (identical replay)")
				return nil
			}
		}
		f.mu.Unlock()
		f.logger.Debug().
			Str("name", entry.Name).
			Uint64("log_index", logIndex).
			Msg("Duplicate token name create refused")
		return fmt.Errorf("create token: %w", &tokenNameExistsError{name: entry.Name})
	}
	// A name a node-local token holds on some node (#1992): it would not be
	// stored there. After the duplicate check, so an identical replay of a
	// create that committed before that node published still applies.
	if !p.ExemptNodeLocal {
		if node, id, held := f.nodeLocalHolderLocked(entry.Name); held {
			f.mu.Unlock()
			f.logger.Debug().Str("name", entry.Name).Str("node_id", node).Uint64("log_index", logIndex).
				Msg("Token create refused: a node-local token holds the name")
			return fmt.Errorf("create token: %w", &nodeLocalNameError{name: entry.Name, node: node, id: id})
		}
	}
	f.tokens[entry.ID] = &entry
	f.tokensByPrefix[entry.TokenPrefix] = append(f.tokensByPrefix[entry.TokenPrefix], entry.ID)
	f.tokensByName[entry.Name] = entry.ID
	callback := f.onTokenCreated
	f.mu.Unlock()

	metrics.Get().IncClusterAuthApplyCreate()
	f.logger.Debug().
		Int64("token_id", entry.ID).
		Str("name", entry.Name).
		Str("permissions", entry.Permissions).
		Uint64("lsn", entry.LSN).
		Msg("Token created in cluster auth state")

	// Serialised with the reconcile against SQLite (#1336).
	f.authMatMu.Lock()
	defer f.authMatMu.Unlock()
	if callback != nil {
		entryCopy := entry
		callback(&entryCopy)
	}
	return nil
}

func (f *ClusterFSM) applyUpdateToken(payload []byte, logIndex uint64) interface{} {
	var p UpdateTokenPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal update token payload: %w", err)
	}
	if p.ID == 0 {
		return f.rejectToken("update", 0, logIndex, fmt.Errorf("token id is required"))
	}
	// Validate any permission string we're about to write so a malformed
	// payload doesn't land in f.tokens. Other fields are free-form.
	for _, field := range p.ChangedFields {
		if field == "permissions" {
			if err := validatePermissionString(p.Permissions); err != nil {
				return f.rejectToken("update", p.ID, logIndex, err)
			}
		}
	}

	f.mu.Lock()
	entry, ok := f.tokens[p.ID]
	if !ok {
		f.mu.Unlock()
		// Idempotent: an update of a deleted token is silently dropped on
		// log replay (otherwise replaying a snapshot after a delete would
		// break). Counter still bumps so operators see the divergence.
		f.incRejectedTokens()
		f.logger.Warn().Int64("token_id", p.ID).Uint64("log_index", logIndex).Msg("Update of unknown token; dropping")
		return nil
	}
	// Apply each changed field. Empty Name/Permissions in p are taken as
	// "leave unchanged" UNLESS the field is listed in ChangedFields.
	changed := make(map[string]bool, len(p.ChangedFields))
	for _, field := range p.ChangedFields {
		changed[field] = true
	}
	if changed["name"] {
		// Enforce cluster-wide name uniqueness for the new name. O(1) via
		// the tokensByName secondary index (Gemini #451 review feedback —
		// the apply path is single-threaded and blocks the Raft commit
		// loop, so a linear scan was a future scaling bottleneck).
		if otherID, exists := f.tokensByName[p.Name]; exists && otherID != p.ID {
			f.mu.Unlock()
			// A taken name is a client error (409), not a malformed
			// command: logged at Debug and not counted as a rejected
			// token, as the create's duplicate-name refusal. Same text as
			// rejectToken produced. #1625.
			f.logger.Debug().
				Str("name", p.Name).
				Int64("token_id", p.ID).
				Uint64("log_index", logIndex).
				Msg("Duplicate token name rename refused")
			return fmt.Errorf("update token: %w", &tokenNameExistsError{name: p.Name})
		}
		// A new name a node-local token holds on some node (#1992); an
		// unchanged name is no rename.
		if p.Name != entry.Name {
			if node, id, held := f.nodeLocalHolderLocked(p.Name); held {
				f.mu.Unlock()
				f.logger.Debug().Str("name", p.Name).Str("node_id", node).Int64("token_id", p.ID).Uint64("log_index", logIndex).
					Msg("Token rename refused: a node-local token holds the name")
				return fmt.Errorf("update token: %w", &nodeLocalNameError{name: p.Name, node: node, id: id})
			}
		}
		// Maintain the name index: drop the old binding, add the new one.
		delete(f.tokensByName, entry.Name)
		f.tokensByName[p.Name] = entry.ID
		entry.Name = p.Name
	}
	if changed["description"] {
		entry.Description = p.Description
	}
	if changed["permissions"] {
		entry.Permissions = p.Permissions
	}
	if changed["expires_at"] {
		entry.ExpiresAtUnixNano = p.ExpiresAtUnixNano
	}
	entry.LSN = logIndex
	updated := *entry
	callback := f.onTokenUpdated
	f.mu.Unlock()

	metrics.Get().IncClusterAuthApplyUpdate()
	f.logger.Debug().
		Int64("token_id", p.ID).
		Strs("changed_fields", p.ChangedFields).
		Uint64("lsn", logIndex).
		Msg("Token updated in cluster auth state")

	// Serialised with the reconcile against SQLite (#1336).
	f.authMatMu.Lock()
	defer f.authMatMu.Unlock()
	if callback != nil {
		callback(&updated)
	}
	return nil
}

func (f *ClusterFSM) applyRevokeToken(payload []byte, logIndex uint64) interface{} {
	var p RevokeTokenPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal revoke token payload: %w", err)
	}
	if p.ID == 0 {
		return f.rejectToken("revoke", 0, logIndex, fmt.Errorf("token id is required"))
	}

	f.mu.Lock()
	entry, ok := f.tokens[p.ID]
	if !ok {
		f.mu.Unlock()
		// Idempotent on log replay.
		return nil
	}
	entry.Enabled = false
	entry.LSN = logIndex
	callback := f.onTokenRevoked
	f.mu.Unlock()

	metrics.Get().IncClusterAuthApplyRevoke()
	f.logger.Info().Int64("token_id", p.ID).Uint64("lsn", logIndex).Msg("Token revoked in cluster auth state")
	// Serialised with the reconcile against SQLite (#1336).
	f.authMatMu.Lock()
	defer f.authMatMu.Unlock()
	if callback != nil {
		callback(p.ID)
	}
	return nil
}

func (f *ClusterFSM) applyDeleteToken(payload []byte, logIndex uint64) interface{} {
	var p DeleteTokenPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal delete token payload: %w", err)
	}
	if p.ID == 0 {
		return f.rejectToken("delete", 0, logIndex, fmt.Errorf("id is required"))
	}

	f.mu.Lock()
	entry, ok := f.tokens[p.ID]
	if !ok {
		f.mu.Unlock()
		// Idempotent — deletion of a non-existent token is a no-op.
		return nil
	}
	delete(f.tokens, p.ID)
	// Remove from the prefix index.
	if ids, ok := f.tokensByPrefix[entry.TokenPrefix]; ok {
		out := ids[:0]
		for _, id := range ids {
			if id != p.ID {
				out = append(out, id)
			}
		}
		if len(out) == 0 {
			delete(f.tokensByPrefix, entry.TokenPrefix)
		} else {
			f.tokensByPrefix[entry.TokenPrefix] = out
		}
	}
	// Remove from the name index so a future create with the same name
	// is no longer rejected as a duplicate.
	delete(f.tokensByName, entry.Name)

	// Phase A.1 extension: cascade out of FSM state for any RBAC
	// memberships this token held. Mirrors the SQLite FK ON DELETE
	// CASCADE on rbac_token_memberships.token_id REFERENCES
	// api_tokens(id). Without this the FSM membership map would hold
	// orphans pointing at a non-existent token row, diverging from
	// the local SQLite materialise.
	cascadedMemberships := 0
	if tokenSet, ok := f.tokenMembershipsByToken[p.ID]; ok {
		for membershipID := range tokenSet {
			mem, ok := f.tokenMemberships[membershipID]
			if !ok {
				continue
			}
			// Remove from byPair.
			if pairMap, ok := f.tokenMembershipsByPair[mem.TokenID]; ok {
				delete(pairMap, mem.TeamID)
				if len(pairMap) == 0 {
					delete(f.tokenMembershipsByPair, mem.TokenID)
				}
			}
			// Remove from byTeam.
			if teamSet, ok := f.tokenMembershipsByTeam[mem.TeamID]; ok {
				delete(teamSet, membershipID)
				if len(teamSet) == 0 {
					delete(f.tokenMembershipsByTeam, mem.TeamID)
				}
			}
			delete(f.tokenMemberships, membershipID)
			cascadedMemberships++
		}
		delete(f.tokenMembershipsByToken, p.ID)
	}
	// A governance policy never outlives its token (#1627): the token's ID
	// is a log index, and a later token can never take it, but a policy
	// left behind would be listed and mirrored for no one.
	droppedGovernance := f.dropGovernancePolicyLocked(p.ID)

	callback := f.onTokenDeleted
	f.mu.Unlock()
	if droppedGovernance {
		f.firePoliciesChanged()
	}

	metrics.Get().IncClusterAuthApplyDelete()
	logEvt := f.logger.Info().Int64("token_id", p.ID)
	if cascadedMemberships > 0 {
		logEvt = logEvt.Int("cascaded_memberships", cascadedMemberships)
	}
	if droppedGovernance {
		logEvt = logEvt.Bool("governance_policy_dropped", true)
	}
	logEvt.Msg("Token deleted from cluster auth state")
	// Serialised with the reconcile against SQLite (#1336).
	f.authMatMu.Lock()
	defer f.authMatMu.Unlock()
	if callback != nil {
		callback(p.ID)
	}
	return nil
}

func (f *ClusterFSM) applyRotateToken(payload []byte, logIndex uint64) interface{} {
	var p RotateTokenPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal rotate token payload: %w", err)
	}
	if p.ID == 0 {
		return f.rejectToken("rotate", 0, logIndex, fmt.Errorf("token id is required"))
	}
	// Same non-empty + length-cap validation the create/restore path enforces,
	// so a rogue rotate command cannot replace a small hash/prefix with a
	// multi-megabyte one that would bloat every node's FSM + SQLite.
	if err := validateTokenHashAndPrefix(p.NewHash, p.NewPrefix); err != nil {
		return f.rejectToken("rotate", p.ID, logIndex, err)
	}

	f.mu.Lock()
	entry, ok := f.tokens[p.ID]
	if !ok {
		f.mu.Unlock()
		return nil // idempotent
	}
	oldPrefix := entry.TokenPrefix
	entry.TokenHash = p.NewHash
	entry.TokenPrefix = p.NewPrefix
	entry.LSN = logIndex
	// Maintain the prefix index: remove from old slot, add to new.
	if oldPrefix != p.NewPrefix {
		if ids, ok := f.tokensByPrefix[oldPrefix]; ok {
			out := ids[:0]
			for _, id := range ids {
				if id != p.ID {
					out = append(out, id)
				}
			}
			if len(out) == 0 {
				delete(f.tokensByPrefix, oldPrefix)
			} else {
				f.tokensByPrefix[oldPrefix] = out
			}
		}
		f.tokensByPrefix[p.NewPrefix] = append(f.tokensByPrefix[p.NewPrefix], p.ID)
	}
	// A token's governance policy is enforced only for the token whose hash
	// it was set for (#1627): a rotate changes that hash, so the readers of
	// the governance state rebuild.
	_, hasGovernance := f.governancePolicies[p.ID]
	callback := f.onTokenRotated
	f.mu.Unlock()
	if hasGovernance {
		f.firePoliciesChanged()
	}

	metrics.Get().IncClusterAuthApplyRotate()
	f.logger.Info().Int64("token_id", p.ID).Uint64("lsn", logIndex).Msg("Token rotated in cluster auth state")
	// Serialised with the reconcile against SQLite (#1336).
	f.authMatMu.Lock()
	defer f.authMatMu.Unlock()
	if callback != nil {
		callback(p.ID, p.NewHash, p.NewPrefix, logIndex)
	}
	return nil
}

// Snapshot returns a snapshot of the FSM state.
func (f *ClusterFSM) Snapshot() (raft.FSMSnapshot, error) {
	f.mu.RLock()
	defer f.mu.RUnlock()

	// Deep copy nodes
	nodes := make(map[string]*NodeInfo, len(f.nodes))
	for id, node := range f.nodes {
		nodeCopy := *node
		nodes[id] = &nodeCopy
	}

	// Deep copy files
	files := make(map[string]*FileEntry, len(f.files))
	for path, file := range f.files {
		fileCopy := *file
		files[path] = &fileCopy
	}

	// Deep copy tokens
	tokens := make(map[int64]*TokenEntry, len(f.tokens))
	for id, t := range f.tokens {
		tokenCopy := *t
		tokens[id] = &tokenCopy
	}

	// Phase A.1: Deep copy RBAC primary maps. Secondary indices are NOT
	// persisted — Restore rebuilds them from these primaries.
	organizations := make(map[int64]*OrganizationEntry, len(f.organizations))
	for id, e := range f.organizations {
		entryCopy := *e
		organizations[id] = &entryCopy
	}
	teams := make(map[int64]*TeamEntry, len(f.teams))
	for id, e := range f.teams {
		entryCopy := *e
		teams[id] = &entryCopy
	}
	roles := make(map[int64]*RoleEntry, len(f.roles))
	for id, e := range f.roles {
		entryCopy := *e
		roles[id] = &entryCopy
	}
	measurementPermissions := make(map[int64]*MeasurementPermissionEntry, len(f.measurementPermissions))
	for id, e := range f.measurementPermissions {
		entryCopy := *e
		measurementPermissions[id] = &entryCopy
	}
	tokenMemberships := make(map[int64]*TokenMembershipEntry, len(f.tokenMemberships))
	for id, e := range f.tokenMemberships {
		entryCopy := *e
		tokenMemberships[id] = &entryCopy
	}

	barriers := make(map[string]uint64, len(f.barriers))
	for token, idx := range f.barriers {
		barriers[token] = idx
	}

	// The compaction pause is persisted only once a pause has existed, so a
	// snapshot from a cluster that never paused is byte-identical to before.
	var compactionPause *CompactionPauseState
	if f.compactionPause.Generation > 0 || f.compactionPause.Active {
		cp := copyCompactionPause(f.compactionPause)
		compactionPause = &cp
	}

	var claimsState *streamClaimsState
	if tk := f.takeover.snapshot(); f.streamClaims || tk != nil {
		claimsState = &streamClaimsState{Enabled: f.streamClaims, Takeover: tk}
	}

	return &fsmSnapshot{
		compactionCommit: f.snapshotCompactionCommitLocked(),
		rehome:           f.snapshotRehomeLocked(),
		compactionFences: f.snapshotCompactionFencesLocked(),
		clusterPolicies:  f.snapshotClusterPoliciesLocked(),
		coldMark:         f.snapshotColdMarkLocked(),
		streamClaims:     claimsState,
		// Raft does not call Apply and Snapshot concurrently, so the two
		// counters agree here.
		appliedIndex:           f.applyDone.Load(),
		nodes:                  nodes,
		barriers:               barriers,
		compactionPause:        compactionPause,
		primaryWriterID:        f.primaryWriterID,
		activeCompactorID:      f.activeCompactorID,
		files:                  files,
		tokens:                 tokens,
		organizations:          organizations,
		teams:                  teams,
		roles:                  roles,
		measurementPermissions: measurementPermissions,
		tokenMemberships:       tokenMemberships,
	}, nil
}

// UnlinkReasonSnapshotRemoved is the reason Restore reports for a file the
// previous manifest listed and the restored snapshot does not (#962). The
// reason the cluster deleted it is unknown here, so the tier recorder treats it
// like an abandoned pull and asks the cold tier before retiring the hot row.
// The literal is mirrored in internal/tiering (unlinkReasonSnapshotRemoved);
// neither package imports the other.
const UnlinkReasonSnapshotRemoved = "snapshot:removed"

// Restore restores the FSM from a snapshot.
func (f *ClusterFSM) Restore(rc io.ReadCloser) error {
	defer rc.Close()

	var snapshot FSMSnapshot
	if err := json.NewDecoder(rc).Decode(&snapshot); err != nil {
		return fmt.Errorf("failed to decode snapshot: %w", err)
	}

	// Validate every restored manifest path. Entries that fail
	// validation are LOGGED AT ERROR + SKIPPED (NOT added to f.files)
	// and counted into rejectedPaths so operators can alert on a
	// non-zero growth rate. See GHSA-f85q-mvg8-qf37. We deliberately
	// continue restoring the rest of the snapshot rather than failing
	// hard — a cluster boot blocked by a single malicious entry in a
	// historical snapshot would be unrecoverable.
	//
	// Rebuild f.files in a fresh map rather than mutating
	// snapshot.Files in place; this keeps the snapshot struct
	// untouched and makes the filter step impossible to skip on
	// subsequent reads.
	restoredFiles := make(map[string]*FileEntry, len(snapshot.Files))
	for path, entry := range snapshot.Files {
		// Defensive nil-check: f.files is map[string]*FileEntry, so a
		// corrupted or attacker-crafted snapshot with `null` values
		// would deserialize to nil pointers here. Without this skip,
		// the secondary-index rebuild below (entry.Database) would
		// panic — bricking the node's boot. Treat as a quarantine.
		// See Gemini PR #446 r6.
		if entry == nil {
			f.incRejectedPaths()
			f.logger.Error().
				Str("path", path).
				Str("source", "snapshot").
				Msg("manifest entry is nil during snapshot restore — entry refused, not added to f.files")
			continue
		}
		if err := ValidateManifestPath(path); err != nil {
			f.incRejectedPaths()
			f.logger.Error().
				Err(err).
				Str("path", path).
				Str("source", "snapshot").
				Msg("manifest path validation failed during snapshot restore — entry refused, not added to f.files")
			continue
		}
		restoredFiles[path] = entry
	}

	// Validate every restored token. Same quarantine policy as files: a
	// snapshot entry that fails validateTokenEntry is skipped + counted
	// into rejectedTokens. Operators alert on growth. The historical
	// reason for choosing skip-not-fail is the same: a single bad entry
	// from an attacker or a corrupted snapshot should not block boot.
	restoredTokens := make(map[int64]*TokenEntry, len(snapshot.Tokens))
	for id, entry := range snapshot.Tokens {
		if entry == nil {
			f.incRejectedTokens()
			f.logger.Error().Int64("token_id", id).Str("source", "snapshot").Msg("token entry is nil during snapshot restore — entry refused")
			continue
		}
		if err := validateTokenEntry(entry); err != nil {
			f.incRejectedTokens()
			f.logger.Error().Err(err).Int64("token_id", id).Str("source", "snapshot").Msg("token validation failed during snapshot restore — entry refused")
			continue
		}
		restoredTokens[id] = entry
	}

	// Phase A.1: same quarantine policy for the 5 RBAC entry types.
	// Each map is validated independently; a bad entry in one map does
	// NOT affect the others. rejectedRBAC counts all skipped entries
	// across all 5 maps.
	restoredOrgs := make(map[int64]*OrganizationEntry, len(snapshot.Organizations))
	// Track names seen so far to enforce UNIQUE(name) during restore.
	// A corrupted snapshot with two orgs sharing a name would
	// otherwise rebuild organizationsByName with the second write
	// silently overwriting the first — the loser stays in the primary
	// map but is unreachable via the name index, the FSM is
	// permanently inconsistent. Quarantine duplicates instead.
	// Gemini PR #458 round 7 G25.
	restoredOrgNames := make(map[string]int64, len(snapshot.Organizations))
	for id, entry := range snapshot.Organizations {
		if entry == nil {
			f.incRejectedRBAC()
			f.logger.Error().Int64("organization_id", id).Str("source", "snapshot").Msg("organization entry is nil during snapshot restore — entry refused")
			continue
		}
		if err := validateOrganizationEntry(entry); err != nil {
			f.incRejectedRBAC()
			f.logger.Error().Err(err).Int64("organization_id", id).Str("source", "snapshot").Msg("organization validation failed during snapshot restore — entry refused")
			continue
		}
		if dupID, exists := restoredOrgNames[entry.Name]; exists {
			f.incRejectedRBAC()
			f.logger.Error().
				Int64("organization_id", id).
				Int64("duplicate_of_id", dupID).
				Str("name", entry.Name).
				Str("source", "snapshot").
				Msg("duplicate organization name during snapshot restore — entry refused")
			continue
		}
		restoredOrgs[id] = entry
		restoredOrgNames[entry.Name] = id
	}
	restoredTeams := make(map[int64]*TeamEntry, len(snapshot.Teams))
	// Track (orgID, name) seen so far to enforce UNIQUE(org_id, name)
	// during restore. Same defence as the org-name check above —
	// symmetric to applyCreateTeam's UNIQUE enforcement. Gemini PR #458
	// round 7 G25 (extended to the composite-key case).
	restoredTeamsByOrgAndName := make(map[int64]map[string]int64)
	for id, entry := range snapshot.Teams {
		if entry == nil {
			f.incRejectedRBAC()
			f.logger.Error().Int64("team_id", id).Str("source", "snapshot").Msg("team entry is nil during snapshot restore — entry refused")
			continue
		}
		if err := validateTeamEntry(entry); err != nil {
			f.incRejectedRBAC()
			f.logger.Error().Err(err).Int64("team_id", id).Str("source", "snapshot").Msg("team validation failed during snapshot restore — entry refused")
			continue
		}
		// Orphan check: team's parent org must have survived restore.
		// Otherwise we'd have a stranded team in the FSM with no UNIQUE
		// scope to enforce against. Skip + count.
		if _, ok := restoredOrgs[entry.OrganizationID]; !ok {
			f.incRejectedRBAC()
			f.logger.Error().Int64("team_id", id).Int64("organization_id", entry.OrganizationID).Str("source", "snapshot").Msg("team references unknown organization during snapshot restore — entry refused")
			continue
		}
		// Duplicate (org_id, name) check.
		orgNames := restoredTeamsByOrgAndName[entry.OrganizationID]
		if dupID, exists := orgNames[entry.Name]; exists {
			f.incRejectedRBAC()
			f.logger.Error().
				Int64("team_id", id).
				Int64("duplicate_of_id", dupID).
				Int64("organization_id", entry.OrganizationID).
				Str("name", entry.Name).
				Str("source", "snapshot").
				Msg("duplicate team name within organization during snapshot restore — entry refused")
			continue
		}
		if orgNames == nil {
			orgNames = make(map[string]int64)
			restoredTeamsByOrgAndName[entry.OrganizationID] = orgNames
		}
		orgNames[entry.Name] = id
		restoredTeams[id] = entry
	}
	restoredRoles := make(map[int64]*RoleEntry, len(snapshot.Roles))
	for id, entry := range snapshot.Roles {
		if entry == nil {
			f.incRejectedRBAC()
			f.logger.Error().Int64("role_id", id).Str("source", "snapshot").Msg("role entry is nil during snapshot restore — entry refused")
			continue
		}
		if err := validateRoleEntry(entry); err != nil {
			f.incRejectedRBAC()
			f.logger.Error().Err(err).Int64("role_id", id).Str("source", "snapshot").Msg("role validation failed during snapshot restore — entry refused")
			continue
		}
		if _, ok := restoredTeams[entry.TeamID]; !ok {
			f.incRejectedRBAC()
			f.logger.Error().Int64("role_id", id).Int64("team_id", entry.TeamID).Str("source", "snapshot").Msg("role references unknown team during snapshot restore — entry refused")
			continue
		}
		restoredRoles[id] = entry
	}
	restoredMPerms := make(map[int64]*MeasurementPermissionEntry, len(snapshot.MeasurementPermissions))
	for id, entry := range snapshot.MeasurementPermissions {
		if entry == nil {
			f.incRejectedRBAC()
			f.logger.Error().Int64("measurement_permission_id", id).Str("source", "snapshot").Msg("measurement_permission entry is nil during snapshot restore — entry refused")
			continue
		}
		if err := validateMeasurementPermissionEntry(entry); err != nil {
			f.incRejectedRBAC()
			f.logger.Error().Err(err).Int64("measurement_permission_id", id).Str("source", "snapshot").Msg("measurement_permission validation failed during snapshot restore — entry refused")
			continue
		}
		if _, ok := restoredRoles[entry.RoleID]; !ok {
			f.incRejectedRBAC()
			f.logger.Error().Int64("measurement_permission_id", id).Int64("role_id", entry.RoleID).Str("source", "snapshot").Msg("measurement_permission references unknown role during snapshot restore — entry refused")
			continue
		}
		restoredMPerms[id] = entry
	}
	restoredMemberships := make(map[int64]*TokenMembershipEntry, len(snapshot.TokenMemberships))
	// Track (token_id, team_id) seen so far to enforce UNIQUE(token_id,
	// team_id) during restore. Symmetric to applyAddTokenToTeam's
	// UNIQUE enforcement and the org/team duplicate-name checks
	// above. Gemini PR #458 round 7 G25 (extended).
	restoredMembershipPairs := make(map[int64]map[int64]int64)
	for id, entry := range snapshot.TokenMemberships {
		if entry == nil {
			f.incRejectedRBAC()
			f.logger.Error().Int64("membership_id", id).Str("source", "snapshot").Msg("token_membership entry is nil during snapshot restore — entry refused")
			continue
		}
		if err := validateTokenMembershipEntry(entry); err != nil {
			f.incRejectedRBAC()
			f.logger.Error().Err(err).Int64("membership_id", id).Str("source", "snapshot").Msg("token_membership validation failed during snapshot restore — entry refused")
			continue
		}
		if _, ok := restoredTokens[entry.TokenID]; !ok {
			f.incRejectedRBAC()
			f.logger.Error().Int64("membership_id", id).Int64("token_id", entry.TokenID).Str("source", "snapshot").Msg("token_membership references unknown token during snapshot restore — entry refused")
			continue
		}
		if _, ok := restoredTeams[entry.TeamID]; !ok {
			f.incRejectedRBAC()
			f.logger.Error().Int64("membership_id", id).Int64("team_id", entry.TeamID).Str("source", "snapshot").Msg("token_membership references unknown team during snapshot restore — entry refused")
			continue
		}
		// Duplicate (token_id, team_id) check.
		tokenPairs := restoredMembershipPairs[entry.TokenID]
		if dupID, exists := tokenPairs[entry.TeamID]; exists {
			f.incRejectedRBAC()
			f.logger.Error().
				Int64("membership_id", id).
				Int64("duplicate_of_id", dupID).
				Int64("token_id", entry.TokenID).
				Int64("team_id", entry.TeamID).
				Str("source", "snapshot").
				Msg("duplicate token-team membership during snapshot restore — entry refused")
			continue
		}
		if tokenPairs == nil {
			tokenPairs = make(map[int64]int64)
			restoredMembershipPairs[entry.TokenID] = tokenPairs
		}
		tokenPairs[entry.TeamID] = id
		restoredMemberships[id] = entry
	}

	// Barriers: keep the map, rebuild the eviction order by index so a
	// restored node evicts in the same order a replaying node would.
	restoredBarriers := make(map[string]uint64, len(snapshot.Barriers))
	restoredOrder := make([]string, 0, len(snapshot.Barriers))
	for token, idx := range snapshot.Barriers {
		if token == "" || len(token) > MaxBarrierTokenLen {
			continue
		}
		restoredBarriers[token] = idx
		restoredOrder = append(restoredOrder, token)
	}
	sort.Slice(restoredOrder, func(i, j int) bool { return restoredBarriers[restoredOrder[i]] < restoredBarriers[restoredOrder[j]] })
	for len(restoredOrder) > maxBarriers {
		delete(restoredBarriers, restoredOrder[0])
		restoredOrder = restoredOrder[1:]
	}

	// Nodes: a `null` entry would deserialize to a nil pointer and panic
	// the first GetNode or the callbacks below, bricking the boot, so it is
	// refused the way a nil manifest entry is. A nil map (a snapshot with
	// no nodes key) becomes an empty one so applyAddNode can write to it.
	// The copies for the AddNode callback are taken here, before the map
	// becomes f.nodes, so the delivery loop below touches nothing shared.
	restoredNodes := make(map[string]*NodeInfo, len(snapshot.Nodes))
	nodesToDeliver := make([]*NodeInfo, 0, len(snapshot.Nodes))
	for id, node := range snapshot.Nodes {
		if node == nil {
			f.logger.Error().
				Str("node_id", id).
				Str("source", "snapshot").
				Msg("node entry is nil during snapshot restore — entry refused, not added to the node table")
			continue
		}
		restoredNodes[id] = node
		nodeCopy := *node
		nodesToDeliver = append(nodesToDeliver, &nodeCopy)
	}

	f.mu.Lock()
	// Nodes the snapshot no longer carries have to be announced as removed,
	// or every consumer of the callbacks keeps them forever: the registry
	// would go on listing a node the cluster dropped, heartbeating it and
	// offering it as a peer (#847). At a startup restore the previous table
	// is empty, so this is naturally a no-op.
	var removedNodes []string
	for id := range f.nodes {
		if _, stillThere := restoredNodes[id]; !stillThere {
			removedNodes = append(removedNodes, id)
		}
	}
	sort.Strings(removedNodes) // deterministic delivery order
	// Files the manifest this FSM last held that the snapshot no longer lists
	// are announced through the delete callback once the swap is visible
	// (#962): a node that catches up through a snapshot otherwise keeps every
	// replica of a file the cluster deleted while it was away. The baseline is
	// this FSM instance's state: in a running process that is the fully
	// applied manifest; after a restart it is the local snapshot hashicorp/raft
	// loaded, so files registered after that snapshot and deleted during the
	// outage are not in either map; the coordinator's stale-local sweep
	// removes those (#1071).
	var removedFiles []string
	for path := range f.files {
		if _, stillThere := restoredFiles[path]; !stillThere {
			removedFiles = append(removedFiles, path)
		}
	}
	sort.Strings(removedFiles) // deterministic delivery order
	// The compaction pause (#1087). A snapshot from an older binary carries
	// none, which reads as no pause. The callback fires below when the
	// restore changes whether a pause is in force or which generation is,
	// for the same reason the node and file callbacks do: a running follower
	// that catches up by snapshot install gets no log replay, and without
	// this it would never quiesce and ack the pause the snapshot carries.
	prevPause := f.compactionPause
	var restoredPause CompactionPauseState
	if snapshot.CompactionPause != nil {
		restoredPause = copyCompactionPause(*snapshot.CompactionPause)
		if len(restoredPause.RequestedBy) > MaxCompactionPauseFieldLen || len(restoredPause.Reason) > MaxCompactionPauseFieldLen {
			f.logger.Error().Str("source", "snapshot").Msg("compaction pause state in snapshot exceeds the field bound — refused, restored as no pause")
			restoredPause = CompactionPauseState{Generation: restoredPause.Generation}
		}
		for node := range restoredPause.Acks {
			if node == "" || len(node) > MaxCompactionPauseFieldLen {
				delete(restoredPause.Acks, node)
			}
		}
	}
	pauseChanged := prevPause.Active != restoredPause.Active ||
		(restoredPause.Active && prevPause.Generation != restoredPause.Generation)
	f.compactionPause = restoredPause
	// Stream claims: absent from an older snapshot, which means off.
	prevGen := f.takeover.gen
	f.streamClaims, f.takeover = false, newTakeoverState()
	if sc := snapshot.StreamClaims; sc != nil {
		f.streamClaims = sc.Enabled
		f.takeover = restoreTakeover(sc.Takeover)
	}
	f.takeover.gen = prevGen + 1
	f.refreshUnackedDeletesLocked()
	f.restoreCompactionCommitLocked(snapshot.CompactionCommit)
	f.restoreRehomeLocked(snapshot.Rehome)
	f.restoreCompactionFencesLocked(snapshot.CompactionFences)
	f.restoreClusterPoliciesLocked(snapshot.ClusterPolicies)
	f.restoreColdMarkLocked(snapshot.ColdMark)
	onCompactionPauseChanged := f.onCompactionPauseChanged
	f.nodes = restoredNodes
	f.barriers = restoredBarriers
	f.barrierOrder = restoredOrder
	f.setPrimaryLocked(snapshot.PrimaryWriterID)
	f.activeCompactorID = snapshot.ActiveCompactorID
	f.files = restoredFiles
	// Rebuild the database → files secondary index from the restored files
	f.filesByDB = make(map[string]map[string]struct{}, len(f.files))
	f.rewritesByFamily = nil
	for path, entry := range f.files {
		f.indexRewriteLocked(path)
		idx, ok := f.filesByDB[entry.Database]
		if !ok {
			idx = make(map[string]struct{})
			f.filesByDB[entry.Database] = idx
		}
		idx[path] = struct{}{}
	}
	// Rebuild tokens + both secondary indices. The prefix index supports
	// AuthManager.VerifyToken lookups; the name index supports O(1)
	// uniqueness checks in applyCreateToken/applyUpdateToken (Gemini #451
	// review feedback).
	f.tokens = restoredTokens
	f.tokensByPrefix = make(map[string][]int64, len(f.tokens))
	f.tokensByName = make(map[string]int64, len(f.tokens))
	for id, entry := range f.tokens {
		f.tokensByPrefix[entry.TokenPrefix] = append(f.tokensByPrefix[entry.TokenPrefix], id)
		f.tokensByName[entry.Name] = id
	}
	// A governance policy never outlives its token (#1627), even in a
	// snapshot that says otherwise: nothing would ever drop it.
	f.dropOrphanGovernancePoliciesLocked()

	// Phase A.1: install RBAC primary maps + rebuild all secondary
	// indices from scratch (we never persist them — they're derived).
	f.organizations = restoredOrgs
	f.organizationsByName = make(map[string]int64, len(f.organizations))
	for id, entry := range f.organizations {
		f.organizationsByName[entry.Name] = id
	}
	f.teams = restoredTeams
	f.teamsByOrg = make(map[int64]map[string]int64)
	for id, entry := range f.teams {
		orgTeams, ok := f.teamsByOrg[entry.OrganizationID]
		if !ok {
			orgTeams = make(map[string]int64)
			f.teamsByOrg[entry.OrganizationID] = orgTeams
		}
		orgTeams[entry.Name] = id
	}
	f.roles = restoredRoles
	f.rolesByTeam = make(map[int64]map[int64]struct{})
	for id, entry := range f.roles {
		teamRoles, ok := f.rolesByTeam[entry.TeamID]
		if !ok {
			teamRoles = make(map[int64]struct{})
			f.rolesByTeam[entry.TeamID] = teamRoles
		}
		teamRoles[id] = struct{}{}
	}
	f.measurementPermissions = restoredMPerms
	f.measurementPermsByRole = make(map[int64]map[int64]struct{})
	for id, entry := range f.measurementPermissions {
		roleMPerms, ok := f.measurementPermsByRole[entry.RoleID]
		if !ok {
			roleMPerms = make(map[int64]struct{})
			f.measurementPermsByRole[entry.RoleID] = roleMPerms
		}
		roleMPerms[id] = struct{}{}
	}
	f.tokenMemberships = restoredMemberships
	f.tokenMembershipsByPair = make(map[int64]map[int64]int64)
	f.tokenMembershipsByToken = make(map[int64]map[int64]struct{})
	f.tokenMembershipsByTeam = make(map[int64]map[int64]struct{})
	for id, entry := range f.tokenMemberships {
		pairMap, ok := f.tokenMembershipsByPair[entry.TokenID]
		if !ok {
			pairMap = make(map[int64]int64)
			f.tokenMembershipsByPair[entry.TokenID] = pairMap
		}
		pairMap[entry.TeamID] = id
		tokenSet, ok := f.tokenMembershipsByToken[entry.TokenID]
		if !ok {
			tokenSet = make(map[int64]struct{})
			f.tokenMembershipsByToken[entry.TokenID] = tokenSet
		}
		tokenSet[id] = struct{}{}
		teamSet, ok := f.tokenMembershipsByTeam[entry.TeamID]
		if !ok {
			teamSet = make(map[int64]struct{})
			f.tokenMembershipsByTeam[entry.TeamID] = teamSet
		}
		teamSet[id] = struct{}{}
	}
	// A restore replaces the key set wholesale and announces none of the
	// keys it adds through onFileRegistered: only a manifest walk finds
	// them. keysRestoreGen makes a walk in progress rebuild on its next
	// page, so it reaches the restored keys that sort after its cursor; the
	// ones before it wait for the next walk, as they always did.
	f.keysGen++
	f.keysRestoreGen++
	f.authQuarantined = quarantinedAuthIDs(&snapshot, restoredTokens, restoredOrgs, restoredTeams, restoredRoles, restoredMPerms, restoredMemberships)
	// A snapshot install never fires the per-command auth callbacks, so the
	// local SQLite would keep every token and grant the snapshot changed
	// (#1336). Copied here, under the lock that installed it.
	authReconciler := f.authReconciler
	var authSnap AuthSnapshot
	if authReconciler != nil {
		authSnap = f.authSnapshotLocked()
		authSnap.AppliedIndex = snapshot.AppliedIndex
	}
	onNodeAdded := f.onNodeAdded
	onNodeRemoved := f.onNodeRemoved
	onFileDeleted := f.onFileDeleted
	f.mu.Unlock()

	f.logger.Info().
		Int("node_count", len(nodesToDeliver)).
		Int("removed_node_count", len(removedNodes)).
		Int("file_count", len(snapshot.Files)).
		Int("removed_file_count", len(removedFiles)).
		Int("token_count", len(snapshot.Tokens)).
		Int("organization_count", len(restoredOrgs)).
		Int("team_count", len(restoredTeams)).
		Int("role_count", len(restoredRoles)).
		Int("measurement_permission_count", len(restoredMPerms)).
		Int("token_membership_count", len(restoredMemberships)).
		Str("primary_writer", snapshot.PrimaryWriterID).
		Str("active_compactor", snapshot.ActiveCompactorID).
		Msg("FSM restored from snapshot")

	// Deliver every restored node to the AddNode callback, as a log replay
	// of the same membership would have (#807). Restore used to fire no
	// callback, so a node restarted from a snapshot kept an in-memory
	// registry that knew only itself: a leader rejected every forwarded
	// write as an unknown node and heartbeated nobody, and a follower
	// answered joins with no leader address, until a join happened to
	// refill it. Copies are delivered so a callback cannot alter the table.
	// The callback runs on the FSM goroutine, at startup inside NewRaft with
	// the coordinator's and the raft node's locks held by the caller, so it
	// must stay registry-only (see the SetCallbacks site in the coordinator).
	if onNodeAdded != nil {
		for _, node := range nodesToDeliver {
			onNodeAdded(node)
		}
	}
	// Removals after the adds: a node that is both dropped and re-added under
	// the same id is not a thing the table can express, so the order only has
	// to be stable, and announcing what exists before what does not keeps a
	// consumer from briefly holding neither.
	if onNodeRemoved != nil {
		for _, id := range removedNodes {
			onNodeRemoved(id)
		}
	}
	// Before the removed files are announced: a dropped staged job whose
	// output the snapshot registers is adopted from its staged copy while its
	// inputs' unlinks wait.
	f.deliverCompactionEvents()
	if onFileDeleted != nil {
		for _, path := range removedFiles {
			onFileDeleted(path, UnlinkReasonSnapshotRemoved)
		}
	}
	if pauseChanged && onCompactionPauseChanged != nil {
		onCompactionPauseChanged(restoredPause.Active, restoredPause.Generation)
	}
	f.firePoliciesChanged()
	// The reconcile runs here, on the FSM goroutine, so no apply can race it.
	// Only a runtime InstallSnapshot gets this far with a reconciler set, and
	// such a snapshot is always newer than anything this node materialised:
	// it cannot roll SQLite back. It reports its own failures and must never
	// fail the restore — a failed restore fails the install, and the node
	// would never catch up.
	if authReconciler != nil {
		f.authMatMu.Lock()
		authReconciler(authSnap)
		f.authMatMu.Unlock()
	}

	// Last, after the restored state is in place: a reader that sees the
	// index must also see what it covers.
	f.applyStarted.Store(snapshot.AppliedIndex)
	f.applyDone.Store(snapshot.AppliedIndex)
	return nil
}

// GetNode returns a copy of the node info for the given ID.
func (f *ClusterFSM) GetNode(nodeID string) (*NodeInfo, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	node, exists := f.nodes[nodeID]
	if !exists {
		return nil, false
	}
	nodeCopy := *node
	return &nodeCopy, true
}

// GetAllNodes returns copies of all nodes.
func (f *ClusterFSM) GetAllNodes() []*NodeInfo {
	f.mu.RLock()
	defer f.mu.RUnlock()
	nodes := make([]*NodeInfo, 0, len(f.nodes))
	for _, node := range f.nodes {
		nodeCopy := *node
		nodes = append(nodes, &nodeCopy)
	}
	return nodes
}

// GetNodesByRole returns copies of all nodes with the given role.
func (f *ClusterFSM) GetNodesByRole(role string) []*NodeInfo {
	f.mu.RLock()
	defer f.mu.RUnlock()
	var nodes []*NodeInfo
	for _, node := range f.nodes {
		if node.Role == role {
			nodeCopy := *node
			nodes = append(nodes, &nodeCopy)
		}
	}
	return nodes
}

// NodeCount returns the number of nodes in the FSM.
func (f *ClusterFSM) NodeCount() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.nodes)
}

// TotalCores returns the sum of CoreCount across all nodes in the FSM.
func (f *ClusterFSM) TotalCores() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	total := 0
	for _, node := range f.nodes {
		total += node.CoreCount
	}
	return total
}

// GetFile returns a copy of the file entry for the given path, or nil if not found.
// AppliedDone is the index of the last command this FSM finished applying:
// every command up to it is visible. See applyStarted.
func (f *ClusterFSM) AppliedDone() uint64 { return f.applyDone.Load() }

// AppliedStarted is the index of the last command this FSM began applying:
// anything a reader sees is at or below it.
func (f *ClusterFSM) AppliedStarted() uint64 { return f.applyStarted.Load() }

// HasFile reports whether the manifest lists path, without copying its entry.
func (f *ClusterFSM) HasFile(path string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	_, ok := f.files[path]
	return ok
}

// HasFileWithPrefix reports whether any manifest path starts with prefix,
// without copying entries: a walk under the read lock that stops at the first
// match (#1731's drop guard, rare; a hub's spoke files are indexed under the
// spoke's own database, so filesByDB cannot answer it).
func (f *ClusterFSM) HasFileWithPrefix(prefix string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	for p := range f.files {
		if strings.HasPrefix(p, prefix) {
			return true
		}
	}
	return false
}

func (f *ClusterFSM) GetFile(path string) (*FileEntry, bool) {
	f.mu.RLock()
	defer f.mu.RUnlock()
	entry, exists := f.files[path]
	if !exists {
		return nil, false
	}
	entryCopy := *entry
	return &entryCopy, true
}

// GetAllFiles returns copies of all files in the manifest.
//
// WARNING: This is O(N) in the number of files and allocates a full copy.
// For large clusters with millions of files this can cause memory pressure
// and GC pauses. It is suitable for small-to-medium clusters (< ~100k files)
// and administrative/debugging use. A future phase will add a paginated or
// streaming variant for the API handler when scale demands it — tracked as
// a follow-up to Phase 1.
func (f *ClusterFSM) GetAllFiles() []*FileEntry {
	f.mu.RLock()
	defer f.mu.RUnlock()
	files := make([]*FileEntry, 0, len(f.files))
	for _, file := range f.files {
		fileCopy := *file
		files = append(files, &fileCopy)
	}
	return files
}

// GetFilesByDatabase returns copies of all files for the given database.
// Uses the filesByDB secondary index for O(k) lookup where k is the number
// of files for the database — no longer scans the full manifest.
func (f *ClusterFSM) GetFilesByDatabase(database string) []*FileEntry {
	f.mu.RLock()
	defer f.mu.RUnlock()
	idx, ok := f.filesByDB[database]
	if !ok {
		return nil
	}
	files := make([]*FileEntry, 0, len(idx))
	for path := range idx {
		if entry, exists := f.files[path]; exists {
			entryCopy := *entry
			files = append(files, &entryCopy)
		}
	}
	return files
}

// HasRewriteSibling reports whether the manifest lists another member of
// path's rewrite family (storage.RewriteFamily): a file a row DELETE
// rewrote, or rewrote from.
func (f *ClusterFSM) HasRewriteSibling(path string) bool {
	family := storage.RewriteFamily(path)
	f.mu.RLock()
	defer f.mu.RUnlock()
	if family != path {
		if _, ok := f.files[family]; ok {
			return true
		}
	}
	for p := range f.rewritesByFamily[family] {
		if _, ok := f.files[p]; ok && p != path {
			return true
		}
	}
	return false
}

// RewriteSiblings returns the registered members of path's rewrite family
// other than path, with their entries.
func (f *ClusterFSM) RewriteSiblings(path string) []FileEntry {
	family := storage.RewriteFamily(path)
	f.mu.RLock()
	defer f.mu.RUnlock()
	var out []FileEntry
	if family != path {
		if e, ok := f.files[family]; ok {
			out = append(out, *e)
		}
	}
	for p := range f.rewritesByFamily[family] {
		if e, ok := f.files[p]; ok && p != path {
			out = append(out, *e)
		}
	}
	return out
}

// indexRewriteLocked adds path to rewritesByFamily if it is a rewrite.
// Caller holds f.mu.
func (f *ClusterFSM) indexRewriteLocked(path string) {
	family := storage.RewriteFamily(path)
	if family == path {
		return
	}
	if f.rewritesByFamily == nil {
		f.rewritesByFamily = make(map[string]map[string]struct{})
	}
	m := f.rewritesByFamily[family]
	if m == nil {
		m = make(map[string]struct{})
		f.rewritesByFamily[family] = m
	}
	m[path] = struct{}{}
}

// unindexRewriteLocked drops path from rewritesByFamily. Caller holds f.mu.
func (f *ClusterFSM) unindexRewriteLocked(path string) {
	family := storage.RewriteFamily(path)
	if m := f.rewritesByFamily[family]; m != nil {
		delete(m, path)
		if len(m) == 0 {
			delete(f.rewritesByFamily, family)
		}
	}
}

// FileDatabases returns the databases the manifest lists files of, sorted.
func (f *ClusterFSM) FileDatabases() []string {
	f.mu.RLock()
	out := make([]string, 0, len(f.filesByDB))
	for db := range f.filesByDB {
		out = append(out, db)
	}
	f.mu.RUnlock()
	sort.Strings(out)
	return out
}

// GetFilesPaginated returns a page of file entries using cursor-based
// pagination over a sorted snapshot of manifest keys. The caller passes
// the cursor from the previous page (empty string for the first page)
// and a limit; the method returns the page, the next cursor (empty when
// there are no more pages), and an error.
//
// This avoids the O(N) allocation of GetAllFiles() for large manifests.
// The FSM write lock is never held here (#1341): the key snapshot is copied
// under the read lock and sorted with no FSM lock held, and each page's
// entries are read under the read lock.
//
// Snapshot lifetime: a walk's first page (cursor "") rebuilds the snapshot
// when the key set changed since it was built; a continuation page keeps
// the snapshot it finds, so a walk sorts the manifest at most once instead
// of on nearly every page under ingest. A Restore forces a rebuild on any
// page, because the keys a snapshot install adds are announced to no
// callback and only a walk finds them (those after the cursor; the rest
// wait for the next walk).
//
// Cursor stability: the cursor is the last path string of the previous
// page. A key deleted since the snapshot is skipped (entries are read
// live), so a page can be empty with a non-empty next cursor. Keys added
// since the walk's first page are not in it; the event-driven path
// (onFileRegistered) announces them, and the next walk lists them. Nothing
// infers a file's absence from a walk (the stale-local sweep asks HasFile).
func (f *ClusterFSM) GetFilesPaginated(cursor string, limit int) ([]*FileEntry, string, error) {
	if limit <= 0 {
		limit = 1000
	}
	keys := f.sortedKeys(cursor == "")

	// Find start position from cursor
	start := 0
	if cursor != "" {
		// sort.SearchStrings returns the first index where keys[i] >= cursor.
		// If cursor matches exactly, skip it (it was in the previous page).
		idx := sort.SearchStrings(keys, cursor)
		if idx < len(keys) && keys[idx] == cursor {
			start = idx + 1
		} else {
			start = idx
		}
	}

	if start >= len(keys) {
		return nil, "", nil
	}

	end := start + limit
	if end > len(keys) {
		end = len(keys)
	}

	f.mu.RLock()
	result := make([]*FileEntry, 0, end-start)
	for i := start; i < end; i++ {
		if entry, exists := f.files[keys[i]]; exists {
			entryCopy := *entry
			result = append(result, &entryCopy)
		}
	}
	f.mu.RUnlock()

	nextCursor := ""
	if end < len(keys) {
		nextCursor = keys[end-1]
	}

	return result, nextCursor, nil
}

// sortedKeys returns the sorted key snapshot for GetFilesPaginated,
// rebuilding it when a walk starts on a changed key set or a Restore has run.
// keysMu is held throughout so concurrent walks do not each sort; it is never
// taken by an apply. The read lock covers only the gen check and the key
// copy, and that section calls no FSM method: a nested RLock behind a waiting
// writer would deadlock.
func (f *ClusterFSM) sortedKeys(walkStart bool) []string {
	f.keysMu.Lock()
	defer f.keysMu.Unlock()
	f.mu.RLock()
	gen, restoreGen := f.keysGen, f.keysRestoreGen
	if f.keysCacheValid && f.keysCacheRestoreGen == restoreGen && (!walkStart || f.keysCacheGen == gen) {
		f.mu.RUnlock()
		return f.keysCache
	}
	keys := make([]string, 0, len(f.files))
	for k := range f.files {
		keys = append(keys, k)
	}
	f.mu.RUnlock()
	sorter := f.sortKeys
	if sorter == nil {
		sorter = sort.Strings
	}
	sorter(keys)
	f.keysCache, f.keysCacheValid = keys, true
	f.keysCacheGen, f.keysCacheRestoreGen = gen, restoreGen
	return keys
}

// FileCount returns the number of files in the manifest.
func (f *ClusterFSM) FileCount() int {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return len(f.files)
}

// fsmSnapshot implements raft.FSMSnapshot.
type fsmSnapshot struct {
	nodes             map[string]*NodeInfo
	primaryWriterID   string
	activeCompactorID string
	files             map[string]*FileEntry
	tokens            map[int64]*TokenEntry

	// Phase A.1: RBAC primary maps (no secondary indices persisted).
	organizations          map[int64]*OrganizationEntry
	teams                  map[int64]*TeamEntry
	roles                  map[int64]*RoleEntry
	measurementPermissions map[int64]*MeasurementPermissionEntry
	tokenMemberships       map[int64]*TokenMembershipEntry
	barriers               map[string]uint64
	compactionPause        *CompactionPauseState
	appliedIndex           uint64
	streamClaims           *streamClaimsState
	compactionCommit       *compactionCommitState
	rehome                 *rehomeState
	compactionFences       *compactionFencesState
	clusterPolicies        *clusterPoliciesState
	coldMark               *coldMarkState
}

// Persist writes the snapshot to the given sink.
func (s *fsmSnapshot) Persist(sink raft.SnapshotSink) error {
	snapshot := FSMSnapshot{
		Nodes:                  s.nodes,
		PrimaryWriterID:        s.primaryWriterID,
		ActiveCompactorID:      s.activeCompactorID,
		Files:                  s.files,
		Tokens:                 s.tokens,
		Organizations:          s.organizations,
		Teams:                  s.teams,
		Roles:                  s.roles,
		MeasurementPermissions: s.measurementPermissions,
		TokenMemberships:       s.tokenMemberships,
		Barriers:               s.barriers,
		CompactionPause:        s.compactionPause,
		AppliedIndex:           s.appliedIndex,
		StreamClaims:           s.streamClaims,
		CompactionCommit:       s.compactionCommit,
		Rehome:                 s.rehome,
		CompactionFences:       s.compactionFences,
		ClusterPolicies:        s.clusterPolicies,
		ColdMark:               s.coldMark,
	}

	data, err := json.Marshal(snapshot)
	if err != nil {
		sink.Cancel()
		return fmt.Errorf("failed to marshal snapshot: %w", err)
	}

	if _, err := sink.Write(data); err != nil {
		sink.Cancel()
		return fmt.Errorf("failed to write snapshot: %w", err)
	}

	return sink.Close()
}

// Release is called when the snapshot is no longer needed.
func (s *fsmSnapshot) Release() {}

// AuthSnapshot is a deep copy of the FSM's auth and RBAC state, handed to the
// reconciler that rewrites a node's local SQLite from it (#1336).
type AuthSnapshot struct {
	Tokens                 []TokenEntry
	Organizations          []OrganizationEntry
	Teams                  []TeamEntry
	Roles                  []RoleEntry
	MeasurementPermissions []MeasurementPermissionEntry
	TokenMemberships       []TokenMembershipEntry
	// Quarantined holds, per SQLite table name, the ids the last snapshot
	// restore refused.
	Quarantined map[string]map[int64]bool
	// AppliedIndex is the FSM's applied index the copy reflects.
	AppliedIndex uint64
}

// SQLite table names used as Quarantined keys; they match internal/auth.
const (
	authTableTokens                 = "api_tokens"
	authTableOrganizations          = "rbac_organizations"
	authTableTeams                  = "rbac_teams"
	authTableRoles                  = "rbac_roles"
	authTableMeasurementPermissions = "rbac_measurement_permissions"
	authTableMemberships            = "rbac_token_memberships"
)

// SetAuthReconciler installs fn, which a snapshot restore calls with the
// restored auth state and ReconcileAuthNow calls with the current one. fn
// runs with the auth callbacks held off and must not call into the FSM, the
// coordinator or Raft.
func (f *ClusterFSM) SetAuthReconciler(fn func(AuthSnapshot)) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.authReconciler = fn
}

// ReconcileAuthNow hands the reconciler a copy of the current auth state. It
// holds the auth callbacks off while the copy is written, so an apply that
// lands meanwhile writes its change after the copy, never before. Call it only
// once the FSM has caught up with the leader: at boot it holds the last local
// snapshot, older than what SQLite already has. Returns false when no
// reconciler is set.
func (f *ClusterFSM) ReconcileAuthNow() bool {
	f.authMatMu.Lock()
	defer f.authMatMu.Unlock()
	f.mu.RLock()
	fn := f.authReconciler
	var snap AuthSnapshot
	if fn != nil {
		snap = f.authSnapshotLocked()
	}
	seam := f.authReconcileCopied
	f.mu.RUnlock()
	if fn == nil {
		return false
	}
	snap.AppliedIndex = f.applyDone.Load()
	if seam != nil {
		seam()
	}
	fn(snap)
	return true
}

// authSnapshotLocked deep-copies the auth and RBAC maps. Caller holds f.mu.
func (f *ClusterFSM) authSnapshotLocked() AuthSnapshot {
	snap := AuthSnapshot{
		Tokens:                 make([]TokenEntry, 0, len(f.tokens)),
		Organizations:          make([]OrganizationEntry, 0, len(f.organizations)),
		Teams:                  make([]TeamEntry, 0, len(f.teams)),
		Roles:                  make([]RoleEntry, 0, len(f.roles)),
		MeasurementPermissions: make([]MeasurementPermissionEntry, 0, len(f.measurementPermissions)),
		TokenMemberships:       make([]TokenMembershipEntry, 0, len(f.tokenMemberships)),
		Quarantined:            make(map[string]map[int64]bool, len(f.authQuarantined)),
	}
	for _, e := range f.tokens {
		snap.Tokens = append(snap.Tokens, *e)
	}
	for _, e := range f.organizations {
		snap.Organizations = append(snap.Organizations, *e)
	}
	for _, e := range f.teams {
		snap.Teams = append(snap.Teams, *e)
	}
	for _, e := range f.roles {
		snap.Roles = append(snap.Roles, *e)
	}
	for _, e := range f.measurementPermissions {
		snap.MeasurementPermissions = append(snap.MeasurementPermissions, *e)
	}
	for _, e := range f.tokenMemberships {
		snap.TokenMemberships = append(snap.TokenMemberships, *e)
	}
	for table, ids := range f.authQuarantined {
		cp := make(map[int64]bool, len(ids))
		for id := range ids {
			cp[id] = true
		}
		snap.Quarantined[table] = cp
	}
	return snap
}

// quarantinedAuthIDs lists, per table, the snapshot entries Restore refused.
func quarantinedAuthIDs(snapshot *FSMSnapshot, tokens map[int64]*TokenEntry, orgs map[int64]*OrganizationEntry,
	teams map[int64]*TeamEntry, roles map[int64]*RoleEntry, perms map[int64]*MeasurementPermissionEntry,
	members map[int64]*TokenMembershipEntry) map[string]map[int64]bool {
	q := map[string]map[int64]bool{}
	add := func(table string, id int64) {
		if q[table] == nil {
			q[table] = map[int64]bool{}
		}
		q[table][id] = true
	}
	for id := range snapshot.Tokens {
		if _, ok := tokens[id]; !ok {
			add(authTableTokens, id)
		}
	}
	for id := range snapshot.Organizations {
		if _, ok := orgs[id]; !ok {
			add(authTableOrganizations, id)
		}
	}
	for id := range snapshot.Teams {
		if _, ok := teams[id]; !ok {
			add(authTableTeams, id)
		}
	}
	for id := range snapshot.Roles {
		if _, ok := roles[id]; !ok {
			add(authTableRoles, id)
		}
	}
	for id := range snapshot.MeasurementPermissions {
		if _, ok := perms[id]; !ok {
			add(authTableMeasurementPermissions, id)
		}
	}
	for id := range snapshot.TokenMemberships {
		if _, ok := members[id]; !ok {
			add(authTableMemberships, id)
		}
	}
	return q
}
