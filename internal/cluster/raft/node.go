package raft

import (
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/basekick-labs/arc/internal/cluster/security"
	"github.com/hashicorp/raft"
	raftboltdb "github.com/hashicorp/raft-boltdb/v2"
	"github.com/rs/zerolog"
)

// NodeConfig holds configuration for the Raft node.
type NodeConfig struct {
	// NodeID is the unique identifier for this node in the Raft cluster.
	NodeID string
	// DataDir is the directory where Raft data is stored.
	DataDir string
	// BindAddr is the address to bind the Raft transport to.
	BindAddr string
	// AdvertiseAddr is the address advertised to other nodes.
	AdvertiseAddr string
	// Bootstrap indicates if this node should bootstrap a new cluster.
	Bootstrap bool
	// Peers is the list of peer addresses for joining an existing cluster.
	Peers []string

	// Timeouts
	ElectionTimeout    time.Duration
	HeartbeatTimeout   time.Duration
	LeaderLeaseTimeout time.Duration
	CommitTimeout      time.Duration

	// Snapshots
	SnapshotInterval  time.Duration
	SnapshotThreshold uint64
	TrailingLogs      uint64

	// PreVoteDisabled turns off the Raft pre-vote round (#1272). Off by
	// default (pre-vote runs): a node that cannot hear the leader then keeps
	// its term instead of raising it on every election timeout and forcing
	// the leader to step down when it reaches it again.
	PreVoteDisabled bool

	Logger zerolog.Logger

	// TLSConfig for encrypted Raft transport (nil = plain TCP)
	TLSConfig *tls.Config
	// ListenFunc binds the Raft transport on BindAddr; nil means net.Listen
	// (tls.Listen with TLSConfig).
	// Production leaves it nil. Tests pass one that hands over a listener
	// already bound to BindAddr, so the port is held from reservation to
	// Start (#2071); BindAddr stays the address advertised by default.
	ListenFunc func(network, address string) (net.Listener, error)

	// SharedSecret authenticates the Raft transport connection via a mutual
	// HMAC handshake (GHSA-wwfh-qrfq-6f8g). Required whenever a Raft node is
	// built: the transport is fail-closed if this is empty. In production the
	// coordinator only reaches NewNode after main.go has already refused to
	// start clustering without cluster.shared_secret, so this is always set;
	// the empty-secret guard in Start() is belt-and-suspenders (and forces
	// tests to exercise the authenticated path).
	SharedSecret string
	// ClusterName is bound into the handshake HMAC for domain separation, so a
	// MAC minted for one cluster cannot authenticate to another.
	ClusterName string
}

// DefaultNodeConfig returns a NodeConfig with sensible defaults.
func DefaultNodeConfig() *NodeConfig {
	return &NodeConfig{
		ElectionTimeout:    1 * time.Second,
		HeartbeatTimeout:   500 * time.Millisecond,
		LeaderLeaseTimeout: 500 * time.Millisecond,
		CommitTimeout:      50 * time.Millisecond,
		SnapshotInterval:   5 * time.Minute,
		SnapshotThreshold:  10000,
		TrailingLogs:       10000,
	}
}

// Node wraps hashicorp/raft and provides a higher-level API.
type Node struct {
	cfg         *NodeConfig
	raft        *raft.Raft
	fsm         *ClusterFSM
	transport   *raft.NetworkTransport
	logStore    *raftboltdb.BoltStore
	stableStore *raftboltdb.BoltStore
	snapStore   raft.SnapshotStore

	mu      sync.RWMutex
	running bool
	// stopping is set for the window in which Stop has released mu to join
	// the Raft instance (#813). Start refuses to rebuild over the open
	// transport and stores while it is set; running stays true until the
	// join has completed so every accessor keeps answering from the live,
	// shutting-down instance.
	stopping bool

	logger zerolog.Logger
}

// NewNode creates a new Raft node.
func NewNode(cfg *NodeConfig, fsm *ClusterFSM) (*Node, error) {
	if cfg.NodeID == "" {
		return nil, fmt.Errorf("node ID is required")
	}
	if cfg.DataDir == "" {
		return nil, fmt.Errorf("data directory is required")
	}
	if cfg.BindAddr == "" {
		return nil, fmt.Errorf("bind address is required")
	}

	// Set defaults
	if cfg.ElectionTimeout == 0 {
		cfg.ElectionTimeout = 1 * time.Second
	}
	if cfg.HeartbeatTimeout == 0 {
		cfg.HeartbeatTimeout = 500 * time.Millisecond
	}
	if cfg.LeaderLeaseTimeout == 0 {
		cfg.LeaderLeaseTimeout = 500 * time.Millisecond
	}
	if cfg.CommitTimeout == 0 {
		cfg.CommitTimeout = 50 * time.Millisecond
	}
	if cfg.SnapshotThreshold == 0 {
		cfg.SnapshotThreshold = 10000
	}

	return &Node{
		cfg:    cfg,
		fsm:    fsm,
		logger: cfg.Logger.With().Str("component", "raft-node").Logger(),
	}, nil
}

// Start starts the Raft node.
func (n *Node) Start() error {
	n.mu.Lock()
	defer n.mu.Unlock()

	if n.running || n.stopping {
		return fmt.Errorf("raft node already running")
	}

	// Ensure data directory exists
	if err := os.MkdirAll(n.cfg.DataDir, 0700); err != nil {
		return fmt.Errorf("failed to create data directory: %w", err)
	}

	// Create Raft configuration
	raftConfig := raft.DefaultConfig()
	raftConfig.LocalID = raft.ServerID(n.cfg.NodeID)

	// Use zerolog adapter for raft's internal logging
	raftConfig.Logger = newZerologAdapter(n.logger, "raft")
	raftConfig.PreVoteDisabled = n.cfg.PreVoteDisabled

	// Only override non-zero values to preserve sensible defaults
	if n.cfg.ElectionTimeout > 0 {
		raftConfig.ElectionTimeout = n.cfg.ElectionTimeout
	}
	if n.cfg.HeartbeatTimeout > 0 {
		raftConfig.HeartbeatTimeout = n.cfg.HeartbeatTimeout
	}
	if n.cfg.LeaderLeaseTimeout > 0 {
		raftConfig.LeaderLeaseTimeout = n.cfg.LeaderLeaseTimeout
	}
	if n.cfg.CommitTimeout > 0 {
		raftConfig.CommitTimeout = n.cfg.CommitTimeout
	}
	if n.cfg.SnapshotInterval > 0 {
		raftConfig.SnapshotInterval = n.cfg.SnapshotInterval
	}
	if n.cfg.SnapshotThreshold > 0 {
		raftConfig.SnapshotThreshold = n.cfg.SnapshotThreshold
	}
	if n.cfg.TrailingLogs > 0 {
		raftConfig.TrailingLogs = n.cfg.TrailingLogs
	}

	// Create transport
	advertiseAddr := n.cfg.AdvertiseAddr
	if advertiseAddr == "" {
		advertiseAddr = n.cfg.BindAddr
	}

	addr, err := net.ResolveTCPAddr("tcp", advertiseAddr)
	if err != nil {
		return fmt.Errorf("failed to resolve advertise address: %w", err)
	}

	// SECURITY (GHSA-wwfh-qrfq-6f8g): the Raft transport MUST authenticate its
	// peers with the cluster shared secret. Fail closed rather than stand up an
	// unauthenticated consensus port on which any reachable peer could inject a
	// forged AppendEntries minting an admin token. This mirrors the coordinator
	// channels, which already fail closed on an empty secret (main.go). The
	// guard is keyed on the transport being built here — not a "clustering
	// enabled" flag NodeConfig cannot see — so every code path that constructs
	// a Raft node is covered.
	if n.cfg.SharedSecret == "" {
		return fmt.Errorf("raft transport requires a cluster shared secret (cluster.shared_secret) for peer authentication; refusing to start an unauthenticated Raft port")
	}

	// Both branches wrap the base stream layer in AuthenticatedStreamLayer so
	// the mutual HMAC handshake runs at connection establishment, over
	// plaintext and TLS alike.
	var baseStream raft.StreamLayer
	if n.cfg.TLSConfig != nil {
		stream, tlsErr := security.NewTLSStreamLayerWith(n.cfg.ListenFunc, n.cfg.BindAddr, addr, n.cfg.TLSConfig)
		if tlsErr != nil {
			return fmt.Errorf("failed to create TLS stream layer: %w", tlsErr)
		}
		baseStream = stream
	} else {
		stream, tcpErr := security.NewPlainTCPStreamLayerWith(n.cfg.ListenFunc, n.cfg.BindAddr, addr)
		if tcpErr != nil {
			return fmt.Errorf("failed to create TCP stream layer: %w", tcpErr)
		}
		baseStream = stream
	}
	authStream := security.NewAuthenticatedStreamLayer(baseStream, n.cfg.SharedSecret, n.cfg.ClusterName).
		WithLogger(n.logger.With().Str("subcomponent", "raft-auth").Logger())
	n.transport = raft.NewNetworkTransport(authStream, 3, 10*time.Second, os.Stderr)
	// Until NewRaft takes ownership of them, a failed Start must release the
	// transport (its listener and accept goroutines) and the stores it opened,
	// or the Raft port stays bound for the life of the process.
	// Stores left from an earlier Start/Stop were closed by Stop; forget them
	// so the cleanup below only closes what this call opened.
	n.logStore, n.stableStore = nil, nil
	raftCreated := false
	defer func() {
		if raftCreated {
			return
		}
		n.transport.Close()
		if n.logStore != nil {
			n.logStore.Close()
		}
		if n.stableStore != nil {
			n.stableStore.Close()
		}
	}()

	// Create log store
	logStorePath := filepath.Join(n.cfg.DataDir, "raft-log.db")
	logStore, err := raftboltdb.NewBoltStore(logStorePath)
	if err != nil {
		return fmt.Errorf("failed to create log store: %w", err)
	}
	n.logStore = logStore

	// Create stable store
	stableStorePath := filepath.Join(n.cfg.DataDir, "raft-stable.db")
	stableStore, err := raftboltdb.NewBoltStore(stableStorePath)
	if err != nil {
		return fmt.Errorf("failed to create stable store: %w", err)
	}
	n.stableStore = stableStore

	// Create snapshot store
	snapStore, err := raft.NewFileSnapshotStore(n.cfg.DataDir, 3, os.Stderr)
	if err != nil {
		return fmt.Errorf("failed to create snapshot store: %w", err)
	}
	n.snapStore = snapStore

	// Create Raft instance. Inside NewRaft, hashicorp/raft synchronously
	// calls fsm.Restore (if a snapshot exists) — path validation in
	// Restore logs+skips malicious entries and increments
	// rejectedPaths. Post-NewRaft, log replay runs on the runFSM
	// goroutine; ClusterFSM.Apply rejects malicious entries via the
	// same path-validation helper (the Apply error is silently
	// swallowed for replayed entries because req.future == nil, but
	// the entry doesn't land in f.files and the counter still
	// increments — see GHSA-f85q-mvg8-qf37 design notes on
	// rejectManifestPath).
	ra, err := raft.NewRaft(raftConfig, n.fsm, logStore, stableStore, snapStore, n.transport)
	if err != nil {
		return fmt.Errorf("failed to create raft instance: %w", err)
	}
	raftCreated = true
	if count := n.fsm.RejectedPathsCount(); count > 0 {
		// Only fires for snapshot Restore rejections (synchronous
		// inside NewRaft). Log-replay rejections happen on runFSM
		// post-NewRaft and surface via the per-entry Error log lines
		// emitted by rejectManifestPath. Operators alerting on
		// rejectedPaths metric scrape will see both.
		n.logger.Error().
			Int64("count", count).
			Msg("manifest path validation refused entries during snapshot restore — see per-entry Error logs tagged 'manifest path validation failed' for the offending paths. Sources: pre-validation Arc version, OR prior compromise. Audit and verify they are not present in active queries.")
	}
	n.raft = ra

	// Bootstrap if requested and no existing state
	if n.cfg.Bootstrap {
		hasState, err := raft.HasExistingState(logStore, stableStore, snapStore)
		if err != nil {
			return fmt.Errorf("failed to check existing state: %w", err)
		}

		if !hasState {
			configuration := raft.Configuration{
				Servers: []raft.Server{
					{
						ID:      raft.ServerID(n.cfg.NodeID),
						Address: raft.ServerAddress(advertiseAddr),
					},
				},
			}

			future := ra.BootstrapCluster(configuration)
			if err := future.Error(); err != nil {
				return fmt.Errorf("failed to bootstrap cluster: %w", err)
			}

			n.logger.Info().
				Str("node_id", n.cfg.NodeID).
				Str("address", advertiseAddr).
				Msg("Bootstrapped new Raft cluster")
		}
	}

	n.running = true

	n.logger.Info().
		Str("node_id", n.cfg.NodeID).
		Str("bind_addr", n.cfg.BindAddr).
		Bool("bootstrap", n.cfg.Bootstrap).
		Msg("Raft node started")

	return nil
}

// Stop stops the Raft node.
func (n *Node) Stop() error {
	n.mu.Lock()
	if !n.running || n.stopping {
		n.mu.Unlock()
		return nil
	}
	n.stopping = true
	ra := n.raft
	n.mu.Unlock()

	// Shut Raft down WITHOUT holding mu (#813). Shutdown().Error() joins the
	// Raft goroutines, including the one applying entries to the FSM; an FSM
	// callback (or anything else on those goroutines) that reads this node
	// through an accessor takes mu, so holding it here deadlocked shutdown.
	// The fields stay set: hashicorp flips the state to Shutdown before
	// returning the future, so IsLeader/State answer from that state, Apply
	// and Barrier fail with ErrRaftShutdown (or ErrLeadershipLost for an
	// entry the leader loop had already accepted), configuration changes
	// fail with ErrRaftShutdown, and configuration reads still answer from
	// the in-memory configuration while the join is in progress.
	if err := ra.Shutdown().Error(); err != nil {
		n.logger.Error().Err(err).Msg("Error shutting down Raft")
	}

	n.mu.Lock()
	defer n.mu.Unlock()

	// Close stores
	if n.logStore != nil {
		n.logStore.Close()
	}
	if n.stableStore != nil {
		n.stableStore.Close()
	}
	if n.transport != nil {
		n.transport.Close()
	}

	n.running = false
	n.stopping = false

	n.logger.Info().Msg("Raft node stopped")
	return nil
}

// IsLeader returns true if this node is the Raft leader.
func (n *Node) IsLeader() bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.raft == nil {
		return false
	}
	return n.raft.State() == raft.Leader
}

// LeaderAddr returns the address of the current leader.
func (n *Node) LeaderAddr() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.raft == nil {
		return ""
	}
	addr, _ := n.raft.LeaderWithID()
	return string(addr)
}

// LeaderID returns the ID of the current leader.
func (n *Node) LeaderID() string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.raft == nil {
		return ""
	}
	_, id := n.raft.LeaderWithID()
	return string(id)
}

// LastContact returns when this node last heard from the Raft leader, as a
// follower. Zero before the first contact. A leader does not update it; ask
// IsLeader first.
func (n *Node) LastContact() time.Time {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.raft == nil {
		return time.Time{}
	}
	return n.raft.LastContact()
}

// VoterCount returns how many voters this node's locally known Raft
// configuration holds; 0 when it cannot be read.
func (n *Node) VoterCount() int {
	n.mu.RLock()
	ra := n.raft
	n.mu.RUnlock()
	if ra == nil {
		return 0
	}
	future := ra.GetConfiguration()
	if err := future.Error(); err != nil {
		return 0
	}
	voters := 0
	for _, srv := range future.Configuration().Servers {
		if srv.Suffrage == raft.Voter {
			voters++
		}
	}
	return voters
}

// ElectionTimeout is the configured election timeout.
func (n *Node) ElectionTimeout() time.Duration {
	return n.cfg.ElectionTimeout
}

// State returns the current Raft state.
func (n *Node) State() raft.RaftState {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.raft == nil {
		return raft.Shutdown
	}
	return n.raft.State()
}

// Apply applies a command to the Raft cluster.
// This can only be called on the leader.
func (n *Node) Apply(cmd *Command, timeout time.Duration) error {
	_, err := n.ApplyIndex(cmd, timeout)
	return err
}

// ApplyIndex is Apply, also returning the command's log index. The index is
// set whenever the command committed, including when the FSM refused it.
func (n *Node) ApplyIndex(cmd *Command, timeout time.Duration) (uint64, error) {
	n.mu.RLock()
	ra := n.raft
	n.mu.RUnlock()

	if ra == nil {
		return 0, fmt.Errorf("raft not initialized")
	}

	data, err := json.Marshal(cmd)
	if err != nil {
		return 0, fmt.Errorf("failed to marshal command: %w", err)
	}

	future := ra.Apply(data, timeout)
	if err := future.Error(); err != nil {
		return 0, fmt.Errorf("failed to apply command: %w", err)
	}

	// Check for application error
	if resp := future.Response(); resp != nil {
		if err, ok := resp.(error); ok {
			return future.Index(), &commandRefused{err}
		}
	}

	return future.Index(), nil
}

// ErrCommandRefused matches (errors.Is) an error the FSM returned for a
// committed command: the cluster state refused it, as opposed to Raft failing
// to commit it (not leader, leadership lost, timeout). Retrying the same
// command against the same state fails the same way (#1267).
var ErrCommandRefused = errors.New("command refused by the cluster state")

// commandRefused keeps the FSM's message as is and adds ErrCommandRefused.
type commandRefused struct{ err error }

func (e *commandRefused) Error() string        { return e.err.Error() }
func (e *commandRefused) Unwrap() error        { return e.err }
func (e *commandRefused) Is(target error) bool { return target == ErrCommandRefused }

// AddVoter adds a voting member to the cluster.
func (n *Node) AddVoter(nodeID, addr string, timeout time.Duration) error {
	n.mu.RLock()
	ra := n.raft
	n.mu.RUnlock()

	if ra == nil {
		return fmt.Errorf("raft not initialized")
	}

	future := ra.AddVoter(raft.ServerID(nodeID), raft.ServerAddress(addr), 0, timeout)
	return future.Error()
}

// AddNonvoter adds a non-voting member to the cluster. It replicates the log
// and serves reads, but never campaigns and cannot be elected.
//
// NOTE, and this is why DemoteVoter exists below: AddNonvoter on a server that
// is ALREADY a voter does not demote it. hashicorp/raft's nextConfiguration
// only updates the address in that case and leaves Suffrage untouched. Adding
// an existing voter as a non-voter is therefore a silent no-op on suffrage.
func (n *Node) AddNonvoter(nodeID, addr string, timeout time.Duration) error {
	n.mu.RLock()
	ra := n.raft
	n.mu.RUnlock()

	if ra == nil {
		return fmt.Errorf("raft not initialized")
	}

	future := ra.AddNonvoter(raft.ServerID(nodeID), raft.ServerAddress(addr), 0, timeout)
	return future.Error()
}

// ErrCannotDemoteSelf is returned when a demotion would target this node.
//
// raft.DefaultConfig() sets ShutdownOnRemove, and a demotion to non-voter
// trips the same stepDown path as a removal, so a leader that demotes itself
// shuts its own Raft instance down. Arc's wrapper would keep running=true and
// n.raft non-nil, so IsLeader() would quietly return false, Apply would return
// ErrRaftShutdown, and Start() would refuse to rebuild: a silent zombie that
// only a process restart fixes.
//
// The guard is here rather than in the caller because the consequence is
// unrecoverable and a convention in the caller erodes.
var ErrCannotDemoteSelf = errors.New("refusing to demote this node: a leader that demotes itself shuts down its own Raft instance")

// DemoteVoter turns a voting member into a non-voter. Unlike AddNonvoter this
// actually changes Suffrage.
func (n *Node) DemoteVoter(nodeID string, timeout time.Duration) error {
	n.mu.RLock()
	ra := n.raft
	localID := n.cfg.NodeID
	n.mu.RUnlock()

	if ra == nil {
		return fmt.Errorf("raft not initialized")
	}
	if nodeID == localID {
		return ErrCannotDemoteSelf
	}

	future := ra.DemoteVoter(raft.ServerID(nodeID), 0, timeout)
	return future.Error()
}

// LeadershipTransferToServer hands leadership to a named server.
//
// The target MUST be a current Voter in the latest configuration, not merely a
// node whose role would vote: hashicorp/raft's timeoutNow sets the target to
// Candidate without checking its suffrage, so transferring to a non-voter
// makes it campaign with no vote and leaves the cluster leaderless until some
// real voter's election timeout fires. Callers pick from GetConfiguration.
func (n *Node) LeadershipTransferToServer(nodeID, addr string) error {
	n.mu.RLock()
	ra := n.raft
	n.mu.RUnlock()

	if ra == nil {
		return fmt.Errorf("raft not initialized")
	}

	future := ra.LeadershipTransferToServer(raft.ServerID(nodeID), raft.ServerAddress(addr))
	return future.Error()
}

// RemoveServer removes a member from the cluster.
func (n *Node) RemoveServer(nodeID string, timeout time.Duration) error {
	n.mu.RLock()
	ra := n.raft
	n.mu.RUnlock()

	if ra == nil {
		return fmt.Errorf("raft not initialized")
	}

	future := ra.RemoveServer(raft.ServerID(nodeID), 0, timeout)
	return future.Error()
}

// GetConfiguration returns the current Raft configuration.
func (n *Node) GetConfiguration() (raft.Configuration, error) {
	n.mu.RLock()
	ra := n.raft
	n.mu.RUnlock()

	if ra == nil {
		return raft.Configuration{}, fmt.Errorf("raft not initialized")
	}

	future := ra.GetConfiguration()
	if err := future.Error(); err != nil {
		return raft.Configuration{}, err
	}
	return future.Configuration(), nil
}

// Stats returns Raft statistics.
func (n *Node) Stats() map[string]string {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.raft == nil {
		return nil
	}
	return n.raft.Stats()
}

// FSM returns the FSM.
func (n *Node) FSM() *ClusterFSM {
	return n.fsm
}

// AppliedIndex is the last log index handed to the FSM (hashicorp/raft's
// definition: dispatched, not necessarily finished). LastIndex is the last
// index in the local log, CommitIndex the last index known committed on this
// node (min of the leader's commit index and the local log). Diagnostics
// only: a follower whose log is behind cannot tell from these alone how far
// behind the leader it is.
func (n *Node) AppliedIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.raft == nil {
		return 0
	}
	return n.raft.AppliedIndex()
}

// CommitIndex reports the last index this node knows to be committed.
func (n *Node) CommitIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.raft == nil {
		return 0
	}
	return n.raft.CommitIndex()
}

// LastIndex reports the last index in the local log.
func (n *Node) LastIndex() uint64 {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.raft == nil {
		return 0
	}
	return n.raft.LastIndex()
}

// WaitForLeader blocks until a leader is elected or timeout.
func (n *Node) WaitForLeader(timeout time.Duration) error {
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()

	timer := time.NewTimer(timeout)
	defer timer.Stop()

	for {
		select {
		case <-ticker.C:
			if n.LeaderAddr() != "" {
				return nil
			}
		case <-timer.C:
			return fmt.Errorf("timeout waiting for leader")
		}
	}
}

// Barrier issues a Raft barrier and waits for every log entry already
// committed before the call to be applied to the local FSM. After Barrier
// returns without error, a GetAllFiles() read on the FSM reflects every
// file that was committed before Barrier was invoked — i.e. the caller
// gets "read your writes up to now" semantics against the cluster state.
//
// This is the synchronization point the Phase 3 catch-up walker uses on
// startup: after the node joins (or after a restart), we wait for any
// backlog of log entries to apply before walking the manifest, so catch-up
// doesn't run against a stale view of the cluster's files.
//
// Leader only. hashicorp/raft answers a follower's Barrier with ErrNotLeader
// immediately, without waiting for anything; followers use the forwarded
// CommandBarrier instead (Coordinator.waitForManifestSync, #799).
func (n *Node) Barrier(timeout time.Duration) error {
	// Copy n.raft under the lock like every other accessor, then block on the
	// future outside it. This read used to be unsynchronised, which raced
	// Stop(); harmless while nothing called it on a hot path, but the voter
	// reconcile does.
	n.mu.RLock()
	ra := n.raft
	n.mu.RUnlock()

	if ra == nil {
		return fmt.Errorf("raft not started")
	}
	return ra.Barrier(timeout).Error()
}

// AddNode adds a node to the cluster state via Raft.
func (n *Node) AddNode(node *NodeInfo, timeout time.Duration) error {
	payload, err := json.Marshal(AddNodePayload{Node: *node})
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	cmd := &Command{
		Type:    CommandAddNode,
		Payload: payload,
	}

	return n.Apply(cmd, timeout)
}

// RemoveNode removes a node from the cluster state via Raft.
func (n *Node) RemoveNode(nodeID string, timeout time.Duration) error {
	return n.RemoveNodeWithReason(nodeID, "", time.Time{}, timeout)
}

// RemoveNodeWithReason removes a node, saying why (see RemoveNodePayload).
func (n *Node) RemoveNodeWithReason(nodeID, reason string, at time.Time, timeout time.Duration) error {
	payload, err := json.Marshal(RemoveNodePayload{NodeID: nodeID, Reason: reason, At: at})
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	cmd := &Command{
		Type:    CommandRemoveNode,
		Payload: payload,
	}

	return n.Apply(cmd, timeout)
}

// UpdateNodeState updates a node's state via Raft.
func (n *Node) UpdateNodeState(nodeID, newState string, timeout time.Duration) error {
	payload, err := json.Marshal(UpdateNodeStatePayload{NodeID: nodeID, NewState: newState})
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	cmd := &Command{
		Type:    CommandUpdateNodeState,
		Payload: payload,
	}

	return n.Apply(cmd, timeout)
}

// PromoteWriter promotes a writer node to primary via Raft consensus.
func (n *Node) PromoteWriter(nodeID, oldPrimaryID string, timeout time.Duration) error {
	payload, err := json.Marshal(PromoteWriterPayload{NodeID: nodeID, OldPrimaryID: oldPrimaryID})
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	cmd := &Command{
		Type:    CommandPromoteWriter,
		Payload: payload,
	}

	return n.Apply(cmd, timeout)
}

// DemoteWriter demotes a writer node to standby via Raft consensus.
func (n *Node) DemoteWriter(nodeID string, timeout time.Duration) error {
	payload, err := json.Marshal(DemoteWriterPayload{NodeID: nodeID})
	if err != nil {
		return fmt.Errorf("failed to marshal payload: %w", err)
	}

	cmd := &Command{
		Type:    CommandDemoteWriter,
		Payload: payload,
	}

	return n.Apply(cmd, timeout)
}

// RegisterFile appends a file to the cluster-wide manifest via Raft.
// Called by writers after flushing a new Parquet file, and by compactors
// after producing a compacted output. The Raft log index becomes the LSN.
func (n *Node) RegisterFile(file FileEntry, timeout time.Duration) error {
	payload, err := json.Marshal(RegisterFilePayload{File: file})
	if err != nil {
		return fmt.Errorf("failed to marshal register file payload: %w", err)
	}

	cmd := &Command{
		Type:    CommandRegisterFile,
		Payload: payload,
	}

	return n.Apply(cmd, timeout)
}

// DeleteFile removes a file from the cluster-wide manifest via Raft.
// Called by retention policies and post-compaction cleanup.
func (n *Node) DeleteFile(path, reason string, timeout time.Duration) error {
	payload, err := json.Marshal(DeleteFilePayload{Path: path, Reason: reason})
	if err != nil {
		return fmt.Errorf("failed to marshal delete file payload: %w", err)
	}

	cmd := &Command{
		Type:    CommandDeleteFile,
		Payload: payload,
	}

	return n.Apply(cmd, timeout)
}

// AssignCompactor designates a node as the active compactor via Raft consensus.
// Used by the CompactorFailoverManager for automatic failover.
func (n *Node) AssignCompactor(nodeID, oldCompactorID string, timeout time.Duration) error {
	payload, err := json.Marshal(AssignCompactorPayload{NodeID: nodeID, OldCompactorID: oldCompactorID})
	if err != nil {
		return fmt.Errorf("failed to marshal assign compactor payload: %w", err)
	}

	cmd := &Command{
		Type:    CommandAssignCompactor,
		Payload: payload,
	}

	return n.Apply(cmd, timeout)
}

// SetCompactionPause proposes a pause, refresh or resume of the cluster-wide
// compaction pause (#1087). Leader only; followers forward the same command
// (Coordinator.PauseCompaction builds it with CompactionPauseCommand).
func (n *Node) SetCompactionPause(p SetCompactionPausePayload, timeout time.Duration) error {
	cmd, err := CompactionPauseCommand(p)
	if err != nil {
		return err
	}
	return n.Apply(cmd, timeout)
}

// AckCompactionPause proposes this node's ack for a pause generation (#1087).
func (n *Node) AckCompactionPause(p AckCompactionPausePayload, timeout time.Duration) error {
	cmd, err := CompactionPauseAckCommand(p)
	if err != nil {
		return err
	}
	return n.Apply(cmd, timeout)
}

// CompactionPauseCommand builds the CommandSetCompactionPause entry, so the
// leader-side Apply and the follower-side forward send the same bytes.
func CompactionPauseCommand(p SetCompactionPausePayload) (*Command, error) {
	payload, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal compaction pause payload: %w", err)
	}
	return &Command{Type: CommandSetCompactionPause, Payload: payload}, nil
}

// CompactionPauseAckCommand builds the CommandAckCompactionPause entry.
func CompactionPauseAckCommand(p AckCompactionPausePayload) (*Command, error) {
	payload, err := json.Marshal(p)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal compaction pause ack payload: %w", err)
	}
	return &Command{Type: CommandAckCompactionPause, Payload: payload}, nil
}

// BatchFileOps applies a batch of RegisterFile and DeleteFile operations as a
// single Raft log entry. Reduces compaction manifest apply from O(N) to 1.
func (n *Node) BatchFileOps(ops []BatchFileOp, timeout time.Duration) error {
	payload, err := json.Marshal(BatchFileOpsPayload{Ops: ops})
	if err != nil {
		return fmt.Errorf("failed to marshal batch file ops payload: %w", err)
	}

	return n.Apply(&Command{Type: CommandBatchFileOps, Payload: payload}, timeout)
}

// UpdateFile updates an existing file's metadata in the cluster manifest.
// Called after partial rewrites that change size/checksum but keep the same path.
func (n *Node) UpdateFile(file FileEntry, timeout time.Duration) error {
	payload, err := json.Marshal(UpdateFilePayload{File: file})
	if err != nil {
		return fmt.Errorf("failed to marshal update file payload: %w", err)
	}
	return n.Apply(&Command{Type: CommandUpdateFile, Payload: payload}, timeout)
}

// LeaderCh returns a channel that signals leadership changes.
// True means this node became leader, false means it lost leadership.
func (n *Node) LeaderCh() <-chan bool {
	n.mu.RLock()
	defer n.mu.RUnlock()
	if n.raft == nil {
		ch := make(chan bool)
		return ch
	}
	return n.raft.LeaderCh()
}

// ConfigurationServerIDs returns the server IDs in this node's current,
// locally-known Raft configuration. A joiner has not necessarily received
// the latest membership entry the leader committed (a config change commits
// on a quorum that may exclude this node), so callers coordinating
// membership-dependent actions — a test stopping the leader, an operator
// draining a node — must check every node's own view, not the leader's.
func (n *Node) ConfigurationServerIDs() ([]string, error) {
	n.mu.RLock()
	ra := n.raft
	n.mu.RUnlock()

	if ra == nil {
		return nil, fmt.Errorf("raft not initialized")
	}

	future := ra.GetConfiguration()
	if err := future.Error(); err != nil {
		return nil, err
	}
	servers := future.Configuration().Servers
	ids := make([]string, 0, len(servers))
	for _, s := range servers {
		ids = append(ids, string(s.ID))
	}
	return ids, nil
}

// HeartbeatFailures registers fn for the leader's heartbeat observations:
// failed (with the peer's last contact) and resumed (#1852). fn runs on its
// own goroutine; it must not block for long. A nil Raft registers nothing
// and returns a no-op stop.
// A peer added or removed from the configuration is reported as resumed: a
// record of its failures from before does not apply to it.
func (n *Node) HeartbeatFailures(fn func(peer string, failed bool, lastContact time.Time)) (stop func()) {
	n.mu.RLock()
	r := n.raft
	n.mu.RUnlock()
	if r == nil {
		return func() {}
	}
	ch := make(chan raft.Observation, 64)
	obs := raft.NewObserver(ch, false, func(o *raft.Observation) bool {
		switch o.Data.(type) {
		case raft.FailedHeartbeatObservation, raft.ResumedHeartbeatObservation, raft.PeerObservation:
			return true
		}
		return false
	})
	r.RegisterObserver(obs)
	done := make(chan struct{})
	go func() {
		for {
			select {
			case <-done:
				return
			case o := <-ch:
				switch d := o.Data.(type) {
				case raft.FailedHeartbeatObservation:
					fn(string(d.PeerID), true, d.LastContact)
				case raft.ResumedHeartbeatObservation:
					fn(string(d.PeerID), false, time.Time{})
				case raft.PeerObservation:
					fn(string(d.Peer.ID), false, time.Time{})
				}
			}
		}
	}()
	return func() {
		r.DeregisterObserver(obs)
		close(done)
	}
}
