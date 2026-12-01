package cluster

// Phase 4 leader forwarding: when a non-leader node needs to apply a Raft
// command (RegisterFile, DeleteFile), it forwards the command over the
// existing peer-protocol TCP connection to the current Raft leader, which
// applies it locally and returns success/error.
//
// This file holds the client-side (forwardApplyToLeader, called from any
// non-leader coordinator method that needs to write to Raft) and the
// server-side (handleForwardApply, dispatched from handlePeerConnection).
// Both sides use security.ComputeForwardHMAC / security.ValidateForwardHMAC
// which bind the command payload into the signed material, preventing
// on-wire command swapping even without TLS.
//
// Background and rationale: Phase 1 introduced the manifest with a
// silent-skip on non-leader writers (coordinator.go's RegisterFileInManifest
// would return nil rather than error if the writer wasn't currently the
// leader). That's a latent data-loss bug — the writer's flush succeeds,
// the file lands in storage, but no Raft entry is appended and no peer
// learns about it. Phase 4 surfaced the same bug from a different angle
// because the compactor is typically NOT the Raft leader, so its
// CompactionBridge would always silently skip and the watcher would
// retry forever.
//
// The fix is leader forwarding — uniform across all callers. Both
// RegisterFileInManifest and DeleteFileFromManifest now call
// forwardApplyToLeader on non-leader nodes instead of silently dropping
// the command. The CompactionBridge uses these methods unchanged, so the
// fix is transparent to it.

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"syscall"
	"time"

	"github.com/basekick-labs/arc/internal/cluster/protocol"
	clusterraft "github.com/basekick-labs/arc/internal/cluster/raft"
	"github.com/basekick-labs/arc/internal/cluster/security"
)

// ErrNoLeaderKnown is returned by forwardApplyToLeader when the local
// Raft node hasn't observed a leader yet (e.g. during election or right
// after startup before the first heartbeat). Callers should treat this
// as a transient retry condition.
var ErrNoLeaderKnown = errors.New("forward apply: no leader currently known")

// ErrLeaderUnreachable is returned when the leader's ID is known but the
// registry doesn't have a coordinator address for it (e.g. the leader
// just left the registry mid-flight). Caller should retry.
var ErrLeaderUnreachable = errors.New("forward apply: leader address not in registry")

// ErrForwardRejected is matched (errors.Is) by a leader's explicit rejection
// of a forwarded command. The concrete error is a *ForwardRejectedError,
// whose Code tells whether the rejection is definitive (auth, unknown node,
// command type not allowed) or a Raft apply failure that a retry against the
// current leader may clear.
var ErrForwardRejected = errors.New("forward apply")

// ForwardRejectedError is a leader's error ack to a forwarded command.
type ForwardRejectedError struct {
	Code    protocol.ForwardApplyCode
	Message string
}

func (e *ForwardRejectedError) Error() string {
	return fmt.Sprintf("forward apply: leader rejected (code=%s): %s", e.Code, e.Message)
}

// Is lets errors.Is(err, ErrForwardRejected) match.
func (e *ForwardRejectedError) Is(target error) bool { return target == ErrForwardRejected }

// forwardApplyTimeout is the default timeout for individual manifest
// apply/forwarding operations when the caller does not provide a shorter
// deadline; it does not bound the total end-to-end apply duration.
const forwardApplyTimeout = 5 * time.Second

// forwardApplyToLeader serializes a Raft Command and ships it to the
// current Raft leader for application. Returns nil if the leader applied
// successfully, or an error wrapping the protocol-level rejection.
//
// This is the universal "I'm not the leader, please apply this for me"
// path. Callers should already have checked IsLeader() and decided to
// forward; this function does NOT re-check leadership locally because
// that would create a TOCTOU window between the check and the dial.
//
// Special errors:
//   - ErrNoLeaderKnown: no leader observed yet, retry
//   - ErrLeaderUnreachable: leader ID known but not in registry, retry
//   - any other error: protocol-level rejection (auth, apply failed, etc.)
func (c *Coordinator) forwardApplyToLeader(ctx context.Context, cmd *clusterraft.Command) error {
	_, err := c.forwardApplyToLeaderIndex(ctx, cmd, false)
	return err
}

// forwardApplyToLeaderIndex is forwardApplyToLeader, also returning the
// command's log index when wantIndex is set and the leader reported it (zero
// otherwise). A caller that must read its own write waits for that index to
// apply here (waitAppliedHere): the leader acks once the command applied on
// the leader, not here (#1324).
func (c *Coordinator) forwardApplyToLeaderIndex(ctx context.Context, cmd *clusterraft.Command, wantIndex bool) (uint64, error) {
	if c.raftNode == nil {
		return 0, fmt.Errorf("forward apply: raft not initialized")
	}
	if c.cfg.SharedSecret == "" {
		// Forward apply requires authenticated transport. The startup
		// validation already enforces shared_secret when ReplicationEnabled
		// is true, but we double-check defensively.
		return 0, fmt.Errorf("forward apply: shared_secret not configured")
	}

	// Resolve the current leader. LeaderID returns empty when no leader
	// is currently known (no recent heartbeat / mid-election).
	leaderID := c.raftNode.LeaderID()
	if leaderID == "" {
		return 0, ErrNoLeaderKnown
	}
	if leaderID == c.localNode.ID {
		// We thought we weren't the leader but we are — caller's IsLeader
		// check raced with a recent election. Apply locally instead of
		// dialing ourselves. This is the safe fallback.
		return c.raftNode.ApplyIndex(cmd, manifestApplyTimeout(ctx))
	}

	leaderAddr := c.leaderCoordinatorAddress(leaderID)
	if leaderAddr == "" {
		return 0, fmt.Errorf("%w: leader_id=%s", ErrLeaderUnreachable, leaderID)
	}

	// Marshal the command exactly as Node.Apply would. Embedding the raw
	// JSON in the request lets the leader call Node.Apply unchanged on
	// the receiving side — no double-marshaling, no Command struct
	// duplication.
	cmdJSON, err := json.Marshal(cmd)
	if err != nil {
		return 0, fmt.Errorf("forward apply: marshal command: %w", err)
	}

	// Build the HMAC-authenticated request. The HMAC covers the command
	// payload (via SHA-256 digest) so an on-wire attacker cannot swap
	// the command body while keeping the same MAC. This uses
	// ComputeForwardHMAC which binds {nonce, nodeID, clusterName,
	// sha256(cmdJSON), timestamp} into the signed material.
	nonce, err := security.GenerateNonce()
	if err != nil {
		return 0, fmt.Errorf("forward apply: generate nonce: %w", err)
	}
	ts := time.Now().Unix()
	mac := security.ComputeForwardHMAC(c.cfg.SharedSecret, nonce, c.localNode.ID, c.cfg.ClusterName, cmdJSON, ts)

	req := &protocol.ForwardApplyRequest{
		CommandJSON: cmdJSON,
		NodeID:      c.localNode.ID,
		Nonce:       nonce,
		Timestamp:   ts,
		HMAC:        mac,
		WantIndex:   wantIndex,
	}

	// Acquire or reuse a cached TCP connection to the leader. The
	// connection is kept alive across forwarded commands to amortize
	// dial + TLS handshake costs on the flush hot path. On any
	// send/receive error, the connection is closed and the next call
	// dials fresh (lazy reconnect).
	// forwardMu is taken BEFORE the connection is acquired, not after. The
	// idle check in getOrDialLeader closes the cached connection, and that is
	// only safe while no other forwarder can be using it — this lock is what
	// guarantees that, since it already serialises every round trip. Dialling
	// under it costs nothing that the round trip did not already cost.
	c.forwardMu.Lock()
	defer c.forwardMu.Unlock()

	conn, reused, err := c.getOrDialLeader(ctx, leaderID, leaderAddr)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, fmt.Errorf("forward apply: %w", errors.Join(err, ctxErr))
		}
		return 0, fmt.Errorf("forward apply: %w", err)
	}

	ack, err := c.forwardApplyRoundTrip(ctx, conn, req)
	if err != nil && reused && errors.Is(err, errForwardSendFailed) && ctx.Err() == nil {
		// A send that failed on a connection we did not just dial. A send
		// failure is the ONE failure a retry is safe for: the codec writes the
		// payload last, so it returns nil only once the whole frame reached
		// the socket, and anything short of that leaves the leader unable to
		// parse a command, let alone apply one. A receive failure is never
		// retried — the leader may have applied it and only the ack was lost.
		//
		// The same signed request is replayed deliberately. If the first send
		// did reach the leader after all, its nonce cache refuses the
		// duplicate and this call fails, which is the right answer; a fresh
		// nonce would apply the command twice.
		//
		// The ctx guard also keeps Stop honest: Stop cancels the shared
		// context before it closes this connection, so a retry can never
		// redial a leader the shutdown has just disconnected from.
		//
		// The round trip already closed the dead connection, so this dials a
		// fresh one rather than closing again. Closing the cache is only ever
		// safe because forwardMu is held: it closes whatever is cached now,
		// not the connection that failed, so without the lock this could drop
		// a connection another forwarder had just established.
		//
		// Cost of the retry: a caller with no deadline of its own gives the
		// second attempt a fresh dial plus a full round trip, so the worst
		// case for such a caller is roughly double. Callers that pass a
		// deadline keep it, since the round trip clamps to it.
		fresh, _, dialErr := c.getOrDialLeader(ctx, leaderID, leaderAddr)
		if dialErr != nil {
			return 0, fmt.Errorf("%w (redial after a failed send also failed: %v)", err, dialErr)
		}
		ack, err = c.forwardApplyRoundTrip(ctx, fresh, req)
		c.logger.Debug().
			Str("leader_id", leaderID).
			Bool("succeeded", err == nil).
			Msg("ForwardApply: the cached leader connection was dead; retried once on a fresh one")
	}
	if err != nil {
		return 0, err
	}

	if ack.Status != "ok" {
		// Protocol-level rejection — connection is still valid, don't close.
		// Map ForwardCodeNotLeader to ErrNoLeaderKnown so callers
		// (CompactionBridge's isTransientLeaderError) recognize it as a
		// transient retry condition during normal leadership transitions.
		if ack.Code == protocol.ForwardCodeNotLeader {
			return 0, fmt.Errorf("forward apply: %w", ErrNoLeaderKnown)
		}
		return 0, &ForwardRejectedError{Code: ack.Code, Message: ack.Error}
	}
	return ack.Index, nil
}

// checkForwardAck verifies a forward-apply ack against the nonce this node
// put in the corresponding request.
//
// Pure apart from reading c.cfg, so the auth decision is unit-testable without
// a leader, a connection, or Raft.
func (c *Coordinator) checkForwardAck(ack *protocol.ForwardApplyAck, reqNonce string) error {
	return c.checkForwardAckIndex(ack, reqNonce, false)
}

// checkForwardAckIndex is checkForwardAck for a request that may have asked
// for the log index: a success ack to it signs the index too.
func (c *Coordinator) checkForwardAckIndex(ack *protocol.ForwardApplyAck, reqNonce string, wantIndex bool) error {
	if c.cfg.SharedSecret == "" {
		return nil
	}
	return security.ValidateForwardAckHMAC(
		c.cfg.SharedSecret, reqNonce, ack.AuthTimestamp,
		security.ForwardAckAuthFields{
			Status:    ack.Status,
			Code:      string(ack.Code),
			Error:     ack.Error,
			Index:     ack.Index,
			SignIndex: wantIndex && ack.Status == "ok",
		},
		ack.AuthHMAC, security.HMACTimestampTolerance,
	)
}

// signForwardAck signs an ack over the request's nonce, in place.
func (c *Coordinator) signForwardAck(ack *protocol.ForwardApplyAck, reqNonce string) {
	c.signForwardAckIndex(ack, reqNonce, false)
}

// signForwardAckIndex is signForwardAck for a request that may have asked for
// the log index: a success ack to it signs the index too.
func (c *Coordinator) signForwardAckIndex(ack *protocol.ForwardApplyAck, reqNonce string, wantIndex bool) {
	if c.cfg.SharedSecret == "" {
		return
	}
	ack.AuthTimestamp = time.Now().Unix()
	ack.AuthHMAC = security.ComputeForwardAckHMAC(
		c.cfg.SharedSecret, reqNonce, ack.AuthTimestamp,
		security.ForwardAckAuthFields{
			Status:    ack.Status,
			Code:      string(ack.Code),
			Error:     ack.Error,
			Index:     ack.Index,
			SignIndex: wantIndex && ack.Status == "ok",
		},
	)
}

// forwardConnIdleTimeout is how long the LEADER keeps a forwarded-apply
// connection open with no message on it (see handleForwardApplyLoop). After
// that it closes the connection, and a client that still has it cached
// discovers this only by writing into a dead socket.
const forwardConnIdleTimeout = 30 * time.Second

// forwardConnIdleRefresh is when the CLIENT stops trusting its cached
// connection. It sits comfortably below the leader's timeout, so the common
// case — a cluster that forwards nothing for a while and then forwards one
// command — never races the close at all. This is the fix for #851; the retry
// in forwardApplyToLeader is a narrow belt, not the mechanism. A leader's
// graceful close leaves the socket writable until the reset arrives, so most
// of the time the failure it produces surfaces on the read, which is never
// retried. The margin below the leader's timeout also has to exceed one round
// trip, which manifestApplyTimeout caps at two five-second halves.
const forwardConnIdleRefresh = 20 * time.Second

// errForwardSendFailed marks a failure to put the request on the wire. It is
// the only forwarding failure a retry can be safe for; see the retry in
// forwardApplyToLeader. It is never part of an error's message: it is matched
// with errors.Is through forwardSendError below, so operators see the socket
// error and nothing about Arc's internal bookkeeping.
var errForwardSendFailed = errors.New("send failed")

// forwardSendError marks err as a send failure without changing what it says.
type forwardSendError struct{ err error }

func (e *forwardSendError) Error() string        { return e.err.Error() }
func (e *forwardSendError) Unwrap() error        { return e.err }
func (e *forwardSendError) Is(target error) bool { return target == errForwardSendFailed }

// wireSendFailure reports whether err came from the socket rather than from
// the codec refusing to send at all. An oversized frame is rejected before a
// byte is written (protocol.Encoder), so redialling for it would drop a
// healthy connection and fail again identically.
func wireSendFailure(err error) bool {
	var opErr *net.OpError
	return errors.As(err, &opErr) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, io.ErrClosedPipe) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ECONNRESET)
}

// forwardApplyRoundTrip writes one forwarded command and reads its ack. Any
// error closes the cached connection so the next call dials fresh. A send
// failure is wrapped in errForwardSendFailed so the caller can tell it apart
// from a failure whose command may already have been applied.
func (c *Coordinator) forwardApplyRoundTrip(ctx context.Context, conn net.Conn, req *protocol.ForwardApplyRequest) (*protocol.ForwardApplyAck, error) {
	// Keep the shared connection bounded by the caller's remaining budget.
	roundTripDeadline := time.Now().Add(manifestApplyTimeout(ctx))
	if deadline, ok := ctx.Deadline(); ok && deadline.Before(roundTripDeadline) {
		roundTripDeadline = deadline
	}
	_ = conn.SetDeadline(roundTripDeadline)

	if err := protocol.SendMessage(conn, &protocol.Message{
		Type:    protocol.MsgForwardApply,
		Payload: req,
	}, manifestApplyTimeout(ctx)); err != nil {
		c.closeForwardConn() // stale — next call redials
		sendErr := err
		if wireSendFailure(err) {
			sendErr = &forwardSendError{err: err}
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("forward apply: send: %w", errors.Join(sendErr, ctxErr))
		}
		return nil, fmt.Errorf("forward apply: send: %w", sendErr)
	}

	ackMsg, err := protocol.ReceiveMessage(conn, manifestApplyTimeout(ctx))
	if err != nil {
		c.closeForwardConn()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("forward apply: receive ack: %w", errors.Join(err, ctxErr))
		}
		return nil, fmt.Errorf("forward apply: receive ack: %w", err)
	}
	if ackMsg.Type != protocol.MsgForwardApplyAck {
		c.closeForwardConn()
		return nil, fmt.Errorf("forward apply: unexpected ack type: %v", ackMsg.Type)
	}
	ack, ok := ackMsg.Payload.(*protocol.ForwardApplyAck)
	if !ok {
		c.closeForwardConn()
		return nil, fmt.Errorf("forward apply: ack payload has wrong type: %T", ackMsg.Payload)
	}
	// Order is load-bearing: the ack is AUTHENTICATED before any of its
	// fields are read. Branching on Status or Code first would let an on-path
	// attacker pick either outcome by forging an unsigned ack. A bad MAC also
	// drops the pooled connection — whoever is on the other end is not the
	// leader we think it is, so nothing further should be sent over it.
	if err := c.checkForwardAckIndex(ack, req.Nonce, req.WantIndex); err != nil {
		c.closeForwardConn()
		return nil, fmt.Errorf("forward apply: %w", err)
	}
	return ack, nil
}

// getOrDialLeader returns the cached leader connection if it is pointed at the
// right leader and has been used recently enough to still be open, or dials a
// new one. Callers hold forwardMu, so the connection it hands back cannot be in
// use by another forwarder and closing a stale one here is safe.
//
// The connection's openness is never probed; forwardConnIdleRefresh is a
// heuristic for "the leader has not closed this yet", and the retry in
// forwardApplyToLeader covers the rest.
// It reports whether the connection it returns was reused, which is what
// tells the caller a send failure might just be a connection the leader has
// already closed.
func (c *Coordinator) getOrDialLeader(ctx context.Context, leaderID, leaderAddr string) (net.Conn, bool, error) {
	// Fast path: check for a cached connection under a short lock.
	c.forwardConnMu.Lock()
	if c.forwardConn != nil && c.forwardConnLeader == leaderID {
		// Do not hand back a connection the leader has probably closed: it
		// drops one that has carried no message for forwardConnIdleTimeout,
		// and the only way to discover that here is to write into a dead
		// socket and fail the caller's command (#851). Callers with a retry
		// loop recovered; a single-shot caller such as a token creation
		// returned 500 to the user.
		if time.Since(c.forwardConnUsedAt) < forwardConnIdleRefresh {
			conn := c.forwardConn
			c.forwardConnUsedAt = time.Now()
			c.forwardConnMu.Unlock()
			return conn, true, nil
		}
		c.forwardConn.Close()
		c.forwardConn = nil
		c.forwardConnLeader = ""
	}
	// Need a new connection — close stale one if any, then unlock
	// BEFORE dialing so we don't hold the lock during network I/O.
	if c.forwardConn != nil {
		c.forwardConn.Close()
		c.forwardConn = nil
		c.forwardConnLeader = ""
	}
	c.forwardConnMu.Unlock()

	// Dial outside the lock.
	dialTimeout := manifestApplyTimeout(ctx)
	conn, err := security.DialContext(ctx, "tcp", leaderAddr, dialTimeout, c.tlsConfig)
	if err != nil {
		return nil, false, fmt.Errorf("dial leader %s (%s): %w", leaderID, leaderAddr, err)
	}

	// Store the new connection. If another goroutine raced and stored
	// one first, close ours and use theirs (last-writer-wins is fine
	// because both connections are to the same leader).
	c.forwardConnMu.Lock()
	if c.forwardConn != nil && c.forwardConnLeader == leaderID {
		// Another goroutine won the race — close our new conn, use theirs.
		conn.Close()
		existing := c.forwardConn
		c.forwardConnUsedAt = time.Now()
		c.forwardConnMu.Unlock()
		return existing, true, nil
	}
	// We won (or leader changed again) — store ours.
	if c.forwardConn != nil {
		c.forwardConn.Close()
	}
	c.forwardConn = conn
	c.forwardConnLeader = leaderID
	c.forwardConnUsedAt = time.Now()
	c.forwardConnMu.Unlock()
	return conn, false, nil
}

// closeForwardConn closes the cached leader connection (if any) so the
// next call to getOrDialLeader redials. Safe to call even if no connection
// is cached.
func (c *Coordinator) closeForwardConn() {
	c.forwardConnMu.Lock()
	defer c.forwardConnMu.Unlock()
	if c.forwardConn != nil {
		c.forwardConn.Close()
		c.forwardConn = nil
		c.forwardConnLeader = ""
		c.forwardConnUsedAt = time.Time{}
	}
}

// handleForwardApply is the server side of leader forwarding. Dispatched
// from handlePeerConnection when MsgForwardApply arrives. Validates HMAC,
// confirms we're still the leader, applies the command via Node.Apply,
// and sends an ack on the same connection.
//
// The connection is NOT owned by this function — the caller
// (handleForwardApplyLoop) manages the connection lifetime to support
// multiple forwarded commands on the same TCP connection.
func (c *Coordinator) handleForwardApply(conn net.Conn, req *protocol.ForwardApplyRequest) {
	remoteAddr := conn.RemoteAddr().String()

	// HMAC validation. Uses the payload-bound variant (ComputeForwardHMAC)
	// that includes SHA-256(CommandJSON) in the signed material. This
	// prevents an on-wire attacker from swapping the command payload while
	// keeping the same MAC, even without TLS.
	if c.cfg.SharedSecret == "" {
		// Log on this side too: once acks are signed, a follower that
		// rejects this response only sees "ack failed authentication" and
		// cannot tell a misconfigured leader from a forged reply.
		c.logger.Warn().
			Str("peer", remoteAddr).
			Str("requesting_node", req.NodeID).
			Msg("ForwardApply rejected: this node has no cluster.shared_secret configured")
		c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "leader has no shared_secret configured")
		return
	}
	if err := security.ValidateForwardHMAC(
		c.cfg.SharedSecret, req.Nonce, req.NodeID, c.cfg.ClusterName,
		req.CommandJSON, req.Timestamp, req.HMAC, security.HMACTimestampTolerance,
	); err != nil {
		c.logger.Warn().
			Err(err).
			Str("peer", remoteAddr).
			Str("requesting_node", req.NodeID).
			Msg("ForwardApply rejected: HMAC validation failed")
		c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "authentication failed")
		return
	}

	// Replay protection: reject duplicate (nodeID, nonce) pairs within
	// the TTL window. The nonce cache is initialized in Start() and
	// shared across all handleForwardApply invocations.
	// Fail closed on a nil cache: Track returns false when the receiver is
	// nil, so an absent replay guard rejects rather than silently skipping
	// the check. (The handshake validators enforce the same contract via
	// validateWithReplay; keeping these two consistent matters because a
	// future change that registers either handler earlier than Start() would
	// otherwise reopen a replay hole with every test still passing.)
	if !c.nonceCache.Track(req.NodeID, req.Nonce) {
		c.logger.Warn().
			Str("peer", remoteAddr).
			Str("requesting_node", req.NodeID).
			Msg("ForwardApply rejected: nonce replay detected")
		c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "nonce replay")
		return
	}

	if c.raftNode == nil {
		c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeRaftUnavailable, "raft not initialized")
		return
	}

	// Authorization: ensure the requesting node's role is allowed to
	// mutate the file manifest. Only writers (CanIngest — flush path)
	// and compactors (CanCompact — compaction bridge) legitimately
	// forward RegisterFile/DeleteFile commands. Unknown nodes (in
	// neither the FSM node table nor the registry) are also rejected —
	// if we can't verify the role, we don't allow the mutation.
	peerNode, knownPeer := c.forwardingPeer(req.NodeID)
	if !knownPeer {
		c.logger.Warn().
			Str("peer", remoteAddr).
			Str("requesting_node", req.NodeID).
			Msg("ForwardApply rejected: node not found in the FSM node table or the registry")
		c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "unknown node")
		return
	}
	// Role gate is split between manifest commands and auth commands.
	// Manifest commands (Register/Delete/BatchOps) are only legitimately
	// proposed by ingest and compactor nodes — readers don't write files.
	// Auth commands (Create/Update/Revoke/Delete/Rotate Token), in
	// contrast, can originate on ANY node that serves the API (every
	// role does), since the user-facing auth API is hosted on every
	// node. We defer the role check to the per-command-type block
	// below: if the command turns out to be auth, role doesn't gate;
	// if manifest, the original CanIngest||CanCompact rule applies.
	caps := peerNode.Role.GetCapabilities()

	// Confirm we're STILL the leader. The caller forwarded to us because
	// their LeaderID() check said we're leader, but leadership can flap
	// in the milliseconds between their check and our handler running.
	// On false, return ForwardCodeNotLeader so the caller can re-resolve
	// and retry (typically against the new leader).
	if !c.raftNode.IsLeader() {
		c.logger.Debug().
			Str("requesting_node", req.NodeID).
			Msg("ForwardApply rejected: no longer leader")
		c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeNotLeader, "not the current leader")
		return
	}

	// Unmarshal the embedded command. Wire-format mismatch (caller and
	// recipient on different Arc versions with incompatible Command
	// shapes) returns InvalidCommand — caller should NOT retry, this is
	// a deployment bug.
	var cmd clusterraft.Command
	if err := json.Unmarshal(req.CommandJSON, &cmd); err != nil {
		c.logger.Warn().
			Err(err).
			Str("requesting_node", req.NodeID).
			Msg("ForwardApply rejected: invalid command JSON")
		c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeInvalidCommand, "invalid command")
		return
	}

	// Security: allowlist the command types that may be forwarded.
	// Two distinct classes today:
	//
	//   - Manifest commands (RegisterFile, DeleteFile, BatchFileOps):
	//     proposed by ingest + compactor nodes. Gated by
	//     CanIngest||CanCompact since readers don't write files.
	//
	//   - Auth commands (CreateToken/Update/Revoke/Delete/RotateToken,
	//     Phase A): proposed by ANY node that serves the user-facing
	//     auth API (every role does). The user's request is already
	//     authenticated and admin-checked at the API layer on the
	//     proposing node — by the time we get here, the only
	//     authorisation concern is "is this peer a known cluster
	//     member", which knownPeer above already pinned. Role does
	//     not gate auth commands.
	//
	// Topology-mutating commands (AddNode, RemoveNode, PromoteWriter,
	// etc.) must go through their dedicated join/leave handlers which
	// have their own auth flow. Rejecting unexpected types keeps topology
	// changes on those paths and narrows what a forward can do. It is not
	// a boundary against a compromised node: every holder of the shared
	// secret is a fully trusted member and can use the join and leave
	// paths too (SECURITY.md, #1510).
	isManifest := cmd.Type == clusterraft.CommandRegisterFile ||
		cmd.Type == clusterraft.CommandDeleteFile ||
		cmd.Type == clusterraft.CommandBatchFileOps
	// A stream claim (#1207) is proposed by the writer taking over, for
	// itself.
	isTakeOver := cmd.Type == clusterraft.CommandTakeOverStreamV2 ||
		cmd.Type == clusterraft.CommandAnnounceInstance ||
		cmd.Type == clusterraft.CommandSettleCoverage ||
		cmd.Type == clusterraft.CommandClaimDone ||
		cmd.Type == clusterraft.CommandInstanceSettled ||
		cmd.Type == clusterraft.CommandExtendStreamClaim ||
		cmd.Type == clusterraft.CommandReleaseStreamClaim ||
		cmd.Type == clusterraft.CommandRecordDelete ||
		cmd.Type == clusterraft.CommandRecordDeleteAck ||
		cmd.Type == clusterraft.CommandSettleDeleted
	isAuth := cmd.Type == clusterraft.CommandCreateToken ||
		cmd.Type == clusterraft.CommandUpdateToken ||
		cmd.Type == clusterraft.CommandRevokeToken ||
		cmd.Type == clusterraft.CommandDeleteToken ||
		cmd.Type == clusterraft.CommandRotateToken
	// Phase A.1: extend the allowlist with the 13 RBAC commands. Same
	// role-gating policy as the auth commands: any known authenticated
	// peer can forward an RBAC write (admin-check happened on the
	// proposing node's HTTP handler via RequireAdmin + license gate).
	isRBAC := cmd.Type == clusterraft.CommandCreateOrganization ||
		cmd.Type == clusterraft.CommandUpdateOrganization ||
		cmd.Type == clusterraft.CommandDeleteOrganization ||
		cmd.Type == clusterraft.CommandCreateTeam ||
		cmd.Type == clusterraft.CommandUpdateTeam ||
		cmd.Type == clusterraft.CommandDeleteTeam ||
		cmd.Type == clusterraft.CommandCreateRole ||
		cmd.Type == clusterraft.CommandUpdateRole ||
		cmd.Type == clusterraft.CommandDeleteRole ||
		cmd.Type == clusterraft.CommandCreateMeasurementPermission ||
		cmd.Type == clusterraft.CommandDeleteMeasurementPermission ||
		cmd.Type == clusterraft.CommandAddTokenToTeam ||
		cmd.Type == clusterraft.CommandRemoveTokenFromTeam
	// A barrier mutates nothing, so any node the registry knows may forward
	// one; the reader role, which the capability gate below would refuse for
	// manifest writes, is exactly the node that needs it (#799).
	isBarrier := cmd.Type == clusterraft.CommandBarrier
	// The cluster-wide compaction pause (#1087). Setting it (pause, refresh,
	// resume) is proposed by the restoring primary writer, so it follows the
	// manifest role rule; the ack is proposed by every node, readers
	// included, like the barrier. Both must name the requesting node: a Set
	// whose requested_by, or an Ack whose node_id, is another node is
	// refused, so a mis-stamped command cannot ack on behalf of the
	// compactor, which is exactly the guarantee the restore waits for. This
	// is a consistency check, not sender authentication: the requesting
	// node ID is a claim any holder of the shared secret can make (#1510).
	isPauseSet := cmd.Type == clusterraft.CommandSetCompactionPause
	isPauseAck := cmd.Type == clusterraft.CommandAckCompactionPause
	// Compaction commit (#1207 d2): a compactor stages, commits, aborts,
	// claims, finalizes and reverts its jobs (the manifest role rule: the compactor
	// lease can sit on a writer); any node that pulled a staged output
	// (readers included) reports holding it. Each names the requesting node.
	isCompaction := cmd.Type == clusterraft.CommandStageCompaction ||
		cmd.Type == clusterraft.CommandCommitCompaction ||
		cmd.Type == clusterraft.CommandAbortCompaction ||
		cmd.Type == clusterraft.CommandFinalizeCompaction ||
		cmd.Type == clusterraft.CommandRevertCompaction ||
		cmd.Type == clusterraft.CommandCleanupCompaction ||
		cmd.Type == clusterraft.CommandClaimFinisher
	isCompactionHeld := cmd.Type == clusterraft.CommandCompactionHeld
	// Re-home (#1825): the primary writer stages a job and its finisher
	// drives it (ingest roles, like the compaction rule above); every node,
	// readers included, acks the job's states, like the pause ack. Each must
	// name the requesting node. Enable is leader-only and never accepted
	// from a peer.
	// Compaction read fences (#1852): a node raises its own fence (any role,
	// readers included); the finisher advances a job (compaction roles). A
	// waived fence is the leader's own and never forwarded; enable is
	// leader-only.
	// A backup mark (#1857): the node running a backup or restore, any role;
	// it must name the requesting node.
	isBackupMark := cmd.Type == clusterraft.CommandBackupMark
	if isBackupMark {
		var p clusterraft.BackupMarkPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil || p.Node != req.NodeID {
			c.logger.Warn().Str("requesting_node", req.NodeID).Msg("ForwardApply rejected: backup mark names another node")
			c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "backup mark must name the requesting node")
			return
		}
	}
	isFence := cmd.Type == clusterraft.CommandReadFence
	isAdvanceCompaction := cmd.Type == clusterraft.CommandAdvanceCompaction
	if isFence || isAdvanceCompaction {
		if err := fenceCommandSpeaksFor(&cmd, req.NodeID); err != nil {
			c.logger.Warn().Err(err).Str("requesting_node", req.NodeID).Int("cmd_type", int(cmd.Type)).
				Msg("ForwardApply rejected: read fence command names another node, or is a waiver")
			c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "read fence command must name the requesting node")
			return
		}
	}
	isRehome := isRehomeDriveCommand(cmd.Type)
	isRehomeAck := cmd.Type == clusterraft.CommandAckRehome
	if isRehome || isRehomeAck {
		if err := rehomeCommandSpeaksFor(&cmd, req.NodeID); err != nil {
			c.logger.Warn().Err(err).Str("requesting_node", req.NodeID).Int("cmd_type", int(cmd.Type)).
				Msg("ForwardApply rejected: re-home command names another node")
			c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "re-home command must name the requesting node")
			return
		}
	}
	// Policy definitions (#1324): same rule as the auth commands, any known
	// authenticated peer (the admin check happened on the node that took
	// the HTTP call). CommandSeedPolicies is leader-only and never accepted
	// from a peer, and so is CommandChoosePolicyAdoption: an admin's choice
	// that activates deleting policies is taken on the leader's own HTTP
	// call only.
	isPolicy := cmd.Type == clusterraft.CommandSetTieringPolicy ||
		cmd.Type == clusterraft.CommandDeleteTieringPolicy ||
		cmd.Type == clusterraft.CommandCreateRetentionPolicy ||
		cmd.Type == clusterraft.CommandUpdateRetentionPolicy ||
		cmd.Type == clusterraft.CommandDeleteRetentionPolicy ||
		cmd.Type == clusterraft.CommandCreateCQ ||
		cmd.Type == clusterraft.CommandUpdateCQ ||
		cmd.Type == clusterraft.CommandDeleteCQ ||
		cmd.Type == clusterraft.CommandSetGovernancePolicy ||
		cmd.Type == clusterraft.CommandDeleteGovernancePolicy
	// A continuous query's watermark is set by the primary writer, which in
	// local-storage mode need not be the Raft leader. The FSM decides who
	// may set it (applySetCQWatermark); refused here early are a watermark
	// whose proposer is not the requesting node (a consistency check: the
	// requesting node ID is a claim under the shared secret, #1510), one
	// whose shared-storage claim does not match this cluster's mode (the
	// claim would otherwise open the FSM's no-designated-primary path in
	// local mode), and any forwarded one in shared-storage mode, where the
	// primary is the leader itself.
	isWatermark := cmd.Type == clusterraft.CommandSetCQWatermark
	// The cold mark (#1552): a cold write raises it (the migrator on the
	// primary writer, a restore on any node) and a cold listing seeds it
	// (any node whose tiering is not role-gated, readers included in a
	// local-storage cluster without replication), so any known peer may
	// forward them. Both only ever raise marks; a seed is refused by the FSM
	// before the fence. An ack, and an alive, must name the requesting node,
	// like the compaction pause ack: the fence and the trust check wait for
	// them. Enable is
	// leader-only and never accepted from a peer.
	// A reset is an admin action taken on any node's HTTP API (RequireAdmin
	// there), forwarded like the auth and policy commands.
	isColdMark := cmd.Type == clusterraft.CommandColdMarkAdd ||
		cmd.Type == clusterraft.CommandColdMarkSeed ||
		cmd.Type == clusterraft.CommandColdMarkReset
	isColdMarkAck := cmd.Type == clusterraft.CommandColdMarkAck || cmd.Type == clusterraft.CommandColdMarkAlive
	// An Iceberg cold-removal notice (#1728): proposed by a writer after it
	// removed cold objects (any writer running tiering; it need not be the
	// leader). No state; the worst a forged one does is ask an export to
	// reconcile measurements it knows. Ingest roles only, and validated here
	// so an invalid one never reaches the log.
	isIcebergNotice := cmd.Type == clusterraft.CommandIcebergPathsChanged || cmd.Type == clusterraft.CommandIcebergDatabaseDropped
	// The database registry (#1988): a create or delete on the primary
	// writer, which in local-storage mode need not be the leader, and the
	// primary's backfill. The FSM validates the names.
	// Node-local token names (#1992): any role holds an auth database; a node
	// publishes its own set only.
	isNodeLocalTokens := cmd.Type == clusterraft.CommandSetNodeLocalTokens
	isDatabaseRegistry := cmd.Type == clusterraft.CommandRegisterDatabases ||
		cmd.Type == clusterraft.CommandUnregisterDatabase ||
		cmd.Type == clusterraft.CommandBackfillDatabases
	if cmd.Type == clusterraft.CommandIcebergPathsChanged {
		var p clusterraft.IcebergPathsChangedPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil || clusterraft.ValidateIcebergPathsChanged(p) != nil {
			c.logger.Warn().Str("requesting_node", req.NodeID).Msg("ForwardApply rejected: invalid Iceberg notice")
			c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeInvalidCommand, "invalid iceberg notice")
			return
		}
	}
	// A database-drop notice (#1731): from the primary writer after a DELETE.
	// No state; the worst a forged one does is make nodes drop the Iceberg
	// tables of a database whose manifest is empty (the export skips a drop
	// while files remain), which the next pass recreates.
	if cmd.Type == clusterraft.CommandIcebergDatabaseDropped {
		var p clusterraft.IcebergDatabaseDroppedPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil || clusterraft.ValidateIcebergDatabaseDropped(p) != nil {
			c.logger.Warn().Str("requesting_node", req.NodeID).Msg("ForwardApply rejected: invalid Iceberg database-drop notice")
			c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeInvalidCommand, "invalid iceberg database-drop notice")
			return
		}
	}
	if isNodeLocalTokens {
		var p clusterraft.SetNodeLocalTokensPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil || p.NodeID != req.NodeID {
			c.logger.Warn().Str("requesting_node", req.NodeID).Msg("ForwardApply rejected: node-local token names of another node")
			c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "node-local token names must be the requesting node's")
			return
		}
	}
	if isColdMarkAck {
		// Ack and Alive have the same node_id field.
		var p clusterraft.ColdMarkAckPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil || p.NodeID != req.NodeID {
			c.logger.Warn().Str("requesting_node", req.NodeID).Msg("ForwardApply rejected: cold mark ack or alive names another node")
			c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "cold mark ack or alive must name the requesting node")
			return
		}
	}
	if isWatermark {
		if why := c.watermarkForwardRefusal(&cmd, req.NodeID); why != "" {
			c.logger.Warn().Str("requesting_node", req.NodeID).Msg("ForwardApply rejected: " + why)
			c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, why)
			return
		}
	}
	if !isManifest && !isAuth && !isRBAC && !isBarrier && !isPauseSet && !isPauseAck && !isTakeOver && !isCompaction && !isCompactionHeld && !isPolicy && !isWatermark && !isColdMark && !isColdMarkAck && !isIcebergNotice && !isDatabaseRegistry && !isNodeLocalTokens && !isRehome && !isRehomeAck && !isFence && !isAdvanceCompaction && !isBackupMark {
		c.logger.Warn().
			Str("requesting_node", req.NodeID).
			Int("cmd_type", int(cmd.Type)).
			Msg("ForwardApply rejected: command type not allowed via forwarding")
		c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeInvalidCommand, "command type not allowed via forwarding")
		return
	}
	if ((isManifest || isPauseSet) && !caps.CanIngest && !caps.CanCompact) || (isTakeOver && !caps.CanIngest) || (isCompaction && !caps.CanIngest && !caps.CanCompact) || (isIcebergNotice && !caps.CanIngest) || (isDatabaseRegistry && !caps.CanIngest) || (isRehome && !caps.CanIngest) || (isAdvanceCompaction && !caps.CanIngest && !caps.CanCompact) {
		c.logger.Warn().
			Str("peer", remoteAddr).
			Str("requesting_node", req.NodeID).
			Str("role", string(peerNode.Role)).
			Msg("ForwardApply rejected: node role not authorized for this command")
		c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "unauthorized role")
		return
	}
	if isPauseSet || isPauseAck {
		if err := compactionPauseCommandSpeaksFor(&cmd, req.NodeID); err != nil {
			c.logger.Warn().
				Err(err).
				Str("peer", remoteAddr).
				Str("requesting_node", req.NodeID).
				Int("cmd_type", int(cmd.Type)).
				Msg("ForwardApply rejected: compaction pause command names another node")
			c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "compaction pause command must name the requesting node")
			return
		}
	}

	if isManifest || isTakeOver || isCompaction || isCompactionHeld {
		if err := manifestCommandSpeaksFor(&cmd, req.NodeID); err != nil {
			c.logger.Warn().
				Err(err).
				Str("peer", remoteAddr).
				Str("requesting_node", req.NodeID).
				Int("cmd_type", int(cmd.Type)).
				Msg("ForwardApply rejected: command speaks for another node")
			c.sendForwardApplyError(conn, req.Nonce, protocol.ForwardCodeAuth, "command must name the requesting node")
			return
		}
	}

	// Apply via Node.Apply — this is the same code path local applies
	// take, so the FSM handler doesn't need to know whether the command
	// originated locally or via forwarding.
	index, err := c.raftNode.ApplyIndex(&cmd, forwardApplyTimeout)
	if err != nil {
		c.logger.Warn().
			Err(err).
			Str("requesting_node", req.NodeID).
			Int("cmd_type", int(cmd.Type)).
			Msg("ForwardApply: Raft Apply failed")
		// Preserve the FSM's actual error message in the ack so the
		// follower-side caller can branch on it via strings.Contains
		// (e.g. ensureFirstToken's "already exists" detection). Without
		// this, every follower would see the same canned "raft apply
		// failed" string and fail to recognise legitimate idempotency
		// signals. PR #451 round-3 internal review.
		code := protocol.ForwardCodeApplyFailed
		if clusterraft.IsStreamClaimConflict(err) {
			code = protocol.ForwardCodeClaimConflict
		}
		c.sendForwardApplyError(conn, req.Nonce, code, err.Error())
		return
	}

	// Success ack, signed over the request's nonce.
	successAck := &protocol.ForwardApplyAck{Status: "ok"}
	if req.WantIndex {
		successAck.Index = index
	}
	c.signForwardAckIndex(successAck, req.Nonce, req.WantIndex)
	if err := protocol.SendMessage(conn, &protocol.Message{
		Type:    protocol.MsgForwardApplyAck,
		Payload: successAck,
	}, forwardApplyTimeout); err != nil {
		c.logger.Debug().Err(err).Msg("ForwardApply: failed to send success ack")
		return
	}
	c.logger.Debug().
		Str("requesting_node", req.NodeID).
		Int("cmd_type", int(cmd.Type)).
		Msg("ForwardApply: applied successfully")
}

// handleForwardApplyLoop owns the connection for a persistent forwarding
// session. It handles the first request (already parsed by the dispatcher),
// then loops reading additional MsgForwardApply messages until the client
// closes the connection or sends a different message type. This supports
// the client-side connection caching: one dial, many commands.
func (c *Coordinator) handleForwardApplyLoop(conn net.Conn, firstReq *protocol.ForwardApplyRequest) {
	defer conn.Close()

	// Handle the first request that was already parsed by the dispatcher.
	c.handleForwardApply(conn, firstReq)

	// Read subsequent messages on the same connection. The client sends
	// one MsgForwardApply per forwarded command, reusing the connection.
	// A read timeout (30s idle) prevents leaked connections if the client
	// disappears without closing cleanly.
	for {
		_ = conn.SetReadDeadline(time.Now().Add(forwardConnIdleTimeout))
		msg, err := protocol.ReceiveMessage(conn, forwardConnIdleTimeout)
		if err != nil {
			// EOF or timeout — client closed or went idle. Normal lifecycle.
			return
		}
		if msg.Type != protocol.MsgForwardApply {
			c.logger.Warn().
				Str("type", msg.Type.String()).
				Msg("ForwardApplyLoop: unexpected message type on persistent connection")
			return
		}
		req, ok := msg.Payload.(*protocol.ForwardApplyRequest)
		if !ok {
			c.logger.Warn().Msg("ForwardApplyLoop: payload type mismatch")
			return
		}
		c.handleForwardApply(conn, req)
	}
}

// sendForwardApplyError is a small helper to send an error ack. Best-effort:
// any write error is logged at debug because the connection is about to
// close anyway via the caller's defer.
func (c *Coordinator) sendForwardApplyError(conn net.Conn, reqNonce string, code protocol.ForwardApplyCode, reason string) {
	ack := &protocol.ForwardApplyAck{
		Status: "error",
		Code:   code,
		Error:  reason,
	}
	c.signForwardAck(ack, reqNonce)
	if err := protocol.SendMessage(conn, &protocol.Message{
		Type:    protocol.MsgForwardApplyAck,
		Payload: ack,
	}, forwardApplyTimeout); err != nil {
		c.logger.Debug().Err(err).Msg("ForwardApply: failed to send error ack")
	}
}

// forwardingPeer resolves the node behind a forwarded command, for the role
// gate in handleForwardApply. The Raft FSM node table is consulted first: it
// is Raft-committed data written by the authenticated join, it survives a
// restart (a snapshot restore puts it back before the first request), and it
// is at least as current as the registry, which is refilled from it through
// the FSM callbacks. The in-memory registry is consulted only when the node
// table has no entry, as defence in depth: forwarding needs Raft, and with
// Raft the leader's registry is filled from the node table, so a node in the
// registry but not in the table is not a state this handler meets.
//
// Before #807 the handler consulted only the registry, which a snapshot
// restore does not refill (Restore fires no AddNode callback, and a follower
// whose discovery ran after Raft already knew the leader never re-joins), so
// a leader restarted from a snapshot rejected every forwarded write as an
// unknown node until something triggered a join.
func (c *Coordinator) forwardingPeer(nodeID string) (*Node, bool) {
	fsm := c.raftFSM
	if fsm == nil && c.raftNode != nil {
		fsm = c.raftNode.FSM()
	}
	if fsm != nil {
		if info, ok := fsm.GetNode(nodeID); ok {
			// The registry lookup clones the node, so only pay for it when
			// the Debug line it feeds is enabled.
			if e := c.logger.Debug(); e.Enabled() && c.registry != nil {
				if _, inRegistry := c.registry.Get(nodeID); !inRegistry {
					e.Str("requesting_node", nodeID).
						Str("role", info.Role).
						Msg("ForwardApply: node resolved from the FSM node table; it is not in the registry")
				}
			}
			return nodeFromRaftInfo(info), true
		}
	}
	if c.registry != nil {
		if node, ok := c.registry.Get(nodeID); ok {
			return node, true
		}
	}
	return nil, false
}

// leaderCoordinatorAddress resolves the leader's coordinator address from the
// in-memory registry, falling back to the FSM node table. A freshly restarted
// follower's registry is refilled by the join flow (skipped once Raft already
// knows a leader) and by AddNode entries replayed from the log (never fired
// by a snapshot restore), so on the restart path the registry can be empty.
// The FSM node table has the address as soon as the node's state is back:
// immediately after a snapshot restore, or once the leader's replication
// resumes for a node restarted from its log alone. Callers on the restart
// path retry until then (#799).
func (c *Coordinator) leaderCoordinatorAddress(leaderID string) string {
	if c.registry != nil {
		if node, ok := c.registry.Get(leaderID); ok && node.Address != "" {
			return node.Address
		}
	}
	fsm := c.raftFSM
	if fsm == nil && c.raftNode != nil {
		fsm = c.raftNode.FSM()
	}
	if fsm != nil {
		if info, ok := fsm.GetNode(leaderID); ok && info.Address != "" {
			return info.Address
		}
	}
	return ""
}

// manifestCommandSpeaksFor refuses a forwarded manifest or claim command
// that names another node (#1207): a registration's origin, and a claim's
// claimant, must match the requesting node ID in the signed request. Every
// in-tree registration stamps the local node as origin, so this refuses
// nothing legitimate and catches a mis-stamped origin, which the stream
// claim rule keys on. The requesting node ID is itself a claim under the
// shared secret, so this is not sender authentication (#1510).
func manifestCommandSpeaksFor(cmd *clusterraft.Command, nodeID string) error {
	checkRegister := func(raw []byte) error {
		var p clusterraft.RegisterFilePayload
		if err := json.Unmarshal(raw, &p); err != nil {
			return err
		}
		if p.File.OriginNodeID != nodeID {
			return fmt.Errorf("register file origin %q is not the requesting node", p.File.OriginNodeID)
		}
		return nil
	}
	switch cmd.Type {
	case clusterraft.CommandRegisterFile:
		return checkRegister(cmd.Payload)
	case clusterraft.CommandBatchFileOps:
		var b clusterraft.BatchFileOpsPayload
		if err := json.Unmarshal(cmd.Payload, &b); err != nil {
			return err
		}
		for i, op := range b.Ops {
			if op.Type == clusterraft.CommandRegisterFile {
				if err := checkRegister(op.Payload); err != nil {
					return fmt.Errorf("op[%d]: %w", i, err)
				}
			}
		}
	case clusterraft.CommandTakeOverStreamV2:
		var p clusterraft.TakeOverStreamV2Payload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.By != nodeID {
			return fmt.Errorf("stream claim for %q is not by the requesting node", p.By)
		}
	case clusterraft.CommandClaimDone:
		var p clusterraft.ClaimDonePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.By != nodeID {
			return fmt.Errorf("claim done for %q is not by the requesting node", p.By)
		}
	case clusterraft.CommandExtendStreamClaim:
		var p clusterraft.ExtendStreamClaimPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.By != nodeID {
			return fmt.Errorf("stream claim extension for %q is not by the requesting node", p.By)
		}
	case clusterraft.CommandReleaseStreamClaim:
		// Forwarded, only a claimant releasing its own claim; an operator
		// release is proposed on the leader and never forwarded.
		var p clusterraft.ReleaseStreamClaimPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.By == "" || p.By != nodeID {
			return fmt.Errorf("stream claim release for %q is not by the requesting node", p.By)
		}
	case clusterraft.CommandAnnounceInstance:
		var p clusterraft.AnnounceInstancePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.Origin != nodeID {
			return fmt.Errorf("instance announcement for %q is not by the requesting node", p.Origin)
		}
	case clusterraft.CommandSettleCoverage:
		var p clusterraft.SettleCoveragePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.Origin != nodeID {
			return fmt.Errorf("coverage settlement for %q is not by the requesting node", p.Origin)
		}
	case clusterraft.CommandInstanceSettled:
		var p clusterraft.InstanceSettledPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.Origin != nodeID {
			return fmt.Errorf("instance settlement for %q is not by the requesting node", p.Origin)
		}
	case clusterraft.CommandRecordDelete:
		var p clusterraft.RecordDeletePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.Origin != nodeID {
			return fmt.Errorf("delete record for %q is not by the requesting node", p.Origin)
		}
	case clusterraft.CommandRecordDeleteAck:
		var p clusterraft.RecordDeleteAckPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.Origin != nodeID {
			return fmt.Errorf("delete record acknowledgement for %q is not by the requesting node", p.Origin)
		}
	case clusterraft.CommandSettleDeleted:
		var p clusterraft.SettleDeletedPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.By != nodeID {
			return fmt.Errorf("deleted batch settlement for %q is not by the requesting node", p.By)
		}
	case clusterraft.CommandStageCompaction:
		var p clusterraft.StageCompactionPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.Origin != nodeID {
			return fmt.Errorf("compaction stage for %q is not by the requesting node", p.Origin)
		}
	case clusterraft.CommandCommitCompaction:
		var p clusterraft.CommitCompactionPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.Origin != nodeID {
			return fmt.Errorf("compaction commit for %q is not by the requesting node", p.Origin)
		}
	case clusterraft.CommandCompactionHeld:
		var p clusterraft.CompactionHeldPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.Node != nodeID {
			return fmt.Errorf("compaction held for %q is not by the requesting node", p.Node)
		}
	case clusterraft.CommandAbortCompaction:
		var p clusterraft.AbortCompactionPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.By != nodeID {
			return fmt.Errorf("compaction abort for %q is not by the requesting node", p.By)
		}
	case clusterraft.CommandFinalizeCompaction:
		var p clusterraft.FinalizeCompactionPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.By != nodeID {
			return fmt.Errorf("compaction finalize for %q is not by the requesting node", p.By)
		}
	case clusterraft.CommandRevertCompaction:
		var p clusterraft.RevertCompactionPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.By != nodeID {
			return fmt.Errorf("compaction revert for %q is not by the requesting node", p.By)
		}
	case clusterraft.CommandCleanupCompaction:
		var p clusterraft.CleanupCompactionPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.By != nodeID {
			return fmt.Errorf("compaction cleanup for %q is not by the requesting node", p.By)
		}
	case clusterraft.CommandClaimFinisher:
		var p clusterraft.ClaimFinisherPayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return err
		}
		if p.By != nodeID {
			return fmt.Errorf("compaction finisher claim for %q is not by the requesting node", p.By)
		}
	}
	return nil
}

// waitAppliedHere blocks until this node's FSM has applied the command at
// index, or ctx ends. The leader acks a forwarded command once it applied on
// the leader; a caller that reads its own write back from local state (the
// SQLite an apply callback writes, or the FSM itself) must wait for its own
// FSM too (#1324). AppliedDone, not Raft's AppliedIndex, which also counts
// entries that never reach the FSM. A zero index (an older leader, or no
// index asked for) does not wait.
func (c *Coordinator) waitAppliedHere(ctx context.Context, index uint64) error {
	if index == 0 || c.raftNode == nil {
		return nil
	}
	fsm := c.raftNode.FSM()
	if fsm == nil {
		return nil
	}
	delay := time.Millisecond
	for fsm.AppliedDone() < index {
		select {
		case <-ctx.Done():
			return fmt.Errorf("applied by the leader at index %d but not yet on this node (applied %d): %w",
				index, fsm.AppliedDone(), ctx.Err())
		case <-time.After(delay):
		}
		if delay < 20*time.Millisecond {
			delay *= 2
		}
	}
	return nil
}

// forwardAndWaitHere forwards cmd to the leader and, once cluster policies
// are enabled (every node then reports the index), waits until this node's
// FSM has applied it, so a caller that reads its own write back from local
// state sees it (#1324). The command is committed once the leader acks: a
// node that falls behind past ctx logs it rather than reporting a write that
// happened as failed.
func (c *Coordinator) forwardAndWaitHere(ctx context.Context, cmd *clusterraft.Command) error {
	index, err := c.forwardApplyToLeaderIndex(ctx, cmd, c.ClusterPoliciesActive())
	if err != nil {
		return err
	}
	if err := c.waitAppliedHere(ctx, index); err != nil {
		c.logger.Warn().Err(err).Int("cmd_type", int(cmd.Type)).
			Msg("Forwarded command committed but not yet applied on this node")
	}
	return nil
}

// watermarkForwardRefusal says why a forwarded CQ watermark is refused, or "".
func (c *Coordinator) watermarkForwardRefusal(cmd *clusterraft.Command, sender string) string {
	shared := c.cfg != nil && c.cfg.SharedStorageMode
	if shared {
		return "a continuous query watermark is set by the leader itself in shared-storage mode"
	}
	var p clusterraft.SetCQWatermarkPayload
	if err := json.Unmarshal(cmd.Payload, &p); err != nil {
		return "unreadable continuous query watermark"
	}
	if p.Proposer != sender {
		return "a continuous query watermark must be proposed by the node that sends it"
	}
	if p.Shared != shared {
		return "the continuous query watermark's storage mode does not match the cluster's"
	}
	return ""
}
