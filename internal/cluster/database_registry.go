package cluster

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"time"

	"github.com/basekick-labs/arc/internal/cluster/raft"
	"github.com/rs/zerolog"
	"golang.org/x/sync/singleflight"
)

// The cluster database registry (#1988), coordinator side; the state and its
// rules are in raft/database_registry.go.

// ErrDatabaseRegistryNotEnabled: the registry's flag is not on yet.
var ErrDatabaseRegistryNotEnabled = errors.New("the cluster database registry is not enabled yet: every node must run a release that supports it")

// LocalDatabaseLister returns the databases that hold a marker on this node's
// own storage: what the primary writer backfills the registry from.
type LocalDatabaseLister func(ctx context.Context) ([]string, error)

// databaseRegistryState is the coordinator's part: the lister and the one
// backfill in flight.
type databaseRegistryState struct {
	mu       sync.Mutex
	lister   LocalDatabaseLister
	running  atomic.Bool
	lastWarn atomic.Int64
	// sync coalesces SyncDatabaseRegistry's barriers.
	sync singleflight.Group
}

// SetLocalDatabaseLister installs the reader of this node's own database
// markers. Until one is installed the backfill waits.
func (c *Coordinator) SetLocalDatabaseLister(fn LocalDatabaseLister) {
	c.databaseRegistry.mu.Lock()
	defer c.databaseRegistry.mu.Unlock()
	c.databaseRegistry.lister = fn
}

// DatabaseRegistryActive reports whether the registry's flag is applied here.
func (c *Coordinator) DatabaseRegistryActive() bool {
	fsm := c.fsmOrNil()
	return fsm != nil && fsm.DatabaseRegistryEnabled()
}

// DatabaseRegistryDecides reports whether the registry alone (with the files)
// says which databases exist: once backfilled, on a cluster with storage per
// node. There a marker another primary left on its own disk must not make a
// database. In shared storage a marker is one shared object the delete
// removes, and a writer whose flag lags may create without registering, so
// markers still count.
func (c *Coordinator) DatabaseRegistryDecides() bool {
	if c == nil || c.cfg == nil || c.cfg.SharedStorageMode {
		return false
	}
	fsm := c.fsmOrNil()
	return fsm != nil && fsm.DatabasesBackfilled()
}

// DatabaseRegistered reports whether name is registered.
func (c *Coordinator) DatabaseRegistered(name string) bool {
	fsm := c.fsmOrNil()
	return fsm != nil && fsm.DatabaseRegistered(name)
}

// RegisteredDatabases returns the registered names, sorted.
func (c *Coordinator) RegisteredDatabases() []string {
	fsm := c.fsmOrNil()
	if fsm == nil {
		return nil
	}
	return fsm.RegisteredDatabases()
}

// SyncDatabaseRegistry catches this node up with the leader, within ctx, so a
// database registered through another node is seen here (#1988). The leader
// needs none: every registration it answered was applied on it first, and its
// own barrier would ignore ctx.
func (c *Coordinator) SyncDatabaseRegistry(ctx context.Context) error {
	if c.raftNode == nil {
		return errors.New("raft not available")
	}
	if c.raftNode.IsLeader() {
		return nil
	}
	deadline, ok := ctx.Deadline()
	if !ok {
		return errors.New("SyncDatabaseRegistry needs a deadline")
	}
	// Concurrent would-be 404s share one barrier: each is a Raft entry and
	// takes the forward lock the flush path uses. A caller that joins a sync
	// already in flight may miss an entry committed just after it began; it
	// answers 404 as it would have without the catch-up.
	ch := c.databaseRegistry.sync.DoChan("sync", func() (interface{}, error) {
		return nil, c.waitForManifestSyncLevel(ctx, c.raftNode, time.Until(deadline), zerolog.DebugLevel)
	})
	select {
	case r := <-ch:
		return r.Err
	case <-ctx.Done():
		return ctx.Err()
	}
}

// RegisterDatabase records name once the leader committed it, and waits
// (bounded) for this node to apply it (proposePolicy); a read elsewhere
// catches up through SyncDatabaseRegistry.
func (c *Coordinator) RegisterDatabase(ctx context.Context, name string) error {
	if !c.DatabaseRegistryActive() {
		return ErrDatabaseRegistryNotEnabled
	}
	return c.proposePolicy(ctx, raft.CommandRegisterDatabases, raft.RegisterDatabasesPayload{Names: []string{name}, Now: time.Now().UTC()})
}

// UnregisterDatabase removes name, likewise.
func (c *Coordinator) UnregisterDatabase(ctx context.Context, name string) error {
	if !c.DatabaseRegistryActive() {
		return ErrDatabaseRegistryNotEnabled
	}
	return c.proposePolicy(ctx, raft.CommandUnregisterDatabase, raft.UnregisterDatabasePayload{Name: name})
}

// maybeBackfillDatabases is one pass of the backfill: on the primary writer,
// once the flag is on and until the cluster is backfilled. It lists this
// node's markers and proposes them in chunks, the last one final; the FSM
// skips every name deleted since the flag. A failure leaves the cluster unbackfilled; the next pass
// (perhaps on another primary) starts over, and names already registered are
// no-ops.
func (c *Coordinator) maybeBackfillDatabases(ctx context.Context) {
	if c.raftNode == nil || !c.DatabaseRegistryActive() || !c.IsPrimaryWriter() {
		return
	}
	fsm := c.raftNode.FSM()
	if fsm == nil || fsm.DatabasesBackfilled() {
		return
	}
	c.databaseRegistry.mu.Lock()
	lister := c.databaseRegistry.lister
	c.databaseRegistry.mu.Unlock()
	if lister == nil || !c.databaseRegistry.running.CompareAndSwap(false, true) {
		return
	}
	defer c.databaseRegistry.running.Store(false)
	if err := c.backfillDatabases(ctx, lister); err != nil {
		now := time.Now().UnixNano()
		if last := c.databaseRegistry.lastWarn.Load(); now-last >= int64(time.Minute) && c.databaseRegistry.lastWarn.CompareAndSwap(last, now) {
			c.logger.Warn().Err(err).Msg("Database registry backfill failed; retrying (logged at most once a minute)")
		}
	}
}

func (c *Coordinator) backfillDatabases(ctx context.Context, lister LocalDatabaseLister) error {
	names, err := lister(ctx)
	if err != nil {
		return err
	}
	valid := names[:0]
	for _, n := range names {
		if raft.ValidRegistryDatabaseName(n) {
			valid = append(valid, n)
		}
	}
	for start := 0; ; start += raft.MaxDatabaseRegistryNames {
		// A node demoted meanwhile stops: its markers are no longer the
		// primary's, and the new primary backfills from its own.
		if !c.IsPrimaryWriter() {
			return errors.New("no longer the primary writer")
		}
		end := min(start+raft.MaxDatabaseRegistryNames, len(valid))
		final := end == len(valid)
		p := raft.BackfillDatabasesPayload{Names: valid[start:end], Final: final, Now: time.Now().UTC()}
		if err := c.proposePolicy(ctx, raft.CommandBackfillDatabases, p); err != nil {
			return err
		}
		if final {
			c.logger.Info().Int("databases", len(valid)).Msg("Database registry backfilled from this primary writer's markers")
			return nil
		}
	}
}
