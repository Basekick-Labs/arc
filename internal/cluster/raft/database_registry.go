package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
)

// The cluster database registry (#1988).
//
// A database made by POST /api/v1/databases is a marker file on the storage
// of the node that created it. With storage per node the marker is not a
// manifest entry, so nothing copies it: an empty database was found only on
// the primary, and a failover lost it from the whole cluster. The registry
// keeps database existence in the cluster state, replicated and snapshotted.
//
// It is a policy kind with a flag of its own (policyKindFlags): enabled once
// every node applies its commands, and from then on a build that does not
// cannot join, so no node drops its snapshot state or refuses its commands.
//
// Existing databases are backfilled once per cluster, by the primary writer
// from its own markers (CommandBackfillDatabases, in chunks; the last sets
// databasesBackfilled). Until then an unregistered name leaves a tombstone,
// and the backfill skips every tombstoned name: a delete removes the entry
// before its marker, so a backfill listing in between, an unregister that
// commits late, or a delete that ran on another primary would otherwise bring
// the database back. A name re-created after its tombstone is not lost: once
// the flag is on, every create registers itself.
// Once backfilled, the registry decides existence on a cluster with storage
// per node (the API's rule, Coordinator.DatabaseRegistryDecides): a marker an
// earlier primary left on its own disk no longer makes a database.

// PolicyKindDatabases is the database registry's kind: its own flag, no
// adoption (knownPolicyKind does not list it).
const PolicyKindDatabases = "databases"

// CapabilityDatabaseRegistry is advertised by builds that apply the database
// registry commands.
const CapabilityDatabaseRegistry = "database_registry_v1"

// MaxDatabaseRegistryNames bounds the names one register or backfill command
// carries: 200 names of maxRegistryDatabaseLen stay well under the frame a
// forwarded command travels in, as the manifest delete chunks do.
const MaxDatabaseRegistryNames = 200

// maxRegistryDatabaseLen bounds a registered database name.
const maxRegistryDatabaseLen = 256

// RegisterDatabasesPayload records databases as existing.
type RegisterDatabasesPayload struct {
	Names []string  `json:"names"`
	Now   time.Time `json:"now"`
}

// UnregisterDatabasePayload removes a database from the registry.
type UnregisterDatabasePayload struct {
	Name string `json:"name"`
}

// BackfillDatabasesPayload registers the databases the primary writer found
// on its own storage, but none that was unregistered since the flag. Final
// sets databasesBackfilled; no backfill is accepted after it.
type BackfillDatabasesPayload struct {
	Names []string  `json:"names,omitempty"`
	Final bool      `json:"final"`
	Now   time.Time `json:"now"`
}

// DatabaseRegistryEntry is one registered database, in a snapshot.
type DatabaseRegistryEntry struct {
	Name      string    `json:"name"`
	CreatedAt time.Time `json:"created_at"`
}

// ErrDatabaseRegistryNotEnabled: a registry command before the flag.
var ErrDatabaseRegistryNotEnabled = errors.New("the database registry is not enabled")

// ValidRegistryDatabaseName reports whether name may be registered: one
// storage path segment, not a reserved root directory ("." or "_" prefix).
func ValidRegistryDatabaseName(name string) bool {
	if name == "" || len(name) > maxRegistryDatabaseLen || strings.ContainsAny(name, "/\\\x00") {
		return false
	}
	return !strings.HasPrefix(name, ".") && !strings.HasPrefix(name, "_")
}

func validateRegistryNames(names []string, allowEmpty bool) error {
	if (len(names) == 0 && !allowEmpty) || len(names) > MaxDatabaseRegistryNames {
		return fmt.Errorf("database registry: %d names (1..%d)", len(names), MaxDatabaseRegistryNames)
	}
	for _, n := range names {
		if !ValidRegistryDatabaseName(n) {
			return fmt.Errorf("database registry: invalid database name %q", n)
		}
	}
	return nil
}

// databaseRegistryOnLocked reports whether registry commands apply.
func (f *ClusterFSM) databaseRegistryOnLocked() bool {
	return f.clusterPolicies && f.databasesEnabled
}

func (f *ClusterFSM) applyRegisterDatabases(payload []byte) interface{} {
	var p RegisterDatabasesPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal register databases payload: %w", err)
	}
	if err := validateRegistryNames(p.Names, false); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.databaseRegistryOnLocked() {
		return ErrDatabaseRegistryNotEnabled
	}
	for _, n := range p.Names {
		if _, ok := f.databases[n]; !ok {
			f.databases[n] = p.Now.UTC()
		}
	}
	return nil
}

func (f *ClusterFSM) applyUnregisterDatabase(payload []byte, index uint64) interface{} {
	// index: when the tombstone was laid, kept for diagnosis only.
	var p UnregisterDatabasePayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal unregister database payload: %w", err)
	}
	if !ValidRegistryDatabaseName(p.Name) {
		return fmt.Errorf("database registry: invalid database name %q", p.Name)
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.databaseRegistryOnLocked() {
		return ErrDatabaseRegistryNotEnabled
	}
	delete(f.databases, p.Name)
	if !f.databasesBackfilled {
		// Registered or not: a database known only by its marker, deleted
		// while the backfill listed it, must not come back.
		f.databaseTombstones[p.Name] = index
	}
	return nil
}

func (f *ClusterFSM) applyBackfillDatabases(payload []byte) interface{} {
	var p BackfillDatabasesPayload
	if err := json.Unmarshal(payload, &p); err != nil {
		return fmt.Errorf("failed to unmarshal backfill databases payload: %w", err)
	}
	if err := validateRegistryNames(p.Names, true); err != nil {
		return err
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if !f.databaseRegistryOnLocked() {
		return ErrDatabaseRegistryNotEnabled
	}
	if f.databasesBackfilled {
		return errors.New("database registry: already backfilled")
	}
	for _, n := range p.Names {
		if _, ok := f.databaseTombstones[n]; ok {
			continue
		}
		if _, ok := f.databases[n]; !ok {
			f.databases[n] = p.Now.UTC()
		}
	}
	if p.Final {
		f.databasesBackfilled = true
		f.databaseTombstones = map[string]uint64{}
		f.logger.Info().Int("databases", len(f.databases)).Msg("Database registry backfilled")
	}
	return nil
}

// DatabaseRegistryEnabled reports whether the registry's flag is applied.
func (f *ClusterFSM) DatabaseRegistryEnabled() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.databaseRegistryOnLocked()
}

// DatabasesBackfilled reports whether the one backfill has completed.
func (f *ClusterFSM) DatabasesBackfilled() bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	return f.databaseRegistryOnLocked() && f.databasesBackfilled
}

// DatabaseRegistered reports whether name is registered.
func (f *ClusterFSM) DatabaseRegistered(name string) bool {
	f.mu.RLock()
	defer f.mu.RUnlock()
	_, ok := f.databases[name]
	return ok && f.databaseRegistryOnLocked()
}

// RegisteredDatabases returns the registered names, sorted.
func (f *ClusterFSM) RegisteredDatabases() []string {
	f.mu.RLock()
	defer f.mu.RUnlock()
	if !f.databaseRegistryOnLocked() {
		return nil
	}
	out := make([]string, 0, len(f.databases))
	for n := range f.databases {
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func (f *ClusterFSM) snapshotDatabasesLocked(st *clusterPoliciesState) {
	if !f.databasesEnabled {
		return
	}
	st.DatabasesEnabled = true
	st.DatabasesBackfilled = f.databasesBackfilled
	for n, at := range f.databases {
		st.Databases = append(st.Databases, &DatabaseRegistryEntry{Name: n, CreatedAt: at})
	}
	sort.Slice(st.Databases, func(i, j int) bool { return st.Databases[i].Name < st.Databases[j].Name })
	if len(f.databaseTombstones) > 0 {
		st.DatabaseTombstones = make(map[string]uint64, len(f.databaseTombstones))
		for n, at := range f.databaseTombstones {
			st.DatabaseTombstones[n] = at
		}
	}
}

func (f *ClusterFSM) restoreDatabasesLocked(st *clusterPoliciesState) {
	f.databasesEnabled = false
	f.databasesBackfilled = false
	f.databases = map[string]time.Time{}
	f.databaseTombstones = map[string]uint64{}
	if st == nil {
		return
	}
	f.databasesEnabled = st.DatabasesEnabled
	f.databasesBackfilled = st.DatabasesBackfilled
	for _, e := range st.Databases {
		if e != nil && ValidRegistryDatabaseName(e.Name) {
			f.databases[e.Name] = e.CreatedAt
		}
	}
	for n, at := range st.DatabaseTombstones {
		f.databaseTombstones[n] = at
	}
}
