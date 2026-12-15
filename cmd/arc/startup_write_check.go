package main

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// primaryWriteCheckSkip says why this node skips the startup write check on
// the primary store (#2079), or "" when it runs it. Only a licensed cluster
// reader on a shared object store never writes there: on local storage with
// replication a reader's puller writes, and an unlicensed cluster never
// starts, so its "reader" runs standalone and ingests. (A licensed reader on
// an object store whose coordinator fails to start does not run standalone:
// startup refuses it further down.) hasClustering is
// licenseHasClustering(licenseClient).
func primaryWriteCheckSkip(cfg *config.Config, backend storage.Backend, hasClustering bool) string {
	if !cfg.Storage.StartupWriteCheck {
		return "storage.startup_write_check is false"
	}
	if backend == nil {
		return "no storage backend"
	}
	if cfg.Cluster.Enabled && hasClustering && backend.Type() != "local" {
		if role, err := cluster.ResolveRole(cfg.Cluster.Role); err == nil && role == cluster.RoleReader {
			return "cluster reader on a shared object store: it never writes the primary store"
		}
	}
	return ""
}

// writeCheckBody identifies the node in the probe object.
func writeCheckBody(cfg *config.Config) string {
	host, _ := os.Hostname()
	return "node=" + cfg.Cluster.NodeID + " host=" + host
}

// runStartupWriteCheck checks that the store takes a write, serves it back
// and lets it be deleted (storage.CheckWriteAccess), sweeping probe objects
// earlier starts left behind. It returns the check's error for the caller to
// act on; a full local volume and a refused delete are logged and are not
// errors.
func runStartupWriteCheck(backend storage.Backend, cfg *config.Config, tier string, logger zerolog.Logger) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out := storage.RunWriteCheck(ctx, backend, storage.WriteCheckOptions{Body: writeCheckBody(cfg)})
	logWriteCheckSweep(logger.Warn().Str("tier", tier), out)
	var wc *storage.WriteCheckError
	if errors.As(out.Err, &wc) && wc.Class == storage.ErrClassNoSpace {
		logger.Warn().Err(out.Err).Str("tier", tier).
			Msg("Startup write check: the volume is full; starting anyway, as Arc does on a full disk (#676)")
		return nil
	}
	if out.Err != nil {
		return out.Err
	}
	if out.DeleteErr != nil {
		logger.Warn().Err(out.DeleteErr).Str("tier", tier).
			Msg("Startup write check: the probe object was written and read back but could not be deleted (a WORM or retention-locked bucket refuses deletes); it stays under " + storage.WriteCheckRoot + "/, which Arc ignores")
	}
	logger.Info().Str("tier", tier).Dur("took", out.Took).
		Msg("Startup write check passed: the store takes a write, serves it back and deletes it")
	return nil
}

// logWriteCheckSweep reports a sweep of earlier probes that did not go
// cleanly, on ev (a Warn carrying the caller's fields). The sweep has its own
// short budget and a cap: on a store that refuses deletes the leftovers grow
// by one per start, and the sweep must never eat the time the check needs.
func logWriteCheckSweep(ev *zerolog.Event, out storage.WriteCheckOutcome) {
	switch {
	case out.SweepErr != nil:
		ev.Err(out.SweepErr).Msg("Could not list the probe objects earlier startup write checks left under " + storage.WriteCheckRoot + "/")
	case out.SweepFailed > 0:
		ev.Int("removed", out.SweepRemoved).Int("not_removed", out.SweepFailed).
			Msg("Some probe objects earlier startup write checks left under " + storage.WriteCheckRoot + "/ could not be deleted (a store that refuses deletes keeps them); they are tiny and ignored by Arc")
	default:
		ev.Discard()
	}
}

// writeCheckFatalHint is the end of the Fatal line for a failed primary check.
const writeCheckFatalHint = "Arc refuses to start rather than acknowledge writes it cannot store. Fix the permissions on the store (for an SSE-KMS bucket: kms:GenerateDataKey and kms:Decrypt on its key), or set storage.startup_write_check=false to start without the check"

// destinationWriteCheckSkip says why this node skips the startup write checks
// of its backup destinations and edge-sync relay bucket (#2080), or "" when
// it runs them. storage.startup_write_check=false turns every startup probe
// off. A licensed cluster's reader or compactor never runs a backup (they run
// on the primary writer) nor a scheduled relay pass, and may hold read-only
// credentials for them: probing there would report a failure that matters
// nowhere. The on-demand check (POST /api/v1/backup/targets/check) is not
// gated: it checks the node that answers.
func destinationWriteCheckSkip(cfg *config.Config, hasClustering bool) string {
	if !cfg.Storage.StartupWriteCheck {
		return "storage.startup_write_check is false"
	}
	if cfg.Cluster.Enabled && hasClustering {
		if role, err := cluster.ResolveRole(cfg.Cluster.Role); err == nil && (role == cluster.RoleReader || role == cluster.RoleCompactor) {
			return "cluster " + string(role) + ": backups and relay passes run on a writer"
		}
	}
	return ""
}
