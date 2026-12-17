package main

import (
	"context"
	"errors"
	"time"

	"github.com/basekick-labs/arc/internal/api"
	"github.com/basekick-labs/arc/internal/auth"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/edgesync"
	"github.com/basekick-labs/arc/internal/license"
	"github.com/basekick-labs/arc/internal/logger"
	"github.com/basekick-labs/arc/internal/shutdown"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
	"github.com/rs/zerolog/log"
)

// openRelayBackend builds the relay bucket's backend (#1685) through the
// same factory as primary storage, and closes it after the relay's
// schedulers have stopped (a storage-priority hook runs after the
// scheduler-priority one).
func openRelayBackend(t config.BackupTargetConfig, key string, sc *shutdown.Coordinator) storage.Backend {
	b, err := storage.NewBackend(t.BackendSpec(), logger.Get("edgesync-relay-storage"))
	if err != nil {
		log.Fatal().Err(err).Str("key", key).Msg("Failed to open the edge sync relay bucket; refusing to start")
	}
	sc.RegisterHook(key+"-backend", func(context.Context) error { return b.Close() }, shutdown.PriorityStorage)
	return b
}

// scheduleRelay runs a relay pass on a timer through the edge sync scheduler,
// which re-checks the licence and (on a cluster) the primary-writer role on
// every tick. Returns whether it is running: without a valid licence it is
// not, and the manual route stays available.
func scheduleRelay(name string, runner edgesync.SyncRunner, interval time.Duration,
	licenseClient *license.Client, clusterCoordinator *cluster.Coordinator,
	sc *shutdown.Coordinator, lg zerolog.Logger) bool {
	if licenseClient == nil || !licenseClient.CanUseEdgeSyncScheduler() {
		lg.Info().Msg("Scheduled relay passes require a valid paid license; the manual relay route remains available")
		return false
	}
	var gate edgesync.WriterGate
	if clusterCoordinator != nil {
		gate = newWriterClusterGate(clusterCoordinator)
	}
	// Retry at the interval itself: a bundle that keeps failing must not
	// make the relay poll (and re-fetch) faster than configured.
	retry := interval
	s, err := edgesync.NewScheduler(edgesync.SchedulerConfig{
		Agent:         runner,
		LicenseClient: licenseClient,
		SyncInterval:  interval,
		RetryInterval: retry,
		Enabled:       true,
		ClusterGate:   gate,
		// Warn and up: a 1m hub poll would otherwise log every quiet pass.
		// Passes that did something log themselves (RelayPoller.Runner).
		Logger: lg.Level(zerolog.WarnLevel),
	})
	if err != nil {
		log.Fatal().Err(err).Str("relay", name).Msg("Failed to configure the relay scheduler; refusing to start")
	}
	if err := s.Start(); err != nil {
		log.Fatal().Err(err).Str("relay", name).Msg("Failed to start the relay scheduler; refusing to start")
	}
	sc.RegisterHook(name+"-scheduler", func(context.Context) error {
		s.Stop()
		return nil
	}, shutdown.PriorityScheduler)
	return s.IsRunning()
}

// startHubRelay wires the hub's relay poller (edge_sync.import.relay.*).
func startHubRelay(cfg *config.Config, importer *edgesync.Importer, authManager *auth.AuthManager,
	licenseClient *license.Client, clusterCoordinator *cluster.Coordinator, server *api.Server,
	sc *shutdown.Coordinator, lg zerolog.Logger) {
	rc := cfg.EdgeSync.Import.Relay
	relay := openRelayBackend(rc.Target, "edgesync-relay-hub", sc)
	// The hub writes acks under every spoke's prefix; its probe goes to the
	// relay root (the bucket, or its s3_prefix), which its poll skips (#2080).
	startRelayWriteCheck(relay, rc.Target, "edgesync-relay-hub", "", cfg, licenseClient, sc, lg)
	poller, err := edgesync.NewRelayPoller(edgesync.RelayPollerConfig{
		Relay: relay, Importer: importer, StagingDir: rc.StagingDir, HubID: cfg.EdgeSync.HubID, Logger: lg,
	})
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to create the edge sync relay poller; refusing to start")
	}
	h, err := api.NewEdgeSyncRelayHubHandler(poller, authManager, cfg.EdgeSync.Import.Timeout, lg)
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to create the edge sync relay handler; refusing to start")
	}
	h.RegisterRoutes(server.GetApp())
	scheduled := scheduleRelay("edgesync-relay-hub", poller.Runner(), rc.Interval, licenseClient, clusterCoordinator, sc, lg)
	lg.Info().Str("type", rc.Target.Type).Dur("interval", rc.Interval).Bool("scheduled", scheduled).
		Msg("Edge sync relay enabled on the hub; poll manually with POST /api/v1/bundle-import/relay/run")
}

// startSpokeRelay wires the spoke's relay pass (edge_sync.spoke.relay.*).
func startSpokeRelay(cfg *config.Config, exporter *edgesync.Exporter, licenseClient *license.Client,
	clusterCoordinator *cluster.Coordinator, sc *shutdown.Coordinator, lg zerolog.Logger) *edgesync.RelaySpoke {
	rc := cfg.EdgeSync.Spoke.Relay
	relay := openRelayBackend(rc.Target, "edgesync-relay-spoke", sc)
	// Under the spoke's own prefix, the only part of the bucket it writes: a
	// policy scoped to <spoke>/ would refuse a probe at the root (#2080).
	startRelayWriteCheck(relay, rc.Target, "edgesync-relay-spoke", cfg.EdgeSync.Spoke.SpokeID+"/", cfg, licenseClient, sc, lg)
	r, err := edgesync.NewRelaySpoke(edgesync.RelaySpokeConfig{
		Exporter: exporter, Relay: relay, AckTimeout: rc.AckTimeout, Logger: lg,
	})
	if err != nil {
		log.Fatal().Err(err).Msg("Failed to create the edge sync relay; refusing to start")
	}
	scheduled := scheduleRelay("edgesync-relay-spoke", r.Runner(), rc.Interval, licenseClient, clusterCoordinator, sc, lg)
	lg.Info().Str("type", rc.Target.Type).Dur("interval", rc.Interval).Dur("ack_timeout", rc.AckTimeout).
		Bool("scheduled", scheduled).
		Msg("Edge sync relay enabled on the spoke; run a pass manually with POST /api/v1/spoke-sync/relay/run")
	return r
}

// startRelayWriteCheck checks the relay bucket in the background, as the
// backup destinations are (#2080): a failure is logged, at Error unless it is
// transient, and neither refuses to start nor stops the relay, whose passes
// report the same error. Skipped with storage.startup_write_check=false, the
// side's own startup_write_check=false, or on a cluster reader or compactor.
func startRelayWriteCheck(b storage.Backend, t config.BackupTargetConfig, key, keyPrefix string,
	cfg *config.Config, licenseClient *license.Client, sc *shutdown.Coordinator, lg zerolog.Logger) {
	if why := destinationWriteCheckSkip(cfg, licenseHasClustering(licenseClient)); why != "" || !t.StartupWriteCheck {
		if why == "" {
			why = "this relay side's startup_write_check is false"
		}
		lg.Info().Str("relay", key).Str("reason", why).Msg("Edge sync relay bucket write check skipped at startup")
		return
	}
	ctx, cancel := context.WithCancel(context.Background())
	sc.RegisterHook(key+"-write-check", func(context.Context) error { cancel(); return nil }, shutdown.PriorityBuffer)
	go func() {
		defer cancel()
		cctx, ccancel := context.WithTimeout(ctx, 2*time.Minute)
		defer ccancel()
		out := storage.RunWriteCheck(cctx, b, storage.WriteCheckOptions{Body: writeCheckBody(cfg), KeyPrefix: keyPrefix})
		if ctx.Err() != nil {
			return // shutdown, not the bucket
		}
		logWriteCheckSweep(lg.Warn().Str("relay", key), out)
		if out.Err != nil {
			ev := lg.Error()
			var wc *storage.WriteCheckError
			if errors.As(out.Err, &wc) && wc.Class == storage.ErrClassTransient {
				ev = lg.Warn()
			}
			ev.Err(out.Err).Str("relay", key).Str("probe_prefix", keyPrefix+storage.WriteCheckRoot+"/").
				Msg("Edge sync relay bucket write check failed: relay passes will fail until this is fixed, unless this side's IAM policy only leaves out the probe prefix (then grant it there, or set this side's startup_write_check=false)")
			return
		}
		if out.DeleteErr != nil {
			lg.Warn().Err(out.DeleteErr).Str("relay", key).
				Msg("Edge sync relay bucket write check: the probe could not be deleted (a WORM or retention-locked bucket); set this side's startup_write_check=false to stop probing it")
		}
		lg.Info().Str("relay", key).Dur("took", out.Took).
			Msg("Edge sync relay bucket write check passed: it takes a write, serves it back and deletes it")
	}()
}
