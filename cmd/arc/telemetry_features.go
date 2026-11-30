package main

import (
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/telemetry"
)

// telemetryFeatures is what a node's telemetry reports about its optional
// features: configuration switches only. exportStarted is whether this node
// started the Iceberg export (icebergStart ran): a configured export does not
// start when the cold tier it must track is unavailable.
func telemetryFeatures(cfg *config.Config, exportStarted bool) telemetry.FeaturesInfo {
	ice := telemetry.IcebergInfo{
		Configured:  cfg.Iceberg.Enabled,
		ClusterNode: cfg.Cluster.Enabled,
	}
	if cfg.Iceberg.Enabled {
		ice.ExportStarted = exportStarted
		ice.Glue = cfg.Iceberg.Glue.Enabled
		ice.RESTCatalog = cfg.Iceberg.RESTCatalogEnabled
		ice.Layout = cfg.Iceberg.Layout
	}
	return telemetry.FeaturesInfo{Iceberg: ice}
}
