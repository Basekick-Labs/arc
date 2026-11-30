package main

import (
	"testing"

	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/telemetry"
)

func TestTelemetryFeatures(t *testing.T) {
	for _, tc := range []struct {
		name    string
		cfg     func(c *config.Config)
		started bool
		cluster bool
		want    telemetry.IcebergInfo
	}{
		{
			name: "iceberg off",
			cfg:  func(c *config.Config) {},
			want: telemetry.IcebergInfo{},
		},
		{
			// A started flag means nothing when the export is off.
			name:    "iceberg off, started ignored",
			cfg:     func(c *config.Config) {},
			started: true,
			want:    telemetry.IcebergInfo{},
		},
		{
			name: "local only, started",
			cfg: func(c *config.Config) {
				c.Iceberg.Enabled = true
				c.Iceberg.Layout = config.IcebergLayoutWarehouse
			},
			started: true,
			want:    telemetry.IcebergInfo{Configured: true, ExportStarted: true, Layout: "warehouse"},
		},
		{
			// A configured export whose cold tier is unavailable does not start.
			name: "glue and REST, colocated, not started",
			cfg: func(c *config.Config) {
				c.Iceberg.Enabled = true
				c.Iceberg.Glue.Enabled = true
				c.Iceberg.RESTCatalogEnabled = true
				c.Iceberg.Layout = "colocated"
			},
			want: telemetry.IcebergInfo{Configured: true, Glue: true, RESTCatalog: true, Layout: "colocated"},
		},
		{
			// cluster.enabled without a licence runs standalone: not a cluster node.
			name: "cluster configured, standalone",
			cfg: func(c *config.Config) {
				c.Cluster.Enabled = true
				c.Iceberg.Enabled = true
				c.Iceberg.Layout = config.IcebergLayoutWarehouse
			},
			started: true,
			want:    telemetry.IcebergInfo{Configured: true, ExportStarted: true, Layout: "warehouse"},
		},
		{
			name:    "cluster node",
			cluster: true,
			cfg: func(c *config.Config) {
				c.Cluster.Enabled = true
				c.Iceberg.Enabled = true
				c.Iceberg.RESTCatalogEnabled = true
				c.Iceberg.Layout = config.IcebergLayoutWarehouse
			},
			started: true,
			want:    telemetry.IcebergInfo{Configured: true, ExportStarted: true, RESTCatalog: true, Layout: "warehouse", ClusterNode: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := &config.Config{}
			tc.cfg(cfg)
			if got := telemetryFeatures(cfg, tc.started, tc.cluster).Iceberg; got != tc.want {
				t.Fatalf("got %+v, want %+v", got, tc.want)
			}
		})
	}
}
