package main

import (
	"github.com/basekick-labs/arc/internal/api"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/rs/zerolog"
)

// lowNoFileLimit is the open-file limit below which Arc warns at startup: a
// busy node can use a few hundred descriptors for DuckDB alone (#2093).
const lowNoFileLimit = 4096

// resolveMaxConnections returns the HTTP API's connection cap: an explicit
// server.max_connections, or one derived from the open-file limit (#2093),
// and logs it with its source.
func resolveMaxConnections(cfg *config.Config, logger zerolog.Logger) int {
	limit, ok := api.NoFileLimit()
	return resolveMaxConnectionsWith(cfg, logger, limit, ok)
}

// resolveMaxConnectionsWith is resolveMaxConnections for a given open-file
// limit.
func resolveMaxConnectionsWith(cfg *config.Config, logger zerolog.Logger, limit uint64, ok bool) int {
	d := api.DeriveMaxConnections(cfg.Server.MaxConnections, limit, ok, cfg.Database.MaxConnections)
	ev := logger.Info().Int("max_connections", d.Cap).Str("source", d.Source)
	if ok {
		ev = ev.Uint64("open_file_limit", limit)
	}
	if ok && uint64(d.Cap) <= limit {
		ev = ev.Uint64("descriptors_left", limit-uint64(d.Cap))
	}
	if d.Source == api.MaxConnectionsSourceDerived {
		ev = ev.Uint64("reserve", d.Reserve).
			Str("rule", "cap = min(262144, max(limit - reserve, limit/4)), reserve = max(limit/4, 256 + 8*database.max_connections (64 when unlimited))")
	}
	if cfg.FlightSQL.Enabled {
		ev = ev.Str("flight_sql", "not counted: its connections use the reserve")
	}
	ev.Msg("HTTP API connection cap (server.max_connections)")

	// Go raises the soft limit to the hard limit minus one, so a hard limit of
	// lowNoFileLimit reads lowNoFileLimit-1.
	if ok && limit+1 < lowNoFileLimit {
		logger.Warn().Uint64("open_file_limit", limit).
			Msgf("The open-file limit is low for Arc: raise it (LimitNOFILE, --ulimit nofile, the pod's limits) to at least %d", lowNoFileLimit)
	}
	if floor := api.ReserveFloor(cfg.Database.MaxConnections); ok && d.Source == api.MaxConnectionsSourceConfig && uint64(d.Cap)+floor > limit {
		logger.Warn().Int("max_connections", d.Cap).Uint64("open_file_limit", limit).Uint64("reserve_floor", floor).
			Msgf("server.max_connections leaves fewer than %d descriptors below the open-file limit for Arc's own files (256 + 8 per database.max_connections); a connection flood can still exhaust them", floor)
	}
	return d.Cap
}
