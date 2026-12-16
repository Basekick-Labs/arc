package main

import (
	"github.com/basekick-labs/arc/internal/api"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/rs/zerolog"
)

// lowNoFileLimit is the open-file limit below which Arc warns at startup: a
// busy node can use a few hundred descriptors for DuckDB alone (#2093).
const lowNoFileLimit = 4096

// minFileHeadroom is the fewest descriptors an explicit server.max_connections
// should leave below the open-file limit for Arc's own files (#2093).
const minFileHeadroom = 256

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
	if d.Source == api.MaxConnectionsSourceDerived {
		ev = ev.Uint64("reserve", d.Reserve).
			Str("rule", "cap = min(262144, max(limit - reserve, limit/4)), reserve = max(limit/4, 256 + 8*database.max_connections)")
	}
	if cfg.FlightSQL.Enabled {
		ev = ev.Str("flight_sql", "not counted: its connections use the reserve")
	}
	ev.Msg("HTTP API connection cap (server.max_connections)")

	if ok && limit < lowNoFileLimit {
		logger.Warn().Uint64("open_file_limit", limit).
			Msgf("The open-file limit is low for Arc: raise it (LimitNOFILE, --ulimit nofile, the pod's limits) to at least %d", lowNoFileLimit)
	}
	if ok && d.Source == api.MaxConnectionsSourceConfig && uint64(d.Cap)+minFileHeadroom > limit {
		logger.Warn().Int("max_connections", d.Cap).Uint64("open_file_limit", limit).
			Msgf("server.max_connections leaves fewer than %d descriptors below the open-file limit for Arc's own files; a connection flood can still exhaust them", minFileHeadroom)
	}
	return d.Cap
}
