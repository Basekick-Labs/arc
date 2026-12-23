package main

import (
	"context"

	"github.com/basekick-labs/arc/internal/shutdown"
	"github.com/basekick-labs/arc/internal/telemetry"
)

// priorityTelemetryFinal puts the final telemetry beacon after every other
// component: the buffer flush, the WAL, the databases (#2104).
const priorityTelemetryFinal = shutdown.PriorityDatabase + 10

// telemetryShutdown stops the telemetry collector and sends its final
// beacon. It is the last component, not a hook, because every hook runs
// before every component: as a hook, a beacon to an unreachable endpoint
// took its own fixed 5 s whatever the deadline, which at
// server.shutdown_timeout=5 was the whole budget, and the coordinator then
// skipped the buffer flush, the WAL close and the database close (#2104).
// Last, it can only spend what the others leave, and Stop bounds the beacon
// by that. It is best effort: skipped once the deadline has passed without
// failing the shutdown, and it never returns an error.
type telemetryShutdown struct {
	stop func(context.Context)
}

func (t telemetryShutdown) CloseContext(ctx context.Context) error {
	t.stop(ctx)
	return nil
}

func (t telemetryShutdown) Close() error { return t.CloseContext(context.Background()) }

func (telemetryShutdown) ShutdownBestEffort() {}

// registerTelemetryShutdown registers the collector's stop as the final
// component. The periodic loop keeps running until then; it touches no
// state the other components close.
func registerTelemetryShutdown(c *shutdown.Coordinator, collector *telemetry.Collector) {
	c.Register("telemetry", telemetryShutdown{stop: collector.Stop}, priorityTelemetryFinal)
}
