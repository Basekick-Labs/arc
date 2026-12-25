// arcx serve-outcome counters. Untagged for the same reason as the shadow
// counters: plain atomics with no arcx linkage, so a stock build gains no arcx
// symbols and reads as all-zero rather than absent.
//
// WHY these exist (2026-12-24). Until now the serve path counted nothing of its
// own: an engine decline was never counted (only logged, at debug), and an engine
// error was counted only by the SHADOW `error` counter (runServe called the shadow method; the
// separate ArcxServeError only logged). So a serve deployment could not say how
// often arcx answered, how often it routed a query and then fell back to DuckDB,
// or how often it failed — the numbers the no-fallback release gate needs — and a
// serve error read as a shadow error on a node running no shadow comparisons.
//
// The label set is CLOSED and enforced here, exactly as the shadow set is: an
// unknown outcome increments `invalid` with no string attached.

package metrics

import "sync/atomic"

// arcxServeOutcomes is APPEND-ONLY: the index is the storage slot, so reordering
// silently re-labels history.
//
// Every serve-mode engine call lands in exactly ONE bucket, so the sum equals the
// number of times the serve path ran the engine:
//
//	served        — the engine returned a stream and the response took it. Whether
//	                that stream then completed is counted with every other query in
//	                query_engine_executions{engine="arcx"} — so an engine failure
//	                DURING the stream is served + query_engine_executions{arcx,failure},
//	                never `error`.
//	declined      — the engine declined the shape; DuckDB answered
//	error         — the engine failed; DuckDB answered. The alarm bucket.
//	file_removed  — the engine failed because a planned file was removed before it
//	                was read (compaction, retention, a delete); DuckDB answered.
//	                Not evidence that arcx is wrong.
//	no_streamer   — the engine returned a stream but no response streamer is wired;
//	                DuckDB answered. Every production hook wires one, so this reads 0
//	                unless that wiring breaks.
//	canceled      — the engine returned a stream but the response did not take it:
//	                the request's deadline or cancel ended while the engine ran (the
//	                Arrow IPC path checks before streaming). DuckDB then answers the
//	                timeout. This is arcx being too slow, kept out of `served`.
var arcxServeOutcomes = [...]string{
	"served",
	"declined",
	"error",
	"file_removed",
	"no_streamer",
	"canceled",
}

// Exported label constants: the call sites live behind the `arcx_engine` tag,
// which Arc's CI never compiles, so a typo'd literal would compile, land in
// `invalid`, and leave its counter at 0. These make that a build error.
const (
	ServeServed      = "served"
	ServeDeclined    = "declined"
	ServeError       = "error"
	ServeFileRemoved = "file_removed"
	ServeNoStreamer  = "no_streamer"
	ServeCanceled    = "canceled"
)

var (
	arcxServeCounts  [len(arcxServeOutcomes)]atomic.Int64
	arcxServeInvalid atomic.Int64
)

// IncArcxServeOutcome records one serve-mode engine call's outcome. `outcome` must
// be a member of arcxServeOutcomes; anything else counts as invalid WITHOUT
// recording the string.
func (m *Metrics) IncArcxServeOutcome(outcome string) {
	for i := range arcxServeOutcomes {
		if arcxServeOutcomes[i] == outcome {
			arcxServeCounts[i].Add(1)
			return
		}
	}
	arcxServeInvalid.Add(1)
}

// ArcxServeOutcomes returns a copy of the closed label set, in slot order.
func ArcxServeOutcomes() []string {
	out := make([]string, len(arcxServeOutcomes))
	copy(out, arcxServeOutcomes[:])
	return out
}

// arcxServeSnapshot returns every counter, zeros included.
func (m *Metrics) arcxServeSnapshot() map[string]int64 {
	out := make(map[string]int64, len(arcxServeOutcomes)+1)
	for i, name := range arcxServeOutcomes {
		out[name] = arcxServeCounts[i].Load()
	}
	out["invalid"] = arcxServeInvalid.Load()
	return out
}
