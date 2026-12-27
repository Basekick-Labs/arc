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
// number of times the serve path ran the engine (all but stream_refused, below,
// which is a stream-time event of a call counted `served`):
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
//
// Appended later (the slot order above is history, never reordered):
//
//	corrupt         — cf-1: the engine REFUSED a file it proved bad (a footer or page
//	                  that contradicts itself or the Parquet format; an unknown kind
//	                  from a newer engine counts here too). The query FAILED with a
//	                  typed error; DuckDB was NOT run. Before cf-1 this was `error`
//	                  plus a DuckDB answer.
//	limit           — cf-1: the engine refused a file whose decode would need
//	                  resources far beyond its size (the delta-page cap, the schema
//	                  depth/path caps). Not proof the file is bad, but DuckDB's cost
//	                  scales with the same claim, so the query FAILED, DuckDB not run.
//	                  `corrupt` and `limit` include a refusal on the stream's first
//	                  batch, which is answered before any byte is written.
//	stream_refused  — cf-1: a refusal AFTER the response started (an unordered scan
//	                  that had already sent rows). The response is cut (truncated JSON,
//	                  msgpack 500, the Arrow IPC truncation trailer). OUTSIDE the
//	                  per-call sum: the call was already counted `served` when the
//	                  response took the stream, so `served - stream_refused` is the
//	                  streams that were not cut by a refusal.
var arcxServeOutcomes = [...]string{
	"served",
	"declined",
	"error",
	"file_removed",
	"no_streamer",
	"canceled",
	"corrupt",
	"limit",
	"stream_refused",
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
	// cf-1.
	ServeCorrupt       = "corrupt"
	ServeLimit         = "limit"
	ServeStreamRefused = "stream_refused"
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
