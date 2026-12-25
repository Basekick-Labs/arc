package pruning

import (
	"context"
	"fmt"
	"time"
)

// queryNowCtxKey keys the instant WithQueryNow pins.
type queryNowCtxKey struct{}

// PinNow is t as a request's now(): UTC, truncated to the microsecond, the
// resolution of DuckDB's now() and of Arc's timestamps. A pin carrying
// nanoseconds would put a router-emitted bound between two microseconds
// DuckDB can tell apart, on neither.
func PinNow(t time.Time) time.Time { return t.UTC().Truncate(time.Microsecond) }

// WithQueryNow pins the instant every reader of ctx takes now() and
// current_timestamp to be: the pruner's time range (so the file list), the
// transform cache key, and the arcx router's evaluated time bounds. One
// instant for all of them is what keeps a relative bound from falling into an
// hour the file list was built without.
//
// The invariant the pin must keep: it is not earlier than any instant that
// produced the file list the query reads. A later pin moves a relative lower
// bound later, inside files already listed; an earlier one would move it
// before the oldest listed hour, and rows there would be lost without either
// engine noticing (both read the same list). The caller installs it once per
// request, after any wait and before the SQL transform, from now.
func WithQueryNow(ctx context.Context, now time.Time) context.Context {
	return context.WithValue(ctx, queryNowCtxKey{}, PinNow(now))
}

// QueryNow returns the instant WithQueryNow pinned on ctx.
func QueryNow(ctx context.Context) (time.Time, bool) {
	t, ok := ctx.Value(queryNowCtxKey{}).(time.Time)
	return t, ok
}

// nowFor is ctx's pinned instant, or the clock for a caller that pins none
// (a DELETE pins its own and calls ExtractTimeRangeAt; the other callers kept
// reading the clock).
func nowFor(ctx context.Context) time.Time {
	if t, ok := QueryNow(ctx); ok {
		return t
	}
	return time.Now().UTC()
}

// QuotedIntervalAt is now plus (or minus) the interval a quoted INTERVAL
// literal spells, lit being its content ('30 days' → "30 days"): exactly the
// form the time-range scanner reads as a bound, one whole number and one unit
// of second through month or week. Anything else is an error, never a guess.
func QuotedIntervalAt(now time.Time, isAddition bool, lit string) (time.Time, error) {
	q := quotedInterval.FindStringSubmatch(lit)
	if q == nil {
		return time.Time{}, fmt.Errorf("interval literal %q is not one whole number and one unit", lit)
	}
	return evaluateRelativeTimeAt(now, q[1], q[2], isAddition)
}

// IntervalAt is now plus (or minus) the unquoted INTERVAL <amount> <unit>,
// with QuotedIntervalAt's grammar.
func IntervalAt(now time.Time, isAddition bool, amount, unit string) (time.Time, error) {
	return evaluateRelativeTimeAt(now, amount, unit, isAddition)
}
