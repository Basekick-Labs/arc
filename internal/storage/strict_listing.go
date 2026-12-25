package storage

import (
	"context"
	"errors"
)

// A listing skips an entry that vanishes while it walks: a directory a
// compaction removed after the walk read its parent, a file moved away. For
// most callers that is the right answer (the entry is gone). For a caller
// deciding from the listing that something is ABSENT it is not: a daily
// compaction can remove the hour directories the walk has yet to enter after
// the walk read the day directory, before its output there was listed, and
// the walk then sees neither the inputs nor the output. Such a caller asks
// for a strict listing and treats ErrListingChanged as "list again".

// ErrListingChanged: an entry vanished during a strict listing.
var ErrListingChanged = errors.New("storage changed during the listing")

type strictListingKey struct{}

// WithStrictListing makes LocalBackend's List and ListObjects under ctx fail
// with ErrListingChanged when an entry below the listed prefix vanishes during
// the walk, instead of skipping it. The prefix itself not existing is still
// an empty listing. Object stores list keys, not a tree, and are unaffected.
func WithStrictListing(ctx context.Context) context.Context {
	return context.WithValue(ctx, strictListingKey{}, true)
}

// IsStrictListing reports WithStrictListing on ctx, for a backend wrapper.
func IsStrictListing(ctx context.Context) bool {
	strict, _ := ctx.Value(strictListingKey{}).(bool)
	return strict
}

// vanishedDuringListing is a walk's answer for an entry that does not exist
// (any more): skipped, or ErrListingChanged under WithStrictListing. The
// search root is never a change: an absent prefix lists nothing.
func vanishedDuringListing(ctx context.Context, path, searchPath string) error {
	if path == searchPath {
		return nil
	}
	if IsStrictListing(ctx) {
		return ErrListingChanged
	}
	return nil
}

// onLocalListingEntry, when set (tests), is called by LocalBackend's walks for
// every entry they reach, before handling it.
var onLocalListingEntry func(path string)
