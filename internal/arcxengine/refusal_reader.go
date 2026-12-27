// UNTAGGED, like corrupt.go: the reader that turns the engine's stream carrier into
// an ErrCorrupt is plain Go over array.RecordReader, so the default build tests it.

package arcxengine

import (
	"sync"

	"github.com/apache/arrow-go/v18/arrow/array"
)

// refusalReader is the engine's imported stream with its refusal carrier read in
// ONE place, the innermost, before any wrapper (relabel, the removed-file check, the
// transcoders' "%w" prefixes) changes the error's text: Err returns an *ErrCorrupt
// for the carrier and the engine's error unchanged otherwise.
//
// It also holds the first batch, which checkFirstBatch read: Next hands that batch
// out once before reading on. RecordBatch, Record, Schema, Retain and Release go
// straight to the engine reader through embedding; its current batch is the peeked
// one until the second Next, so nothing is copied or retained.
type refusalReader struct {
	array.RecordReader
	pending bool // the peeked batch has not been handed out yet
	done    bool // the engine reader returned false: never call its Next again

	once sync.Once
	err  error
}

func (r *refusalReader) Next() bool {
	if r.pending {
		r.pending = false
		return true
	}
	if r.done {
		return false
	}
	if !r.RecordReader.Next() {
		r.done = true
		return false
	}
	return true
}

func (r *refusalReader) Err() error {
	inner := r.RecordReader.Err()
	if inner == nil {
		return nil
	}
	r.once.Do(func() {
		r.err = inner
		if c, ok := streamRefusal(inner); ok {
			r.err = c
		}
	})
	return r.err
}

// checkFirstBatch reads the stream's first batch before the caller writes a byte, so
// a refusal there (an unordered scan's first file) is answered like a refusal at the
// entry: a typed error, not a success header followed by a truncated body. It
// returns the reader to use (replaying that batch), or the refusal; on a refusal the
// caller still owns, and must release, r. Any other first-batch outcome (a batch, a
// clean end, a plain error) is replayed unchanged, so the paths that handle those
// see what they always saw.
func checkFirstBatch(r array.RecordReader) (array.RecordReader, error) {
	rr := &refusalReader{RecordReader: r}
	if r.Next() {
		rr.pending = true
		return rr, nil
	}
	rr.done = true
	if c, ok := streamRefusal(r.Err()); ok {
		return nil, c
	}
	return rr, nil
}
