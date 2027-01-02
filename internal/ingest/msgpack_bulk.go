package ingest

import (
	"encoding/binary"
	"math"
	"unicode/utf8"
	"unsafe"

	"github.com/Basekick-Labs/msgpack/v6"
	"github.com/Basekick-Labs/msgpack/v6/msgpcode"
)

// The values of a column nearly always have one type. The functions below
// read a run of such values in one loop over the payload's bytes, instead of
// with three calls into the decoder for each. Each returns how many values it
// read, and leaves the decoder before the first one that it does not take (a
// nil, another type, a truncated payload): the caller decodes that one by
// itself, so all rules about types and refusals stay in one place.

// bulkInts reads integers that fit an int64.
func bulkInts(dec *msgpack.Decoder, dst []int64) int {
	b := dec.Remaining()
	i, pos := 0, 0
	for ; i < len(dst) && pos < len(b); i++ {
		v, size := shortInt(b[pos:])
		if size == 0 {
			break
		}
		dst[i] = v
		pos += size
	}
	return discard(dec, pos, i)
}

// bulkFloats reads floats, and integers that fit an int64: many encoders
// write a whole number as one, also in a column of floats.
func bulkFloats(dec *msgpack.Decoder, dst []float64) int {
	b := dec.Remaining()
	i, pos := 0, 0
	for ; i < len(dst) && pos < len(b); i++ {
		v := b[pos:]
		switch {
		case v[0] == msgpcode.Double && len(v) >= 9:
			dst[i] = math.Float64frombits(binary.BigEndian.Uint64(v[1:]))
			pos += 9
			continue
		case v[0] == msgpcode.Float && len(v) >= 5:
			dst[i] = float64(math.Float32frombits(binary.BigEndian.Uint32(v[1:])))
			pos += 5
			continue
		}
		n, size := shortInt(v)
		if size == 0 {
			break
		}
		dst[i] = float64(n)
		pos += size
	}
	return discard(dec, pos, i)
}

// shortInt is the integer at the start of b and its encoded size, or size 0
// if there is none that is complete and fits an int64. b is not empty.
func shortInt(b []byte) (v int64, size int) {
	switch c := b[0]; {
	case c == msgpcode.Int64 && len(b) >= 9, c == msgpcode.Uint64 && len(b) >= 9 && b[1] < 0x80:
		return int64(binary.BigEndian.Uint64(b[1:])), 9
	case c <= msgpcode.PosFixedNumHigh, c >= msgpcode.NegFixedNumLow:
		return int64(int8(c)), 1
	case c == msgpcode.Uint8 && len(b) >= 2:
		return int64(b[1]), 2
	case c == msgpcode.Int8 && len(b) >= 2:
		return int64(int8(b[1])), 2
	case c == msgpcode.Uint16 && len(b) >= 3:
		return int64(binary.BigEndian.Uint16(b[1:])), 3
	case c == msgpcode.Int16 && len(b) >= 3:
		return int64(int16(binary.BigEndian.Uint16(b[1:]))), 3
	case c == msgpcode.Uint32 && len(b) >= 5:
		return int64(binary.BigEndian.Uint32(b[1:])), 5
	case c == msgpcode.Int32 && len(b) >= 5:
		return int64(int32(binary.BigEndian.Uint32(b[1:]))), 5
	}
	return 0, 0
}

// bulkBools reads booleans.
func bulkBools(dec *msgpack.Decoder, dst []bool) int {
	b := dec.Remaining()
	i := 0
	for ; i < len(dst) && i < len(b) && isBoolCode(b[i]); i++ {
		dst[i] = b[i] == msgpcode.True
	}
	return discard(dec, i, i)
}

// bulkStrings reads strings of up to 255 bytes. They share one allocation of
// exactly their size. It takes a run only if all of it is valid UTF-8. If not,
// valid is false, and the caller must not ask again in this column: each time
// would look through the run again.
func bulkStrings(dec *msgpack.Decoder, dst []string) (read int, valid bool) {
	b := dec.Remaining()
	n, end, size := 0, 0, 0
	for ; n < len(dst); n++ {
		from, to, ok := shortString(b, end)
		if !ok {
			break
		}
		// Every string must start a character, or two invalid ones could
		// make a valid text together.
		if from < to && !utf8.RuneStart(b[from]) {
			return 0, false
		}
		end, size = to, size+to-from
	}
	if n == 0 {
		return 0, true
	}
	text := make([]byte, 0, size)
	for i, pos := 0, 0; i < n; i++ {
		from, to, _ := shortString(b, pos)
		text = append(text, b[from:to]...)
		pos = to
	}
	// text does not change any more, and nothing else refers to it.
	all := unsafe.String(unsafe.SliceData(text), len(text))
	if !ValidateUTF8(all) {
		return 0, false
	}
	for i, pos := 0, 0; i < n; i++ {
		from, to, _ := shortString(b, pos)
		dst[i], all = all[:to-from], all[to-from:]
		pos = to
	}
	return discard(dec, end, n), true
}

// shortString is the span of the text of the string at pos, if it is one with
// a length of up to 255 and all of it is there.
func shortString(b []byte, pos int) (from, to int, ok bool) {
	if pos >= len(b) {
		return 0, 0, false
	}
	switch c := b[pos]; {
	case msgpcode.IsFixedString(c):
		from = pos + 1
		to = from + int(c&msgpcode.FixedStrMask)
	case c == msgpcode.Str8 && pos+1 < len(b):
		from = pos + 2
		to = from + int(b[pos+1])
	default:
		return 0, 0, false
	}
	return from, to, to <= len(b)
}

// discard moves dec past the n values in the next size bytes.
func discard(dec *msgpack.Decoder, size, n int) int {
	if dec.Discard(size) != nil {
		return 0
	}
	return n
}
