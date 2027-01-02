package ingest

import (
	"bytes"
	"fmt"
	"io"
	"math"

	"github.com/Basekick-Labs/msgpack/v6"
	"github.com/Basekick-Labs/msgpack/v6/msgpcode"
)

// TypedColumnarRecord is the typed-decode counterpart of models.ColumnarRecord:
// the msgpack columnar payload decoded straight into typed column slices,
// skipping the per-value interface boxing of the generic decode path.
// Produced only by tryDecodeColumnarTyped; consumed by ArrowBuffer.Write.
type TypedColumnarRecord struct {
	Measurement string
	Batch       *TypedColumnBatch
	NumRecords  int
	// RawPayload holds the original msgpack bytes for the zero-copy WAL path,
	// exactly like ColumnarRecord.RawPayload.
	RawPayload []byte
}

// maxTypedPreallocElems mirrors the fork's sliceAllocLimit: a forged msgpack
// length header must not be able to force a huge upfront allocation. Columns
// claiming more elements than this fall back to the generic decode path,
// which carries its own alloc-bomb guard.
const maxTypedPreallocElems = 1 << 20

// maxBulkMisses is how often a column may fail to start a run (see
// msgpack_bulk.go) before it is decoded value by value.
const maxBulkMisses = 8

// column type classes for the per-element dispatch
type colClass uint8

const (
	clsUnknown colClass = iota
	clsInt
	clsFloat
	clsStr
	clsBool
)

func isMapCode(c byte) bool {
	return msgpcode.IsFixedMap(c) || c == msgpcode.Map16 || c == msgpcode.Map32
}

func isArrayCode(c byte) bool {
	return msgpcode.IsFixedArray(c) || c == msgpcode.Array16 || c == msgpcode.Array32
}

func isIntCode(c byte) bool {
	if msgpcode.IsFixedNum(c) {
		return true
	}
	switch c {
	case msgpcode.Int8, msgpcode.Int16, msgpcode.Int32, msgpcode.Int64,
		msgpcode.Uint8, msgpcode.Uint16, msgpcode.Uint32, msgpcode.Uint64:
		return true
	}
	return false
}

func isFloatCode(c byte) bool {
	return c == msgpcode.Float || c == msgpcode.Double
}

func isStrCode(c byte) bool {
	// Deliberately excludes Bin8/16/32: the typed path has no binary column
	// class, so it must not accept bin. Bin falls back to the generic
	// decoder, which boxes it as []byte; convertColumnsToTyped stores that as
	// a binary column (#440).
	return msgpcode.IsFixedString(c) || c == msgpcode.Str8 || c == msgpcode.Str16 || c == msgpcode.Str32
}

// skipScalar skips a value the typed path ignores, if every part of it is
// plain: nil, bool, number, string, binary, or arrays and string-keyed maps
// of those (at most 32 deep). Anything else (an extension, a map with a
// non-string key) is left to the generic path, which decodes every value of
// the payload and refuses some of them (an unknown extension, a nil key).
func skipScalar(dec *msgpack.Decoder) bool {
	return skipPlain(dec, 32)
}

func skipPlain(dec *msgpack.Decoder, depth int) bool {
	if depth == 0 {
		return false
	}
	c, err := dec.PeekCode()
	if err != nil {
		return false
	}
	switch {
	case c == 0xc0, isBoolCode(c), isIntCode(c), isFloatCode(c), isStrCode(c), c == 0xc4, c == 0xc5, c == 0xc6:
		return dec.Skip() == nil
	case isArrayCode(c):
		n, err := dec.DecodeArrayLen()
		if err != nil {
			return false
		}
		for i := 0; i < n; i++ {
			if !skipPlain(dec, depth-1) {
				return false
			}
		}
		return true
	case isMapCode(c):
		n, err := dec.DecodeMapLen()
		if err != nil {
			return false
		}
		for i := 0; i < n; i++ {
			kc, err := dec.PeekCode()
			if err != nil || !isStrCode(kc) || dec.Skip() != nil {
				return false
			}
			if !skipPlain(dec, depth-1) {
				return false
			}
		}
		return true
	}
	return false
}

func isBoolCode(c byte) bool {
	return c == msgpcode.True || c == msgpcode.False
}

// tryDecodeTyped is the typed fast path for the payload shapes clients send
// columnar data in: one columnar map, a top-level array of columnar maps
// (Telegraf's Arc output, for more than one measurement), or {"batch": [...]}
// (the Python client's encode_batch). Each array or batch item is decoded by
// tryDecodeColumnarTyped from its own bytes, which become its RawPayload, so
// its WAL entry stores the client's bytes as a single map's does. All or
// nothing: if any item can't take the typed path, the whole payload goes to
// the generic path, which stays the authority on accept/reject (including
// reporting a bad item as a partial-write drop, #1434).
func (d *MessagePackDecoder) tryDecodeTyped(data []byte) ([]interface{}, bool) {
	if len(data) == 0 {
		return nil, false
	}
	switch c := data[0]; {
	case isArrayCode(c):
		n, pos, ok := msgpackHeader(data, 0, true)
		if !ok || n == 0 || n > len(data)-pos {
			return nil, false // an empty array is the generic path's answer
		}
		recs := make([]interface{}, 0, n)
		for i := 0; i < n; i++ {
			end, ok := msgpackValueEnd(data, pos)
			if !ok {
				return nil, false
			}
			rec, ok := d.tryDecodeItemTyped(data[pos:end])
			if !ok {
				return nil, false // stop at the first item the typed path can't take
			}
			recs = append(recs, rec)
			pos = end
		}
		if pos != len(data) {
			return nil, false
		}
		return recs, true
	case isMapCode(c):
		if rec, ok := d.tryDecodeColumnarTyped(data); ok {
			return []interface{}{rec}, true
		}
		items, ok := batchItemSpans(data)
		if !ok || len(items) == 0 {
			return nil, false
		}
		recs := make([]interface{}, 0, len(items))
		for _, it := range items {
			rec, ok := d.tryDecodeItemTyped(data[it[0]:it[1]])
			if !ok {
				return nil, false
			}
			recs = append(recs, rec)
		}
		return recs, true
	}
	return nil, false
}

func (d *MessagePackDecoder) tryDecodeItemTyped(item []byte) (*TypedColumnarRecord, bool) {
	return d.tryDecodeColumnarTyped(item) // refuses anything but a map
}

// batchItemSpans is the byte spans of the items of {"batch": [...], ...}: a
// map whose keys are all strings, with exactly one "batch" key holding an
// array, and whose other values are plain (skipPlain), so the generic path
// would read the map the same way (it ignores the other keys). False
// otherwise. Items are only framed here; the caller decodes them.
func batchItemSpans(data []byte) ([][2]int, bool) {
	r := bytes.NewReader(data)
	dec := msgpack.NewDecoder(r)
	nkeys, err := dec.DecodeMapLen()
	if err != nil || nkeys <= 0 || nkeys > r.Len() {
		return nil, false
	}
	var items [][2]int
	found := false
	for k := 0; k < nkeys; k++ {
		c, err := dec.PeekCode()
		if err != nil || !isStrCode(c) {
			return nil, false
		}
		key, err := dec.DecodeString()
		if err != nil {
			return nil, false
		}
		if key != "batch" {
			if !skipPlain(dec, 32) {
				return nil, false
			}
			continue
		}
		if found {
			return nil, false // repeated key: the generic path keeps the last
		}
		found = true
		pos := len(data) - r.Len()
		n, next, ok := msgpackHeader(data, pos, true)
		if !ok || n > len(data)-next {
			return nil, false
		}
		items = make([][2]int, 0, n)
		pos = next
		for i := 0; i < n; i++ {
			end, ok := msgpackValueEnd(data, pos)
			if !ok {
				return nil, false
			}
			items = append(items, [2]int{pos, end})
			pos = end
		}
		if _, err := r.Seek(int64(pos), io.SeekStart); err != nil {
			return nil, false
		}
	}
	if !found || r.Len() != 0 {
		return nil, false
	}
	return items, true
}

// tryDecodeColumnarTyped attempts to decode a top-level single-map columnar
// payload ({m: "...", columns: {...}}) directly into typed column slices.
//
// Contract: it either fully succeeds — producing a record whose typed data,
// validity, and inferred types are IDENTICAL to what the generic decode +
// convertColumnsToTyped would have produced — or it returns ok=false having
// caused no side effects, and the caller runs the generic path. It never
// surfaces an error to the user: every decision it cannot reproduce
// (mixed types, bin columns, string time, uint64 overflow, nested values,
// batch format, ...) is delegated to the generic path by falling back, which guarantees the
// user-visible accept/reject behavior is byte-identical to the pre-typed
// decoder. Double-decoding is the cost of a fallback: irrelevant for
// rejected requests, and accepted for bin columns (#440), which are rare.
//
// Scope (deliberate, per the validated design): top-level single-map payloads
// only. Batch format, array format, row format, and payloads for deployments
// with configured decimal columns take the generic path unchanged.
func (d *MessagePackDecoder) tryDecodeColumnarTyped(data []byte) (*TypedColumnarRecord, bool) {
	dec := msgpack.GetDecoder()
	defer msgpack.PutDecoder(dec)
	dec.ResetBytes(data)

	c, err := dec.PeekCode()
	if err != nil || !isMapCode(c) {
		return nil, false
	}
	nkeys, err := dec.DecodeMapLen()
	if err != nil || nkeys <= 0 {
		return nil, false
	}

	var (
		measurement    string
		tagKeys        []string
		haveTagKeys    bool
		haveM, haveCol bool
		typed          map[string]interface{}
		validity       map[string][]bool
		numRecords     int
		sanitized      int
	)

	for k := 0; k < nkeys; k++ {
		kc, err := dec.PeekCode()
		if err != nil || !isStrCode(kc) {
			return nil, false
		}
		key, err := dec.DecodeString()
		if err != nil {
			return nil, false
		}
		switch key {
		case "batch":
			// Batch format takes precedence over columns in the generic
			// decoder regardless of key order — defer to it entirely.
			return nil, false
		case "m":
			if haveM {
				return nil, false // duplicate key — let the generic path decide
			}
			m, ok := decodeMeasurementTyped(dec)
			if !ok {
				return nil, false
			}
			measurement = m
			haveM = true
		case "columns":
			if haveCol {
				return nil, false
			}
			t, v, n, s, ok := d.decodeTypedColumns(dec, len(data))
			if !ok {
				return nil, false
			}
			typed, validity, numRecords, sanitized = t, v, n, s
			haveCol = true
		case "tag_keys":
			if haveTagKeys {
				return nil, false
			}
			haveTagKeys = true

			code, err := dec.PeekCode()
			if err != nil || !isArrayCode(code) {
				return nil, false
			}
			n, err := dec.DecodeArrayLen()
			if err != nil || n > 256 {
				return nil, false
			}
			tagKeys = make([]string, 0, n)
			for i := 0; i < n; i++ {
				code, err := dec.PeekCode()
				if err != nil || !isStrCode(code) {
					return nil, false
				}
				tag, err := dec.DecodeString()
				if err != nil {
					return nil, false
				}
				tagKeys = append(tagKeys, tag)
			}
		default:
			if !skipScalar(dec) {
				return nil, false
			}
		}
	}

	if !haveM || !haveCol {
		return nil, false
	}

	// Missing/omitted time column: leave it to the generic path, which
	// generates the time and keeps it in the WAL entry (#1207): this path
	// stores the client's payload raw, which has no time to replay.
	if _, ok := typed["time"]; !ok {
		return nil, false
	}

	if sanitized > 0 {
		d.logger.Warn().
			Str("measurement", measurement).
			Int("sanitized_fields", sanitized).
			Msg("Sanitized non-UTF8 characters in string columns")
	}

	batch := &TypedColumnBatch{
		Data:       typed,
		Validity:   validity,
		TagColumns: tagKeys,
		Signature:  getColumnSignature(typed),
	}
	return &TypedColumnarRecord{
		Measurement: measurement,
		Batch:       batch,
		NumRecords:  numRecords,
		RawPayload:  data,
	}, true
}

// decodeMeasurementTyped decodes the "m" value with extractMeasurement's
// semantics: string as-is; integer becomes "measurement_<v>"; anything else
// is not eligible (the generic path produces the rejection).
func decodeMeasurementTyped(dec *msgpack.Decoder) (string, bool) {
	c, err := dec.PeekCode()
	if err != nil {
		return "", false
	}
	switch {
	case isStrCode(c):
		s, err := dec.DecodeString()
		if err != nil {
			return "", false
		}
		return s, true
	case c == msgpcode.Uint64:
		v, err := dec.DecodeUint64()
		if err != nil {
			return "", false
		}
		return fmt.Sprintf("measurement_%d", v), true
	case isIntCode(c):
		v, err := dec.DecodeInt64()
		if err != nil {
			return "", false
		}
		return fmt.Sprintf("measurement_%d", v), true
	default:
		return "", false
	}
}

// decodeTypedColumns decodes the columns map into typed slices.
// Returns (data, validity, numRecords, sanitizedCount, ok).
// size is the payload's length: a column cannot have more values than the
// payload has bytes (each takes at least one), so a larger declared count is
// refused before anything is allocated for it.
func (d *MessagePackDecoder) decodeTypedColumns(dec *msgpack.Decoder, size int) (map[string]interface{}, map[string][]bool, int, int, bool) {
	c, err := dec.PeekCode()
	if err != nil || !isMapCode(c) {
		return nil, nil, 0, 0, false
	}
	ncols, err := dec.DecodeMapLen()
	if err != nil || ncols <= 0 {
		return nil, nil, 0, 0, false
	}

	colsHint := ncols
	if colsHint > 256 {
		colsHint = 256
	}
	typed := make(map[string]interface{}, colsHint)
	// Always non-nil, matching convertColumnsToTyped's return shape exactly
	// (per-column PRESENCE still only when nulls exist).
	validity := make(map[string][]bool)
	expected := -1
	sanitized := 0
	// The generic path decodes a map, so a repeated key keeps only its LAST
	// value (dropped if that is not an array). A repeated array column is
	// refused below; a non-array value before an array of the same name is
	// skipped, so the array is kept, as the generic path keeps it.

	for i := 0; i < ncols; i++ {
		kc, err := dec.PeekCode()
		if err != nil || !isStrCode(kc) {
			return nil, nil, 0, 0, false
		}
		name, err := dec.DecodeString()
		if err != nil {
			return nil, nil, 0, 0, false
		}
		if _, dup := typed[name]; dup {
			return nil, nil, 0, 0, false // duplicate column key
		}
		vc, err := dec.PeekCode()
		if err != nil {
			return nil, nil, 0, 0, false
		}
		if !isArrayCode(vc) {
			// The generic path silently drops non-array column values
			// (mapToPayload keeps only arrays). Match it: skip the value.
			if !skipScalar(dec) {
				return nil, nil, 0, 0, false
			}
			continue
		}
		n, err := dec.DecodeArrayLen()
		if err != nil || n <= 0 || n > maxTypedPreallocElems || n > size {
			// Empty columns and oversized length claims go to the generic
			// path (which errors on mismatch / guards allocation).
			return nil, nil, 0, 0, false
		}
		if expected == -1 {
			expected = n
		} else if n != expected {
			// Length mismatch — the generic path produces the error.
			return nil, nil, 0, 0, false
		}

		if name == "time" {
			arr, ok := decodeTimeColumnTyped(dec, n)
			if !ok {
				return nil, nil, 0, 0, false
			}
			typed[name] = arr
			continue
		}

		colData, colValid, sanCount, ok := d.decodeValueColumnTyped(dec, n)
		if !ok {
			return nil, nil, 0, 0, false
		}
		typed[name] = colData
		if colValid != nil {
			validity[name] = colValid
		}
		sanitized += sanCount
	}

	if len(typed) == 0 || expected <= 0 {
		return nil, nil, 0, 0, false
	}
	return typed, validity, expected, sanitized, true
}

// decodeTimeColumnTyped decodes the time column with the combined semantics
// of normalizeTimestamps + convertColumnsToTyped's time chokepoint:
//   - unit auto-detected from element 0 (NOT first-non-nil — matches
//     normalizeTimestamps, which reads timeCol[0])
//   - any nil element rejects (groupByHour reads times with no validity)
//   - string time rejects (VARCHAR time would wedge compaction)
//   - floats truncate via toInt64 semantics
//
// All rejects are expressed as ok=false → generic path produces the error.
func decodeTimeColumnTyped(dec *msgpack.Decoder, n int) ([]int64, bool) {
	arr := make([]int64, n)
	for i := bulkInts(dec, arr); i < n; i++ {
		c, err := dec.PeekCode()
		if err != nil {
			return nil, false
		}
		var ts int64
		switch {
		case c == msgpcode.Uint64:
			v, err := dec.DecodeUint64()
			if err != nil {
				return nil, false
			}
			// toInt64Timestamp casts uint64 to int64 unconditionally; values
			// above MaxInt64 wrap there too. Match exactly.
			ts = int64(v)
		case isIntCode(c):
			v, err := dec.DecodeInt64()
			if err != nil {
				return nil, false
			}
			ts = v
		case isFloatCode(c):
			f, err := dec.DecodeFloat64()
			if err != nil {
				return nil, false
			}
			ts = int64(f)
		default:
			// nil, string, bool, bin, nested — the generic path rejects all
			// of these for time.
			return nil, false
		}
		arr[i] = ts
	}

	// Unit detection from element 0, mirroring normalizeTimestamps.
	var multiplier int64
	switch ts := arr[0]; {
	case ts < 1e10:
		multiplier = 1_000_000 // seconds
	case ts < 1e13:
		multiplier = 1000 // milliseconds
	case ts < 1e16:
		return arr, true // microseconds
	default: // nanoseconds
		for i := range arr {
			arr[i] /= 1000
		}
		return arr, true
	}
	for i := range arr {
		arr[i] *= multiplier
	}
	return arr, true
}

// decodeValueColumnTyped decodes one non-time column. The type class is
// decided by the first non-nil element (matching firstNonNil +
// convertColumnsToTyped), with the same coercion rules:
//   - int class: later ints/floats coerce via toInt64 (uint64 > MaxInt64
//     rejects, floats truncate after bounds check); strings/bools/bin reject
//   - float class: later ints coerce via toFloat64; strings/bools/bin reject
//   - string class: strings only (UTF-8 sanitized inline); everything else
//     rejects
//   - bool class: bools only
//   - all-nil column: []string with all-false validity (#337 semantics)
//
// Validity is returned non-nil ONLY when at least one nil was seen,
// preserving convertColumnsToTyped's presence contract.
func (d *MessagePackDecoder) decodeValueColumnTyped(dec *msgpack.Decoder, n int) (interface{}, []bool, int, bool) {
	class := clsUnknown
	var (
		i64s  []int64
		f64s  []float64
		strs  []string
		bools []bool
		valid []bool
	)
	sanitized := 0

	// valid is allocated lazily on the first nil, so valid != nil doubles as
	// the "column has nulls" marker (validity presence contract).
	markNil := func(i int) {
		if valid == nil {
			valid = make([]bool, n)
			// entries before i were valid (nil marks skipped setting them)
			for j := 0; j < i; j++ {
				valid[j] = true
			}
		}
	}
	// markValid marks the k values from i.
	markValid := func(i, k int) {
		if valid != nil {
			for j := i; j < i+k; j++ {
				valid[j] = true
			}
		}
	}
	// misses counts the values that no run could start with. A column with
	// many of them is decoded one by one from there on.
	misses := 0

	for i := 0; i < n; i++ {
		c, err := dec.PeekCode()
		if err != nil {
			return nil, nil, 0, false
		}
		if c == msgpcode.Nil {
			if err := dec.DecodeNil(); err != nil {
				return nil, nil, 0, false
			}
			markNil(i)
			continue
		}

		if class == clsUnknown {
			switch {
			case isIntCode(c):
				class = clsInt
				i64s = make([]int64, n)
			case isFloatCode(c):
				class = clsFloat
				f64s = make([]float64, n)
			case isStrCode(c):
				class = clsStr
				strs = make([]string, n)
			case isBoolCode(c):
				class = clsBool
				bools = make([]bool, n)
			default:
				// bin (generic path stores it as binary, #440), nested
				// array/map, ext (generic path rejects) — fall back.
				return nil, nil, 0, false
			}
		}

		// A run of values of the class at once; what follows decodes the
		// next value by itself.
		if misses < maxBulkMisses {
			run := 0
			switch class {
			case clsInt:
				run = bulkInts(dec, i64s[i:])
			case clsFloat:
				run = bulkFloats(dec, f64s[i:])
			case clsStr:
				var valid bool
				if run, valid = bulkStrings(dec, strs[i:]); !valid {
					misses = maxBulkMisses
				}
			case clsBool:
				run = bulkBools(dec, bools[i:])
			}
			if run > 0 {
				markValid(i, run)
				i += run - 1
				continue
			}
			misses++
		}

		switch class {
		case clsInt:
			v, ok := decodeIntElemAsInt64(dec, c)
			if !ok {
				return nil, nil, 0, false
			}
			i64s[i] = v
		case clsFloat:
			v, ok := decodeElemAsFloat64(dec, c)
			if !ok {
				return nil, nil, 0, false
			}
			f64s[i] = v
		case clsStr:
			if !isStrCode(c) {
				return nil, nil, 0, false
			}
			s, err := dec.DecodeString()
			if err != nil {
				return nil, nil, 0, false
			}
			if sane, modified := SanitizeUTF8(s); modified {
				s = sane
				sanitized++
			}
			strs[i] = s
		case clsBool:
			if !isBoolCode(c) {
				return nil, nil, 0, false
			}
			b, err := dec.DecodeBool()
			if err != nil {
				return nil, nil, 0, false
			}
			bools[i] = b
		}
		markValid(i, 1)
	}

	if class == clsUnknown {
		// Every element was nil: all-null string column, all-false validity
		// (#337 — the column must exist so queries bind).
		return make([]string, n), make([]bool, n), 0, true
	}

	var data interface{}
	switch class {
	case clsInt:
		data = i64s
	case clsFloat:
		data = f64s
	case clsStr:
		data = strs
	case clsBool:
		data = bools
	}
	return data, valid, sanitized, true
}

// decodeIntElemAsInt64 decodes one element into an int-class column with
// toInt64's exact coercion semantics.
func decodeIntElemAsInt64(dec *msgpack.Decoder, c byte) (int64, bool) {
	switch {
	case c == msgpcode.Uint64:
		v, err := dec.DecodeUint64()
		if err != nil || v > math.MaxInt64 {
			// toInt64 rejects uint64 values above MaxInt64.
			return 0, false
		}
		return int64(v), true
	case isIntCode(c):
		v, err := dec.DecodeInt64()
		if err != nil {
			return 0, false
		}
		return v, true
	case isFloatCode(c):
		f, err := dec.DecodeFloat64()
		if err != nil {
			return 0, false
		}
		// Share the generic path's exact bounds and non-finite checks so
		// payload format cannot change whether an integer column is accepted.
		return toInt64(f)
	default:
		return 0, false
	}
}

// decodeElemAsFloat64 decodes one element into a float-class column with
// toFloat64's coercion semantics (all numeric kinds accepted, no bounds).
func decodeElemAsFloat64(dec *msgpack.Decoder, c byte) (float64, bool) {
	switch {
	case c == msgpcode.Uint64:
		v, err := dec.DecodeUint64()
		if err != nil {
			return 0, false
		}
		return float64(v), true
	case isIntCode(c):
		v, err := dec.DecodeInt64()
		if err != nil {
			return 0, false
		}
		return float64(v), true
	case isFloatCode(c):
		f, err := dec.DecodeFloat64()
		if err != nil {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}
