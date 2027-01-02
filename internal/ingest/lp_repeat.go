package ingest

import (
	"bytes"
	"math"
	"strconv"
	"strings"
	"unsafe"
)

// Most writes send line after line with the same measurement and the same
// keys in the same order. lpRepeat reads such a line straight into the
// columns of the line before it: the keys are compared, not parsed, and no
// value is boxed.
//
// It takes only lines whose meaning is beyond doubt: no backslash, quotes only
// around a whole text value, one space between the parts, the keys of an accepted line in its order, and
// values of exactly their columns' types. It answers false for any other
// line, having changed nothing, and the general path (lexLine, lpBuilder.add)
// reads that line from its start. So all rules about names, types and dropped
// points stay there.
type lpRepeat struct {
	b       *lpBuilder
	layouts map[string]*lpLayout
	last    *lpLayout
	left    int // bytes of the body still to read, this line included
	// validUTF8: the whole body is, so text values need no check.
	validUTF8 bool
}

// lpLayout is the keys of an accepted line of one measurement, each with the
// column that its values go to.
type lpLayout struct {
	m           *lpMeasurement
	measurement string
	tags        []lpLayoutKey
	fields      []lpLayoutKey
	// misses counts the layouts learned since one matched a line. At
	// lpMaxLayoutMisses the measurement's lines are no longer tried.
	misses int
	// chunk is where tag and text values are copied to, so that a value
	// costs no allocation of its own. Each measurement has its own, as
	// measurements are flushed, and so let go, separately. Chunks start
	// small and double: a write of many measurements holds little.
	chunk []byte
}

type lpLayoutKey struct {
	prefix string // key and "="
	col    *lpColumn
	// The value of the line being read, until all of it is known to fit.
	raw []byte // a tag's or a text
	num uint64 // an integer, a float's bits, or 1 for true
}

const (
	lpMaxLayoutMisses = 8
	lpFirstValueChunk = 64
	lpValueChunk      = 4096
)

// plainLPName reports whether a name is written in a line as it is.
func plainLPName(s string) bool {
	return s != "" && !strings.ContainsAny(s, "\\\", =\t\n\v\f\r")
}

// learn records the layout of a point that the general path just added. cols
// are the fields' columns, as in lpPoint.
func (r *lpRepeat) learn(p *lpPoint) {
	m := r.b.ms[p.measurement]
	if m == nil {
		return
	}
	old := r.layouts[p.measurement]
	misses := 0
	var chunk []byte
	if old != nil {
		if old.misses >= lpMaxLayoutMisses || old.sameKeys(p) {
			return // a value, not the keys, sent the line to the general path
		}
		misses, chunk = old.misses+1, old.chunk
	}
	l := &lpLayout{m: m, measurement: p.measurement, misses: misses, chunk: chunk,
		tags: make([]lpLayoutKey, 0, len(p.tags)), fields: make([]lpLayoutKey, 0, len(p.fields))}
	plain := plainLPName(p.measurement)
	for _, t := range p.tags {
		plain = plain && plainLPName(t.Key)
		l.tags = append(l.tags, lpLayoutKey{prefix: t.Key + "=", col: m.cols[t.Key]})
	}
	for i, f := range p.fields {
		plain = plain && plainLPName(f.Key)
		l.fields = append(l.fields, lpLayoutKey{prefix: f.Key + "=", col: m.cols[p.cols[i]]})
	}
	if !plain {
		return
	}
	if r.layouts == nil {
		r.layouts = map[string]*lpLayout{}
	}
	r.layouts[p.measurement] = l
	r.last = l
}

// sameKeys reports whether p has the layout's keys in its order.
func (l *lpLayout) sameKeys(p *lpPoint) bool {
	if len(p.tags) != len(l.tags) || len(p.fields) != len(l.fields) {
		return false
	}
	for i := range p.tags {
		if !l.tags[i].is(p.tags[i].Key) {
			return false
		}
	}
	for i := range p.fields {
		if !l.fields[i].is(p.fields[i].Key) {
			return false
		}
	}
	return true
}

func (k *lpLayoutKey) is(key string) bool {
	return len(k.prefix) == len(key)+1 && k.prefix[:len(key)] == key
}

// lpPlainValue returns the bytes of line up to a ',' or ' '. ok is false if
// they hold a byte that needs the general path.
func lpPlainValue(line []byte) (v []byte, ok bool) {
	for i, c := range line {
		switch c {
		case ',', ' ':
			return line[:i], true
		case '\\', '"':
			return nil, false
		}
	}
	return line, true
}

// lpQuotedValue returns the text between the quotes at the start of line, and
// the line after them, which the caller compares with what must follow. ok is
// false for a text with a backslash.
func lpQuotedValue(line []byte) (v, rest []byte, ok bool) {
	end := bytes.IndexByte(line[1:], '"')
	if end < 0 {
		return nil, nil, false
	}
	v, rest = line[1:1+end], line[end+2:]
	return v, rest, bytes.IndexByte(v, '\\') < 0
}

// bytesAsString is b without a copy, for a call that does not keep it.
func bytesAsString(b []byte) string { return unsafe.String(unsafe.SliceData(b), len(b)) }

// parse reads v as a value of the key's column, if it is one without any
// conversion.
func (k *lpLayoutKey) parse(v []byte) bool {
	if len(v) == 0 {
		return false
	}
	switch k.col.kind {
	case LPKindFloat:
		f, err := strconv.ParseFloat(bytesAsString(v), 64)
		k.num = math.Float64bits(f)
		return err == nil
	case LPKindInt:
		if v[len(v)-1] != 'i' {
			return false
		}
		i, err := strconv.ParseInt(bytesAsString(v[:len(v)-1]), 10, 64)
		k.num = uint64(i)
		return err == nil
	case LPKindBool:
		switch string(v) {
		case "t", "T", "true":
			k.num = 1
			return true
		case "f", "F", "false":
			k.num = 0
			return true
		}
	}
	return false
}

// add writes line as one row, or reports false and changes nothing. line has
// no white space at its ends.
func (r *lpRepeat) add(line []byte, precision string) (bool, error) {
	l := r.last
	if l == nil || len(line) == 0 || line[0] == '#' { // a comment
		return false, nil
	}
	if !startsLPMeasurement(line, l.measurement) {
		end := bytes.IndexAny(line, ", ")
		if end < 0 {
			return false, nil
		}
		if l = r.layouts[string(line[:end])]; l == nil {
			return false, nil
		}
	}
	if l.misses >= lpMaxLayoutMisses {
		return false, nil
	}
	rest := line[len(l.measurement):]
	for i := range l.tags {
		k := &l.tags[i]
		if len(rest) <= len(k.prefix) || rest[0] != ',' || string(rest[1:1+len(k.prefix)]) != k.prefix {
			return false, nil
		}
		rest = rest[1+len(k.prefix):]
		v, ok := lpPlainValue(rest)
		if !ok {
			return false, nil
		}
		k.raw, rest = v, rest[len(v):]
	}
	sep := byte(' ')
	for i := range l.fields {
		k := &l.fields[i]
		if len(rest) <= len(k.prefix) || rest[0] != sep || string(rest[1:1+len(k.prefix)]) != k.prefix {
			return false, nil
		}
		rest = rest[1+len(k.prefix):]
		if k.col.kind == LPKindString {
			var ok bool
			if !r.validUTF8 || len(rest) == 0 || rest[0] != '"' {
				return false, nil
			}
			if k.raw, rest, ok = lpQuotedValue(rest); !ok {
				return false, nil
			}
			sep = ','
			continue
		}
		v, ok := lpPlainValue(rest)
		if !ok || !k.parse(v) {
			return false, nil
		}
		rest = rest[len(v):]
		sep = ','
	}
	var ts int64
	if len(rest) == 0 {
		ts = lpNow()
	} else {
		if rest[0] != ' ' {
			return false, nil
		}
		raw, err := strconv.ParseInt(bytesAsString(rest[1:]), 10, 64)
		if err != nil {
			return false, nil
		}
		var ok bool
		if ts, ok = lpMicros(raw, precision); !ok {
			return false, nil
		}
	}

	// All of it fits: from here on the row is written.
	m, b := l.m, r.b
	row := len(m.time)
	m.time = append(m.time, ts)
	if err := b.addCells(int64(m.keys)); err != nil {
		return true, err
	}
	for i := range l.tags {
		l.setText(&l.tags[i], row, r.left)
	}
	for i := range l.fields {
		k := &l.fields[i]
		c := k.col
		if c.kind == LPKindString {
			l.setText(k, row, r.left)
			continue
		}
		c.pad(row)
		switch c.kind {
		case LPKindFloat:
			c.flts = append(c.flts, math.Float64frombits(k.num))
		case LPKindInt:
			c.ints = append(c.ints, int64(k.num))
		default:
			c.bools = append(c.bools, k.num == 1)
		}
		c.filled()
	}
	b.filled += int64(len(l.tags) + len(l.fields))
	l.misses = 0
	r.last = l
	return true, nil
}

// setText writes the key's text at row. left is as in lpRepeat.
func (l *lpLayout) setText(k *lpLayoutKey, row, left int) {
	c := k.col
	c.pad(row)
	// Tags and states repeat: the value of the row before needs no copy.
	if c.n > 0 && c.strs[c.n-1] == string(k.raw) {
		c.strs = append(c.strs, c.strs[c.n-1])
	} else {
		c.strs = append(c.strs, l.copyValue(k.raw, left))
	}
	c.filled()
}

// filled counts a value that was appended to the column.
func (c *lpColumn) filled() {
	if c.valid != nil {
		c.valid = append(c.valid, true)
	}
	c.n++
}

func startsLPMeasurement(line []byte, name string) bool {
	return len(line) > len(name) && string(line[:len(name)]) == name && (line[len(name)] == ',' || line[len(name)] == ' ')
}

// copyValue is v as a string that does not alias the request's body. A chunk
// is never larger than what is left of the body.
func (l *lpLayout) copyValue(v []byte, left int) string {
	if len(v) == 0 {
		return ""
	}
	if len(v) > cap(l.chunk)-len(l.chunk) {
		if len(v) > lpValueChunk/8 {
			return string(v)
		}
		size := min(max(2*cap(l.chunk), lpFirstValueChunk), lpValueChunk, left)
		l.chunk = make([]byte, 0, max(len(v), size))
	}
	n := len(l.chunk)
	l.chunk = append(l.chunk, v...)
	return bytesAsString(l.chunk[n:])
}
