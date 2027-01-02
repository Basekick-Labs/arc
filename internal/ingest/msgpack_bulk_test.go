package ingest

import (
	"encoding/binary"
	"fmt"
	"maps"
	"math"
	"math/rand"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

func be(code byte, size int, v uint64) []byte {
	b := binary.BigEndian.AppendUint64(nil, v)
	return append([]byte{code}, b[8-size:]...)
}

func rawStr(code byte, s string) []byte {
	switch code {
	case 0xd9:
		return append([]byte{code, byte(len(s))}, s...)
	case 0xda:
		return append(be(code, 2, uint64(len(s))), s...)
	}
	return append([]byte{0xa0 | byte(len(s))}, s...)
}

// rawValues are encoded values of each type: every integer and float code,
// the ends of their ranges, and texts that are valid only together.
var rawValues = map[string][][]byte{
	"int":   {{0}, {0x7f}, {0xe0}, {0xff}, be(0xcc, 1, 255), be(0xcd, 2, 65535), be(0xce, 4, math.MaxUint32), be(0xcf, 8, math.MaxInt64), be(0xd0, 1, 0x80), be(0xd1, 2, 0x8000), be(0xd2, 4, 0x80000000), be(0xd3, 8, 1<<63), be(0xd3, 8, 42)},
	"float": {be(0xcb, 8, math.Float64bits(1.5)), be(0xcb, 8, math.Float64bits(-7)), be(0xcb, 8, math.Float64bits(math.Inf(1))), be(0xcb, 8, 0x7ff8000000000001), be(0xca, 4, uint64(math.Float32bits(0.1))), be(0xca, 4, 0x7fc00001)},
	"str":   {rawStr(0, ""), rawStr(0, "a"), rawStr(0, "é"), rawStr(0xd9, strings.Repeat("x", 200)), rawStr(0xd9, "short"), rawStr(0xd9, ""), rawStr(0, strings.Repeat("z", 31))},
	"bool":  {{0xc2}, {0xc3}},
	"odd":   {{0xc0}, {0xc0}, be(0xcf, 8, 1<<63), rawStr(0, "\xc3"), rawStr(0, "\xa9"), rawStr(0xda, strings.Repeat("y", 300)), {0xc4, 1, 'b'}, {0x90}, {0x80}},
}

// rawColumnsPayload is a columnar payload with columns mostly of one type.
func rawColumnsPayload(r *rand.Rand) []byte {
	kinds := []string{"int", "float", "str", "bool"}
	pick := func(k string) []byte { v := rawValues[k]; return v[r.Intn(len(v))] }
	n := 1 + r.Intn(40)
	column := func(name, kind string, odds int) []byte {
		b := append(rawStr(0, name), be(0xdc, 2, uint64(n))...)
		for range n {
			switch {
			case odds > 0 && r.Intn(odds) == 0:
				b = append(b, pick("odd")...)
			case odds > 0 && r.Intn(odds*4) == 0:
				b = append(b, pick(kinds[r.Intn(4)])...)
			default:
				b = append(b, pick(kind)...)
			}
		}
		return b
	}
	out := append([]byte{0x82}, rawStr(0, "m")...)
	out = append(out, rawStr(0, "cpu")...)
	out = append(append(out, rawStr(0, "columns")...), 0x84)
	timeKind := "int"
	if r.Intn(8) == 0 {
		timeKind = "float"
	}
	out = append(out, column("time", timeKind, []int{0, 0, 0, 60}[r.Intn(4)])...)
	for _, name := range []string{"a", "b", "c"} {
		out = append(out, column(name, kinds[r.Intn(4)], []int{0, 0, 30, 5}[r.Intn(4)])...)
	}
	return out
}

func TestBulkDecodeMatchesGenericDecode(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	hits := 0
	for range 20000 {
		payload := rawColumnsPayload(r)
		if r.Intn(5) == 0 {
			payload = payload[:r.Intn(len(payload))] // cut short anywhere
		}
		sameAsGenericDecode(t, payload)
		if _, ok := newTypedTestDecoder(true).tryDecodeTyped(payload); ok {
			hits++
		}
	}
	require.Greater(t, hits, 5000, "payloads that the typed path took")
}

// Every value alone, before, between and after values of each type.
func TestBulkDecodePairs(t *testing.T) {
	var all [][]byte
	for _, k := range []string{"int", "float", "str", "bool", "odd"} {
		all = append(all, rawValues[k]...)
	}
	for _, x := range all {
		for _, y := range all {
			for _, c := range [][][]byte{{x, x, y, x}, {y, x, x, y}} {
				p := append([]byte{0x82}, rawStr(0, "m")...)
				p = append(append(append(p, rawStr(0, "cpu")...), rawStr(0, "columns")...), 0x82)
				p = append(append(p, rawStr(0, "time")...), 0x94, 1, 2, 3, 4)
				p = append(append(p, rawStr(0, "v")...), 0x94)
				for _, v := range c {
					p = append(p, v...)
				}
				sameAsGenericDecode(t, p)
			}
		}
	}
}

func TestBulkDecodeTimeUnits(t *testing.T) {
	for _, first := range []int64{-5, 0, 1e10 - 1, 1e10, 1e13 - 1, 1e13, 1e16 - 1, 1e16, math.MaxInt64, math.MinInt64} {
		for _, second := range [][]byte{be(0xd3, 8, 7), be(0xd3, 8, 1<<62), be(0xcf, 8, 1<<63), be(0xcb, 8, math.Float64bits(1.9)), {0xc0}} {
			p := append([]byte{0x82}, rawStr(0, "m")...)
			p = append(append(append(p, rawStr(0, "cpu")...), rawStr(0, "columns")...), 0x82)
			p = append(append(p, rawStr(0, "time")...), 0x92)
			p = append(append(p, be(0xd3, 8, uint64(first))...), second...)
			p = append(append(p, rawStr(0, "v")...), 0x92, 1, 2)
			sameAsGenericDecode(t, p)
		}
	}
}

// The strings of a batch do not point into the request's buffer, which is
// used again for the next request.
func TestBulkStringsAreCopies(t *testing.T) {
	p := mustMarshal(t, map[string]interface{}{"m": "cpu", "columns": map[string]interface{}{"time": []int64{1, 2}, "host": []string{"alpha", "beta"}}})
	recs, ok := newTypedTestDecoder(true).tryDecodeTyped(p)
	require.True(t, ok)
	for i := range p {
		p[i] = 'X'
	}
	require.Equal(t, []string{"alpha", "beta"}, recs[0].(*TypedColumnarRecord).Batch.Data["host"])
}

// A change that turned the bulk reads off would pass every test above.
func TestBulkDecodeIsUsed(t *testing.T) {
	n := 1000
	ts, hosts := make([]int64, n), make([]string, n)
	for i := range ts {
		ts[i], hosts[i] = int64(i), "server"
	}
	hosts[500] = strings.Repeat("long", 100) // the runs around it are still read in bulk
	p := mustMarshal(t, map[string]interface{}{"m": "cpu", "columns": map[string]interface{}{"time": ts, "host": hosts}})
	d := newTypedTestDecoder(true)
	require.Less(t, testing.AllocsPerRun(5, func() { d.tryDecodeTyped(p) }), 60.0)
}

// Columns that are not of one type must not get much slower.
func BenchmarkTypedDecodeMixedColumn(b *testing.B) {
	const n = 1000
	columns := map[string]func(i int) interface{}{
		"floats":           func(i int) interface{} { return float64(i) + .5 },
		"floatThenInts":    func(i int) interface{} { return map[bool]interface{}{true: .5, false: int8(i % 100)}[i == 0] },
		"intThenFloats":    func(i int) interface{} { return map[bool]interface{}{true: 1, false: float64(i)}[i == 0] },
		"strings":          func(i int) interface{} { return fmt.Sprintf("server%03d", i) },
		"stringsLastWrong": func(i int) interface{} { return map[bool]string{true: "\xff", false: "server123"}[i == n-1] },
		"stringsAndLong": func(i int) interface{} {
			return map[bool]string{true: strings.Repeat("x", 300), false: "server123"}[i%2 == 0]
		},
	}
	ts := make([]int64, n)
	for _, name := range slices.Sorted(maps.Keys(columns)) {
		v := make([]interface{}, n)
		for i := range v {
			v[i] = columns[name](i)
		}
		p := mustMarshal(b, map[string]interface{}{"m": "cpu", "columns": map[string]interface{}{"time": ts, "v": v}})
		d := newTypedTestDecoder(true)
		b.Run(name, func(b *testing.B) {
			for b.Loop() {
				if _, ok := d.tryDecodeTyped(p); !ok {
					b.Fatal("not taken")
				}
			}
		})
	}
}

func BenchmarkTypedDecode(b *testing.B) {
	n := 1000
	ts, host := make([]int64, n), make([]string, n)
	f := [3][]float64{make([]float64, n), make([]float64, n), make([]float64, n)}
	for i := range ts {
		ts[i], host[i] = 1767225600000000+int64(i), fmt.Sprintf("server%03d", i%997)
		for k := range f {
			f[k][i] = float64(i*k) + .25
		}
	}
	p := mustMarshal(b, map[string]interface{}{"m": "cpu", "columns": map[string]interface{}{"time": ts, "host": host, "a": f[0], "b": f[1], "c": f[2]}})
	d := newTypedTestDecoder(true)
	b.SetBytes(int64(len(p)))
	b.ReportAllocs()
	for b.Loop() {
		if _, ok := d.tryDecodeTyped(p); !ok {
			b.Fatal("not taken")
		}
	}
}
