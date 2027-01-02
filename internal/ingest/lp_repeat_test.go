package ingest

import (
	"fmt"
	"maps"
	"math"
	"math/rand"
	"runtime"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// sameLPParse parses body with and without lpRepeat, as a write and as an
// import chunk, and requires the same batches, drops and errors.
func sameLPParse(t *testing.T, body []byte, precision string) {
	t.Helper()
	old := lpNow
	lpNow = func() int64 { return 42 }
	defer func() { lpNow = old }()
	p := NewLineProtocolParser()
	kinds, _ := scanKinds(p, body, precision)
	known := func(string) map[string]string { return map[string]string{"load": "LOAD"} }
	for _, c := range []struct {
		name   string
		filter string
		kinds  map[string]map[string]LPKind
		known  KnownColumns
	}{{"write", "", nil, nil}, {"known", "", nil, known}, {"import", "", kinds, nil}, {"filter", "cpu", kinds, nil}} {
		run := func(repeats bool) string {
			// The body's buffer is reused after a write, so nothing may
			// point into it.
			b := append([]byte(nil), body...)
			batches, rows, drops, err := p.parseLPTypedVia(b, precision, c.filter, c.kinds, c.known, repeats)
			for i := range b {
				b[i] = 'X'
			}
			for _, batch := range batches {
				for name, col := range batch.Data {
					if f, ok := col.([]float64); ok { // NaN differs from itself
						bits := make([]uint64, len(f))
						for i := range f {
							bits[i] = math.Float64bits(f[i])
						}
						batch.Data[name] = bits
					}
				}
			}
			out := fmt.Sprintf("%v %+v %v", rows, drops, err)
			if err == nil { // maps print in key order
				for _, m := range slices.Sorted(maps.Keys(batches)) {
					batch := batches[m]
					out += fmt.Sprintf("\n%q %#v %#v %#v", m, batch.Data, batch.Validity, batch.TagColumns)
				}
			}
			return out
		}
		require.Equal(t, run(false), run(true), "%s, precision %s, body %q", c.name, precision, body)
	}
}

func TestLPRepeatMatchesGeneralPath(t *testing.T) {
	first := "cpu,host=a,dc=x v=1.5,n=3i,ok=t,load=2 1000000\n"
	for _, next := range []string{
		"cpu,host=b,dc=y v=2.5,n=4i,ok=f,load=3 2000000",
		"cpu,host=,dc= v=2.5,n=4i,ok=true,load=3 2000000",
		"cpu,host=b,dc=y v=nan,n=-4i,ok=false,load=-Inf 2000000",
		"cpu,host=b,dc=y v=1e400,n=4i,ok=f,load=3 2000000",
		"cpu,host=b,dc=y v=1_0,n=4i,ok=f,load=0x1p4 2000000",
		"cpu,host=b,dc=y v=5i,n=4i,ok=f,load=3 2000000",
		"cpu,host=b,dc=y v=5u,n=4u,ok=f,load=3 2000000",
		"cpu,host=b,dc=y v=1,n=4,ok=f,load=3 2000000",
		"cpu,host=b,dc=y v=1,n=4.7,ok=f,load=3 2000000",
		"cpu,host=b,dc=y v=1,n=99999999999999999999i,ok=f,load=3 2000000",
		"cpu,host=b,dc=y v=t,n=4i,ok=1,load=3 2000000",
		"cpu,host=b,dc=y v=1,n=4i,ok=TRUE,load=3 2000000",
		"cpu,host=b,dc=y v=,n=4i,ok=f,load=3 2000000",
		"cpu,host=b,dc=y v=1,n=i,ok=f,load=3 2000000",
		`cpu,host=b\ c,dc=y v=1,n=4i,ok=f,load=3 2000000`,
		`cpu,host=b,dc=y\,z v=1,n=4i,ok=f,load=3 2000000`,
		`cpu,host="b c",dc=y v=1,n=4i,ok=f,load=3 2000000`,
		`cpu,host=b,dc=y v="1",n=4i,ok=f,load=3 2000000`,
		`cpu,host="b,dc=y v=1,n=4i,ok=f,load=3 2000000`,
		"cpu,host=b,dc=y v=1,n=45,ok=f,load=3 2000000",
		"cpu,host=b=c,dc=y v=1,n=4i,ok=f,load=3 2000000",
		"cpu,host=b,dc=y  v=1,n=4i,ok=f,load=3  2000000",
		"  cpu,host=b,dc=y v=1,n=4i,ok=f,load=3 2000000\t\r",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,load=3",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,load=3 ",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,load=3 abc",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,load=3 -5",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,load=3 2000000 x",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,load=3 9223372036854775807",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,load=3, 2000000",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,load=3,x=1 2000000",
		"cpu,host=b,dc=y v=1,n=4i,ok=f 2000000",
		"cpu,host=b v=1,n=4i,ok=f,load=3 2000000",
		"cpu,dc=y,host=b v=1,n=4i,ok=f,load=3 2000000",
		"cpu,host=b,dc=y,v=q v=1,n=4i,ok=f,load=3 2000000",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,load=3,v=7 2000000",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,LOAD=3 2000000",
		"cpu,host=b,dc=y v=1,n=4i,ok=f,time=3 2000000",
		"cpu2,host=b,dc=y v=1,n=4i,ok=f,load=3 2000000",
		"cpu v=1 2000000",
		"cpu",
		"cpu,",
		"cpu,host=b,dc=y",
		"#cpu,host=b,dc=y v=1,n=4i,ok=f,load=3 2000000",
		"mem used=1i 5000",
		"",
	} {
		for _, precision := range []string{"ns", "us", "ms", "s", ""} {
			sameLPParse(t, []byte(first+first+next+"\n"+first+next), precision)
			sameLPParse(t, []byte(next+"\n"+next+"\n"+first+first+"mem used=1i 5000\n"+next+"\n"+first), precision)
		}
	}
}

func TestLPRepeatTextFields(t *testing.T) {
	first := `cpu,host=a s="up",v=1 1000` + "\n"
	for _, next := range []string{
		`cpu,host=b s="down",v=2 2000`, `cpu,host=b s="",v=2 2000`, `cpu,host=b s="a, b = c",v=2 2000`,
		`cpu,host=b s="a\"b",v=2 2000`, `cpu,host=b s="a\\",v=2 2000`, `cpu,host=b s="a"b",v=2 2000`,
		`cpu,host=b s="a"b"c",v=2 2000`, `cpu,host=b s="a" ,v=2 2000`, `cpu,host=b s="a,v=2 2000`,
		`cpu,host=b s=a,v=2 2000`, `cpu,host=b s=",v=2 2000`, `cpu,host=b s=5,v=2 2000`, `cpu,host=b s=,v=2 2000`,
		"cpu,host=b s=\"\xff\",v=2 2000", `cpu,host=b s="é",v=2 2000`, `cpu,host=b s="a"`, `cpu,host=b s="a" 2000`,
	} {
		sameLPParse(t, []byte(first+first+next+"\n"+first+next), "ns")
	}
}

// A row that the general path writes between two repeated lines can leave
// their columns behind: its keys are not plain, so it teaches no layout.
func TestLPRepeatPadsAfterAnotherRow(t *testing.T) {
	sameLPParse(t, []byte("m,a=1 x=1,y=2 1\nm,a=1 x=1,y=2 1\nm,a=2 x=1,y=2 2\nm,b\\ c=1 z=1 3\nm,a=3 x=1,y=2 4\nm,a=4 x=1,y=2 5"), "ns")
}

// Both paths must count the cells they fill alike: this write's empty cells
// are allowed only because its first rows fill so many.
func TestLPRepeatCountsFilledCells(t *testing.T) {
	var b strings.Builder
	for i := range 66000 {
		fmt.Fprintf(&b, "m a=1,b=2,c=3,d=4,e=5,f=6,g=7,h=8,i=9,j=10 %d\n", i)
	}
	for i := range 72 {
		fmt.Fprintf(&b, "m u%d=1 1\n", i)
	}
	for _, repeats := range []bool{false, true} {
		_, rows, _, err := NewLineProtocolParser().parseLPTypedVia([]byte(b.String()), "us", "", nil, nil, repeats)
		require.NoError(t, err, "repeats %v", repeats)
		require.Equal(t, 66072, rows["m"])
	}
}

// Lines whose keys are right but whose values need the general path do not
// turn the fast one off for the lines after them.
func TestLPRepeatSurvivesOddValues(t *testing.T) {
	var b strings.Builder
	for i := range 1000 {
		if i < 50 {
			fmt.Fprintf(&b, "m,host=a\\ b%d v=%du %d\n", i, i, i)
		} else {
			fmt.Fprintf(&b, "m,host=h%d v=%d %d\n", i, i, i)
		}
	}
	p, body := NewLineProtocolParser(), []byte(strings.ReplaceAll(b.String(), "u ", " "))
	sameLPParse(t, body, "ns")
	allocs := testing.AllocsPerRun(5, func() { _, _, _, _ = p.ParseLPWrite(body, "ns") })
	require.Less(t, allocs, 900.0)
}

// The rows of a measurement hold no memory of the others' values: they are
// flushed at different times.
func TestLPRepeatKeepsMeasurementsApart(t *testing.T) {
	var b strings.Builder
	for i := range 1000 {
		fmt.Fprintf(&b, "fast,host=fast%d v=1 1\n", i)
		if i%300 == 0 {
			fmt.Fprintf(&b, "slow,host=slow%d v=1 1\n", i)
		}
	}
	body := []byte(b.String())
	heap := func() int64 {
		runtime.GC()
		runtime.GC()
		var m runtime.MemStats
		runtime.ReadMemStats(&m)
		return int64(m.HeapAlloc)
	}
	held := func(repeats bool) int64 {
		const n = 2000
		kept := make([]*TypedColumnBatch, 0, n)
		before := heap()
		for range n {
			batches, _, _, err := NewLineProtocolParser().parseLPTypedVia(body, "ns", "", nil, nil, repeats)
			require.NoError(t, err)
			kept = append(kept, batches["slow"])
		}
		after := heap()
		runtime.KeepAlive(kept)
		return (after - before) / n
	}
	general, repeat := held(false), held(true)
	require.Less(t, repeat, general+300, "bytes held by a batch of 4 rows")
}

// Names that are written escaped or quoted are never compared raw.
func TestLPRepeatOddNames(t *testing.T) {
	for _, body := range []string{
		"m,a\\ b=1 x=1 1\nm,a\\ b=2 x=2 2\nm,a b=3 x=3 3",
		"m,a\\=b=1 x=1 1\nm,a=b=2 x=2 2\nm,a\\=b=3 x=3 3",
		"m\\,c,a=1 x=1 1\nm,c,a=2 x=2 2\nm\\,c,a=3 x=3 3",
		"m,\"q=1 x=1,y=2 1\nm,\"q=2 x=3,y=4 2",
		"m,x=1 x=1 1\nm,x=2 x=2 2\nm,x=3 x=3,x_value=4 3",
		"m,a=1,a=2 x=1,x=2 1\nm,a=3 x=3 2\nm,a=4,a=5 x=4,x=5 3",
		"m,a x=1 1\nm x=2 2\nm,a x=3 3",
		"m,a=\xff x=1 1\nm,a=\xfe x=2 2",
		",#m v=1 1\n,#m v=2 2\n#m v=3 3\n,#m v=4 4",
		"m v=1\nm v=2\nm v=3\nm v=4 \nm v=5 9\nm s=\"a\"\nm s=\"b\"\nm s=\"c\"",
	} {
		sameLPParse(t, []byte(body+"\n"+body+"\n"+body), "ns")
	}
}

func lpRepeatBody(r *rand.Rand) []byte {
	pick := func(s ...string) string { return s[r.Intn(len(s))] }
	var b strings.Builder
	for range 1 + r.Intn(30) {
		b.WriteString(pick("cpu", "cpu", "cpu", "mem", "m", "c", ""))
		for _, k := range []string{"host", "dc", "v"}[:r.Intn(4)] {
			if r.Intn(12) > 0 {
				b.WriteString("," + k + "=" + pick("a", "b", "server01", "", "x=y", `"`, `a\ b`, `"q"`, "é", strings.Repeat("long", 200)))
			}
		}
		b.WriteString(pick(" ", " ", " ", " ", " ", "  ", ", "))
		for i, k := range []string{"v", "n", "ok", "load"}[:1+r.Intn(4)] {
			if i > 0 {
				b.WriteString(",")
			}
			b.WriteString(k + "=" + pick("1", "2.5", "3.25", "-4e3", "5i", "6i", "7u", "t", "false", `"s"`, `"s"`, `"other s, t"`, `"a\"b"`, `"a"b"`, `""`, `"`, "text", "nan", "", "x"))
		}
		b.WriteString(pick(" 1000000", " 2000000", " 3000000", " -7", "", " z", " 99999999999999999999") + pick("\n", "\n", "\n", "\r\n", "\n\n"))
	}
	return []byte(b.String())
}

func TestLPRepeatMatchesGeneralPathRandom(t *testing.T) {
	r := rand.New(rand.NewSource(1))
	for range 20000 {
		sameLPParse(t, lpRepeatBody(r), []string{"ns", "us", "ms", "s"}[r.Intn(4)])
	}
}

func FuzzLPRepeatMatchesGeneralPath(f *testing.F) {
	f.Add([]byte("cpu,host=a v=1,n=2i 1000\ncpu,host=b v=2,n=3i 2000\nmem,host=a v=1 3000\ncpu,host=c v=3,n=4i 4000"))
	f.Add([]byte("m v=t 1\nm v=f 2\nm v=true 3"))
	r := rand.New(rand.NewSource(2))
	for range 20 {
		f.Add(lpRepeatBody(r))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		if len(body) < 4096 {
			sameLPParse(t, body, "ns")
		}
	})
}

// The fast path must be the one that repeated lines take: a change that
// turned it off would pass every test above.
func TestLPRepeatTakesRepeatedLines(t *testing.T) {
	p := NewLineProtocolParser()
	body := lpIoTBody(1000)
	allocs := testing.AllocsPerRun(5, func() { _, _, _, _ = p.ParseLPWrite(body, "ns") })
	require.Less(t, allocs, 500.0, "allocations for 1,000 lines with the same keys")

	// As Telegraf sends them: several measurements, line by line.
	var mixed strings.Builder
	for i := range 1000 {
		fmt.Fprintf(&mixed, "m%d,host=h%d a=%d.5,b=%di %d000\n", i%8, i%50, i, i, i)
	}
	data := []byte(mixed.String())
	allocs = testing.AllocsPerRun(5, func() { _, _, _, _ = p.ParseLPWrite(data, "ns") })
	require.Less(t, allocs, 1000.0, "allocations for 1,000 lines of 8 measurements")
}
