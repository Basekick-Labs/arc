package ingest

import (
	"fmt"
	"strings"
	"testing"
)

// lpIoTBody is a write as Telegraf sends it: one measurement, the same keys
// on every line.
func lpIoTBody(rows int) []byte {
	var b strings.Builder
	for i := 0; i < rows; i++ {
		fmt.Fprintf(&b, "cpu,host=server%03d,region=us-east-%d,datacenter=dc%d usage_idle=%d.%02d,usage_user=%d.5,load=%d.25,processes=%di 17672256%08d000\n",
			i%997, i%3, i%5, i%100, i%97, i%90, i%16, 100+i%400, i)
	}
	return []byte(b.String())
}

func BenchmarkParseLPWrite(b *testing.B) {
	body := lpIoTBody(1000)
	p := &LineProtocolParser{}
	b.SetBytes(int64(len(body)))
	b.ReportAllocs()
	for b.Loop() {
		if _, rows, _, err := p.ParseLPWrite(body, "ns"); err != nil || rows["cpu"] != 1000 {
			b.Fatal(rows, err)
		}
	}
}

// Lines whose keys keep changing, to see what trying the repeat path costs.
func BenchmarkParseLPWriteNeverRepeats(b *testing.B) {
	var s strings.Builder
	for i := 0; i < 1000; i++ {
		fmt.Fprintf(&s, "cpu,host=server%03d usage=%d.5,%s=%d.5 17672256%08d000\n", i%997, i, [2]string{"idle", "load"}[i%2], i, i)
	}
	body := []byte(s.String())
	p := &LineProtocolParser{}
	for _, repeats := range []bool{false, true} {
		b.Run(fmt.Sprintf("repeat=%v", repeats), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, _, _, err := p.parseLPTypedVia(body, "ns", "", nil, nil, repeats); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Every line is of another measurement, so there is nothing to repeat.
func BenchmarkParseLPWriteManyMeasurements(b *testing.B) {
	var s strings.Builder
	for i := 0; i < 1000; i++ {
		fmt.Fprintf(&s, "m%d,host=a usage=%d.5,idle=3 17672256%08d000\n", i, i, i)
	}
	body := []byte(s.String())
	p := &LineProtocolParser{}
	for _, repeats := range []bool{false, true} {
		b.Run(fmt.Sprintf("repeat=%v", repeats), func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, _, _, err := p.parseLPTypedVia(body, "ns", "", nil, nil, repeats); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
