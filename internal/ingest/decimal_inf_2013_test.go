package ingest

import (
	"bytes"
	"context"
	"errors"
	"math"
	"math/big"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/pkg/models"
	"github.com/rs/zerolog"
)

func newDecimalTestBuffer(t *testing.T) (*ArrowBuffer, string) {
	t.Helper()
	return newDecimalTestBufferLog(t, zerolog.Nop())
}

// syncLog is a log sink the buffer's goroutines may write concurrently.
type syncLog struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (l *syncLog) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.Write(p)
}

func (l *syncLog) String() string {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.buf.String()
}

func newDecimalTestBufferLog(t *testing.T, logger zerolog.Logger) (*ArrowBuffer, string) {
	t.Helper()
	dir := filepath.Join(t.TempDir(), "data")
	backend, err := storage.NewLocalBackend(dir, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	buf := NewArrowBuffer(&config.IngestConfig{
		MaxBufferSize: 1000, MaxBufferAgeMS: 600000, Compression: "snappy",
		FlushWorkers: 1, FlushQueueSize: 4, ShardCount: 1, DataPageVersion: "2.0",
		DecimalColumns: []string{"dc:price=15,2"},
	}, backend, logger)
	t.Cleanup(func() { buf.Close() })
	return buf, dir
}

// A live write of a value of a column ingest.decimal_columns declares that is
// an infinity or NaN refuses the write (#2013). The regression cases failed
// before: decimal128.FromString panicked on "inf", "-inf" and "Inf" (a nil
// big.Int), and nothing recovers an MQTT write, so one message stopped the
// process; a float NaN was stored as a garbage decimal. The guard cases were
// already refused and must stay so. Through WriteColumnarDirect, the columnar
// write line protocol makes.
func TestDecimalColumnRefusesInfinityAndNaN2013(t *testing.T) {
	buf, _ := newDecimalTestBuffer(t)
	cases := []struct {
		name       string
		v          interface{}
		regression bool
	}{
		{"string inf", "inf", true},
		{"string -inf", "-inf", true},
		{"string Inf", "Inf", true},
		{"float64 NaN", math.NaN(), true},
		{"float32 NaN", float32(math.NaN()), true},
		{"guard: string Infinity", "Infinity", false},
		{"guard: string INF", "INF", false},
		{"guard: string NaN", "NaN", false},
		{"guard: string nan", "nan", false},
		{"guard: float +Inf", math.Inf(1), false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			cols := map[string][]interface{}{"time": {int64(1767225600000000)}, "price": {c.v}}
			err := buf.WriteColumnarDirect(context.Background(), "d", "dc", cols)
			if err == nil {
				t.Fatalf("%v: write accepted, want a refusal", c.v)
			}
			if !errors.Is(err, ErrUnstorableColumnValue) {
				t.Fatalf("%v: %v, want ErrUnstorableColumnValue", c.v, err)
			}
		})
	}
	cols := map[string][]interface{}{"time": {int64(1767225600000000)}, "price": {"12.5"}}
	if err := buf.WriteColumnarDirect(context.Background(), "d", "dc", cols); err != nil {
		t.Fatal(err)
	}
}

// One value a declared decimal column cannot hold drops every point of that
// measurement in the request (#1424 semantics), and only that measurement's:
// through the batch Write, as the MessagePack handler and the MQTT
// subscriber call it.
func TestDecimalColumnRefusalDropsTheMeasurementsPoints2013(t *testing.T) {
	buf, dir := newDecimalTestBuffer(t)
	records := []interface{}{
		&models.ColumnarRecord{Measurement: "dc", Columnar: true, Columns: map[string][]interface{}{
			"time": {int64(1767225600000000), int64(1767225601000000)}, "price": {"1.25", "inf"}}},
		&models.ColumnarRecord{Measurement: "other", Columnar: true, Columns: map[string][]interface{}{
			"time": {int64(1767225600000000)}, "v": {1.5}}},
	}
	err := buf.Write(context.Background(), "d", records)
	var dropped *PointsDroppedError
	if !errors.As(err, &dropped) {
		t.Fatalf("err = %v, want a PointsDroppedError", err)
	}
	if len(dropped.Drops) != 1 || dropped.Drops[0].Measurement != "dc" || dropped.Drops[0].Points != 2 {
		t.Fatalf("drops = %+v, want both dc points", dropped.Drops)
	}
	if err := buf.FlushAllAndWait(context.Background()); err != nil {
		t.Fatal(err)
	}
	var files []string
	_ = filepath.Walk(dir, func(p string, info os.FileInfo, err error) error {
		if err == nil && !info.IsDir() && strings.HasSuffix(p, ".parquet") && !strings.Contains(p, "_schema") {
			files = append(files, p)
		}
		return nil
	})
	sawOther := false
	for _, f := range files {
		if strings.Contains(f, string(filepath.Separator)+"dc"+string(filepath.Separator)) {
			t.Fatalf("a dc point was written: %s", f)
		}
		sawOther = sawOther || strings.Contains(f, string(filepath.Separator)+"other"+string(filepath.Separator))
	}
	if !sawOther {
		t.Fatalf("the other measurement was not written: %v", files)
	}
}

// A string with a huge exponent is settled without decimal128.FromString,
// whose big.Float parse cost memory in proportion to the exponent (~120 MB
// for "1e100000000") and panicked for "1e700000000" (#2013 review M4/M6).
// The answers are FromString's: refused for a huge positive exponent, 0 for
// a huge negative one; a zero mantissa and moderate exponents go to
// FromString unchanged. Allocation is checked, so the shortcut being removed
// (and the recover doing the refusing) fails the test.
func TestDecimalFromStringHugeExponent2013(t *testing.T) {
	refused := []string{"1e700000000", "-1e700000000", "1e100000000", "1E+100000000", "1p100000000", "0.0001e5000000"}
	for _, v := range refused {
		var err error
		allocs := testing.AllocsPerRun(1, func() { _, err = DecimalFromString(v, 15, 2) })
		if err == nil {
			t.Errorf("%q: accepted, want a refusal", v)
		}
		if isNonFiniteDecimal(err) {
			t.Errorf("%q: refused as non-finite; a replay would null it instead of failing the entry", v)
		}
		if allocs > 10 {
			t.Errorf("%q: %v allocations, want the shortcut (no big.Float parse)", v, allocs)
		}
	}
	zero := []string{"1e-100000000", "-1e-100000000", "123.456e-700000000", "1p-100000000"}
	for _, v := range zero {
		var num decimal128.Num
		var err error
		allocs := testing.AllocsPerRun(1, func() { num, err = DecimalFromString(v, 15, 2) })
		if err != nil || num.ToString(2) != "0.00" {
			t.Errorf("%q: %v, %v; want 0.00 as FromString stored it", v, num.ToString(2), err)
		}
		if allocs > 10 {
			t.Errorf("%q: %v allocations, want the shortcut", v, allocs)
		}
	}
	// Left to FromString, with its answers.
	for v, want := range map[string]string{"0e100000000": "0.00", "1e-5000": "0.00", "1.5e10": "15000000000.00", "0.000000000000000000000000000001e40": "10000000000.00", "12.345": "12.35"} {
		n, err := DecimalFromString(v, 15, 2)
		if err != nil || n.ToString(2) != want {
			t.Errorf("%q: %v, %v; want %s", v, n.ToString(2), err, want)
		}
	}
	for _, v := range []string{"1e5000", "1e", "e5", "1e5x"} {
		if _, err := DecimalFromString(v, 15, 2); err == nil {
			t.Errorf("%q: accepted, want FromString's refusal", v)
		}
	}
}

// decimalExponentShortcut gives FromString's answer wherever it answers:
// compared with raw decimal128.FromString across mantissas (malformed ones
// included, which must fall through to FromString's refusal) and exponents
// on both sides of both thresholds, where FromString is still cheap.
func TestDecimalExponentShortcutMatchesFromString2013(t *testing.T) {
	raw := func(v string, p, s int32) (n decimal128.Num, err error) {
		defer func() {
			if r := recover(); r != nil {
				err = errors.New("panic")
			}
		}()
		return decimal128.FromString(v, p, s)
	}
	mants := []string{"1", "-1", "+1", "0.5", "-123.456", "00012", ".5", "5.", "9999999999999999999999999999",
		"0.0000000000000000000000000000000000000001", "0", "-0.000", "1.2.3", "1_0", " 1", "sample1", "1e5", "--1", "", "+", ".", "1 "}
	specs := [][2]int32{{15, 2}, {38, 0}, {38, 37}, {5, 5}}
	for _, m := range mants {
		for _, sp := range specs {
			slack := len(m) + 80
			pos, neg := slack+38, slack+int(sp[1])
			var exps []string
			for _, e := range []int{pos - 1, pos, pos + 1, pos + 2} {
				exps = append(exps, "e"+strconv.Itoa(e), "E+"+strconv.Itoa(e), "p"+strconv.Itoa(e*4))
			}
			for _, e := range []int{neg - 1, neg, neg + 1, neg + 2} {
				exps = append(exps, "e-"+strconv.Itoa(e), "E-"+strconv.Itoa(e), "P-"+strconv.Itoa(e*4))
			}
			for _, e := range exps {
				v := m + e
				got, gerr := DecimalFromString(v, sp[0], sp[1])
				want, werr := raw(v, sp[0], sp[1])
				if (gerr == nil) != (werr == nil) || (gerr == nil && got != want) || (gerr != nil && werr.Error() != "panic" && gerr.Error() != werr.Error()) {
					t.Errorf("%q at (%d,%d): got %v, %v; FromString %v, %v", v, sp[0], sp[1], got.ToString(sp[1]), gerr, want.ToString(sp[1]), werr)
				}
			}
		}
	}
}

// A claimed or republished stream record holding a NaN in a declared
// decimal column is written with NULL for it, as WAL replay writes it (main
// published it as a meaningless decimal); any other value the spec cannot
// hold leaves the record unreplayable, to its origin, as before. The NULL is
// logged at Error with the count per column.
func TestClaimedReplayDecimal2013(t *testing.T) {
	logs := &syncLog{}
	buf, _ := newDecimalTestBufferLog(t, zerolog.New(logs))
	rec := func(price ...interface{}) ClaimedRecord {
		times := make([]int64, len(price))
		vals := make([]interface{}, len(price))
		for i := range price {
			times[i] = usAt(rcH1, i)
			vals[i] = float64(i)
		}
		e := columnarEntry("d", "dc", times, vals)
		e.ColumnarData.Columns["price"] = price
		return ClaimedRecord{CSeq: 1, Chunks: 1, Entry: e, Keep: keepAll}
	}
	r := ClaimedReplay{Database: "d", Measurement: "dc", Instance: 1, Epoch: 1}

	subs, out := buf.claimedRecordSubs(0, rec(1.5, math.NaN(), 2.5), r)
	if len(out) != 0 || len(subs) == 0 {
		t.Fatalf("NaN record: outcomes %+v, %d slices; want it written", out, len(subs))
	}
	for _, sub := range subs {
		if v := sub.batch.Validity["price"]; len(v) != 3 || !v[0] || v[1] || !v[2] {
			t.Fatalf("NaN record: price validity %v, want [true false true]", v)
		}
	}
	if !strings.Contains(logs.String(), `"level":"error"`) || !strings.Contains(logs.String(), `"nulled_price":1`) {
		t.Fatalf("NaN record: log %q, want an Error line with nulled_price=1", logs.String())
	}

	subs, out = buf.claimedRecordSubs(0, rec("abc", "1.5"), r)
	if len(subs) != 0 || len(out) != 1 || out[0].Outcome != ReplayUnreplayable {
		t.Fatalf("\"abc\" record: outcomes %+v, %d slices; want it unreplayable", out, len(subs))
	}
}

// WAL replay logs the NULLs it stores at Error, with the count per column.
func TestWALReplayDecimalNullLoggedAtError2013(t *testing.T) {
	logs := &syncLog{}
	buf, _ := newDecimalTestBufferLog(t, zerolog.New(logs))
	err := buf.WriteColumnarDirectReplay(context.Background(), "d", "dc", map[string][]interface{}{
		"time": {int64(1767225600000000), int64(1767225601000000)}, "price": {math.Inf(-1), "nan"}}, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(logs.String(), `"level":"error"`) || !strings.Contains(logs.String(), `"nulled_price":2`) {
		t.Fatalf("log %q, want an Error line with nulled_price=2", logs.String())
	}
}

// At the edges of big.ParseFloat's exponent range, FromString refuses before
// computing anything ("exponent overflow", or an exponent past int64), so it
// is cheap there and its answer is compared directly; the shortcut must
// leave those to it, not store 0 (#2013 re-check). Just inside the range the
// shortcut answers 0 itself (FromString gives 0 too; not called here).
// "1e-2147483649" has binary exponent exactly big.MinExp.
func TestDecimalExponentShortcutAtInt32Limit2013(t *testing.T) {
	raw := func(v string) (n decimal128.Num, err error) {
		defer func() {
			if r := recover(); r != nil {
				err = errors.New("panic")
			}
		}()
		return decimal128.FromString(v, 15, 2)
	}
	for _, v := range []string{"1e-2147483650", "1e-2200000000", "1e-99999999999999999999", "1p-9999999999",
		"1e2200000000", "-123.45e-2147483700", "1e99999999999999999999", "0.001e-2147483647",
		"1e-9223372036854775808", "-1e-9223372036854775808", "0.0001e-9223372036854775804", "1p-9223372036854775808",
		"1e9223372036854775807", "9e9223372036854775806"} {
		var got, want decimal128.Num
		var gerr, werr error
		allocs := testing.AllocsPerRun(1, func() { got, gerr = DecimalFromString(v, 15, 2) })
		want, werr = raw(v)
		if (gerr == nil) != (werr == nil) || got != want || (gerr != nil && gerr.Error() != werr.Error()) {
			t.Errorf("%q: got %v, %v; FromString %v, %v", v, got.ToString(2), gerr, want.ToString(2), werr)
		}
		if allocs > 20 {
			t.Errorf("%q: %v allocations, want a cheap answer", v, allocs)
		}
	}
	for _, v := range []string{"1e-2147483649", "1e-2147483000", "1.5e-2000000000"} {
		var got decimal128.Num
		var err error
		allocs := testing.AllocsPerRun(1, func() { got, err = DecimalFromString(v, 15, 2) })
		if err != nil || got.ToString(2) != "0.00" || allocs > 20 {
			t.Errorf("%q: %v, %v, %v allocations; want 0.00 from the shortcut", v, got.ToString(2), err, allocs)
		}
	}
}

// The infinity and NaN spellings FromString already refused keep its text
// (a client-visible 400); only those it panicked on get a new one. All are
// non-finite, so a replay stores NULL for them.
func TestDecimalNonFiniteSpellingsKeepTheirText2013(t *testing.T) {
	for v, want := range map[string]string{
		"Infinity": "number has no digits", "-Infinity": "number has no digits", "INF": "number has no digits",
		"NaN": "number has no digits", "nan": "number has no digits",
		"inf": `"inf" cannot be stored as a decimal`, "-Inf": `"-Inf" cannot be stored as a decimal`,
	} {
		_, err := DecimalFromString(v, 15, 2)
		if err == nil || err.Error() != want || !isNonFiniteDecimal(err) {
			t.Errorf("%q: %v (non-finite %v), want %q, non-finite", v, err, isNonFiniteDecimal(err), want)
		}
	}
}

// A mantissa long enough that its bit length leaves the binary exponent
// within a few bits of a limit is settled with its exact bit length, not
// handed to FromString, whose big.Float work there costs hundreds of MB
// (#2013 re-check: 537 MB for 4097 digits). Bounded by bytes allocated.
func TestDecimalExponentShortcutLongMantissaAtLimit2013(t *testing.T) {
	m := "1" + strings.Repeat("0", 4096)
	n, _ := new(big.Int).SetString(m, 10)
	bitlen := int64(n.BitLen())
	for _, v := range []string{
		m + "p" + strconv.FormatInt(big.MinExp-bitlen, 10), // exactly MinExp: in range, rounds to 0
		m + "p" + strconv.FormatInt(big.MaxExp-bitlen, 10), // exactly MaxExp: in range, too large
	} {
		var ms0, ms1 runtime.MemStats
		runtime.GC()
		runtime.ReadMemStats(&ms0)
		_, err := DecimalFromString(v, 15, 2)
		runtime.ReadMemStats(&ms1)
		if b := ms1.TotalAlloc - ms0.TotalAlloc; b > 10<<20 {
			t.Errorf("%d-byte value (%v): %d bytes allocated, want the shortcut", len(v), err, b)
		}
	}
}
