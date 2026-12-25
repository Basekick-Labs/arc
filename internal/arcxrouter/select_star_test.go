package arcxrouter

import "testing"

// sel-1: a bare `*` is a scan projection; the WHERE / ORDER BY / LIMIT grammar after
// it is the column-list scan's.
func TestMatchScanStar(t *testing.T) {
	for _, q := range []string{
		"SELECT * FROM cpu",
		"select * from cpu where host = 'a'",
		"SELECT * FROM hits WHERE URL LIKE '%google%' ORDER BY EventTime LIMIT 10",
		"SELECT * FROM cpu WHERE a = 1 OR b = 2 ORDER BY time DESC LIMIT 5",
	} {
		cols, _, _, _, _, _, ok := matchScan(mustTokens(t, q))
		if !ok || !isStarProjection(cols) {
			t.Errorf("%q: cols=%v ok=%v, want a star scan", q, cols, ok)
		}
	}
}

func mustTokens(t *testing.T, q string) []token {
	t.Helper()
	toks, ok := tokenize(q)
	if !ok {
		t.Fatalf("tokenize %q", q)
	}
	return toks
}

func TestShadowRowCap(t *testing.T) {
	for _, c := range []struct{ cols, want int }{
		{0, ShadowMaxRows}, {1, ShadowMaxRows}, {5, ShadowMaxRows}, {10, ShadowMaxRows / 2}, {105, ShadowMaxCells / 105},
	} {
		if got := shadowRowCap(c.cols); got != c.want {
			t.Errorf("cols=%d: got %d, want %d", c.cols, got, c.want)
		}
	}
}
