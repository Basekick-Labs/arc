package cluster

import (
	"net/http"
	"strconv"
	"strings"
	"testing"

	"github.com/basekick-labs/arc/internal/cluster/security"
)

func headerValues(h http.Header) ForwardIdentityHeaderValues {
	return func(name string) []string { return h.Values(name) }
}

// PeekForwardIdentity gives VerifyForwardIdentity's answer without recording
// the nonce (#2031): the HTTP server peeks at header time and the auth
// middleware then verifies the same request, which must not be a replay.
func TestPeekForwardIdentityMatchesVerify(t *testing.T) {
	r := newFwdRig(t)
	cases := map[string]*http.Request{
		"valid":            r.signed("reader-A", "writer-W", r.wtok(), nil),
		"no caller token":  r.signed("reader-A", "writer-W", ForwardToken{}, nil),
		"database changed": r.signed("reader-A", "writer-W", r.wtok(), func(q *http.Request) { q.Header.Set("X-Arc-Database", "b") }),
		"query changed":    r.signed("reader-A", "writer-W", r.wtok(), func(q *http.Request) { q.URL.RawQuery = "db=b" }),
		"token changed":    r.signed("reader-A", "writer-W", r.wtok(), func(q *http.Request) { q.Header.Set(security.HeaderForwardTokenID, strconv.FormatInt(r.writeID+1, 10)) }),
		"duplicate mac": r.signed("reader-A", "writer-W", r.wtok(), func(q *http.Request) {
			q.Header.Add(security.HeaderForwardHMAC, q.Header.Get(security.HeaderForwardHMAC))
		}),
		"missing nonce":     r.signed("reader-A", "writer-W", r.wtok(), func(q *http.Request) { q.Header.Del(security.HeaderForwardNonce) }),
		"other target":      r.signed("reader-A", "writer-old", r.wtok(), nil),
		"self as sender":    r.signed("writer-W", "writer-W", r.wtok(), nil),
		"unknown sender":    r.signed("ghost", "writer-W", r.wtok(), nil),
		"loop marker wrong": r.signed("reader-A", "writer-W", r.wtok(), func(q *http.Request) { q.Header.Set("X-Arc-Forwarded-By", "writer-old") }),
		"wrong secret": r.signed("reader-A", "writer-W", r.wtok(), func(q *http.Request) {
			q.Header.Set(security.HeaderForwardHMAC, strings.Repeat("ab", 32))
		}),
		"stale": r.signed("reader-A", "writer-W", r.wtok(), func(q *http.Request) { q.Header.Set(security.HeaderForwardTimestamp, "1") }),
		"none":  func() *http.Request { q, _ := http.NewRequest("POST", r.url+"/api/v1/write/msgpack", nil); return q }(),
	}
	for name, req := range cases {
		t.Run(name, func(t *testing.T) {
			v, m, uri := headerValues(req.Header), req.Method, req.URL.RequestURI()
			pp, ptok, perr := r.coord.PeekForwardIdentity(v, m, uri)
			pp2, ptok2, perr2 := r.coord.PeekForwardIdentity(v, m, uri)
			if pp != pp2 || ptok != ptok2 || (perr == nil) != (perr2 == nil) {
				t.Fatalf("a second peek answered differently: %v %+v %v, then %v %+v %v", pp, ptok, perr, pp2, ptok2, perr2)
			}
			vp, vtok, verr := r.coord.VerifyForwardIdentity(v, m, uri)
			if pp != vp || ptok != vtok || (perr == nil) != (verr == nil) {
				t.Fatalf("peek = %v %+v %v, verify = %v %+v %v", pp, ptok, perr, vp, vtok, verr)
			}
			if name == "valid" {
				if verr != nil || vtok.ID != r.writeID {
					t.Fatalf("valid request refused: %v", verr)
				}
				// Now recorded: both see the replay.
				if _, _, err := r.coord.PeekForwardIdentity(v, m, uri); err == nil {
					t.Fatal("peek accepted a nonce the verify recorded")
				}
				if _, _, err := r.coord.VerifyForwardIdentity(v, m, uri); err == nil {
					t.Fatal("verify accepted a replay")
				}
			}
		})
	}
}
