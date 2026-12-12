package auth

import (
	"bufio"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/valyala/fasthttp"
)

// TokenFromHeader reads the same credential ExtractTokenFromRequest reads,
// from the header alone (#2031): the header-time body limit and the auth
// middleware must never disagree about which token a request carries.
func TestTokenFromHeaderMatchesExtractTokenFromRequest(t *testing.T) {
	app := fiber.New()
	cases := map[string]string{
		"bearer":                "POST /w HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer abc\r\n\r\n",
		"token scheme":          "POST /w HTTP/1.1\r\nHost: a\r\nAuthorization: Token abc\r\n\r\n",
		"plain authorization":   "POST /w HTTP/1.1\r\nHost: a\r\nAuthorization: abc\r\n\r\n",
		"bearer only":           "POST /w HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer \r\n\r\n",
		"x-api-key":             "POST /w HTTP/1.1\r\nHost: a\r\nX-Api-Key: k1\r\n\r\n",
		"lowercase x-api-key":   "POST /w HTTP/1.1\r\nHost: a\r\nx-api-key: k1\r\n\r\n",
		"authorization wins":    "POST /w?p=q HTTP/1.1\r\nHost: a\r\nAuthorization: Bearer abc\r\nX-Api-Key: k1\r\n\r\n",
		"x-api-key over p":      "POST /w?p=q HTTP/1.1\r\nHost: a\r\nX-Api-Key: k1\r\n\r\n",
		"p":                     "POST /write?u=x&p=tok HTTP/1.1\r\nHost: a\r\n\r\n",
		"p escaped":             "POST /write?db=a&p=t%2Bk%20x HTTP/1.1\r\nHost: a\r\n\r\n",
		"p twice":               "POST /write?p=one&p=two HTTP/1.1\r\nHost: a\r\n\r\n",
		"p empty":               "POST /write?p= HTTP/1.1\r\nHost: a\r\n\r\n",
		"absolute-form uri":     "POST http://h:8000/write?p=abs HTTP/1.1\r\nHost: a\r\n\r\n",
		"nothing":               "POST /write?db=a HTTP/1.1\r\nHost: a\r\n\r\n",
		"p in path not query":   "POST /p=x HTTP/1.1\r\nHost: a\r\n\r\n",
		"fragment-like":         "POST /write?db=a#p=x HTTP/1.1\r\nHost: a\r\n\r\n",
		"chunked with p":        "POST /write?p=c HTTP/1.1\r\nHost: a\r\nTransfer-Encoding: chunked\r\n\r\n0\r\n\r\n",
		"api key and p no auth": "GET /q?p=pp HTTP/1.1\r\nHost: a\r\nX-Api-Key: \r\n\r\n",
	}
	for name, raw := range cases {
		t.Run(name, func(t *testing.T) {
			// What the hook sees: the header as read, nothing parsed yet.
			var h fasthttp.RequestHeader
			if err := h.Read(bufio.NewReader(strings.NewReader(raw))); err != nil {
				t.Fatal(err)
			}
			got := TokenFromHeader(&h)

			// What the middleware sees: the request through Fiber.
			fctx := &fasthttp.RequestCtx{}
			if err := fctx.Request.Read(bufio.NewReader(strings.NewReader(raw))); err != nil {
				t.Fatal(err)
			}
			c := app.AcquireCtx(fctx)
			want := ExtractTokenFromRequest(c)
			app.ReleaseCtx(c)
			if got != want {
				t.Fatalf("TokenFromHeader = %q, ExtractTokenFromRequest = %q", got, want)
			}
		})
	}
}
