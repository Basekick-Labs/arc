package auth

import (
	"strings"

	"github.com/valyala/fasthttp"
)

// TokenFromHeader returns the credential a request's header carries, read the
// way ExtractTokenFromRequest reads it from a Fiber context: Authorization
// "Bearer ", then "Token ", then any other Authorization value, then
// x-api-key, then the p= query parameter (InfluxDB 1.x). It works on the
// header alone, before fasthttp has parsed the request URI or read the body:
// the HTTP server calls it at header time with
// server.max_unauthenticated_payload_size on (#2031). The p= parameter is read
// by parsing the raw request URI with fasthttp's own parser, the one Fiber's
// c.Query uses.
//
// ExtractTokenFromRequest is deliberately left as it is, so the auth
// middleware's path does not change with the key off;
// TestTokenFromHeaderMatchesExtractTokenFromRequest keeps the two in step.
func TokenFromHeader(h *fasthttp.RequestHeader) string {
	authHeader := string(h.Peek("Authorization"))
	if strings.HasPrefix(authHeader, "Bearer ") {
		return strings.TrimPrefix(authHeader, "Bearer ")
	}
	if strings.HasPrefix(authHeader, "Token ") {
		return strings.TrimPrefix(authHeader, "Token ")
	}
	if authHeader != "" {
		return authHeader
	}
	if apiKey := h.Peek("x-api-key"); len(apiKey) > 0 {
		return string(apiKey)
	}
	uri := fasthttp.AcquireURI()
	defer fasthttp.ReleaseURI(uri)
	if err := uri.Parse(nil, h.RequestURI()); err != nil {
		return ""
	}
	return string(uri.QueryArgs().Peek("p"))
}
