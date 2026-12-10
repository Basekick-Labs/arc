# Arc v2027.04.1 Release Notes

> **Status:** Planned — April 2027 release.

## New: an opt-in body limit for requests without a valid credential, `server.max_unauthenticated_payload_size` ([#2031](https://github.com/Basekick-Labs/arc/issues/2031))

**Who is affected:** instances whose HTTP port can be reached by callers that hold no token. Off by default: nothing changes until it is set.

The HTTP server reads every request body whole, up to `server.max_payload_size` (1 GB by default), before authentication runs. So a caller with no token could make a node hold up to `server.max_payload_size` per connection.

`server.max_unauthenticated_payload_size` (`ARC_SERVER_MAX_UNAUTHENTICATED_PAYLOAD_SIZE`) changes that for requests whose headers carry no valid credential. Such a request is refused before more than this many bytes of its body are read.

- **Values:** `"0"` (or empty) is off, and is the default. A size such as `"64KB"` turns it on. A value that does not parse, or is negative, stops Arc at startup; one that rounds to 0 bytes (such as `"0.5B"`) is off with a warning. No route that runs without a token takes a body, so a small value is safe.
- **What counts as a valid credential:** the same ones the auth middleware accepts. That is an API token in `Authorization` (`Bearer`, `Token` or bare), in `x-api-key` or in `?p=`. On a cluster, a peer's signed forwarded identity also counts. They are checked the same way, so the limit never grants anything: a request it lets through is still authenticated as before.
- **A request with a valid credential** keeps the full `server.max_payload_size`.
- **What a refused request gets:**
  - **A body with a `Content-Length` above the limit** (and up to `server.max_payload_size`) is refused before any of it is read, with the same `401` and message as a missing or invalid token. The connection is then closed. Above `server.max_payload_size` it gets today's `413`.
  - **A chunked body** is refused at the first chunk past the limit, with `413`, as a body over `server.max_payload_size` is today.
  - **A client that keeps sending a body much larger than the limit** may see the connection reset instead of the answer (in our tests a 2 MiB body got the `401` and 15 MiB bodies got a reset). `Expect: 100-continue` makes that less likely but does not prevent it.
  - **Routes that need no token** (such as `/health`) follow the same rule: a request to one with a body over the limit and no token gets `401`. Health probes send no body.
- **No effect** with auth disabled (a startup warning says so), or when set at or above `server.max_payload_size` (a load warning says so).
- **Metrics and logs:** a request refused with `401` counts in `arc_auth_requests_total` and in the auth failures of `/api/v1/metrics`. It is logged at most once a minute ("Request without a valid credential refused before its body was read"). It does not reach the request logger, so it is not counted in the HTTP request and error totals. A chunked body refused with `413` is logged and counted as a body over `server.max_payload_size` is today.
- **Cost:** with the key on, a request with a body larger than the limit has its credential checked twice, once when its header arrives and once by the auth middleware. The second check hits the token cache, so those requests count twice in the token cache metrics (`arc_auth_cache_hits_total`, plus `arc_auth_cache_misses_total` when the first lookup misses).

This bounds unauthenticated bodies only. Bodies from callers with a valid token, including a token that is then refused for lacking permission, are still read whole before their handler runs, and `ingest.max_write_bytes_in_flight` bounds their parse.
