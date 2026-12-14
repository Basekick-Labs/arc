package storage

import "strings"

// ParseS3Endpoint splits an S3 endpoint as an operator writes it into its host
// part and its explicit scheme ("http", "https", or "" when none is written).
//
// It decides the scheme for both S3 clients (#2039): the AWS SDK client
// (S3ClientEndpoint) and DuckDB's S3 secret (internal/database), which used to
// decide it differently, so an https:// endpoint read over HTTPS for writes
// and over plain HTTP for queries. (Store identity in overlap.go and
// IsGCSEndpoint normalise endpoints on their own; they do not pick a scheme.)
//
// The value is trimmed and the scheme matched case-insensitively (RFC 3986
// schemes are). It never uses url.Parse, which reads "minio:9000" as scheme
// "minio". A trailing slash is dropped from host. A value that is empty,
// whitespace, or only a scheme ("http://") has host "": no endpoint, which is
// what DuckDB's secret has always treated it as.
func ParseS3Endpoint(endpoint string) (host, scheme string) {
	host = strings.TrimSpace(endpoint)
	lower := strings.ToLower(host)
	switch {
	case strings.HasPrefix(lower, "https://"):
		host, scheme = host[len("https://"):], "https"
	case strings.HasPrefix(lower, "http://"):
		host, scheme = host[len("http://"):], "http"
	}
	return strings.TrimRight(host, "/"), scheme
}

// S3ClientEndpoint is the base endpoint the S3 backend gives the AWS SDK: the
// endpoint, trimmed, as written when it names its scheme, and a bare host
// prefixed with https:// or http:// from useSSL. No endpoint is "", and so is
// a value that names no host (whitespace, or only "http://"): the SDK then
// resolves AWS's own endpoint, over HTTPS, which is what DuckDB's secret has
// always done with such a value (it emits no ENDPOINT).
//
// A scheme written in upper or mixed case is honoured, not prefixed again
// ("HTTPS://h" used to become "https://HTTPS://h").
func S3ClientEndpoint(endpoint string, useSSL bool) string {
	host, scheme := ParseS3Endpoint(endpoint)
	if host == "" {
		return ""
	}
	trimmed := strings.TrimSpace(endpoint)
	if scheme != "" {
		return trimmed
	}
	if useSSL {
		return "https://" + trimmed
	}
	return "http://" + trimmed
}
