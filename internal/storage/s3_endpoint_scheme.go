package storage

import "strings"

// ParseS3Endpoint splits an S3 endpoint as an operator writes it into its host
// part and its explicit scheme ("http", "https", or "" when none is written).
//
// It is the one parser both S3 consumers use (#2039): the AWS SDK client
// (S3ClientEndpoint) and DuckDB's S3 secret (internal/database), which used to
// decide the scheme differently, so an https:// endpoint read over HTTPS for
// writes and over plain HTTP for queries.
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
// endpoint as written when it names its scheme, and a bare host prefixed with
// https:// or http:// from useSSL. "" (no endpoint) stays "": the SDK resolves
// AWS's own endpoint, which is HTTPS.
//
// A scheme written in upper or mixed case is honoured, not prefixed again
// ("HTTPS://h" used to become "https://HTTPS://h").
func S3ClientEndpoint(endpoint string, useSSL bool) string {
	if strings.TrimSpace(endpoint) == "" {
		return ""
	}
	if _, scheme := ParseS3Endpoint(endpoint); scheme != "" {
		return endpoint
	}
	if useSSL {
		return "https://" + endpoint
	}
	return "http://" + endpoint
}
