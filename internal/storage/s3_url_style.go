package storage

import (
	"context"
	"net"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// S3UsesPathStyle reports whether the S3 backend's AWS SDK client addresses
// bucket path-style ("endpoint/bucket/key") rather than virtual-hosted
// ("bucket.endpoint/key") for this endpoint (#2058).
//
// With s3_path_style = false the SDK still falls back to path-style when the
// bucket cannot be a host label (a dot in its name, upper case, too short or
// long) or when the endpoint's host is an IP address. DuckDB's S3 secret has
// no such fallback: told 'vhost', it sends every query to bucket.host, which
// does not resolve for an IP endpoint and fails certificate checks for a
// dotted bucket. So the secret asks this, and this asks the SDK's own
// endpoint resolver, rather than re-implementing its rules, so the two
// cannot drift. Nothing dials.
//
// endpoint is the endpoint as written or resolved (storage.S3ClientEndpoint
// adds a bare host's scheme from useSSL); "" is AWS. bucket "" (an unscoped
// secret, no bucket to ask about) falls back to the endpoint alone: an IP
// host is path-style for every bucket.
func S3UsesPathStyle(bucket, region, endpoint string, useSSL, forcePathStyle bool) bool {
	if forcePathStyle {
		return true
	}
	clientEndpoint := S3ClientEndpoint(endpoint, useSSL)
	if bucket == "" {
		return endpointHostIsIP(endpoint)
	}
	if region == "" {
		region = "us-east-1"
	}
	params := s3.EndpointParameters{
		Bucket:         aws.String(bucket),
		Region:         aws.String(region),
		ForcePathStyle: aws.Bool(false),
	}
	if clientEndpoint != "" {
		params.Endpoint = aws.String(clientEndpoint)
	}
	resolved, err := s3.NewDefaultEndpointResolverV2().ResolveEndpoint(context.Background(), params)
	if err != nil {
		// The SDK cannot address this bucket at all; writes fail too. Keep
		// the configured style rather than guess.
		return false
	}
	return !strings.HasPrefix(strings.ToLower(resolved.URI.Host), strings.ToLower(bucket)+".")
}

// endpointHostIsIP reports whether the endpoint's host, port and brackets
// stripped, is an IP literal.
func endpointHostIsIP(endpoint string) bool {
	host, _ := ParseS3Endpoint(endpoint)
	if i := strings.IndexByte(host, '/'); i >= 0 {
		host = host[:i]
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	host = strings.TrimSuffix(strings.TrimPrefix(host, "["), "]")
	return net.ParseIP(host) != nil
}
