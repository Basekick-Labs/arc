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
// does not resolve for an IP endpoint or a dotted bucket on a custom host, and
// fails the certificate check for a dotted bucket on AWS. So the secret asks this, and this asks the SDK's own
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
	if bucket == "" {
		return endpointHostIsIP(endpoint)
	}
	if region == "" {
		region = "us-east-1"
	}
	clientEndpoint := S3ClientEndpoint(endpoint, useSSL)
	resolve := func(forcePath bool) (string, bool) {
		params := s3.EndpointParameters{
			Bucket:         aws.String(bucket),
			Region:         aws.String(region),
			ForcePathStyle: aws.Bool(forcePath),
		}
		if clientEndpoint != "" {
			params.Endpoint = aws.String(clientEndpoint)
		}
		r, err := s3.NewDefaultEndpointResolverV2().ResolveEndpoint(context.Background(), params)
		if err != nil {
			return "", false
		}
		return r.URI.String(), true
	}
	// Path-style exactly when the client's own choice is the address it
	// would use if path-style were forced. Comparing the URIs, not looking
	// for "bucket." at the front of the host, which an endpoint host can
	// itself begin with (bucket "127" on 127.0.0.1).
	auto, ok := resolve(false)
	if !ok {
		// The SDK cannot address this bucket at all; writes fail too. Keep
		// virtual-hosted, the configured style.
		return false
	}
	forced, ok := resolve(true)
	return ok && auto == forced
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
