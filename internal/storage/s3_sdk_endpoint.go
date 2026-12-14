package storage

import (
	"context"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// SDKS3Endpoint is the base endpoint the AWS SDK's S3 client uses when Arc
// configures none (#2046): AWS_ENDPOINT_URL_S3, then AWS_ENDPOINT_URL, then
// the shared config profile's services or endpoint_url, unless
// AWS_IGNORE_CONFIGURED_ENDPOINT_URLS is set. "" means the SDK resolves AWS's
// own endpoint. It asks the SDK rather than re-implementing that precedence,
// so it cannot drift from what NewS3Backend's client does.
//
// Credentials are anonymous: the endpoint does not depend on them, and a
// profile whose credential setup is broken must not fail this where a backend
// configured with static keys (which skips the credential chain) succeeds.
// Nothing here dials: LoadDefaultConfig reads the environment and the shared
// config files (the defaults mode is pinned, so "auto" cannot query IMDS),
// and building the client resolves the base endpoint.
func SDKS3Endpoint(ctx context.Context) (string, error) {
	cfg, err := config.LoadDefaultConfig(ctx,
		config.WithCredentialsProvider(aws.AnonymousCredentials{}),
		// AWS_DEFAULTS_MODE=auto would ask IMDS for the region; the defaults
		// mode does not change the endpoint, so this keeps the call offline.
		config.WithDefaultsMode(aws.DefaultsModeStandard))
	if err != nil {
		return "", err
	}
	return aws.ToString(s3.NewFromConfig(cfg).Options().BaseEndpoint), nil
}
