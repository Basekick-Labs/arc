package database

import (
	"context"
	"os"
	"testing"

	"github.com/basekick-labs/arc/internal/storage"
)

// TestMain keeps the package hermetic: the endpoint the AWS SDK resolves
// (#2046) comes from the environment and the developer's ~/.aws/config, so
// every test sees "none" unless it opts in with useRealSDKEndpoint.
func TestMain(m *testing.M) {
	sdkS3Endpoint = func(context.Context) (string, error) { return "", nil }
	os.Exit(m.Run())
}

// useRealSDKEndpoint restores the real resolver for one test. Not for
// parallel tests: sdkS3Endpoint is package state.
func useRealSDKEndpoint(t *testing.T) {
	t.Helper()
	prev := sdkS3Endpoint
	sdkS3Endpoint = storage.SDKS3Endpoint
	t.Cleanup(func() { sdkS3Endpoint = prev })
}
