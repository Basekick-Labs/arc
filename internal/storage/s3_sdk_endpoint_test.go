package storage

import (
	"context"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// hermeticSDKEndpointEnv points the SDK at a config file the test writes and
// clears every variable that names an endpoint or a profile.
func hermeticSDKEndpointEnv(t *testing.T, configBody string) {
	t.Helper()
	dir := t.TempDir()
	cfg := filepath.Join(dir, "config")
	if err := os.WriteFile(cfg, []byte(configBody), 0o600); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_PROFILE", "AWS_DEFAULT_PROFILE",
		"AWS_IGNORE_CONFIGURED_ENDPOINT_URLS", "AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_ROLE_ARN", "AWS_WEB_IDENTITY_TOKEN_FILE"} {
		t.Setenv(k, "")
	}
	t.Setenv("AWS_CONFIG_FILE", cfg)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "credentials"))
	t.Setenv("AWS_EC2_METADATA_DISABLED", "true")
}

const sdkEndpointConfig = `[profile p]
endpoint_url = http://profile-host:9000
[profile q]
services = svc
[services svc]
s3 =
  endpoint_url = http://svc-host:9000
[profile broken]
sso_start_url = https://example.awsapps.com/start
endpoint_url = http://broken-creds:9000
`

// SDKS3Endpoint returns what the AWS SDK's S3 client resolves, for every
// source the SDK reads (#2046).
func TestSDKS3Endpoint(t *testing.T) {
	for _, c := range []struct {
		name string
		env  map[string]string
		want string
	}{
		{"none", nil, ""},
		{"AWS_DEFAULTS_MODE=auto stays offline", map[string]string{"AWS_ENDPOINT_URL": "http://global:9000", "AWS_DEFAULTS_MODE": "auto"}, "http://global:9000"},
		{"AWS_ENDPOINT_URL", map[string]string{"AWS_ENDPOINT_URL": "http://global:9000"}, "http://global:9000"},
		{"_S3 wins over global", map[string]string{"AWS_ENDPOINT_URL": "http://global:9000", "AWS_ENDPOINT_URL_S3": "https://s3only:9443"}, "https://s3only:9443"},
		{"profile endpoint_url", map[string]string{"AWS_PROFILE": "p"}, "http://profile-host:9000"},
		{"profile services section", map[string]string{"AWS_PROFILE": "q"}, "http://svc-host:9000"},
		{"env wins over profile", map[string]string{"AWS_PROFILE": "p", "AWS_ENDPOINT_URL": "http://global:9000"}, "http://global:9000"},
		{"ignore flag", map[string]string{"AWS_ENDPOINT_URL": "http://global:9000", "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true"}, ""},
		// An SSO block missing sso_region etc. fails LoadDefaultConfig's
		// credential resolution; NewS3Backend with static keys skips that,
		// and the endpoint does not depend on credentials, so it resolves.
		{"profile with broken credentials", map[string]string{"AWS_PROFILE": "broken"}, "http://broken-creds:9000"},
	} {
		t.Run(c.name, func(t *testing.T) {
			hermeticSDKEndpointEnv(t, sdkEndpointConfig)
			t.Setenv("AWS_DEFAULTS_MODE", "")
			t.Setenv("AWS_EC2_METADATA_DISABLED", "") // let "auto" try IMDS if it would
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			// Production has the variables unset, not set to "": the s3
			// package treats the two differently.
			for _, k := range []string{"AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_DEFAULTS_MODE", "AWS_EC2_METADATA_DISABLED"} {
				if c.env[k] == "" {
					os.Unsetenv(k)
				}
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			got, err := SDKS3Endpoint(ctx)
			if err != nil || got != c.want {
				t.Fatalf("SDKS3Endpoint = %q, %v; want %q", got, err, c.want)
			}
		})
	}
	t.Run("missing profile errors", func(t *testing.T) {
		hermeticSDKEndpointEnv(t, sdkEndpointConfig)
		t.Setenv("AWS_PROFILE", "missing")
		if _, err := SDKS3Endpoint(context.Background()); err == nil {
			t.Fatal("want an error for a missing profile, as NewS3Backend gets")
		}
	})
}
