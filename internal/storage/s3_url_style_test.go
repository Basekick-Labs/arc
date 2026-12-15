package storage

import "testing"

// The cases where the AWS SDK addresses a bucket path-style although
// s3_path_style is false, and the ones where it does not (#2058). Expectations
// are the S3 rules, written out, so a change in what the SDK decides shows up
// here rather than silently changing the query secret.
func TestS3UsesPathStyle(t *testing.T) {
	for _, c := range []struct {
		bucket, endpoint string
		useSSL, force    bool
		want             bool
	}{
		{"arc", "", true, false, false},                                      // AWS: virtual-hosted
		{"arc", "", true, true, true},                                        // s3_path_style = true
		{"arc", "http://10.0.0.5:9000", false, false, true},                  // IPv4 host
		{"arc", "10.0.0.5:9000", false, false, true},                         // bare IPv4 host
		{"arc", "http://[::1]:9000", false, false, true},                     // IPv6 host
		{"arc", "http://minio:9000", false, false, false},                    // hostname: virtual-hosted
		{"arc", "https://acct.r2.cloudflarestorage.com", true, false, false}, // R2
		{"my.bucket", "", true, false, true},                                 // dotted bucket on AWS
		{"my.bucket", "https://acct.r2.cloudflarestorage.com", true, false, true},
		{"my.bucket", "http://minio:9000", false, false, true},
		{"Arc", "https://h.example.com", true, false, true}, // upper case
		{"ab", "https://h.example.com", true, false, true},  // too short for a host label
		{"", "http://10.0.0.5:9000", false, false, true},    // unscoped secret, IP host
		{"", "http://minio:9000", false, false, false},      // unscoped secret, hostname
		{"", "", true, false, false},
		{"127", "http://127.0.0.1:9100", false, false, true}, // host begins with "bucket."
		{"my.bucket", "https://my.bucket.example.com", true, false, true},
	} {
		if got := S3UsesPathStyle(c.bucket, "us-east-1", c.endpoint, c.useSSL, c.force); got != c.want {
			t.Errorf("S3UsesPathStyle(%q, %q, ssl=%v, force=%v) = %v, want %v", c.bucket, c.endpoint, c.useSSL, c.force, got, c.want)
		}
	}
}
