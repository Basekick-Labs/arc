package storage

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/credentials"
	"github.com/aws/aws-sdk-go-v2/service/s3"
)

// capturingHTTPClient records the URL of the first request and sends nothing.
type capturingHTTPClient struct{ url string }

var errCaptured = errors.New("captured")

func (c *capturingHTTPClient) Do(r *http.Request) (*http.Response, error) {
	c.url = r.URL.String()
	return nil, errCaptured
}

// TestS3UsesPathStyleMatchesTheRealClient is the parity check against the
// client itself, not against S3's rules as written down (#2058): an s3.Client
// built the way NewS3Backend builds it (BaseEndpoint from S3ClientEndpoint,
// the GCS options, s3_path_style off) is asked to PutObject, the request URL
// it would send is captured, and S3UsesPathStyle must agree on whether the
// bucket went into the path. A future client option the helper does not model
// shows up here.
func TestS3UsesPathStyleMatchesTheRealClient(t *testing.T) {
	for _, c := range []struct {
		bucket, region, endpoint string
		useSSL                   bool
	}{
		{"arc", "us-east-1", "", true},
		{"my.bucket", "eu-west-1", "", true},
		{"arc", "auto", "https://acct.r2.cloudflarestorage.com", true},
		{"my.bucket", "auto", "https://acct.r2.cloudflarestorage.com", true},
		{"arc", "us-east-1", "http://minio:9000", false},
		{"arc", "us-east-1", "minio:9000", false},
		{"arc", "us-east-1", "http://10.0.0.5:9000", false},
		{"arc", "us-east-1", "http://[::1]:9000", false},
		{"arc", "us-east-1", "http://10.0.0.5:9000/s3", false},
		{"arc", "us-east-1", "https://storage.googleapis.com", true},
		{"my.bucket", "us-east-1", "https://storage.googleapis.com", true},
		{"Arc", "us-east-1", "https://h.example.com", true},
		// The endpoint host begins with the bucket name: a host-prefix test
		// reads these as virtual-hosted (#2058 review).
		{"127", "us-east-1", "http://127.0.0.1:9100", false},
		{"192", "us-east-1", "http://192.168.1.5:9000", false},
		{"a.b", "us-east-1", "https://a.b.example.com", true},
		{"my.bucket", "us-east-1", "https://my.bucket.example.com", true},
		{"Arc", "us-east-1", "https://arc.example.com", true},
	} {
		hc := &capturingHTTPClient{}
		ep := S3ClientEndpoint(c.endpoint, c.useSSL)
		client := s3.New(s3.Options{
			Region: c.region, HTTPClient: hc,
			Credentials: credentials.NewStaticCredentialsProvider("a", "b", ""),
		}, func(o *s3.Options) {
			if ep != "" {
				o.BaseEndpoint = aws.String(ep)
				configureGCSS3Options(ep, o)
			}
			o.RetryMaxAttempts = 1
		})
		_, err := client.PutObject(context.Background(), &s3.PutObjectInput{
			Bucket: aws.String(c.bucket), Key: aws.String("k"), Body: strings.NewReader("x"),
		})
		if !errors.Is(err, errCaptured) {
			t.Fatalf("%s on %q: the client did not reach the transport: %v", c.bucket, c.endpoint, err)
		}
		clientPath := strings.Contains(hc.url, "/"+c.bucket+"/")
		if got := S3UsesPathStyle(c.bucket, c.region, c.endpoint, c.useSSL, false); got != clientPath {
			t.Errorf("%s on %q: the client sends %s (path-style %v), S3UsesPathStyle says %v",
				c.bucket, c.endpoint, hc.url, clientPath, got)
		}
	}
}
