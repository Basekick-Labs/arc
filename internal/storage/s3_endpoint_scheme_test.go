package storage

import "testing"

func TestParseS3Endpoint(t *testing.T) {
	for _, c := range []struct {
		in, host, scheme string
	}{
		{"", "", ""},
		{"   ", "", ""},
		{"http://", "", "http"},
		{"https://", "", "https"},
		{"https://r2.example.com", "r2.example.com", "https"},
		{"HTTPS://R2.example.com", "R2.example.com", "https"}, // host case kept
		{"Http://minio:9000/", "minio:9000", "http"},
		{" https://gw.example.com/s3 ", "gw.example.com/s3", "https"},
		{"minio:9000", "minio:9000", ""}, // not scheme "minio", as url.Parse reads it
		{"[::1]:9000", "[::1]:9000", ""},
	} {
		host, scheme := ParseS3Endpoint(c.in)
		if host != c.host || scheme != c.scheme {
			t.Errorf("ParseS3Endpoint(%q) = (%q, %q), want (%q, %q)", c.in, host, scheme, c.host, c.scheme)
		}
	}
}

func TestS3ClientEndpoint(t *testing.T) {
	for _, c := range []struct {
		in     string
		useSSL bool
		want   string
	}{
		{"", true, ""},
		{"  ", false, ""},
		{"http://", false, ""}, // names no host: no endpoint, as on the query side
		{" https://r2.example.com/ ", false, "https://r2.example.com/"},
		{" minio:9000 ", true, "https://minio:9000"},
		{"https://r2.example.com", false, "https://r2.example.com"},
		{"http://minio:9000", true, "http://minio:9000"},
		// Used to become "https://HTTPS://r2.example.com".
		{"HTTPS://r2.example.com", false, "HTTPS://r2.example.com"},
		{"minio:9000", true, "https://minio:9000"},
		{"minio:9000", false, "http://minio:9000"},
		{"[::1]:9000", false, "http://[::1]:9000"},
	} {
		if got := S3ClientEndpoint(c.in, c.useSSL); got != c.want {
			t.Errorf("S3ClientEndpoint(%q, %v) = %q, want %q", c.in, c.useSSL, got, c.want)
		}
	}
}
