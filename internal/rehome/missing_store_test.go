package rehome

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"github.com/basekick-labs/arc/internal/storage"
)

// listFails is a store whose List answers err; everything else is the local
// backend underneath.
type listFails struct {
	storage.Backend
	err error
}

func (s listFails) List(context.Context, string) ([]string, error) { return nil, s.err }

// assertSeededEmpty checks the registry left the unseeded state (where every
// file is owned and strict reads fail) for an empty journal.
func assertSeededEmpty(t *testing.T, r *Registry) {
	t.Helper()
	if r.Owns(srcKey) {
		t.Fatal("a registry seeded from a missing store still owns every file")
	}
	release, ok := r.Claim(srcKey)
	if !ok {
		t.Fatal("a registry seeded from a missing store refused a claim")
	}
	release()
	if got, err := r.ExcludedForStrict(context.Background(), prefix); err != nil || len(got) != 0 {
		t.Fatalf("strict read after seeding from a missing store: %v, %v", got, err)
	}
	if r.Active() {
		t.Fatal("a registry seeded from a missing store has jobs")
	}
}

// #2004: a bucket that does not exist yet holds no journal. Seed reads it as
// empty instead of failing, so a fresh install on a store that creates its
// bucket on the first write can start.
func TestSeedReadsAMissingStoreAsAnEmptyJournal(t *testing.T) {
	r := NewRegistry(listFails{testStore(t), fmt.Errorf("failed to list objects: %w", storage.ErrStoreNotFound)})
	if err := r.Seed(context.Background()); err != nil {
		t.Fatalf("Seed on a missing store: %v", err)
	}
	if !r.StoreMissing() {
		t.Fatal("StoreMissing is false after seeding from a missing store")
	}
	assertSeededEmpty(t, r)
}

// Only a missing store is accepted: any other listing failure still stops
// the start, because the journal may exist and hold a job.
func TestSeedStillFailsOnOtherListErrors(t *testing.T) {
	for _, err := range []error{
		errors.New("connection reset"),
		fmt.Errorf("read: %w", storage.ErrObjectNotFound), // a missing key is not a missing store
	} {
		r := NewRegistry(listFails{testStore(t), err})
		if seedErr := r.Seed(context.Background()); seedErr == nil {
			t.Fatalf("Seed accepted %v", err)
		}
		if r.StoreMissing() {
			t.Fatalf("StoreMissing after %v", err)
		}
		if !r.Owns(srcKey) {
			t.Fatalf("a registry that could not read its journal (%v) gave up owning every file", err)
		}
	}
}

// The real chain: an S3 backend answering ListObjectsV2 the way S3 and
// SeaweedFS do for a bucket that does not exist (404, code NoSuchBucket).
// Other 404s and a 403 are not a missing bucket and still fail.
func TestSeedThroughS3(t *testing.T) {
	const noSuchBucket = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message><BucketName>arc-data</BucketName></Error>`
	const accessDenied = `<?xml version="1.0" encoding="UTF-8"?><Error><Code>AccessDenied</Code><Message>Access Denied</Message></Error>`
	cases := []struct {
		name        string
		status      int
		contentType string
		body        string
		accepted    bool
	}{
		{"NoSuchBucket", http.StatusNotFound, "application/xml", noSuchBucket, true},
		{"404 from a proxy", http.StatusNotFound, "text/html", "<html><body>Not Found</body></html>", false},
		{"AccessDenied", http.StatusForbidden, "application/xml", accessDenied, false},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				w.Header().Set("Content-Type", c.contentType)
				w.WriteHeader(c.status)
				if req.Method != http.MethodHead {
					_, _ = w.Write([]byte(c.body))
				}
			}))
			t.Cleanup(srv.Close)
			b, err := storage.NewS3Backend(&storage.S3Config{
				Bucket:    "arc-data",
				Region:    "us-east-1",
				Endpoint:  strings.TrimPrefix(srv.URL, "http://"),
				AccessKey: "test",
				SecretKey: "test",
				PathStyle: true,
			}, zerolog.Nop())
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { _ = b.Close() })

			r := NewRegistry(b)
			err = r.Seed(context.Background())
			if c.accepted {
				if err != nil {
					t.Fatalf("Seed: %v", err)
				}
				if !r.StoreMissing() {
					t.Fatal("StoreMissing is false after S3 answered NoSuchBucket")
				}
				assertSeededEmpty(t, r)
				return
			}
			if err == nil {
				t.Fatal("Seed accepted a listing failure that is not a missing bucket")
			}
			if r.StoreMissing() || !r.Owns(srcKey) {
				t.Fatal("a failed Seed left the registry as if seeded")
			}
		})
	}
}
