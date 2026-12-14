package compaction

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
)

// listFailingBackend fails every List call, standing in for S3 throttling,
// expired credentials, or a network blip.
type listFailingBackend struct {
	storage.Backend
	err error
}

func (b *listFailingBackend) List(ctx context.Context, prefix string) ([]string, error) {
	return nil, b.err
}

func newListFailingManager(t *testing.T, err error) *ManifestManager {
	t.Helper()
	local, lerr := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if lerr != nil {
		t.Fatalf("NewLocalBackend: %v", lerr)
	}
	return NewManifestManager(&listFailingBackend{Backend: local, err: err}, zerolog.Nop())
}

// A storage failure must surface as an error, not as "there are no manifests".
//
// The two are opposite instructions to the caller: an empty manifest set means
// "nothing is being compacted, proceed", while a failed lookup means "we cannot
// tell, so do not touch these files".
func TestListManifests_PropagatesStorageErrors(t *testing.T) {
	sentinel := errors.New("SlowDown: please reduce your request rate")
	m := newListFailingManager(t, sentinel)

	manifests, err := m.ListManifests(context.Background())
	if err == nil {
		t.Fatalf("expected the storage error to propagate; got nil with %d manifests", len(manifests))
	}
	if !errors.Is(err, sentinel) {
		t.Errorf("underlying storage error should be wrapped, got: %v", err)
	}
	if !strings.Contains(err.Error(), "list manifests") {
		t.Errorf("error should name the operation, got: %v", err)
	}
}

// GetFilesInManifests feeds filterCandidateFiles, which has an explicit guard
// that skips a partition when this lookup fails. Swallowing the error made that
// guard unreachable and allowed re-compaction of in-flight files.
func TestGetFilesInManifests_PropagatesStorageErrors(t *testing.T) {
	m := newListFailingManager(t, errors.New("connection reset by peer"))

	files, err := m.GetFilesInManifests(context.Background())
	if err == nil {
		t.Fatalf("expected the storage error to propagate; got nil with %d files — "+
			"filterCandidateFiles would read this as 'nothing is being compacted' and proceed", len(files))
	}
}

// Recovery must not report success over a failed listing: returning (0, nil)
// says "there was nothing to recover", which is a different claim from "we
// could not find out".
func TestRecoverOrphanedManifests_PropagatesStorageErrors(t *testing.T) {
	m := newListFailingManager(t, errors.New("AccessDenied"))

	recovered, err := m.RecoverOrphanedManifests(context.Background(), nil, nil)
	if err == nil {
		t.Fatalf("expected the storage error to propagate; got nil with recovered=%d", recovered)
	}
	if recovered != 0 {
		t.Errorf("recovered = %d, want 0 on failure", recovered)
	}
	// The message should not stutter now that ListManifests describes the failure.
	if strings.Count(err.Error(), "failed to list manifests") > 1 {
		t.Errorf("error message is double-wrapped: %v", err)
	}
}

// A missing manifest directory is normal on a fresh install and must stay a
// non-error: the backends already report an absent prefix as an empty listing.
func TestListManifests_EmptyStorageIsNotAnError(t *testing.T) {
	local, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatalf("NewLocalBackend: %v", err)
	}
	m := NewManifestManager(local, zerolog.Nop())

	manifests, err := m.ListManifests(context.Background())
	if err != nil {
		t.Fatalf("a fresh install with no manifest directory must not error: %v", err)
	}
	if len(manifests) != 0 {
		t.Errorf("expected no manifests, got %d", len(manifests))
	}
}

// listedManifestReadBackend lists the manifests it is given and answers a
// Read of any path in readErrs with that error, standing in for a manifest
// that a concurrent job removed between the listing and the read (#2041).
type listedManifestReadBackend struct {
	storage.Backend
	manifests []string
	readErrs  map[string]error
}

func (b *listedManifestReadBackend) List(ctx context.Context, prefix string) ([]string, error) {
	if prefix == ManifestBasePath+"/" {
		return append([]string(nil), b.manifests...), nil
	}
	return b.Backend.List(ctx, prefix)
}

func (b *listedManifestReadBackend) Read(ctx context.Context, path string) ([]byte, error) {
	if err, ok := b.readErrs[path]; ok {
		return nil, err
	}
	return b.Backend.Read(ctx, path)
}

func newListedManifestReadManager(t *testing.T) (*ManifestManager, *listedManifestReadBackend) {
	t.Helper()
	local, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatalf("NewLocalBackend: %v", err)
	}
	backend := &listedManifestReadBackend{Backend: local, readErrs: make(map[string]error)}
	return NewManifestManager(backend, zerolog.Nop()), backend
}

// s3ReadError is the error a real S3Backend.Read returns when the store
// answers a GetObject with the given 404 error code: the SDK's typed error,
// wrapped by the backend's own readError, not an idealised sentinel. The
// issue was reported against exactly this shape (NoSuchKey).
func s3ReadError(t *testing.T, code string) error {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusNotFound)
		_, _ = w.Write([]byte(`<Error><Code>` + code + `</Code><Message>gone</Message></Error>`))
	}))
	t.Cleanup(server.Close)
	backend, err := storage.NewS3Backend(&storage.S3Config{
		Bucket: "arc", Region: "us-east-1", Endpoint: server.URL,
		AccessKey: "key", SecretKey: "secret", PathStyle: true,
	}, zerolog.Nop())
	if err != nil {
		t.Fatalf("NewS3Backend: %v", err)
	}
	_, err = backend.Read(context.Background(), ManifestBasePath+"/hourly/db/x.json")
	if err == nil {
		t.Fatalf("S3 read of a %s answer returned no error", code)
	}
	return err
}

// notFoundReadErrors are the shapes each backend's Read returns for a key
// that names no object.
func notFoundReadErrors(t *testing.T) map[string]error {
	return map[string]error{
		"s3 NoSuchKey": s3ReadError(t, "NoSuchKey"),
		"azure BlobNotFound": fmt.Errorf("failed to read from Azure Blob Storage: %w",
			&azcore.ResponseError{StatusCode: http.StatusNotFound, ErrorCode: "BlobNotFound"}),
		"local": fmt.Errorf("%w: %s", storage.ErrObjectNotFound, "x.json"),
	}
}

func TestGetFilesInManifests_SkipsManifestDeletedAfterListing(t *testing.T) {
	for name, readErr := range notFoundReadErrors(t) {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			manager, backend := newListedManifestReadManager(t)
			manifest := &Manifest{
				OutputPath:  "db/cpu/output.parquet",
				InputFiles:  []string{"db/cpu/input.parquet"},
				Database:    "db",
				Measurement: "cpu",
				Tier:        "hourly",
				JobID:       "job",
			}
			manifestPath, err := manager.WriteManifest(ctx, manifest)
			if err != nil {
				t.Fatalf("WriteManifest: %v", err)
			}

			missingPath := ManifestBasePath + "/hourly/db/deleted.json"
			backend.manifests = []string{manifestPath, missingPath}
			backend.readErrs[missingPath] = readErr

			// Twice: the second call is served from the cache the first built,
			// which must still hold the surviving manifest's files.
			for call := 1; call <= 2; call++ {
				files, err := manager.GetFilesInManifests(ctx)
				if err != nil {
					t.Fatalf("call %d: GetFilesInManifests: %v", call, err)
				}
				for _, path := range append(manifest.InputFiles, manifest.OutputPath) {
					if _, ok := files[path]; !ok {
						t.Errorf("call %d: file %q from the remaining manifest is not protected", call, path)
					}
				}
				if len(files) != len(manifest.InputFiles)+1 {
					t.Errorf("call %d: protected file count = %d, want %d", call, len(files), len(manifest.InputFiles)+1)
				}
			}
		})
	}
}

func TestGetFilesInManifests_PropagatesNonNotFoundReadErrors(t *testing.T) {
	for name, readErr := range map[string]error{
		"transient read failure": errors.New("connection reset by peer"),
		// What S3Backend.Read returns for a missing bucket: the SDK error
		// joined with ErrStoreNotFound. A missing store is not a missing
		// manifest, and must not read as "nothing in flight".
		"s3 NoSuchBucket": s3ReadError(t, "NoSuchBucket"),
		"azure ContainerNotFound": fmt.Errorf("failed to read from Azure Blob Storage: %w: %w",
			&azcore.ResponseError{StatusCode: http.StatusNotFound, ErrorCode: "ContainerNotFound"}, storage.ErrStoreNotFound),
	} {
		t.Run(name, func(t *testing.T) {
			manager, backend := newListedManifestReadManager(t)
			manifestPath := ManifestBasePath + "/hourly/db/unreadable.json"
			backend.manifests = []string{manifestPath}
			backend.readErrs[manifestPath] = readErr

			files, err := manager.GetFilesInManifests(context.Background())
			if err == nil {
				t.Fatalf("expected read error to fail closed; got %d files", len(files))
			}
			if !errors.Is(err, readErr) {
				t.Errorf("underlying read error should be preserved, got: %v", err)
			}
		})
	}
}

// TestRecoverOrphanedManifests_SkipsManifestDeletedAfterListing: recovery
// lists then reads the same prefix, so it meets the same race (#2041). A
// manifest that is gone has nothing left to recover, and must not be
// reported as a recovery failure, which fails the whole compaction cycle.
func TestRecoverOrphanedManifests_SkipsManifestDeletedAfterListing(t *testing.T) {
	for name, readErr := range notFoundReadErrors(t) {
		t.Run(name, func(t *testing.T) {
			manager, backend := newListedManifestReadManager(t)
			missingPath := ManifestBasePath + "/hourly/db/deleted.json"
			backend.manifests = []string{missingPath}
			backend.readErrs[missingPath] = readErr

			recovered, err := manager.RecoverOrphanedManifests(context.Background(), nil, nil)
			if err != nil {
				t.Fatalf("RecoverOrphanedManifests: %v", err)
			}
			if recovered != 0 {
				t.Errorf("recovered = %d, want 0: nothing was recovered", recovered)
			}
		})
	}
}

func TestRecoverOrphanedManifests_ReportsNonNotFoundReadErrors(t *testing.T) {
	for name, readErr := range map[string]error{
		"transient read failure": errors.New("connection reset by peer"),
		"s3 NoSuchBucket":        s3ReadError(t, "NoSuchBucket"),
	} {
		t.Run(name, func(t *testing.T) {
			manager, backend := newListedManifestReadManager(t)
			manifestPath := ManifestBasePath + "/hourly/db/unreadable.json"
			backend.manifests = []string{manifestPath}
			backend.readErrs[manifestPath] = readErr

			if _, err := manager.RecoverOrphanedManifests(context.Background(), nil, nil); !errors.Is(err, readErr) {
				t.Fatalf("RecoverOrphanedManifests err = %v, want the read error reported", err)
			}
		})
	}
}
