package storage

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	smithyhttp "github.com/aws/smithy-go/transport/http"
	sqlutil "github.com/basekick-labs/arc/internal/sql"
	"github.com/rs/zerolog"
)

func s3StatusErr(code int) error {
	return &smithyhttp.ResponseError{Response: &smithyhttp.Response{Response: &http.Response{StatusCode: code}}, Err: errors.New("api error")}
}

func TestClassifyErr(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want ErrClass
	}{
		{"S3 403", fmt.Errorf("failed to write to S3: %w", s3StatusErr(403)), ErrClassPermission},
		{"S3 401", s3StatusErr(401), ErrClassPermission},
		{"S3 503", s3StatusErr(503), ErrClassTransient},
		{"S3 429", s3StatusErr(429), ErrClassTransient},
		{"S3 400 (e.g. a disabled KMS key)", s3StatusErr(400), ErrClassOther},
		{"Azure 403", &azcore.ResponseError{StatusCode: 403, ErrorCode: "AuthorizationPermissionMismatch"}, ErrClassPermission},
		{"Azure 500", &azcore.ResponseError{StatusCode: 500}, ErrClassTransient},
		{"missing store", fmt.Errorf("write: %w", ErrStoreNotFound), ErrClassMissingStore},
		{"local EACCES", &fs.PathError{Op: "open", Path: "x", Err: syscall.EACCES}, ErrClassPermission},
		{"local EROFS", &fs.PathError{Op: "open", Path: "x", Err: syscall.EROFS}, ErrClassPermission},
		{"local ENOSPC", &fs.PathError{Op: "write", Path: "x", Err: syscall.ENOSPC}, ErrClassNoSpace},
		{"timeout", context.DeadlineExceeded, ErrClassTransient},
		{"unknown", errors.New("boom"), ErrClassOther},
	} {
		if got := ClassifyErr(c.err); got != c.want {
			t.Errorf("%s: ClassifyErr = %v, want %v", c.name, got, c.want)
		}
	}
}

// faultBackend fails chosen steps of the probe.
type faultBackend struct {
	Backend
	mu         sync.Mutex
	writeErrs  []error // consumed one per Write; nil entry = succeed
	readErr    error
	readErrs   []error // consumed one per Read before readErr
	corrupt    bool
	deleteErr  error
	writeCalls int
}

func (b *faultBackend) Write(ctx context.Context, p string, data []byte) error {
	b.mu.Lock()
	b.writeCalls++
	var err error
	if len(b.writeErrs) > 0 {
		err, b.writeErrs = b.writeErrs[0], b.writeErrs[1:]
	}
	b.mu.Unlock()
	if err != nil {
		return err
	}
	return b.Backend.Write(ctx, p, data)
}

func (b *faultBackend) Read(ctx context.Context, p string) ([]byte, error) {
	b.mu.Lock()
	var once error
	if len(b.readErrs) > 0 {
		once, b.readErrs = b.readErrs[0], b.readErrs[1:]
	}
	b.mu.Unlock()
	if once != nil {
		return nil, once
	}
	if b.readErr != nil {
		return nil, b.readErr
	}
	data, err := b.Backend.Read(ctx, p)
	if b.corrupt && err == nil {
		data = append(data, 'x')
	}
	return data, err
}

func (b *faultBackend) Delete(ctx context.Context, p string) error {
	if b.deleteErr != nil {
		return b.deleteErr
	}
	return b.Backend.Delete(ctx, p)
}

func newFaultBackend(t *testing.T) *faultBackend {
	t.Helper()
	local, err := NewLocalBackend(t.TempDir(), zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	return &faultBackend{Backend: local}
}

var fastOpts = WriteCheckOptions{Tries: 3, AttemptTimeout: 5 * time.Second, Backoff: func(int) time.Duration { return time.Millisecond }}

func probesLeft(t *testing.T, b Backend) []string {
	t.Helper()
	keys, err := b.List(context.Background(), WriteCheckRoot+"/")
	if err != nil {
		t.Fatal(err)
	}
	return keys
}

func TestCheckWriteAccessPasses(t *testing.T) {
	b := newFaultBackend(t)
	del, err := CheckWriteAccess(context.Background(), b, fastOpts)
	if err != nil || del != nil {
		t.Fatalf("healthy store: err=%v deleteErr=%v", err, del)
	}
	if left := probesLeft(t, b); len(left) != 0 {
		t.Fatalf("probe objects left behind: %v", left)
	}
}

func TestCheckWriteAccessPermissionFailsAtOnce(t *testing.T) {
	b := newFaultBackend(t)
	b.writeErrs = []error{s3StatusErr(403), nil, nil}
	_, err := CheckWriteAccess(context.Background(), b, fastOpts)
	var wc *WriteCheckError
	if !errors.As(err, &wc) || wc.Op != "write" || wc.Class != ErrClassPermission {
		t.Fatalf("err = %v, want a write permission failure", err)
	}
	if b.writeCalls != 1 {
		t.Fatalf("a permission error was retried (%d writes)", b.writeCalls)
	}
}

func TestCheckWriteAccessRetriesTransient(t *testing.T) {
	b := newFaultBackend(t)
	b.writeErrs = []error{s3StatusErr(503), s3StatusErr(503)}
	if _, err := CheckWriteAccess(context.Background(), b, fastOpts); err != nil {
		t.Fatalf("a transient failure that clears failed the check: %v", err)
	}
	b2 := newFaultBackend(t)
	b2.writeErrs = []error{s3StatusErr(503), s3StatusErr(503), s3StatusErr(503)}
	if _, err := CheckWriteAccess(context.Background(), b2, fastOpts); err == nil {
		t.Fatal("a transient failure that never clears passed the check")
	}
}

func TestCheckWriteAccessReadDenied(t *testing.T) {
	b := newFaultBackend(t)
	b.readErr = s3StatusErr(403)
	_, err := CheckWriteAccess(context.Background(), b, fastOpts)
	var wc *WriteCheckError
	if !errors.As(err, &wc) || wc.Op != "read" || wc.Class != ErrClassPermission {
		t.Fatalf("err = %v, want a read permission failure", err)
	}
	if left := probesLeft(t, b); len(left) != 0 {
		t.Fatalf("a failed read left the probe: %v", left)
	}
}

func TestCheckWriteAccessBytesDiffer(t *testing.T) {
	b := newFaultBackend(t)
	b.corrupt = true
	_, err := CheckWriteAccess(context.Background(), b, fastOpts)
	var wc *WriteCheckError
	if !errors.As(err, &wc) || wc.Op != "compare" {
		t.Fatalf("err = %v, want a compare failure", err)
	}
}

func TestCheckWriteAccessDeleteRefusedIsNotFatal(t *testing.T) {
	b := newFaultBackend(t)
	b.deleteErr = s3StatusErr(403)
	del, err := CheckWriteAccess(context.Background(), b, fastOpts)
	if err != nil || del == nil {
		t.Fatalf("err=%v deleteErr=%v; want no error and the delete reported", err, del)
	}
}

func TestCheckWriteAccessNoSpace(t *testing.T) {
	b := newFaultBackend(t)
	b.writeErrs = []error{&fs.PathError{Op: "write", Path: "x", Err: syscall.ENOSPC}}
	_, err := CheckWriteAccess(context.Background(), b, fastOpts)
	var wc *WriteCheckError
	if !errors.As(err, &wc) || wc.Class != ErrClassNoSpace {
		t.Fatalf("err = %v, want ErrClassNoSpace", err)
	}
}

// The probe is under a reserved root and has no suffix a suffix-filtering
// walker keeps (backup: .parquet and /metadata/; edge sync: .parquet).
func TestWriteCheckKeyIsIgnoredByWalkers(t *testing.T) {
	if !IsReservedRootDir(WriteCheckRoot) {
		t.Fatal("WriteCheckRoot is not a reserved root")
	}
	if strings.HasSuffix(writeCheckSuffix, ".parquet") || strings.Contains(WriteCheckRoot+"/", "/metadata/") {
		t.Fatal("the probe key could be kept by a suffix-filtering walker")
	}
}

func TestSweepWriteChecks(t *testing.T) {
	b := newFaultBackend(t)
	ctx := context.Background()
	_ = b.Backend.Write(ctx, WriteCheckRoot+"/old1.probe", []byte("x"))
	_ = b.Backend.Write(ctx, WriteCheckRoot+"/other.txt", []byte("x"))
	n, failed, err := SweepWriteChecks(ctx, b, 100)
	if err != nil || n != 1 || failed != 0 {
		t.Fatalf("sweep removed %d, failed %d (%v), want 1, 0", n, failed, err)
	}
	if left := probesLeft(t, b); len(left) != 1 || !strings.HasSuffix(left[0], "other.txt") {
		t.Fatalf("left %v, want only the non-probe key", left)
	}
}

// s3DenyServer answers HEAD with 200 and every PUT/GET with a 403 whose
// AWS error carries msg, as S3 does for a missing KMS permission.
func s3DenyBackend(t *testing.T, msg string) *S3Backend {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodHead {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		_, _ = w.Write([]byte(`<Error><Code>AccessDenied</Code><Message>` + msg + `</Message></Error>`))
	}))
	t.Cleanup(server.Close)
	b, err := NewS3Backend(&S3Config{Bucket: "arc", Region: "us-east-1", Endpoint: server.URL,
		AccessKey: "k", SecretKey: "s", PathStyle: true}, zerolog.Nop())
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// #2079: an S3 write or read refused for want of a KMS permission says so;
// a plain AccessDenied does not get the KMS hint.
func TestS3KMSDenialIsNamed(t *testing.T) {
	ctx := context.Background()
	kms := s3DenyBackend(t, "User: arn:aws:iam::1:user/arc is not authorized to perform: kms:GenerateDataKey on resource: arn:aws:kms:us-east-2:1:key/x because no identity-based policy allows the kms:GenerateDataKey action")
	err := kms.Write(ctx, "db/m/f.parquet", []byte("x"))
	if err == nil || !strings.Contains(err.Error(), "lacks kms:GenerateDataKey") {
		t.Fatalf("write error = %v, want the KMS hint", err)
	}
	if ClassifyErr(err) != ErrClassPermission {
		t.Fatalf("a KMS denial classified as %v", ClassifyErr(err))
	}
	if _, err := kms.Read(ctx, "db/m/f.parquet"); err == nil || !strings.Contains(err.Error(), "kms:") {
		t.Fatalf("read error = %v, want the KMS hint", err)
	}
	plain := s3DenyBackend(t, "Access Denied")
	if err := plain.Write(ctx, "db/m/f.parquet", []byte("x")); err == nil || strings.Contains(err.Error(), "SSE-KMS") {
		t.Fatalf("a plain AccessDenied got the KMS hint: %v", err)
	}
	_, wcErr := CheckWriteAccess(ctx, kms, fastOpts)
	if wcErr == nil || !strings.Contains(wcErr.Error(), "kms:GenerateDataKey") {
		t.Fatalf("write check error = %v, want it to name kms:GenerateDataKey", wcErr)
	}
}

// An eventually consistent clone that does not serve the probe yet is
// retried, not refused.
func TestCheckWriteAccessReadNotFoundIsRetried(t *testing.T) {
	b := newFaultBackend(t)
	b.readErrs = []error{fmt.Errorf("%w: probe", ErrObjectNotFound)}
	if _, err := CheckWriteAccess(context.Background(), b, fastOpts); err != nil {
		t.Fatalf("a read-back not-found that clears failed the check: %v", err)
	}
}

// The hint must survive the log sanitiser, which redacts quoted spans it
// takes for storage paths: an apostrophe pair in the wording ("Arc's ...
// bucket's") was eaten in a live run (#2079). And it must appear once.
func TestKMSHintSurvivesLogSanitiser(t *testing.T) {
	kms := s3DenyBackend(t, "User: arn:aws:iam::1:user/arc is not authorized to perform: kms:GenerateDataKey on resource: arn:aws:kms:us-east-2:1:key/x")
	_, err := CheckWriteAccess(context.Background(), kms, fastOpts)
	if err == nil {
		t.Fatal("the check passed against a store that denies writes")
	}
	clean := sqlutil.SanitizeErrText(err.Error())
	if !strings.Contains(clean, "lacks kms:GenerateDataKey on its key: grant kms:GenerateDataKey and kms:Decrypt on the KMS key of the bucket") {
		t.Fatalf("hint lost by the sanitiser: %s", clean)
	}
	if n := strings.Count(err.Error(), "the bucket encrypts with SSE-KMS"); n != 1 {
		t.Fatalf("hint appears %d times, want 1: %s", n, err)
	}
}

func TestWriteCheckErrorSummaryOmitsStoreText(t *testing.T) {
	kms := s3DenyBackend(t, "User: arn:aws:iam::1:user/arc is not authorized to perform: kms:GenerateDataKey on resource: arn:aws:kms:us-east-2:1:key/x")
	_, err := CheckWriteAccess(context.Background(), kms, fastOpts)
	var wc *WriteCheckError
	if !errors.As(err, &wc) {
		t.Fatalf("err = %v", err)
	}
	s := wc.Summary()
	if strings.Contains(s, "arn:aws") || strings.Contains(s, "RequestID") || !strings.Contains(s, "kms:GenerateDataKey") {
		t.Fatalf("summary = %q", s)
	}
}
