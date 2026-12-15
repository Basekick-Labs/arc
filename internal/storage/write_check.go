package storage

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"net"
	"net/http"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore"
	"github.com/aws/smithy-go"
	smithyhttp "github.com/aws/smithy-go/transport/http"
)

// WriteCheckRoot is the reserved top-level directory of the startup write
// check (#2079): a store Arc cannot write to, or cannot read back what it
// wrote (an SSE-KMS bucket whose key Arc's principal may not use), is found
// at boot instead of at the first flush. Reserved like every "_" root
// (IsReservedRootDir), so no walker reads it as a database.
const WriteCheckRoot = "_arc_write_check"

// writeCheckSuffix keeps the probe out of the walkers that filter by suffix
// rather than by root (backup keeps ".parquet" and "/metadata/" keys, edge
// sync ".parquet").
const writeCheckSuffix = ".probe"

// ErrClass is how a storage error should be treated by a check that must not
// read error text (#1238): by status code and error type only.
type ErrClass int

const (
	ErrClassOther        ErrClass = iota // refuse: nothing says a retry would help
	ErrClassPermission                   // 401/403, EACCES, EROFS
	ErrClassMissingStore                 // the bucket or container does not exist
	ErrClassTransient                    // 408, 429, 5xx, a network timeout or reset
	ErrClassNoSpace                      // a full local volume
)

func (c ErrClass) String() string {
	switch c {
	case ErrClassPermission:
		return "permission denied"
	case ErrClassMissingStore:
		return "bucket or container does not exist"
	case ErrClassTransient:
		return "transient"
	case ErrClassNoSpace:
		return "no space left"
	}
	return "error"
}

// gcsStatusCode is the HTTP status of a GCS JSON API error, or 0. Set by the
// GCS backend's file, which is not built under fips.
var gcsStatusCode = func(error) int { return 0 }

// ClassifyErr sorts a storage error by type, never by its text.
func ClassifyErr(err error) ErrClass {
	if err == nil {
		return ErrClassOther
	}
	if IsStoreNotFound(err) || isNoSuchBucketError(err) || isAzureContainerNotFoundError(err) {
		return ErrClassMissingStore
	}
	if errors.Is(err, syscall.ENOSPC) {
		return ErrClassNoSpace
	}
	if errors.Is(err, fs.ErrPermission) || errors.Is(err, syscall.EROFS) {
		return ErrClassPermission
	}
	switch code := storageHTTPStatus(err); {
	case code == http.StatusUnauthorized, code == http.StatusForbidden:
		return ErrClassPermission
	case code == http.StatusRequestTimeout, code == http.StatusTooManyRequests, code >= 500:
		return ErrClassTransient
	case code != 0:
		return ErrClassOther
	}
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, syscall.EPIPE) || errors.Is(err, net.ErrClosed) {
		return ErrClassTransient
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return ErrClassTransient
	}
	return ErrClassOther
}

// storageHTTPStatus is the HTTP status an object store answered with, or 0.
func storageHTTPStatus(err error) int {
	var re *smithyhttp.ResponseError
	if errors.As(err, &re) {
		return re.HTTPStatusCode()
	}
	var ae *azcore.ResponseError
	if errors.As(err, &ae) {
		return ae.StatusCode
	}
	return gcsStatusCode(err)
}

// KMSPermissionHint names what an S3 AccessDenied caused by the bucket's
// SSE-KMS key is missing, or "" when the error is not one (#2079). It reads
// the API error's own message, which AWS fills with the denied action
// ("not authorized to perform: kms:GenerateDataKey ..."), not err.Error(),
// which carries the request URL. Wording only: the caller returns the error
// as before.
func KMSPermissionHint(err error) string {
	var apiErr smithy.APIError
	if !errors.As(err, &apiErr) {
		return ""
	}
	code, msg := apiErr.ErrorCode(), apiErr.ErrorMessage()
	if strings.HasPrefix(code, "KMS.") {
		return "the SSE-KMS key of the bucket cannot be used (" + code + "): check that the key exists, is enabled, and that the IAM principal Arc uses may use it"
	}
	if code != "AccessDenied" {
		return ""
	}
	for _, action := range []string{"kms:GenerateDataKey", "kms:Decrypt", "kms:Encrypt"} {
		if strings.Contains(msg, action) {
			return "the bucket encrypts with SSE-KMS and the IAM principal Arc uses lacks " + action +
				" on its key: grant kms:GenerateDataKey and kms:Decrypt on the KMS key of the bucket"
		}
	}
	return ""
}

// WriteCheckError is a failed startup write check: which step failed, how
// the error classifies, and the error itself.
type WriteCheckError struct {
	Op    string // "write", "read", "compare"
	Class ErrClass
	Err   error
}

func (e *WriteCheckError) Error() string {
	msg := fmt.Sprintf("storage write check: %s failed (%s): %v", e.Op, e.Class, e.Err)
	// The S3 backend adds the hint itself (withKMSHint); add it only for an
	// error that did not come through there.
	var hinted *hintedError
	if hint := KMSPermissionHint(e.Err); hint != "" && !errors.As(e.Err, &hinted) {
		msg += "; " + hint
	}
	return msg
}

func (e *WriteCheckError) Unwrap() error { return e.Err }

// Summary is the failure without the store's own error text (request ids,
// host ids, ARNs): which step failed, how, and the KMS hint if there is one.
// For API responses; the log keeps the full error.
func (e *WriteCheckError) Summary() string {
	s := e.Op + " failed (" + e.Class.String() + ")"
	if hint := KMSPermissionHint(e.Err); hint != "" {
		s += ": " + hint
	}
	return s
}

// WriteCheckOptions tunes CheckWriteAccess; zero values take the defaults.
type WriteCheckOptions struct {
	Tries          int           // attempts while failures are transient (default 5)
	AttemptTimeout time.Duration // per step (default 10s)
	Backoff        func(try int) time.Duration
	Body           string // recorded in the probe, e.g. the node id
	// KeyPrefix places the probe under KeyPrefix+WriteCheckRoot instead of at
	// the backend's root, for a caller whose IAM scope is a sub-prefix (an
	// edge-sync spoke writes only under <spoke>/ in the relay bucket, #2080).
	// "" or a path ending in "/".
	KeyPrefix string
}

// writeCheckDir is the directory the probe objects of a check with this key
// prefix live in.
func writeCheckDir(keyPrefix string) string {
	return keyPrefix + WriteCheckRoot + "/"
}

// CheckWriteAccess writes a small object under WriteCheckRoot, reads it back
// and deletes it, so a store Arc cannot write to or read from is found before
// anything is acknowledged (#2079). Transient failures are retried; a
// permission error, a missing bucket or anything unclassified returns at
// once. A failed delete is not an error: a WORM bucket refuses deletes on
// purpose, and the leftover is tiny and reserved; deleteErr reports it. A
// full local volume returns ErrClassNoSpace for the caller to tolerate.
func CheckWriteAccess(ctx context.Context, b Backend, opts WriteCheckOptions) (deleteErr error, err error) {
	if opts.Tries <= 0 {
		opts.Tries = 5
	}
	if opts.AttemptTimeout <= 0 {
		opts.AttemptTimeout = 10 * time.Second
	}
	if opts.Backoff == nil {
		opts.Backoff = func(try int) time.Duration { return time.Duration(try) * time.Second }
	}
	var last *WriteCheckError
	for try := 0; try < opts.Tries; try++ {
		if try > 0 {
			select {
			case <-ctx.Done():
				return nil, last
			case <-time.After(opts.Backoff(try)):
			}
		}
		del, wcErr := writeCheckOnce(ctx, b, opts)
		if wcErr == nil {
			return del, nil
		}
		last = wcErr
		if wcErr.Class != ErrClassTransient {
			return nil, wcErr
		}
	}
	return nil, last
}

func writeCheckOnce(ctx context.Context, b Backend, opts WriteCheckOptions) (deleteErr error, _ *WriteCheckError) {
	var rnd [8]byte
	_, _ = rand.Read(rnd[:])
	// The write time leads the name, so a sweep can leave a probe another
	// node or process may still be reading back alone (#2080).
	key := writeCheckDir(opts.KeyPrefix) + strconv.FormatInt(time.Now().UnixNano(), 10) + "-" + hex.EncodeToString(rnd[:]) + writeCheckSuffix
	body := []byte("arc startup write check " + time.Now().UTC().Format(time.RFC3339Nano) + " " + opts.Body + "\n")

	step := func(op string, fn func(context.Context) error) *WriteCheckError {
		sctx, cancel := context.WithTimeout(ctx, opts.AttemptTimeout)
		defer cancel()
		if err := fn(sctx); err != nil {
			return &WriteCheckError{Op: op, Class: ClassifyErr(err), Err: err}
		}
		return nil
	}
	if e := step("write", func(c context.Context) error { return b.Write(c, key, body) }); e != nil {
		return nil, e
	}
	var got []byte
	if e := step("read", func(c context.Context) (err error) { got, err = b.Read(c, key); return err }); e != nil {
		if IsNotFound(e.Err) {
			// An eventually consistent clone may not serve it yet.
			e.Class = ErrClassTransient
		}
		cleanupWriteCheck(ctx, b, key, opts.AttemptTimeout)
		return nil, e
	}
	if !bytes.Equal(got, body) {
		cleanupWriteCheck(ctx, b, key, opts.AttemptTimeout)
		return nil, &WriteCheckError{Op: "compare", Class: ErrClassOther,
			Err: fmt.Errorf("read back %d bytes that differ from the %d written", len(got), len(body))}
	}
	return cleanupWriteCheck(ctx, b, key, opts.AttemptTimeout), nil
}

func cleanupWriteCheck(ctx context.Context, b Backend, key string, timeout time.Duration) error {
	dctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	return b.Delete(dctx, key)
}

// writeCheckSweepMinAge is how old a probe must be before a sweep deletes it.
// Several nodes, or a backup target and its own endpoint check, can share one
// probe directory; a sweep that took a probe another check was about to read
// back would turn that check into a retry. Ten minutes is far past any
// check's budget.
const writeCheckSweepMinAge = 10 * time.Minute

// SweepWriteChecks deletes up to limit probe objects earlier checks left
// behind (a crash between write and delete, or a store that refused a delete
// then and allows it now) under the backend's root. Best effort: it reports
// how many it removed and how many deletes failed; err is only a failed
// listing. A context that runs out stops it quietly.
func SweepWriteChecks(ctx context.Context, b Backend, limit int) (removed, failed int, err error) {
	return SweepWriteChecksIn(ctx, b, "", limit)
}

// SweepWriteChecksIn is SweepWriteChecks for probes under keyPrefix (see
// WriteCheckOptions.KeyPrefix). A probe younger than writeCheckSweepMinAge is
// left alone; one whose name carries no write time (written before #2080) is
// old by definition and swept.
func SweepWriteChecksIn(ctx context.Context, b Backend, keyPrefix string, limit int) (removed, failed int, err error) {
	dir := writeCheckDir(keyPrefix)
	keys, err := b.List(ctx, dir)
	if err != nil {
		return 0, 0, err
	}
	cutoff := time.Now().Add(-writeCheckSweepMinAge)
	for _, k := range keys {
		if ctx.Err() != nil || removed+failed >= limit {
			break
		}
		if !strings.HasSuffix(k, writeCheckSuffix) {
			continue
		}
		if at, ok := probeWriteTime(k); ok && at.After(cutoff) {
			continue
		}
		if err := b.Delete(ctx, k); err != nil {
			failed++
			continue
		}
		removed++
	}
	return removed, failed, nil
}

// probeWriteTime is the write time a probe's name carries
// (<unixnano>-<hex>.probe), and whether it carries one. It is the writing
// node's clock: a probe left by a node whose clock ran ahead looks young
// until that time passes, and is swept then. At most one tiny object per
// such start.
func probeWriteTime(key string) (time.Time, bool) {
	name := key[strings.LastIndex(key, "/")+1:]
	ts, _, ok := strings.Cut(name, "-")
	if !ok {
		return time.Time{}, false
	}
	n, err := strconv.ParseInt(ts, 10, 64)
	if err != nil {
		return time.Time{}, false
	}
	return time.Unix(0, n), true
}

// WriteCheckOutcome is one RunWriteCheck: the sweep of earlier probes and
// the check itself, for the caller to judge (#2080). Err is a
// *WriteCheckError when the check failed; DeleteErr is a probe that was
// written and read back but could not be deleted (a WORM bucket).
type WriteCheckOutcome struct {
	SweepRemoved, SweepFailed int
	SweepErr                  error
	DeleteErr                 error
	Err                       error
	Took                      time.Duration
}

// RunWriteCheck sweeps probes earlier checks left behind (its own short
// budget and a cap of 100, so a store that refuses deletes cannot eat the
// check's time) and then runs CheckWriteAccess under ctx. It decides
// nothing: the primary store tolerates a full volume, a backup target does
// not, and each caller logs in its own words.
func RunWriteCheck(ctx context.Context, b Backend, opts WriteCheckOptions) WriteCheckOutcome {
	var out WriteCheckOutcome
	sweepCtx, cancel := context.WithTimeout(ctx, 15*time.Second)
	out.SweepRemoved, out.SweepFailed, out.SweepErr = SweepWriteChecksIn(sweepCtx, b, opts.KeyPrefix, 100)
	cancel()
	if out.SweepErr != nil && IsStoreNotFound(out.SweepErr) {
		out.SweepErr = nil // the check reports a missing store itself
	}
	start := time.Now()
	out.DeleteErr, out.Err = CheckWriteAccess(ctx, b, opts)
	out.Took = time.Since(start)
	return out
}
