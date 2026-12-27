// Package arcxengine is the Go side of the in-process (v0) bridge to the
// standalone arcx query engine (Rust), over the Arrow C Data Interface.
//
// It calls the C ABI exported by arcx (see arcx/include/arcx.h and
// arcx/docs/2026-07-05-ffi-bridge-design.md) and adapts the Arrow result into a
// Go arrow.Record. The memory-ownership contract is the load-bearing part:
//   - arcx allocates the Arrow result; Go releases it via the callback the Arrow
//     C Data Interface embeds (cdata does this when the imported array is
//     released). Go must NOT free those buffers directly.
//   - error strings are arcx-owned; freed via C.arcx_string_free.
//   - the status code — not string parsing — tells us "fall back to DuckDB"
//     (StatusUnsupported) vs "real failure" (StatusError) vs "refused a file it
//     proved bad, never hand it to DuckDB" (StatusCorrupt, cf-1; statusError).
//
// Build: requires cgo and a statically linked libarcx.a (the Makefile builds it
// via cargo). Guarded by the `arcx_engine` build tag so a build without the Rust
// toolchain still compiles (the stub in arcxengine_stub.go takes over).

//go:build cgo && arcx_engine

package arcxengine

/*
// Default paths assume arcx is a sibling checkout (../arcx). These are only a
// fallback — build via `make build-arcx` / `make test-arcx`, which (a) rebuild
// libarcx.a from ARCX_DIR first (so it is never a STALE artifact silently linked)
// and (b) can point elsewhere by exporting CGO_CFLAGS / CGO_LDFLAGS with the
// desired -I/-L. Never rely on this relative fallback for a release build; the
// Makefile's arcx-lib prerequisite is the source of truth for which lib is linked.
#cgo CFLAGS: -I${SRCDIR}/../../../arcx/include
#cgo LDFLAGS: -L${SRCDIR}/../../../arcx/target/release -larcx -lm -ldl
#include <stdlib.h>
#include "arcx.h"
*/
import "C"

import (
	"fmt"
	"runtime"
	"unsafe"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/cdata"
)

// The statuses statusError switches on are the header's: each line fails to compile
// (a constant index out of range) if arcx.h renumbers one, and the build fails
// outright against a header from before cf-1, which has no ARCX_CORRUPT.
var (
	_ = [1]struct{}{}[C.ARCX_OK-StatusOK]
	_ = [1]struct{}{}[C.ARCX_UNSUPPORTED-StatusUnsupported]
	_ = [1]struct{}{}[C.ARCX_ERROR-StatusError]
	_ = [1]struct{}{}[C.ARCX_CORRUPT-StatusCorrupt]
)

// Available reports whether this build was compiled with the arcx engine linked
// in. Always true in this tagged file; the stub build returns false.
func Available() bool { return true }

// Context carries the out-of-band identity the footer-agg fast path needs. Empty
// fields are passed as NULL (the engine declines shapes that require them).
type Context struct {
	Database    string
	Measurement string
	TimeColumn  string
	// AllowedDirs is the filesystem sandbox — DuckDB's allowed_directories (the CVE
	// fix) passed into arcx per query. arcx does NOT inherit DuckDB's sandbox, so
	// every path it opens must resolve under one of these or the engine errors.
	// EMPTY = deny-all (the engine fails every file-touching query, fail-closed) —
	// so the router MUST populate this for a real query, or arcx becomes a bypass
	// around the sandbox. See internal/database.(*DuckDB).AllowedDirectories.
	AllowedDirs []string
}

// ErrUnsupported signals the engine declined the query shape — the caller should
// fall back to DuckDB. It is NOT a failure. msg is the engine's decline reason,
// "<class>: <message>" (ur-1), or empty from an engine that predates it.
type ErrUnsupported struct{ msg string }

func (e ErrUnsupported) Error() string { return "arcx: unsupported: " + e.msg }

// Class is the decline's class: one of DeclineClasses, ClassUnknown for an empty
// reason, or ClassUnrecognized. Safe to count and log; the reason itself is not a
// label (it can name query identifiers).
func (e ErrUnsupported) Class() string { return declineClass(e.msg) }

// Query runs sql through the arcx engine. On success it returns a single
// arrow.Record (Phase 0/1 results are one batch); the caller owns it and must
// Release() it. A declined shape returns ErrUnsupported (fall back to DuckDB); a
// refused file returns *ErrCorrupt (an error, never a fallback); a real failure
// returns a plain error.
func Query(sql string, ctx Context) (arrow.Record, error) {
	cSQL := C.CString(sql)
	defer C.free(unsafe.Pointer(cSQL))

	// Build the C context. Keep the C strings alive until after the call.
	cctx, freeCtx := buildCCtx(ctx)
	defer freeCtx()

	// Caller-allocated Arrow C Data Interface structs (our arcx.h definitions).
	var cSchema C.struct_ArrowSchema
	var cArray C.struct_ArrowArray
	var cErr *C.char

	status := C.arcx_query(cSQL, cctx, &cSchema, &cArray, &cErr)

	if status == C.ARCX_OK {
		return importRecord(&cSchema, &cArray)
	}
	// No Arrow output produced. *out_err is the decline reason (NULL from an engine
	// before ur-1), the error, or the refusal; takeErr frees it and reads NULL as "".
	return nil, statusError(int(status), takeErr(cErr))
}

// QueryStream runs sql through arcx and returns the result as a streaming
// array.RecordReader (un-concatenated batches) — the caller drains it and MUST keep
// it strongly reachable (runtime.KeepAlive) until AFTER the last batch is read. The
// reader's Release()/Retain() are NO-OPS in arrow-go v18: the underlying
// FFI_ArrowArrayStream (holding arcx-owned batch buffers) frees on a GC FINALIZER, so a
// reader that goes unreachable mid-drain can free buffers Go is still reading — a
// process-fatal use-after-free across the in-process FFI boundary. The single-batch Query
// concats to one array (a serial tail on big results); this streams to skip that.
//
// Status handling mirrors Query EXACTLY (statusError): Unsupported → ErrUnsupported
// (fall back to DuckDB); Corrupt → *ErrCorrupt (an error, never a fallback); Error or
// an unknown status → plain error (alarm). The stream is imported ONLY on ARCX_OK — the
// engine leaves out_stream untouched otherwise (arcx.h), so we never import or set up a
// finalizer on those paths.
//
// cf-1: the returned reader converts the engine's mid-stream refusal carrier into
// *ErrCorrupt from Err (refusalReader), and the first batch is read here, so a refusal
// there returns as an error from this call, before the caller writes a byte.
func QueryStream(sql string, ctx Context) (array.RecordReader, error) {
	cSQL := C.CString(sql)
	defer C.free(unsafe.Pointer(cSQL))

	cctx, freeCtx := buildCCtx(ctx)
	// The C ctx + SQL are freed as soon as this returns: borrow_ctx copies every field
	// to owned Rust Strings, and export_stream exports an owned ('static) reader, so
	// nothing the stream reads later points into the C ctx or CString. That reader is
	// lazy for a scan without ORDER BY: it opens and decodes files as the stream is
	// read, so a file removed after this returns fails a later Next (#1357). Aggregate
	// shapes and ORDER BY scans do their work before returning, so theirs fails here.
	defer freeCtx()

	var cStream C.struct_ArrowArrayStream
	var cErr *C.char

	status := C.arcx_query_stream(cSQL, cctx, &cStream, &cErr)

	switch status {
	case C.ARCX_OK:
		// The two ArrowArrayStream C types (arcx.h and cdata's) are layout-identical
		// standard C Data Interface structs — reinterpret the address, the canonical
		// interop pattern (same as importRecord). ImportCRecordReader MOVES the stream.
		reader, err := cdata.ImportCRecordReader(
			(*cdata.CArrowArrayStream)(unsafe.Pointer(&cStream)),
			nil, // let the reader read the schema from the stream
		)
		if err != nil {
			return nil, fmt.Errorf("arcx: importing arrow stream: %w", err)
		}
		// ImportCRecordReader returns arrio.Reader; the transcoders need the richer
		// array.RecordReader. The concrete type satisfies it (v18), but assert CHECKED —
		// an unchecked assertion that fails on a future arrow-go would panic inside the
		// async body writer (process-fatal). A miss → clean error → DuckDB fallback.
		rr, ok := reader.(array.RecordReader)
		if !ok {
			return nil, fmt.Errorf(
				"arcx: imported stream reader is %T, not array.RecordReader", reader)
		}
		checked, err := checkFirstBatch(rr)
		if err != nil {
			// Refused on the first batch: drop the engine stream now (Release stops
			// its workers), and keep the reader reachable until it has.
			rr.Release()
			runtime.KeepAlive(rr)
			return nil, err
		}
		return checked, nil
	default:
		return nil, statusError(int(status), takeErr(cErr))
	}
}

// Version returns the engine's proof-of-life version string.
func Version() string {
	p := C.arcx_version()
	return takeErr(p) // same ownership: arcx-owned, freed via arcx_string_free
}

// buildCCtx builds a *C.ArcxCtx from ctx. Returns the pointer and a cleanup func
// that frees the C strings (call after the C call returns). Empty Go strings are
// passed as NULL, which the engine reads as "not provided".
func buildCCtx(ctx Context) (*C.ArcxCtx, func()) {
	var cctx C.ArcxCtx
	var toFree []unsafe.Pointer
	set := func(s string) *C.char {
		if s == "" {
			return nil
		}
		p := C.CString(s)
		toFree = append(toFree, unsafe.Pointer(p))
		return p
	}
	cctx.database = set(ctx.Database)
	cctx.measurement = set(ctx.Measurement)
	cctx.time_column = set(ctx.TimeColumn)

	// Marshal the sandbox allowlist into a C array of NUL-terminated strings. A
	// nil/empty slice leaves allowed_dirs NULL + len 0, which the engine reads as a
	// deny-all sandbox (fail-closed) — never open-everything.
	if n := len(ctx.AllowedDirs); n > 0 {
		// Allocate the array of char* in C memory so it outlives this Go frame for
		// the duration of the call (the engine copies what it keeps).
		arr := C.malloc(C.size_t(n) * C.size_t(unsafe.Sizeof(uintptr(0))))
		toFree = append(toFree, arr)
		slice := unsafe.Slice((**C.char)(arr), n)
		for i, d := range ctx.AllowedDirs {
			p := C.CString(d)
			toFree = append(toFree, unsafe.Pointer(p))
			slice[i] = p
		}
		cctx.allowed_dirs = (**C.char)(arr)
		cctx.allowed_dirs_len = C.size_t(n)
	}

	return &cctx, func() {
		for _, p := range toFree {
			C.free(p)
		}
	}
}

// importRecord adapts the arcx-exported struct array into a Go arrow.Record.
// arcx exports the result RecordBatch as a single struct array (per the Arrow C
// Data Interface); we import it, then unwrap the struct's children into a Record.
//
// The two C struct types (ours from arcx.h and cdata's from its own cgo package)
// are layout-identical standard Arrow C Data Interface structs, so we hand cdata
// the address reinterpreted via unsafe.Pointer — the canonical interop pattern.
func importRecord(cSchema *C.struct_ArrowSchema, cArray *C.struct_ArrowArray) (arrow.Record, error) {
	_, arr, err := cdata.ImportCArray(
		(*cdata.CArrowArray)(unsafe.Pointer(cArray)),
		(*cdata.CArrowSchema)(unsafe.Pointer(cSchema)),
	)
	if err != nil {
		return nil, fmt.Errorf("arcx: importing arrow result: %w", err)
	}
	// The imported array is a struct array whose columns are the result columns.
	// Release it when we're done unwrapping — its release drives the arcx-side
	// free of the underlying buffers.
	sa, ok := arr.(*array.Struct)
	if !ok {
		arr.Release()
		return nil, fmt.Errorf("arcx: expected struct array result, got %T", arr)
	}
	rec := structToRecord(sa)
	// structToRecord retains the columns it keeps, so we can release our reference.
	sa.Release()
	return rec, nil
}

// structToRecord turns a struct array into a Record over its child columns,
// preserving the field schema (names/types arcx set to match DuckDB).
func structToRecord(sa *array.Struct) arrow.Record {
	st := sa.DataType().(*arrow.StructType)
	fields := st.Fields()
	cols := make([]arrow.Array, sa.NumField())
	for i := 0; i < sa.NumField(); i++ {
		cols[i] = sa.Field(i)
	}
	schema := arrow.NewSchema(fields, nil)
	return array.NewRecord(schema, cols, int64(sa.Len()))
}

// takeErr copies an arcx-owned C string to a Go string and frees it via
// arcx_string_free (never C.free — it's a Rust CString, not malloc'd). Safe on NULL.
func takeErr(p *C.char) string {
	if p == nil {
		return ""
	}
	s := C.GoString(p)
	C.arcx_string_free(p)
	return s
}
