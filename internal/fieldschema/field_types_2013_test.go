package fieldschema

import (
	"context"
	"errors"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// The stored field types answer with query.stable_schema off too (#2013):
// ingest must keep writing a DATE column as DATE whatever the query side
// uses, or it would put BIGINT files beside DATE ones.
func TestFieldTypesWithFeatureOff2013(t *testing.T) {
	ctx := context.Background()
	backend, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	require.NoError(t, err)
	on := New(backend, nil, Options{Enabled: true}, zerolog.Nop())
	sc := arrow.NewSchema([]arrow.Field{{Name: "time", Type: arrow.FixedWidthTypes.Timestamp_us}, {Name: "d", Type: arrow.FixedWidthTypes.Date32}}, nil)
	require.NoError(t, on.Ensure(ctx, "db", "m", sc, nil))

	off := New(backend, nil, Options{Enabled: false}, zerolog.Nop())
	require.Nil(t, off.KnownFieldTypes("db", "m"), "not read yet")
	types, known := off.FieldTypes(ctx, "db", "m")
	require.True(t, known)
	require.Equal(t, arrow.DATE32, types["d"].ID())
	require.Equal(t, arrow.DATE32, off.KnownFieldTypes("db", "m")["d"].ID())
	_, exists, _, err := off.StoredFieldTypes(ctx, "db", "m")
	require.NoError(t, err)
	require.False(t, exists, "declaring needs the feature on")

	types, known = off.FieldTypes(ctx, "db", "none")
	require.True(t, known)
	require.Nil(t, types)
}

// flakyBackend fails Exists, Read and Write while down is set.
type flakyBackend struct {
	storage.Backend
	down bool
}

func (f *flakyBackend) Exists(ctx context.Context, p string) (bool, error) {
	if f.down {
		return false, errors.New("store down")
	}
	return f.Backend.Exists(ctx, p)
}
func (f *flakyBackend) Read(ctx context.Context, p string) ([]byte, error) {
	if f.down {
		return nil, errors.New("store down")
	}
	return f.Backend.Read(ctx, p)
}
func (f *flakyBackend) Write(ctx context.Context, p string, d []byte) error {
	if f.down {
		return errors.New("store down")
	}
	return f.Backend.Write(ctx, p, d)
}

// Declare (#2013) leaves nothing of a failed declaration behind (neither
// published nor pending), and keeps the files whose registration failed
// (pending) when it succeeds.
func TestDeclare2013(t *testing.T) {
	ctx := context.Background()
	local, err := storage.NewLocalBackend(t.TempDir(), zerolog.Nop())
	require.NoError(t, err)
	fb := &flakyBackend{Backend: local}
	r := New(fb, nil, Options{Enabled: true}, zerolog.Nop())
	sc := func(name string, t arrow.DataType) *arrow.Schema {
		return arrow.NewSchema([]arrow.Field{{Name: "time", Type: arrow.FixedWidthTypes.Timestamp_us}, {Name: name, Type: t}}, nil)
	}
	require.NoError(t, r.Ensure(ctx, "db", "m", sc("a", arrow.PrimitiveTypes.Int64), nil))

	// A file's registration fails: its column waits in pending.
	fb.down = true
	require.Error(t, r.EnsureFile(ctx, "db", "m", sc("f", arrow.PrimitiveTypes.Float64), nil, ""))
	// A declaration fails: nothing of it is published or pending.
	require.Error(t, r.Declare(ctx, "db", "m", sc("d", arrow.FixedWidthTypes.Date32)))
	_, ok := r.KnownFieldTypes("db", "m")["d"]
	require.False(t, ok, "not published")
	fb.down = false
	types, _, _, err := r.StoredFieldTypes(ctx, "db", "m")
	require.NoError(t, err)
	_, ok = types["d"]
	require.False(t, ok, "not pending")
	require.Equal(t, arrow.FLOAT64, types["f"].ID(), "the failed file is still pending")

	// A declaration succeeds: the pending file's column is written with it.
	require.NoError(t, r.Declare(ctx, "db", "m", sc("d", arrow.FixedWidthTypes.Date32)))
	stored, _, _, err := New(local, nil, Options{Enabled: true}, zerolog.Nop()).StoredFieldTypes(ctx, "db", "m")
	require.NoError(t, err)
	require.Equal(t, arrow.DATE32, stored["d"].ID())
	require.Equal(t, arrow.FLOAT64, stored["f"].ID(), "pending kept")
	require.Equal(t, arrow.INT64, stored["a"].ID())
}
