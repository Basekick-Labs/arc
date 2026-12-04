package fieldschema

import (
	"context"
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
