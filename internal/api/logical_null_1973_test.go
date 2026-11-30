//go:build duckdb_arrow

package api

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/stretchr/testify/require"
)

// #1973: a value can be null where its array's own validity bitmap says it
// is not: a dictionary value behind a valid index, the value of a
// run-end-encoded run, the selected child of a union. Both encoders render
// such columns through ValueStr, which writes "(null)", so they must ask
// logicalNull instead of IsNull.
//
// Batch counts 1 and 4 cover both encoders' serial and parallel paths
// (parallelEncodeAfterBatches = 2).

type logicalNullCase struct {
	name string
	// build returns a fresh array; the caller releases it.
	build func(alloc memory.Allocator) arrow.Array
	// null is, per row, whether the value must go out as null.
	null []bool
}

func int32Array(alloc memory.Allocator, vals ...any) arrow.Array {
	b := array.NewInt32Builder(alloc)
	defer b.Release()
	for _, v := range vals {
		if v == nil {
			b.AppendNull()
		} else {
			b.Append(int32(v.(int)))
		}
	}
	return b.NewArray()
}

func int64Array(alloc memory.Allocator, vals ...any) arrow.Array {
	b := array.NewInt64Builder(alloc)
	defer b.Release()
	for _, v := range vals {
		if v == nil {
			b.AppendNull()
		} else {
			b.Append(int64(v.(int)))
		}
	}
	return b.NewArray()
}

func int8Array(alloc memory.Allocator, vals ...int8) arrow.Array {
	b := array.NewInt8Builder(alloc)
	defer b.Release()
	b.AppendValues(vals, nil)
	return b.NewArray()
}

func stringArray(alloc memory.Allocator, vals ...any) arrow.Array {
	b := array.NewStringBuilder(alloc)
	defer b.Release()
	for _, v := range vals {
		if v == nil {
			b.AppendNull()
		} else {
			b.Append(v.(string))
		}
	}
	return b.NewArray()
}

// dictionaryOf builds a dictionary array of string values; a nil index is a
// null index, and a nil value a null dictionary value.
func dictionaryOf(alloc memory.Allocator, indices []any, values []any) arrow.Array {
	idx := int32Array(alloc, indices...)
	defer idx.Release()
	dict := stringArray(alloc, values...)
	defer dict.Release()
	typ := &arrow.DictionaryType{IndexType: arrow.PrimitiveTypes.Int32, ValueType: arrow.BinaryTypes.String}
	return array.NewDictionaryArray(typ, idx, dict)
}

func reeOf(alloc memory.Allocator, runEnds []any, values arrow.Array, length int) arrow.Array {
	ends := int32Array(alloc, runEnds...)
	defer ends.Release()
	return array.NewRunEndEncodedArray(ends, values, length, 0)
}

func sliced(arr arrow.Array, i, j int64) arrow.Array {
	defer arr.Release()
	return array.NewSlice(arr, i, j)
}

func logicalNullCases() []logicalNullCase {
	return []logicalNullCase{
		{
			// Index 1 points at the null value; index slot 2 is itself null.
			name: "dictionary",
			build: func(alloc memory.Allocator) arrow.Array {
				return dictionaryOf(alloc, []any{0, 1, nil, 2}, []any{"a", nil, "c"})
			},
			null: []bool{false, true, true, false},
		},
		{
			// Rows 1-3 of the above: the slice's offset reaches GetValueIndex.
			name: "dictionary sliced",
			build: func(alloc memory.Allocator) arrow.Array {
				return sliced(dictionaryOf(alloc, []any{0, 1, nil, 2}, []any{"a", nil, "c"}), 1, 4)
			},
			null: []bool{true, true, false},
		},
		{
			// Runs [0,2) = 7, [2,3) = null, [3,5) = 9.
			name: "run-end-encoded",
			build: func(alloc memory.Allocator) arrow.Array {
				vals := int64Array(alloc, 7, nil, 9)
				defer vals.Release()
				return reeOf(alloc, []any{2, 3, 5}, vals, 5)
			},
			null: []bool{false, false, true, false, false},
		},
		{
			// From the middle of the first run through the null run.
			name: "run-end-encoded sliced",
			build: func(alloc memory.Allocator) arrow.Array {
				vals := int64Array(alloc, 7, nil, 9)
				defer vals.Release()
				return sliced(reeOf(alloc, []any{2, 3, 5}, vals, 5), 1, 4)
			},
			null: []bool{false, true, false},
		},
		{
			// A run's value is a dictionary value that is null.
			name: "run-end-encoded of dictionary",
			build: func(alloc memory.Allocator) arrow.Array {
				dict := dictionaryOf(alloc, []any{0, 1}, []any{"x", nil})
				defer dict.Release()
				return reeOf(alloc, []any{1, 3}, dict, 3)
			},
			null: []bool{false, true, true},
		},
		{
			// A run of Null-typed values: no bitmap anywhere (#1970's rule).
			name: "run-end-encoded of null type",
			build: func(alloc memory.Allocator) arrow.Array {
				vals := array.NewNull(1)
				defer vals.Release()
				return reeOf(alloc, []any{2}, vals, 2)
			},
			null: []bool{true, true},
		},
		{
			// Rows pick child 0 (int32) or 1 (string); rows 1 and 3 pick a null.
			name: "sparse union",
			build: func(alloc memory.Allocator) arrow.Array {
				codes := int8Array(alloc, 0, 0, 1, 1)
				defer codes.Release()
				a := int32Array(alloc, 1, nil, 0, 0)
				defer a.Release()
				b := stringArray(alloc, "", "", "q", nil)
				defer b.Release()
				u, err := array.NewSparseUnionFromArrays(codes, []arrow.Array{a, b})
				if err != nil {
					panic(err)
				}
				return u
			},
			null: []bool{false, true, false, true},
		},
		{
			// The sparse union's children are sliced with it.
			name: "sparse union sliced",
			build: func(alloc memory.Allocator) arrow.Array {
				codes := int8Array(alloc, 0, 0, 1, 1)
				defer codes.Release()
				a := int32Array(alloc, 1, nil, 0, 0)
				defer a.Release()
				b := stringArray(alloc, "", "", "q", nil)
				defer b.Release()
				u, err := array.NewSparseUnionFromArrays(codes, []arrow.Array{a, b})
				if err != nil {
					panic(err)
				}
				return sliced(u, 1, 4)
			},
			null: []bool{true, false, true},
		},
		{
			// A union member of Null type: no bitmap on the child either.
			name: "sparse union with a null-type member",
			build: func(alloc memory.Allocator) arrow.Array {
				codes := int8Array(alloc, 0, 1, 0)
				defer codes.Release()
				a := int32Array(alloc, 4, 0, 6)
				defer a.Release()
				n := array.NewNull(3)
				defer n.Release()
				u, err := array.NewSparseUnionFromArrays(codes, []arrow.Array{a, n})
				if err != nil {
					panic(err)
				}
				return u
			},
			null: []bool{false, true, false},
		},
		{
			// A union member that is a dictionary whose value is null.
			name: "dense union of dictionary",
			build: func(alloc memory.Allocator) arrow.Array {
				codes := int8Array(alloc, 0, 1, 1)
				defer codes.Release()
				offsets := int32Array(alloc, 0, 0, 1)
				defer offsets.Release()
				a := int32Array(alloc, 8)
				defer a.Release()
				d := dictionaryOf(alloc, []any{0, 1}, []any{"y", nil})
				defer d.Release()
				u, err := array.NewDenseUnionFromArrays(codes, offsets, []arrow.Array{a, d})
				if err != nil {
					panic(err)
				}
				return u
			},
			null: []bool{false, false, true},
		},
		{
			// Rows 2 and 3 point, by offset, at each child's null.
			name: "dense union",
			build: func(alloc memory.Allocator) arrow.Array {
				codes := int8Array(alloc, 0, 1, 0, 1)
				defer codes.Release()
				offsets := int32Array(alloc, 0, 0, 1, 1)
				defer offsets.Release()
				a := int32Array(alloc, 5, nil)
				defer a.Release()
				b := stringArray(alloc, "r", nil)
				defer b.Release()
				u, err := array.NewDenseUnionFromArrays(codes, offsets, []arrow.Array{a, b})
				if err != nil {
					panic(err)
				}
				return u
			},
			null: []bool{false, false, true, true},
		},
	}
}

// logicalNullBatches builds nBatches records of one column v from tc.
func logicalNullBatches(alloc memory.Allocator, tc logicalNullCase, nBatches int) (*arrow.Schema, []arrow.Record) {
	var schema *arrow.Schema
	recs := make([]arrow.Record, nBatches)
	for b := range recs {
		arr := tc.build(alloc)
		if schema == nil {
			// The array's own type: a hand-written one that differs (REE's
			// ValueNullable, say) makes NewRecord panic.
			schema = arrow.NewSchema([]arrow.Field{{Name: "v", Type: arr.DataType(), Nullable: true}}, nil)
		}
		recs[b] = array.NewRecord(schema, []arrow.Array{arr}, int64(arr.Len()))
		arr.Release()
	}
	return schema, recs
}

func requireLogicalNulls(t *testing.T, where string, tc logicalNullCase, nBatches int, got []any) {
	t.Helper()
	require.Len(t, got, len(tc.null)*nBatches, where)
	for i, v := range got {
		if tc.null[i%len(tc.null)] {
			require.Nil(t, v, "%s row %d: want null", where, i)
			continue
		}
		s, ok := v.(string)
		require.True(t, ok, "%s row %d: want a string, got %T %v", where, i, v, v)
		require.NotContains(t, s, "(null)", "%s row %d", where, i)
	}
}

func TestLogicalNullJSON_1973(t *testing.T) {
	for _, tc := range logicalNullCases() {
		for _, nBatches := range []int{1, 4} {
			alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
			schema, recs := logicalNullBatches(alloc, tc, nBatches)
			reader := newSimpleRecordReader(schema, recs)
			raw, rc := arrowStreamToBytes(reader, 0, nil)
			reader.Release()
			alloc.AssertSize(t, 0)

			where := tc.name + " (JSON)"
			require.Equal(t, len(tc.null)*nBatches, rc, where)
			var out struct {
				Types []string `json:"types"`
				Data  [][]any  `json:"data"`
			}
			require.NoError(t, json.Unmarshal(raw, &out), "%s: %s", where, raw)
			require.Len(t, out.Types, 1, where)
			require.True(t, strings.HasPrefix(out.Types[0], "unknown:"), "%s: type %q", where, out.Types[0])
			col := make([]any, len(out.Data))
			for i, row := range out.Data {
				col[i] = row[0]
			}
			requireLogicalNulls(t, where, tc, nBatches, col)
		}
	}
}

func TestLogicalNullMsgpack_1973(t *testing.T) {
	for _, tc := range logicalNullCases() {
		for _, nBatches := range []int{1, 4} {
			alloc := memory.NewCheckedAllocator(memory.NewGoAllocator())
			schema, recs := logicalNullBatches(alloc, tc, nBatches)
			reader := newSimpleRecordReader(schema, recs)
			raw, _ := msgpackStreamToBytes(reader, 0)
			reader.Release()
			alloc.AssertSize(t, 0)

			where := tc.name + " (msgpack)"
			out := decodeMsgpack(t, raw)
			types, _ := out["types"].([]any)
			require.Len(t, types, 1, where)
			typ, _ := types[0].(string)
			require.True(t, strings.HasPrefix(typ, "unknown:"), "%s: type %q", where, typ)
			requireLogicalNulls(t, where, tc, nBatches, colsOf(t, out)[0])
		}
	}
}

// DuckDB sends a UNION column as a sparse union with no validity bitmap and
// the null in the selected child, so through Arc's own DuckDB a null UNION
// value reached the fallbacks as "(null)" (#1973).
func TestLogicalNullDuckDBUnionThroughTheRoutes_1973(t *testing.T) {
	app := unicodeSpaceRig(t)
	hdr := map[string]string{"x-arc-database": "test"}
	sql := `SELECT u FROM (VALUES (1, NULL::UNION(a INT, b VARCHAR)), (2, union_value(b := 'x'))) t(k, u) ORDER BY k`
	code, out := usDoJSON(t, app, "POST", "/api/v1/query", map[string]string{"sql": sql}, hdr)
	require.Equal(t, 200, code, "%v", out)
	data, _ := out["data"].([]any)
	require.Len(t, data, 2, "%v", out)
	require.Nil(t, data[0].([]any)[0], "a null UNION value must be JSON null: %v", out)
	require.NotContains(t, data[1].([]any)[0], "(null)", "%v", out)

	body, err := json.Marshal(map[string]string{"sql": sql})
	require.NoError(t, err)
	req := httptest.NewRequest("POST", "/api/v1/query/msgpack", bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-arc-database", "test")
	resp, err := app.Test(req, -1)
	require.NoError(t, err)
	raw, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	_ = resp.Body.Close()
	require.Equal(t, 200, resp.StatusCode, "msgpack")
	col := colsOf(t, decodeMsgpack(t, raw))[0]
	require.Len(t, col, 2)
	require.Nil(t, col[0], "a null UNION value must be msgpack nil")
	require.NotContains(t, col[1], "(null)")
}
