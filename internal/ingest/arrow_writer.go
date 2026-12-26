package ingest

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math"
	"math/big"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unsafe"

	"github.com/Basekick-Labs/msgpack/v6"
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/apache/arrow-go/v18/arrow/bitutil"
	"github.com/apache/arrow-go/v18/arrow/decimal128"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/basekick-labs/arc/internal/config"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/basekick-labs/arc/internal/sysmem"
	"github.com/basekick-labs/arc/internal/tiering"
	"github.com/basekick-labs/arc/internal/wal"
	"github.com/basekick-labs/arc/pkg/models"
	"github.com/rs/zerolog"
)

const (
	flushTypeAsync             = "async"
	flushTypeSync              = "sync"
	bufferMemoryWarningPercent = 50
	// bufferMemoryRearmPercent is where the warning re-arms after firing.
	// Below the warning threshold, so usage hovering at 50% (each flush takes
	// it under, the next writes back over) logs once rather than per flush.
	bufferMemoryRearmPercent = 40
)

// sharedArrowAllocator is a package-level shared allocator for Arrow operations.
// memory.GoAllocator is documented as thread-safe for concurrent use.
// Using a shared instance avoids allocator overhead per-write operation.
var sharedArrowAllocator = memory.NewGoAllocator()

// getFlushMessageType returns the human-readable flush type message for logging
func getFlushMessageType(flushType string) string {
	switch flushType {
	case flushTypeAsync:
		return "Async flush"
	case flushTypeSync:
		return "Periodic flush"
	default:
		return flushType + " flush"
	}
}

// schemaCacheEntry holds a cached schema with LRU tracking
type schemaCacheEntry struct {
	schema     *arrow.Schema
	key        string
	prev, next *schemaCacheEntry
}

// schemaLRUCache is a thread-safe LRU cache for Arrow schemas
type schemaLRUCache struct {
	capacity int
	cache    map[string]*schemaCacheEntry
	head     *schemaCacheEntry // Most recently used
	tail     *schemaCacheEntry // Least recently used
	mu       sync.RWMutex
	hits     int64
	misses   int64
}

// newSchemaLRUCache creates a new LRU cache with given capacity
func newSchemaLRUCache(capacity int) *schemaLRUCache {
	return &schemaLRUCache{
		capacity: capacity,
		cache:    make(map[string]*schemaCacheEntry),
	}
}

// get retrieves a schema from cache, returns nil if not found
func (c *schemaLRUCache) get(key string) *arrow.Schema {
	c.mu.Lock()
	defer c.mu.Unlock()

	entry, ok := c.cache[key]
	if !ok {
		c.misses++
		return nil
	}

	// Move to front (most recently used)
	c.moveToFront(entry)
	c.hits++
	return entry.schema
}

// set adds or updates a schema in cache
func (c *schemaLRUCache) set(key string, schema *arrow.Schema) {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Check if already exists
	if entry, ok := c.cache[key]; ok {
		entry.schema = schema
		c.moveToFront(entry)
		return
	}

	// Create new entry
	entry := &schemaCacheEntry{
		schema: schema,
		key:    key,
	}

	// Add to cache
	c.cache[key] = entry
	c.addToFront(entry)

	// Evict if over capacity
	if len(c.cache) > c.capacity {
		c.evictLRU()
	}
}

// moveToFront moves an entry to the front of the list
func (c *schemaLRUCache) moveToFront(entry *schemaCacheEntry) {
	if entry == c.head {
		return // Already at front
	}

	// Remove from current position
	c.removeEntry(entry)

	// Add to front
	c.addToFront(entry)
}

// addToFront adds an entry to the front of the list
func (c *schemaLRUCache) addToFront(entry *schemaCacheEntry) {
	entry.prev = nil
	entry.next = c.head

	if c.head != nil {
		c.head.prev = entry
	}
	c.head = entry

	if c.tail == nil {
		c.tail = entry
	}
}

// removeEntry removes an entry from the list
func (c *schemaLRUCache) removeEntry(entry *schemaCacheEntry) {
	if entry.prev != nil {
		entry.prev.next = entry.next
	} else {
		c.head = entry.next
	}

	if entry.next != nil {
		entry.next.prev = entry.prev
	} else {
		c.tail = entry.prev
	}
}

// evictLRU removes the least recently used entry
func (c *schemaLRUCache) evictLRU() {
	if c.tail == nil {
		return
	}

	// Remove from cache map
	delete(c.cache, c.tail.key)

	// Remove from list
	c.removeEntry(c.tail)
}

// ArrowWriter handles Arrow schema inference and Parquet writing
type ArrowWriter struct {
	// fileBytesPerRow is, per measurement, the Parquet bytes per row of its
	// last file (int64 in a sync.Map): the next file's output buffer is sized
	// from it instead of growing by doubling.
	fileBytesPerRow sync.Map
	hintEntries     atomic.Int64

	compression       compress.Compression
	useDictionary     bool
	numericDictionary bool
	writeStatistics   bool
	dataPageVersion   string

	// Pre-built Parquet writer properties (immutable after construction).
	// Used directly for the all-columns-alike configurations (the
	// use_dictionary=false default, and use_dictionary+numeric_dictionary
	// both true) and for all-string schemas; the strings-only tier
	// (use_dictionary=true alone) builds per-schema properties in
	// writerPropsFor instead.
	writerProps *parquet.WriterProperties
	// baseWriterOpts are the schema-independent options writerPropsFor
	// extends with per-column dictionary overrides.
	baseWriterOpts []parquet.WriterProperty
	arrowProps     pqarrow.ArrowWriterProperties

	// LRU Schema cache (measurement -> schema) with bounded size
	schemaCache *schemaLRUCache

	logger zerolog.Logger
}

// NewArrowWriter creates a new Arrow writer
func NewArrowWriter(cfg *config.IngestConfig, logger zerolog.Logger) *ArrowWriter {
	// Parse compression
	var comp compress.Compression
	switch cfg.Compression {
	case "gzip":
		comp = compress.Codecs.Gzip
	case "zstd":
		comp = compress.Codecs.Zstd
	case "snappy":
		comp = compress.Codecs.Snappy
	default:
		comp = compress.Codecs.Snappy
	}

	// Schema cache capacity - 1000 schemas is ~100-200KB memory
	// Most deployments have <100 unique measurement/schema combinations
	const schemaCacheCapacity = 1000

	// Pre-build Parquet writer properties once — they are immutable config objects
	// that do not change after startup. Rebuilding them on every flush wastes CPU.
	writerOpts := []parquet.WriterProperty{
		parquet.WithCompression(comp),
		parquet.WithDictionaryDefault(cfg.UseDictionary),
		parquet.WithStats(cfg.WriteStatistics),
		// The time column keeps its min/max whatever write_statistics says: the Iceberg
		// export takes a file's day from them, and a file without them had none (#1754).
		// One int64 column; every other column follows the setting.
		parquet.WithStatsFor("time", true),
	}
	if cfg.DataPageVersion == "2.0" {
		writerOpts = append(writerOpts, parquet.WithDataPageVersion(parquet.DataPageV2))
	}
	// Row-group cap: one flush (one Arrow record) used to be one row group, so
	// an hourly file had a single 3.3 M-row group — no min/max pruning inside
	// the file and one work item per file for every reader. 0 keeps that
	// writer default; the configured default is 524288 (free on the sustained
	// msgpack benchmark; compaction's 122880 measured 1.7 % there).
	if cfg.MaxRowGroupRows > 0 {
		writerOpts = append(writerOpts, parquet.WithMaxRowGroupLength(int64(cfg.MaxRowGroupRows)))
	}
	if cfg.WritePageIndex {
		writerOpts = append(writerOpts, parquet.WithPageIndexEnabled(true))
	}

	return &ArrowWriter{
		compression:       comp,
		useDictionary:     cfg.UseDictionary,
		numericDictionary: cfg.NumericDictionary,
		writeStatistics:   cfg.WriteStatistics,
		dataPageVersion:   cfg.DataPageVersion,
		writerProps:       parquet.NewWriterProperties(writerOpts...),
		baseWriterOpts:    writerOpts,
		arrowProps:        pqarrow.NewArrowWriterProperties(pqarrow.WithStoreSchema()),
		schemaCache:       newSchemaLRUCache(schemaCacheCapacity),
		logger:            logger.With().Str("component", "arrow-writer").Logger(),
	}
}

// writerPropsFor returns Parquet writer properties for one schema. String and
// binary columns keep the configured dictionary setting — dictionaries
// compress repeated tag values extremely well. All other columns (numeric,
// boolean, timestamp, decimal) get dictionary encoding disabled unless
// ingest.numeric_dictionary is set: metric values are mostly
// high-cardinality, so the dictionary path pays a hash-table insert plus an
// interface boxing per value (~8-10% of write CPU on the sustained-ingest
// benchmark) and then typically falls back to plain encoding anyway.
// (Booleans are listed for completeness; the parquet writer never
// dictionary-encodes the Boolean physical type, so their override is a
// no-op either way.)
//
// Building properties per flush is deliberate: flushes happen tens of times
// per second at most, and the alternative — caching per schema — would need
// eviction tied to the schema LRU for no measurable gain.
func (w *ArrowWriter) writerPropsFor(schema *arrow.Schema) *parquet.WriterProperties {
	if !w.useDictionary || w.numericDictionary {
		return w.writerProps
	}
	var opts []parquet.WriterProperty
	for _, f := range schema.Fields() {
		switch f.Type.ID() {
		case arrow.STRING, arrow.LARGE_STRING, arrow.BINARY, arrow.LARGE_BINARY:
			// keep the dictionary default
		default:
			if opts == nil {
				opts = make([]parquet.WriterProperty, 0, len(w.baseWriterOpts)+len(schema.Fields()))
				opts = append(opts, w.baseWriterOpts...)
			}
			opts = append(opts, parquet.WithDictionaryFor(f.Name, false))
		}
	}
	if opts == nil {
		// No non-string columns — the prebuilt props are already correct.
		return w.writerProps
	}
	return parquet.NewWriterProperties(opts...)
}

// =============================================================================
// Type Conversion Helpers - Consolidated from duplicate implementations
// =============================================================================

// toInt64 converts any numeric type to int64
// Returns (value, ok) where ok is false if conversion failed
func toInt64(v interface{}) (int64, bool) {
	switch val := v.(type) {
	case int:
		return int64(val), true
	case int8:
		return int64(val), true
	case int16:
		return int64(val), true
	case int32:
		return int64(val), true
	case int64:
		return val, true
	case uint:
		// On 64-bit systems, uint can exceed MaxInt64
		if uint64(val) > math.MaxInt64 {
			return 0, false
		}
		return int64(val), true
	case uint8:
		return int64(val), true
	case uint16:
		return int64(val), true
	case uint32:
		return int64(val), true
	case uint64:
		if val > math.MaxInt64 {
			return 0, false
		}
		return int64(val), true
	case float32:
		// Use the exact half-open int64 range. Converting MaxInt64 to float32
		// rounds it to 2^63, so comparing against float32(math.MaxInt64) would
		// incorrectly allow that out-of-range value.
		f := float64(val)
		if math.IsNaN(f) || math.IsInf(f, 0) || f >= 1<<63 || f < -1<<63 {
			return 0, false
		}
		return int64(val), true //nolint:gosec // Bounds checked above
	case float64:
		// The upper bound is exclusive because float64(math.MaxInt64) rounds
		// to 2^63. Reject non-finite values before the integer conversion too.
		if math.IsNaN(val) || math.IsInf(val, 0) || val >= 1<<63 || val < -1<<63 {
			return 0, false
		}
		return int64(val), true //nolint:gosec // Bounds checked above
	default:
		return 0, false
	}
}

// toFloat64 converts any numeric type to float64
// Returns (value, ok) where ok is false if conversion failed
func toFloat64(v interface{}) (float64, bool) {
	switch val := v.(type) {
	case float32:
		return float64(val), true
	case float64:
		return val, true
	case int:
		return float64(val), true
	case int8:
		return float64(val), true
	case int16:
		return float64(val), true
	case int32:
		return float64(val), true
	case int64:
		return float64(val), true
	case uint:
		return float64(val), true
	case uint8:
		return float64(val), true
	case uint16:
		return float64(val), true
	case uint32:
		return float64(val), true
	case uint64:
		return float64(val), true
	default:
		return 0, false
	}
}

// firstNonNil returns the first non-nil value from a slice
// Returns nil if the slice is empty or all values are nil
func firstNonNil(col []interface{}) interface{} {
	for _, v := range col {
		if v != nil {
			return v
		}
	}
	return nil
}

// inferArrowType determines the Arrow data type from a Go value
// Special handling for "time" column which uses Timestamp type
func inferArrowType(colName string, firstVal interface{}) (arrow.DataType, error) {
	if colName == "time" {
		return arrow.FixedWidthTypes.Timestamp_us, nil
	}

	switch firstVal.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return arrow.PrimitiveTypes.Int64, nil
	case float32, float64:
		return arrow.PrimitiveTypes.Float64, nil
	case string:
		return arrow.BinaryTypes.String, nil
	case []byte:
		return arrow.BinaryTypes.Binary, nil
	case bool:
		return arrow.FixedWidthTypes.Boolean, nil
	default:
		return nil, fmt.Errorf("unsupported type: %T", firstVal)
	}
}

// sortColumnsTimeFirst sorts column names with "time" first, then alphabetical
func sortColumnsTimeFirst(colNames []string) {
	sort.Slice(colNames, func(i, j int) bool {
		if colNames[i] == "time" {
			return true
		}
		if colNames[j] == "time" {
			return false
		}
		return colNames[i] < colNames[j]
	})
}

// =============================================================================
// Schema Inference
// =============================================================================

// getSchema gets or infers Arrow schema for columnar data (LRU cached per measurement)
// unstoredColumn reports a column name that is never written to Parquet: an
// empty name, or one starting with "_" (internal). Such a column is skipped
// wherever columns are merged or given a schema; its type is not part of a
// buffer's signature, so two batches of one buffer may disagree on it, and an
// empty name has no first byte to test.
func unstoredColumn(name string) bool {
	return len(name) == 0 || name[0] == '_'
}

func (w *ArrowWriter) getSchema(measurement string, columns map[string]interface{}, tagColumns []string, dedupTime bool, decimalCols map[string]config.DecimalSpec, columnTypes map[string]arrow.DataType) (*arrow.Schema, error) {
	// Create cache key from column names and types
	var colNames []string
	var typeNames []string

	for name := range columns {
		if unstoredColumn(name) {
			continue // Skip internal columns
		}
		colNames = append(colNames, name)
	}
	sort.Strings(colNames)

	// Get type signatures
	for _, name := range colNames {
		col := columns[name]
		switch col.(type) {
		case []int64:
			if name == "time" {
				typeNames = append(typeNames, "timestamp")
			} else if t := columnTypes[name]; t != nil {
				// An epoch-microsecond column written as DATE or
				// TIMESTAMP (#2013): the type is part of the schema.
				typeNames = append(typeNames, "int64>"+t.String())
			} else {
				typeNames = append(typeNames, "int64")
			}
		case []float64:
			typeNames = append(typeNames, "float64")
		case []string:
			typeNames = append(typeNames, "string")
		case [][]byte:
			typeNames = append(typeNames, "binary")
		case []bool:
			typeNames = append(typeNames, "bool")
		case []decimal128.Num:
			typeNames = append(typeNames, "decimal128")
		default:
			typeNames = append(typeNames, "unknown")
		}
	}

	// Length-prefix each string so names containing spaces, colons or
	// separators cannot make distinct schemas share a cache key.
	// Sort sets before encoding: map iteration and tag order are not identity.
	var key strings.Builder
	writePart := func(value string) {
		key.WriteString(strconv.Itoa(len(value)))
		key.WriteByte(':')
		key.WriteString(value)
	}

	writePart(measurement)

	key.WriteByte('F')
	key.WriteString(strconv.Itoa(len(colNames)))
	key.WriteByte(';')
	for i, name := range colNames {
		writePart(name)
		writePart(typeNames[i])
	}

	sortedTags := append([]string(nil), tagColumns...)
	sort.Strings(sortedTags)
	key.WriteByte('T')
	key.WriteString(strconv.Itoa(len(sortedTags)))
	key.WriteByte(';')
	for _, tag := range sortedTags {
		writePart(tag)
	}

	key.WriteByte('D')
	if dedupTime {
		key.WriteByte('1')
	} else {
		key.WriteByte('0')
	}

	// Precision/scale change the Arrow type and arc:decimals metadata.
	// Include every specification, including metadata-only entries.
	specNames := make([]string, 0, len(decimalCols))
	for name := range decimalCols {
		specNames = append(specNames, name)
	}
	sort.Strings(specNames)

	key.WriteByte('S')
	key.WriteString(strconv.Itoa(len(specNames)))
	key.WriteByte(';')
	for _, name := range specNames {
		spec := decimalCols[name]
		writePart(name)
		writePart(strconv.FormatInt(int64(spec.Precision), 10))
		writePart(strconv.FormatInt(int64(spec.Scale), 10))
	}

	cacheKey := key.String()

	// Check LRU cache
	if schema := w.schemaCache.get(cacheKey); schema != nil {
		return schema, nil
	}

	// Cache miss - infer schema
	schema, err := w.inferSchema(columns, tagColumns, dedupTime, decimalCols, columnTypes)
	if err != nil {
		return nil, err
	}

	// Store in LRU cache
	w.schemaCache.set(cacheKey, schema)

	w.logger.Debug().
		Str("measurement", measurement).
		Str("cache_key", cacheKey).
		Msg("Schema cache miss, inferred and cached")

	return schema, nil
}

// inferSchema infers Arrow schema from columnar data.
// tagColumns optionally lists which columns are tags (stored as schema metadata for compaction dedup).
// decimalCols optionally maps column names to DecimalSpec for Decimal128 columns.
// columnTypes optionally gives an []int64 epoch-microsecond column the
// DATE32 or TIMESTAMP type it is written with (#2013, column_types.go).
func (w *ArrowWriter) inferSchema(columns map[string]interface{}, tagColumns []string, dedupTime bool, decimalCols map[string]config.DecimalSpec, columnTypes map[string]arrow.DataType) (*arrow.Schema, error) {
	var fields []arrow.Field

	for name, col := range columns {
		// Skip internal metadata columns
		if unstoredColumn(name) {
			continue
		}

		var arrowType arrow.DataType

		// The time column MUST be int64 microseconds (→ Timestamp_us). This is
		// checked BEFORE the type switch so it applies to every incoming Go
		// type, not just []int64. The previous code only special-cased time
		// inside `case []int64`, so a time column arriving as []string or
		// []float64 fell through to String/Float64 — silently producing a
		// VARCHAR (or DOUBLE) `time` parquet file. When such a file landed in a
		// partition alongside a normally-written Timestamp file, compaction's
		// read_parquet(union_by_name=true) could not reconcile the conflicting
		// types and failed to bind "time" (TIMESTAMP WITH TIME ZONE != VARCHAR),
		// permanently wedging the partition. Reject the write loudly instead —
		// a clear error at ingest beats a corrupt-schema file discovered weeks
		// later at compaction time, and it surfaces which writer sent bad time.
		if name == "time" {
			if _, ok := col.([]int64); !ok {
				return nil, fmt.Errorf("time column must be int64 microseconds, got %T (writer must send an integer epoch, not a string or float)", col)
			}
			fields = append(fields, arrow.Field{Name: name, Type: arrow.FixedWidthTypes.Timestamp_us, Nullable: true})
			continue
		}

		switch arr := col.(type) {
		case []int64:
			arrowType = arrow.PrimitiveTypes.Int64
			if t := columnTypes[name]; t != nil {
				arrowType = t
			}
		case []float64:
			arrowType = arrow.PrimitiveTypes.Float64
		case []string:
			arrowType = arrow.BinaryTypes.String
		case [][]byte:
			arrowType = arrow.BinaryTypes.Binary
		case []bool:
			arrowType = arrow.FixedWidthTypes.Boolean
		case []decimal128.Num:
			if spec, ok := decimalCols[name]; ok {
				arrowType = &arrow.Decimal128Type{Precision: spec.Precision, Scale: spec.Scale}
			} else {
				// Fallback: use max precision if no config (shouldn't happen in normal flow)
				arrowType = &arrow.Decimal128Type{Precision: 38, Scale: 18}
			}
		default:
			return nil, fmt.Errorf("unsupported column type for column %s: %T", name, arr)
		}

		fields = append(fields, arrow.Field{Name: name, Type: arrowType, Nullable: true})
	}

	// Build schema metadata keys/values
	var metaKeys, metaValues []string

	// Store tag column names for compaction auto-dedup
	if len(tagColumns) > 0 {
		sorted := make([]string, len(tagColumns))
		copy(sorted, tagColumns)
		sort.Strings(sorted)
		metaKeys = append(metaKeys, "arc:tags")
		metaValues = append(metaValues, strings.Join(sorted, ","))
	}

	// Mark continuous-query output without tag columns (#521): it opts the
	// file into exact-row dedup at compaction, keyed by time (#1232). Raw
	// ingest never sets it. Not the older arc:dedup_time key: builds before
	// #1232 read that as "dedup on time alone" and would delete rows from
	// this output if a node were rolled back.
	if dedupTime {
		metaKeys = append(metaKeys, "arc:dedup_exact")
		metaValues = append(metaValues, "true")
	}

	// Store decimal column specs for self-describing Parquet files
	if len(decimalCols) > 0 {
		var parts []string
		for col, spec := range decimalCols {
			parts = append(parts, fmt.Sprintf("%s:%d,%d", col, spec.Precision, spec.Scale))
		}
		sort.Strings(parts)
		metaKeys = append(metaKeys, "arc:decimals")
		metaValues = append(metaValues, strings.Join(parts, ";"))
	}

	var metadata *arrow.Metadata
	if len(metaKeys) > 0 {
		md := arrow.NewMetadata(metaKeys, metaValues)
		metadata = &md
	}

	return arrow.NewSchema(fields, metadata), nil
}

// WriteParquetColumnar writes columnar data directly to Parquet (zero-copy path).
// validity is an optional map of column name → []bool where false means null.
// Columns without a validity entry (or when validity is nil) are treated as fully valid.
// tagColumns optionally lists which columns are tags (stored as Parquet metadata for compaction dedup).
// dedupTime, when true, marks the file with arc:dedup_exact: continuous-query output (see ColumnarRecord.DedupTime).
// decimalCols optionally maps column names to DecimalSpec for Decimal128 type inference.
func (w *ArrowWriter) WriteParquetColumnar(ctx context.Context, measurement string, columns map[string]interface{}, validity map[string][]bool, tagColumns []string, dedupTime bool, decimalCols map[string]config.DecimalSpec) ([]byte, error) {
	data, _, err := w.writeParquetColumnarWithSchema(ctx, measurement, columns, validity, tagColumns, dedupTime, decimalCols, nil)
	return data, err
}

// writeParquetColumnarWithSchema is WriteParquetColumnar returning the Arrow
// schema the file was written with, for field schema registration (#914).
// columnTypes: see inferSchema.
func (w *ArrowWriter) writeParquetColumnarWithSchema(ctx context.Context, measurement string, columns map[string]interface{}, validity map[string][]bool, tagColumns []string, dedupTime bool, decimalCols map[string]config.DecimalSpec, columnTypes map[string]arrow.DataType) ([]byte, *arrow.Schema, error) {
	// Get or infer schema (with caching)
	schema, err := w.getSchema(measurement, columns, tagColumns, dedupTime, decimalCols, columnTypes)
	if err != nil {
		return nil, nil, fmt.Errorf("failed to get schema: %w", err)
	}

	rows := 0
	if fields := schema.Fields(); len(fields) > 0 {
		rows = max(columnLen(columns[fields[0].Name]), 0)
	}
	chunks, err := parquetChunks(schema, columns, rows, maxParquetChunkColumnBytes)
	if err != nil {
		return nil, nil, err
	}
	build := func(lo, hi int) ([]arrow.Array, error) {
		return buildParquetArrays(schema, columns, validity, rows, lo, hi)
	}
	hint := func(first []arrow.Array) int {
		if len(chunks) > 2 {
			// The other records' arrays are not built yet, so the hint
			// cannot be clamped by them.
			return w.parquetSizeHint(measurement, rows, nil)
		}
		return w.parquetSizeHint(measurement, rows, first)
	}
	data, err := w.writeRecordToParquet(schema, chunks, build, hint)
	if err == nil && rows >= minRowsForSizeHint {
		if w.hintEntries.Load() >= maxSizeHintEntries {
			w.fileBytesPerRow.Clear()
			w.hintEntries.Store(0)
		}
		if _, loaded := w.fileBytesPerRow.Swap(measurement, int64(len(data)/rows+1)); !loaded {
			w.hintEntries.Add(1)
		}
	}
	return data, schema, err
}

// maxParquetChunkColumnBytes bounds the bytes one string or binary column
// holds in one Arrow record of a file (#1284). Arrow offsets are int32, so a
// column built past 2 GiB overflows them, and the Parquet write then fails
// ("slice bounds out of range [:-2147483616]"). A flush can hold that much:
// a buffer whose flush the full queue defers keeps growing, and one request
// can expand up to 3x when invalid UTF-8 becomes U+FFFD. The rows are written
// as several records of the same file, each its own row group (or several,
// past the writer's row-count limit, as before). A var for tests.
var maxParquetChunkColumnBytes int64 = 1 << 30

// parquetChunks returns the row boundaries of the records a file of rows rows
// is written as: [0, rows] when every string and binary column fits in
// maxBytes, and otherwise cuts before any row that would take one of them past
// it. A row whose value alone is larger than maxBytes is a record of its own.
func parquetChunks(schema *arrow.Schema, columns map[string]interface{}, rows int, maxBytes int64) ([]int, error) {
	var varWidth [][]int64
	for _, field := range schema.Fields() {
		var lens func(yield func(int) bool)
		switch col := columns[field.Name].(type) {
		case []string:
			if field.Type.ID() != arrow.STRING {
				continue
			}
			lens = func(yield func(int) bool) {
				for _, v := range col {
					if !yield(len(v)) {
						return
					}
				}
			}
		case [][]byte:
			if field.Type.ID() != arrow.BINARY {
				continue
			}
			lens = func(yield func(int) bool) {
				for _, v := range col {
					if !yield(len(v)) {
						return
					}
				}
			}
		default:
			continue
		}
		var total int64
		for n := range lens {
			total += int64(n)
		}
		if total <= maxBytes {
			continue
		}
		sizes := make([]int64, 0, columnLen(columns[field.Name]))
		for n := range lens {
			if int64(n) >= math.MaxInt32 {
				return nil, fmt.Errorf("column %s: a value of %d bytes is larger than a Parquet column can hold", field.Name, n)
			}
			sizes = append(sizes, int64(n))
		}
		varWidth = append(varWidth, sizes)
	}
	if len(varWidth) == 0 {
		return []int{0, rows}, nil
	}
	bounds := []int{0}
	cur := make([]int64, len(varWidth))
	for r := 0; r < rows; r++ {
		cut := false
		for c, sizes := range varWidth {
			if r < len(sizes) && cur[c]+sizes[r] > maxBytes {
				cut = true
				break
			}
		}
		if cut && r > bounds[len(bounds)-1] {
			bounds = append(bounds, r)
			clear(cur)
		}
		for c, sizes := range varWidth {
			if r < len(sizes) {
				cur[c] += sizes[r]
			}
		}
	}
	return append(bounds, rows), nil
}

// buildParquetArrays builds the Arrow arrays of rows [lo, hi) of columns.
// The caller releases them. A NULL bitmap is sliced with its column when it
// has one entry per row; a whole-file record ([0, rows)) passes any bitmap on
// as it is, so a malformed one fails where it always has.
func buildParquetArrays(schema *arrow.Schema, columns map[string]interface{}, validity map[string][]bool, rows, lo, hi int) (_ []arrow.Array, err error) {
	// MEMORY FIX: Use shared allocator instead of creating new one per write
	mem := sharedArrowAllocator
	arrays := make([]arrow.Array, len(schema.Fields()))
	defer func() {
		if err != nil {
			for _, arr := range arrays {
				if arr != nil {
					arr.Release()
				}
			}
		}
	}()
	whole := lo == 0 && hi == rows

	for i, field := range schema.Fields() {
		col, ok := columns[field.Name]
		if !ok {
			return nil, fmt.Errorf("column %s not found in data", field.Name)
		}
		// A whole-file record takes each column as it is; a chunk needs every
		// column to have one value per row.
		lo, hi := lo, hi
		if whole {
			hi = columnLen(col)
		} else if n := columnLen(col); n != rows {
			return nil, fmt.Errorf("column %s has %d values for %d rows", field.Name, n, rows)
		}

		// Get validity bitmap for this column (nil means all valid)
		var colValidity []bool
		if validity != nil {
			colValidity = validity[field.Name]
		}
		if !whole && len(colValidity) != 0 {
			if len(colValidity) != rows {
				return nil, fmt.Errorf("column %s: NULL bitmap has %d entries for %d values", field.Name, len(colValidity), rows)
			}
			colValidity = colValidity[lo:hi]
		}

		switch field.Type.ID() {
		case arrow.INT64:
			intCol, ok := col.([]int64)
			if !ok {
				return nil, fmt.Errorf("column %s: expected []int64, got %T", field.Name, col)
			}
			intCol = intCol[lo:hi]
			data, err := fixedWidthArrayData(field.Type, arrow.Int64Traits.CastToBytes(intCol), len(intCol), colValidity)
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", field.Name, err)
			}
			arrays[i] = array.NewInt64Data(data)

		case arrow.TIMESTAMP:
			intCol, ok := col.([]int64)
			if !ok {
				return nil, fmt.Errorf("column %s: expected []int64 for timestamp, got %T", field.Name, col)
			}
			intCol = intCol[lo:hi]
			data, err := fixedWidthArrayData(field.Type, arrow.Int64Traits.CastToBytes(intCol), len(intCol), colValidity)
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", field.Name, err)
			}
			arrays[i] = array.NewTimestampData(data)

		case arrow.DATE32:
			// An epoch-microsecond column written as DATE (#2013).
			intCol, ok := col.([]int64)
			if !ok {
				return nil, fmt.Errorf("column %s: expected []int64 for date, got %T", field.Name, col)
			}
			intCol = intCol[lo:hi]
			days := make([]int32, len(intCol))
			for j, us := range intCol {
				days[j] = microsToDays(us)
			}
			data, err := fixedWidthArrayData(field.Type, arrow.Int32Traits.CastToBytes(days), len(days), colValidity)
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", field.Name, err)
			}
			arrays[i] = array.NewDate32Data(data)

		case arrow.FLOAT64:
			floatCol, ok := col.([]float64)
			if !ok {
				return nil, fmt.Errorf("column %s: expected []float64, got %T", field.Name, col)
			}
			floatCol = floatCol[lo:hi]
			data, err := fixedWidthArrayData(field.Type, arrow.Float64Traits.CastToBytes(floatCol), len(floatCol), colValidity)
			if err != nil {
				return nil, fmt.Errorf("column %s: %w", field.Name, err)
			}
			arrays[i] = array.NewFloat64Data(data)

		case arrow.STRING:
			strCol, ok := col.([]string)
			if !ok {
				return nil, fmt.Errorf("column %s: expected []string, got %T", field.Name, col)
			}
			strCol = strCol[lo:hi]
			builder := array.NewStringBuilder(mem)
			// Sized once: the builder otherwise grows by doubling.
			size := 0
			for _, v := range strCol {
				size += len(v)
			}
			builder.Reserve(len(strCol))
			builder.ReserveData(size)
			builder.AppendValues(strCol, colValidity)
			arrays[i] = builder.NewArray()
			builder.Release()

		case arrow.BINARY:
			binaryCol, ok := col.([][]byte)
			if !ok {
				return nil, fmt.Errorf(
					"column %s: expected [][]byte, got %T",
					field.Name, col,
				)
			}
			binaryCol = binaryCol[lo:hi]
			builder := array.NewBinaryBuilder(mem, arrow.BinaryTypes.Binary)
			// Sized once, as the string path is.
			size := 0
			for _, v := range binaryCol {
				size += len(v)
			}
			builder.Reserve(len(binaryCol))
			builder.ReserveData(size)
			builder.AppendValues(binaryCol, colValidity)
			arrays[i] = builder.NewArray()
			builder.Release()

		case arrow.BOOL:
			boolCol, ok := col.([]bool)
			if !ok {
				return nil, fmt.Errorf("column %s: expected []bool, got %T", field.Name, col)
			}
			boolCol = boolCol[lo:hi]
			builder := array.NewBooleanBuilder(mem)
			builder.Reserve(len(boolCol))
			builder.AppendValues(boolCol, colValidity)
			arrays[i] = builder.NewArray()
			builder.Release()

		case arrow.DECIMAL128:
			decCol, ok := col.([]decimal128.Num)
			if !ok {
				return nil, fmt.Errorf("column %s: expected []decimal128.Num, got %T", field.Name, col)
			}
			decCol = decCol[lo:hi]
			builder := array.NewDecimal128Builder(mem, field.Type.(*arrow.Decimal128Type))
			builder.Reserve(len(decCol))
			builder.AppendValues(decCol, colValidity)
			arrays[i] = builder.NewArray()
			builder.Release()

		default:
			return nil, fmt.Errorf("unsupported Arrow type for column %s: %s", field.Name, field.Type.Name())
		}
	}
	return arrays, nil
}

// Parquet output buffer sizing: a measurement's bytes per row are learned
// only from files of at least minRowsForSizeHint rows (a small file is mostly
// footer, and would size the next large file far too big), and the hint never
// exceeds the write's own column bytes (plus a footer allowance) or
// maxParquetSizeHint. The learned values are dropped once maxSizeHintEntries
// measurements have one.
const (
	maxParquetSizeHint = 256 << 20
	minRowsForSizeHint = 1024
	maxSizeHintEntries = 10000
)

// parquetSizeHint is the output buffer size to reserve for a file of rows
// rows built from arrays, or 0 for none. With arrays nil (a file written as
// several records, whose arrays are built one record at a time) the hint is
// not clamped by their size.
func (w *ArrowWriter) parquetSizeHint(measurement string, rows int, arrays []arrow.Array) int {
	v, ok := w.fileBytesPerRow.Load(measurement)
	if !ok || rows == 0 {
		return 0
	}
	perRow := v.(int64)
	hint := perRow*int64(rows) + perRow*int64(rows)/8 + 4096
	var raw int64
	for _, a := range arrays {
		for _, b := range a.Data().Buffers() {
			if b != nil {
				raw += int64(b.Len())
			}
		}
	}
	if arrays == nil {
		return int(min(hint, maxParquetSizeHint))
	}
	return int(min(hint, raw+64<<10, maxParquetSizeHint))
}

// fixedWidthArrayData is the Arrow data of a fixed-width column over the
// column's own memory: values are not copied (the flush owns the slice until
// the file is written, and an Arrow buffer over Go memory frees nothing on
// Release). Only a NULL bitmap is built, when the column has NULLs
// (valid[i] false). An empty valid means all valid, and one of another length
// is an error, as for the builders the other column types use.
func fixedWidthArrayData(dt arrow.DataType, values []byte, n int, valid []bool) (arrow.ArrayData, error) {
	var nullBitmap *memory.Buffer
	nulls := 0
	if len(valid) != 0 {
		if len(valid) != n {
			return nil, fmt.Errorf("NULL bitmap has %d entries for %d values", len(valid), n)
		}
		bits := make([]byte, bitutil.BytesForBits(int64(n)))
		for i, ok := range valid {
			if ok {
				bitutil.SetBit(bits, i)
			} else {
				nulls++
			}
		}
		if nulls > 0 {
			nullBitmap = memory.NewBufferBytes(bits)
		}
	}
	return array.NewData(dt, n, []*memory.Buffer{nullBitmap, memory.NewBufferBytes(values)}, nil, nulls, 0), nil
}

// writeRecordToParquet writes the rows between consecutive bounds as one
// record each (each record starts a new row group), building every record's arrays with build just
// before it is written and releasing them after, so only one record's arrays
// are held at a time. sizeHint gets the first record's arrays.
func (w *ArrowWriter) writeRecordToParquet(schema *arrow.Schema, bounds []int, build func(lo, hi int) ([]arrow.Array, error), sizeHint func(first []arrow.Array) int) ([]byte, error) {
	var buf bytes.Buffer
	var writer *pqarrow.FileWriter
	rows := 0
	for c := 0; c+1 < len(bounds); c++ {
		arrays, err := build(bounds[c], bounds[c+1])
		if err != nil {
			if writer != nil {
				writer.Close()
			}
			return nil, err
		}
		if writer == nil {
			// Write to Parquet, into a buffer sized for the file when a hint is
			// known (growing by doubling allocates about twice the file).
			if hint := sizeHint(arrays); hint > 0 {
				buf.Grow(hint)
			}
			// Schema-aware writer properties (see writerPropsFor for the
			// per-configuration dictionary tiers).
			writer, err = pqarrow.NewFileWriter(
				schema,
				&buf,
				w.writerPropsFor(schema),
				w.arrowProps,
			)
			if err != nil {
				releaseArrays(arrays)
				return nil, fmt.Errorf("failed to create Parquet writer: %w", err)
			}
		}
		record := array.NewRecord(schema, arrays, -1)
		rows += int(record.NumRows())
		err = writer.Write(record)
		record.Release()
		releaseArrays(arrays)
		if err != nil {
			writer.Close()
			return nil, fmt.Errorf("failed to write record batch: %w", err)
		}
	}
	if writer == nil {
		return nil, fmt.Errorf("failed to write Parquet: no rows")
	}

	// Close writer
	if err := writer.Close(); err != nil {
		return nil, fmt.Errorf("failed to close Parquet writer: %w", err)
	}

	w.logger.Debug().
		Int("columns", len(schema.Fields())).
		Int("rows", rows).
		// One record per bounds pair; each record splits into ceil(rows/cap)
		// row groups once `ingest.max_row_group_rows` applies, so this is the
		// RECORD count — the row-group count is in the file's footer.
		Int("records", len(bounds)-1).
		Int("size", buf.Len()).
		Msg("Wrote Parquet file")

	return buf.Bytes(), nil
}

func releaseArrays(arrays []arrow.Array) {
	for _, arr := range arrays {
		if arr != nil {
			arr.Release()
		}
	}
}

// bufferShard represents a single shard of the buffer map with its own lock
// TypedColumnBatch holds typed column arrays with optional validity bitmaps.
// Validity tracks which values are null (false=null, true=valid).
// Columns without a validity entry are fully valid (no nulls).
type TypedColumnBatch struct {
	Data       map[string]interface{} // typed arrays ([]int64, []float64, []string, []bool)
	Validity   map[string][]bool      // per-column null bitmap; nil entry = all valid
	TagColumns []string               // tag column names (for Parquet metadata, enables auto-dedup)
	// DedupTime propagates ColumnarRecord.DedupTime: when true, the Parquet
	// footer gets an arc:dedup_exact marker. A merge keeps it if any batch had
	// it. See ColumnarRecord.DedupTime — CQ output only (#521).
	DedupTime bool
	Signature string   // sorted column-name string; cached to avoid per-write recomputation
	WALHashes []string // identities of WAL entries represented by this batch
	// hasWALCopy records whether the WAL accepted this batch's entry (or it is
	// a replay of one). Flush failures use it to tell rows WAL recovery will
	// replay from rows held only in memory, which a failed flush loses (#1377).
	// An entry accepted and then failed by an async WAL writer still reads as
	// a copy; that failure is logged by the WAL writer.
	hasWALCopy bool
	// tierUnregistered is set on a merged batch by flushPartitionedData when
	// a stored file's tiering registration failed (#1759): the flush still
	// succeeds, but a visible write's batches in it are unconfirmed. Beside
	// hasWALCopy, in its padding, so the batch does not grow.
	tierUnregistered bool
	// visTallied is set when a flush first tallies this batch for a visible
	// outcome (#1759, outcomeTallyOf): a second tally of it is a batch
	// counted twice, which must never read as more of the write resolved.
	// Also in hasWALCopy's padding.
	visTallied bool
	// outcome is the import this batch belongs to, if any (#1888,
	// flush_outcome.go): a failed flush adds its rows without a WAL copy to
	// it. Or the visible live write it belongs to (x-arc-wait: visible,
	// #1759, flush_outcome_visible.go), whose flush also settles it. nil for
	// any other live write.
	outcome *FlushOutcome
	// Coverage is the batch's coverage id on a coverage-enabled writer, or the
	// pieces of a replayed covered entry (#1207). See coverage.go.
	Coverage []CoveragePiece
	// estimatedBytes approximates retained column data for the ingest-memory
	// gauge; it is not used to limit or reject writes.
	estimatedBytes int64
	// walSpans is set by mergeBatches on the batch it returns: the WAL entry
	// and row of every row, by position (#1492, wal_row_spans.go). nil on a
	// batch whose rows are not the records' concatenation (mergeSortedByTime,
	// a slice, a sort), so a multi-hour flush can only checkpoint rows it can
	// name exactly.
	walSpans *walRowSpans
	// flushIDs are the identities the flush of this merged batch checkpoints
	// when it completes (its walHashes), set by the flush caller. A
	// single-hour file's flush intent names them (#1646, flush_intent.go).
	flushIDs []string
	// bufferedAt is when the buffer this merged batch was flushed from was
	// created: the arrival of its oldest row. Set by the flush caller next to
	// flushIDs; zero for a batch that never sat in a buffer (claimed replay).
	// Read only to observe arc_ingest_publish_delay_seconds.
	bufferedAt time.Time
}

type bufferShard struct {
	buffers            map[string][]interface{}
	bufferStartTimes   map[string]time.Time
	bufferRecordCounts map[string]int
	bufferSchemas      map[string]string // Column signature for schema evolution detection
	mu                 sync.RWMutex

	// deferredKeys are buffers in this shard that crossed MaxBufferSize but
	// could not be handed to a worker because the flush queue was full, so
	// their records are still here. Maintained under mu.
	//
	// Without this set nothing knows a deferred buffer exists: it is re-enqueued
	// only by a later write to the same key, by the age sweep, or by Close. When
	// ingest moves on to other measurements, that buffer waits while flush
	// workers sit idle. flushDrainer consumes this set.
	deferredKeys map[string]struct{}

	// swept is set by Close()'s shard-flush loop, under the same mu
	// acquisition that flushes the shard, and is the signal that no further
	// append may happen here: anything added after the sweep would never be
	// flushed and would not be counted by CloseFlushedCleanly (#1007).
	//
	// It is deliberately PER SHARD rather than the global b.closing flag.
	// b.closing is set as Close()'s first statement, but the shard loop does
	// not start until after b.cancel() and b.wg.Wait() — in the worst case
	// half the close budget plus the file in progress (a flush is no longer
	// capped at one flushTimeout, #1692; Close cancels flushParent at that
	// point and a multi-hour flush stops between files). Refusing on the
	// global flag would reject every write in that window, including replicated entries that have no WAL
	// copy of their own (WriteColumnarDirectNoWAL passes skipWAL), where today
	// Close() flushes them successfully.
	swept bool

	// cseqs is the last coverage sequence minted per buffer key (#1207),
	// under mu. Never reset: a key's sequence runs for the life of the
	// writer instance.
	cseqs map[string]uint64
}

// flushTask represents a flush operation to be executed by workers.
//
// It deliberately carries NO context: the flush timeout is created by the
// worker that receives the task, not by the writer that enqueues it (#1006).
// A timeout started at enqueue is consumed while the task waits in the queue,
// so under a backlog of N tasks at T per flush the task at the back arrives
// with flushTimeout-N*T left and can be already expired — the storage write
// then fails for a queueing reason and the batch is dropped as if storage had
// failed.
type flushTask struct {
	taskID         uint64
	bufferKey      string
	database       string
	measurement    string
	records        []interface{}
	recordCount    int
	walHashes      []string
	group          *flushGroup // coverage of the flush, nil when coverage is off
	estimatedBytes int64
	trackingID     uint64
	bufferedAt     time.Time // the buffer's start time (publish_delay.go)
	// forced: sent by ForceFlushKey (#1760), so it holds one of the ledger's
	// forced-task slots until whoever takes it off the queue releases it
	// (releaseForcedTask, always in a defer).
	forced bool
}

// WALWriter interface for Write-Ahead Log support
type WALWriter interface {
	Append(records []map[string]interface{}) error
	AppendRaw(payload []byte) error                          // Zero-copy: write raw msgpack bytes directly
	AppendRawWithMeta(database string, payload []byte) error // Zero-copy with database metadata envelope
	Stats() map[string]interface{}
	Close() error
}

type trackedWALWriter interface {
	AppendTracked(records []map[string]interface{}) ([]string, error)
	AppendRawWithMetaTracked(database string, payload []byte) ([]string, error)
	MarkFlushed(hashes []string) error
	// ForgetTracked releases identities whose write was abandoned after its
	// WAL append, so the purge floor stops waiting for data no buffer holds.
	ForgetTracked(hashes []string)
}

// walTrackedIdentityHexLen is the length of a tracked WAL identity:
// fmt.Sprintf("%016x%016x", instance, sequence). An untracked entry's identity
// is a 64-hex SHA-256 of its payload, which must never be treated as one.
const walTrackedIdentityHexLen = 32

func collectWALHashes(records []interface{}) []string {
	var hashes []string
	for _, record := range records {
		batch, ok := record.(*TypedColumnBatch)
		if !ok || len(batch.WALHashes) == 0 {
			continue
		}
		hashes = append(hashes, batch.WALHashes...)
	}
	return hashes
}

// FileRegistrar announces a newly written Parquet file to the cluster-wide
// manifest. Implementations should be non-blocking — file registration is
// fire-and-forget from the flush path's perspective. The cluster registration
// outbox appends to a local journal here and is made durable once per flush
// through FileRegistrationSyncer (#1206, #1209). Wired by the cluster
// coordinator when peer replication is enabled (Enterprise feature).
//
// sha256 is a hex-encoded content checksum of the Parquet file bytes.
// Peers use this to verify the integrity of data pulled from the origin.
type FileRegistrar interface {
	RegisterFile(database, measurement, path string, partitionTime time.Time, sizeBytes int64, sha256 string)
}

// fileRegistrarRef boxes a FileRegistrar for atomic.Pointer, which needs one
// concrete type.
type fileRegistrarRef struct{ FileRegistrar }

// ArrowBuffer manages buffering and periodic flushing of Arrow data
// Uses lock sharding to reduce contention across concurrent writes
type ArrowBuffer struct {
	// futureStampMargin is query.file_time_pruning_margin_seconds (nanoseconds;
	// 0 means the 300 s default): rows stamped more than this past a flush,
	// in the flush's own hour, can be left out of a live-hour query by
	// file-level time pruning until the hour closes (#659).
	futureStampMargin atomic.Int64
	// futureStampWarned rate-limits the future-stamp warnings per kind and
	// measurement (UnixNano; see warnOncePerMinute).
	futureStampWarned sync.Map
	config            *config.IngestConfig
	storage           storage.Backend
	writer            *ArrowWriter

	// Optional WAL for durability
	wal WALWriter

	// Optional tiering manager for registering files in tier metadata
	tieringManager *tiering.Manager
	// tierRecorder, when set, stands in for the tiering manager's metadata
	// store in registerFileInTiering. Tests only: building a tiering.Manager
	// needs a license, and the registration context is what they observe.
	tierRecorder tierFileRecorder

	// Optional measurement field schema registrar (#914). Every flushed
	// file's schema is folded into the measurement's stored anchor so the
	// query path binds fields independently of the selected time range.
	fieldSchema FieldSchemaRegistrar

	// Column types of DATE/TIMESTAMP columns (#2013, column_types.go):
	// typeLocks orders flushes against types=native admissions per
	// measurement; temporalCols remembers the temporal columns this process
	// has seen stored; warmed records when a write last started reading a
	// measurement's anchor, while that read runs or after it failed.
	typeLocks    [256]sync.RWMutex // striped by a hash of "db/measurement"
	temporalMu   sync.Mutex        // serializes temporalCols updates
	temporalCols sync.Map          // "db/measurement" → map[string]arrow.DataType
	warmed       sync.Map          // "db/measurement" → time.Time
	warmWG       sync.WaitGroup    // warmFieldTypes reads, waited for by Close
	warmMu       sync.Mutex        // orders warmWG.Add against Close's Wait

	// Optional file registrar for cluster-wide file manifest (Enterprise peer replication)
	// Set by cmd/arc/main.go when clustering + peer replication is enabled.
	// Called after each flush. Atomic because it is set while flush workers
	// already run (#1206).
	fileRegistrar atomic.Pointer[fileRegistrarRef]

	// coverage is set by EnableCoverage (#1207); nil when coverage is off.
	coverage atomic.Pointer[coverageState]
	// claimedBatch splits flushes by claim (#1207 S4b1c2b, flush_split.go).
	claimedBatch claimedBatchPtr
	deleteScope  deleteScopePtr
	// onFilePublished is told about each file a flush stores (#1757,
	// flush_split.go).
	onFilePublished atomic.Pointer[[]FilePublishedFunc]
	// onFileRegistered and onFileRemoved: see flush_split.go (#1751).
	onFileRegistered atomic.Pointer[FileRegisteredFunc]
	onFileRemoved    atomic.Pointer[FileRemovedFunc]

	// ingestGate refuses live writes on a fenced node (#1207).
	ingestGate atomic.Pointer[func() error]
	// licenseWriteGate refuses live writes on grace days 7-14 of an expired
	// license. A slot of its own: the cluster wiring owns ingestGate, and this
	// one is checked only at request admission, never on CQ output, replay or
	// compaction writes.
	licenseWriteGate atomic.Pointer[func() bool]
	// walDiskGate refuses live writes under WAL volume disk pressure (#676).
	// A slot of its own: the cluster wiring replaces ingestGate. Nil unless
	// the WAL is enabled with wal.disk_pressure_enabled.
	walDiskGate atomic.Pointer[WALDiskGate]

	// OPTIMIZATION: Shard buffers to reduce lock contention
	// Configurable via ingest.shard_count (default 32)
	// Each shard handles ~1/N of measurements where N = shard count
	// This allows N concurrent writes to different measurements
	shards     []*bufferShard
	shardCount uint32

	// Background flush
	ctx    context.Context
	cancel context.CancelFunc

	// Serializes flush-record counter transitions with their exported gauges.
	flushRecordMetricsMu sync.Mutex

	// flushParent is the parent of every flush I/O context. It is derived
	// with context.WithoutCancel(b.ctx), so b.cancel() — which exists to stop
	// the metrics sampler, the periodic flush and the workers' receive loops —
	// cannot abort a storage write that is already in progress (#1007).
	//
	// flushParentCancel is NOT part of normal shutdown. Close() calls it only
	// when its budget expires, as a last resort so that Close() always returns
	// and the remaining shutdown components still run. That matters because the
	// coordinator invokes Close() with no context and checks its own deadline
	// only BETWEEN components: a Close that never returns would skip the
	// wal-purge and wal components, and wal.Writer.Close is what performs the
	// WAL's final drain-and-sync. A shutdown that hangs here would retain a
	// WAL missing its newest entries.
	flushParent       context.Context
	flushParentCancel context.CancelFunc
	flushTimer        *time.Timer   // self-adjusting: fires when the oldest buffer is due to expire
	flushDeadline     time.Time     // absolute time when flushTimer will fire; updated whenever the timer is (re)set
	newBufferCh       chan struct{} // signals periodicFlush that a new buffer was created (used for idle→active wake-up)
	wg                sync.WaitGroup

	// OPTIMIZATION: Worker pool for bounded flush concurrency
	// Prevents goroutine explosion under sustained load
	flushQueue   chan flushTask
	flushWorkers int

	// asyncFlushPending tracks queued and direct flushes through their storage
	// writes and WAL checkpoints, by task ID, with each task's buffer key so a
	// scoped barrier fences only its own keys (#1695). Buffer handoffs
	// register under their shard lock, so a barrier can fence them without
	// holding locks during I/O waits.
	flushBarrierOnce  sync.Once
	flushBarrierGate  chan struct{}
	asyncFlushMu      sync.Mutex
	asyncFlushNext    uint64
	asyncFlushPending map[uint64]string
	asyncFlushChanged chan struct{}

	// The age sweep's own write slots, its in-flight keys and writes (#1695):
	// the sweep waits for a free slot, not for its writes, so a long backfill
	// flush holds one slot instead of the whole sweep. agedWG counts the
	// detached writes (each also holds b.wg, which Close waits for).
	agedSlotsOnce sync.Once
	agedSlots     chan struct{}
	agedMu        sync.Mutex
	agedInFlight  map[string]struct{}
	agedWG        sync.WaitGroup // the detached writes alone; tests wait on it (Close waits on b.wg)

	// Buffer memory metrics include batches while in a shard, queued, or being
	// flushed. Estimates are added on append and removed when a flush completes.
	bufferBytesBuffered atomic.Int64
	flushTimesMu        sync.Mutex
	flushTimes          map[uint64]time.Time
	nextFlushID         atomic.Uint64
	memoryLimitBytes    uint64
	bufferMemoryWarning atomic.Bool
	// Buffered-bytes limit (#1468, buffer_full.go): maxBufferedBytes is
	// ingest.max_buffered_bytes resolved (0 = off), bufferFull the state MQTT
	// suspends on, bufferFullWarning the latch of the warning before it.
	maxBufferedBytes   int64
	bufferFull         atomic.Bool
	bufferFullMu       sync.Mutex // orders bufferFull changes with their notifications
	bufferFullWarning  atomic.Bool
	bufferFullListener atomic.Pointer[func(bool)]

	// closing is the shutdown short-circuit checked by tryEnqueueFlush.
	// See Close() for the full ordering rationale; senders see this
	// flag set before the channel could be closed (the channel is
	// never closed; workers exit on b.ctx.Done()).
	closing atomic.Bool

	// ledger is the per-key flush ledger behind ForceFlushKey (#1760,
	// key_flush_ledger.go). Nil unless EnableKeyFlushLedger was called: with
	// forcing unused, every detach and deferral site pays one nil test and
	// nothing else. An atomic pointer because the workers and the age sweep
	// are already running when it is enabled; once set it never changes.
	ledger atomic.Pointer[keyFlushLedger]

	// tracking is the per-task flush tracking behind WaitKeysFlushed (#1760,
	// key_flush_wait.go). Nil unless EnableKeyFlushTracking was called: its
	// own switch, so the ledger alone never pays for it. Off, every detach
	// and resolution site pays one nil test.
	tracking atomic.Pointer[keyTaskTracker]

	// drainCh wakes flushDrainer when a flush-queue slot may have freed. Capacity
	// 1 with a non-blocking send: the signal is an edge, not a count, and the
	// drainer re-reads the real state when it wakes, so a coalesced signal costs
	// nothing.
	drainCh chan struct{}

	// totalFlushDeferred counts deferrals: a buffer that was ready to flush could
	// not be handed to a worker because the bounded queue had no room, so its
	// records stay in the shard. Both the write path and flushDrainer increment
	// it, so it is a saturation signal rather than a count of distinct buffers.
	//
	// A deferred buffer is picked up by flushDrainer as soon as a worker frees a
	// slot, by a later write to the same key, by the age-based sweep, or by
	// Close. Before #966 route 1 this condition extracted the batch and dropped
	// it, so this counter is the operator-visible replacement for what used to be
	// a silent data loss. Exposed as arc_ingest_flush_deferred_total and as
	// total_flush_deferred in GetStats.
	totalFlushDeferred atomic.Int64

	// flushDeferredLastLogNano is the sampler timestamp for the deferral Warn,
	// following recordWALError's pattern: sustained backpressure can defer on
	// every write to a hot measurement, and an unsampled line per deferral
	// floods the log exactly when an operator needs to read it.
	flushDeferredLastLogNano atomic.Int64
	// tagDropLastLogNano is the sampler timestamp for the Warn that names tag
	// columns left out of a file's arc:tags (writableTagColumns).
	tagDropLastLogNano atomic.Int64

	// closeFlushClean records whether Close()'s final flush persisted every
	// buffered record. False until Close() completes successfully, so callers
	// that read it early (or after a shutdown that never reached Close) treat
	// the data as unflushed. Read via CloseFlushedCleanly; the shutdown WAL
	// purge uses it to avoid deleting the only copy of unflushed data (#803).
	closeFlushClean atomic.Bool

	// walOnlyRecords counts records that left the in-memory buffers without
	// reaching storage and therefore exist only in the WAL: enqueue rejections
	// (tryEnqueueFlush's three fallback paths) and tasks still queued when
	// Close() cancels the flush workers. It is the async counterpart to the
	// synchronous flush errors Close() collects, and CloseFlushedCleanly
	// requires it to be zero — purging the WAL while it is non-zero destroys
	// the only copy of those records (#803).
	walOnlyRecords atomic.Int64

	// closeFailed latches true the first time a Close observes data that did
	// not reach storage, so a subsequent Close cannot report a clean flush and
	// re-enable the shutdown WAL purge (#803).
	closeFailed atomic.Bool

	// closeBudget bounds Close() as a whole, including the wait for in-flight
	// flushes. Set by SetCloseBudget from server.shutdown_timeout; falls back
	// to flushTimeout when unset or non-positive. It bounds Close() only, not
	// the coordinator's remaining time, which Close() cannot observe.
	closeBudget time.Duration

	// Sort key configuration (for multi-column sorting)
	sortKeysConfig  map[string][]string // measurement -> sort keys
	defaultSortKeys []string            // default sort keys

	// Decimal column configuration (for Decimal128 precision support)
	decimalConfig        map[string]map[string]config.DecimalSpec // measurement -> column -> spec
	defaultDecimalConfig map[string]config.DecimalSpec            // default decimal columns

	// Flush timeout per file of a flush: its write, registrations and WAL
	// checkpoint (fileContext; prevents workers from blocking forever on S3
	// hangs). Not a bound on the whole flush (#1692).
	flushTimeout time.Duration
	maxBufferAge time.Duration // pre-calculated from cfg.MaxBufferAgeMS

	// Metrics (using atomic operations to avoid lock contention)
	totalRecordsBuffered atomic.Int64
	totalRecordsWritten  atomic.Int64
	totalFlushes         atomic.Int64
	// sortedMerges counts flushes merged in sorted order (mergeSortedByTime).
	sortedMerges    atomic.Int64
	totalErrors     atomic.Int64
	totalWALErrors  atomic.Int64 // WAL write failures (real I/O / serialization errors)
	totalWALDropped atomic.Int64 // WAL backpressure drops (entry queued but channel full)
	// totalSchemaChurnExceeded counts requests rejected because the
	// schema-evolution flush loop hit schemaEvolutionMaxIters under
	// sustained concurrent schema rotation against the same
	// (database, measurement) buffer. Pathological signal — operators
	// alert on a non-zero rate.
	totalSchemaChurnExceeded atomic.Int64
	queueDepth               atomic.Int64 // Current flush queue depth
	queuedRecords            atomic.Int64
	inflightRecords          atomic.Int64

	// walDropLogSampler debounces the WAL-dropped Warn so a sustained
	// burst of backpressure produces ~one log line per second instead
	// of one per dropped record. Operators get the rate via the
	// totalWALDropped counter and the underlying metrics.IncWALDroppedEntries
	// counter; the log line is for human-readable signal that the
	// degraded state is in effect.
	walDropLastLogNano atomic.Int64

	// latch is the WAL recovery latch, one word so that every reader sees its
	// two reasons and its generation together (#1938): latchFlushFailed,
	// latchRecoveryPending, and the generation above latchGenShift. Set when
	// a storage write fails (S3 outage etc.) or a recovery pass left work,
	// cleared by a recovery pass that found nothing newer (ResetFlushFailure).
	// The periodic WAL goroutine checks it to decide whether WAL replay is
	// needed, and a DELETE refuses while it is set.
	latch atomic.Uint64
	// latchSetAt is when the metrics sampler first saw the latch set in the
	// current episode (unix nanoseconds, 0 = clear). Only the sampler goroutine
	// reads or writes it; see sampleLatchAge.
	latchSetAt int64
	// hasWAL mirrors SetWAL for the sampler, which runs before SetWAL and must
	// not read b.wal concurrently with it.
	hasWAL atomic.Bool
	// clusterMode: no flush intents written or adopted (#1646, flush_intent.go).
	clusterMode atomic.Bool

	// ambiguous holds the keys of failed storage writes that may land after
	// all, until their rows are stored by another flush (#1635,
	// ambiguous_writes.go).
	ambiguous *ambiguousLedger

	logger zerolog.Logger
}

// getColumnSignature returns a sorted string of "name:type" pairs for schema comparison.
// Encodes both column names and their Go slice types so that a type change (e.g.
// int64→float64 on the same column) is detected as schema evolution and triggers a
// flush before the new-schema data is appended.
func getColumnSignature(columns map[string]interface{}) string {
	// Signature encodes column NAME:TYPE. The type component is load-bearing:
	// if two batches for the same measurement differ in a column's Go type
	// (e.g. a field "cpu" sent as int64 then float64), they MUST get different
	// signatures so they land in separate buffers. Otherwise mergeBatches
	// allocates the merged column by the first batch's type and then
	// type-asserts the second batch against it (copy(merged[name].([]float64),
	// v)) — which panics and crashes the server when the types disagree.
	//
	// This does NOT reintroduce the time-column fan-out that wedged compaction
	// (#411 regression): the "time" column is forced to int64 at the typing
	// chokepoint (see convertColumnsToTyped), so its signature component is
	// always "time:i64" and time can never fan out into mixed-type files. The
	// type-awareness only protects the OTHER columns from the merge panic.
	type colEntry struct{ name, typ string }
	entries := make([]colEntry, 0, len(columns))
	size := -1 // first entry adds 0 commas; each subsequent adds 1
	for name, val := range columns {
		if unstoredColumn(name) {
			continue // skip empty and internal columns
		}
		var typ string
		switch val.(type) {
		case []int64:
			typ = "i64"
		case []float64:
			typ = "f64"
		case []string:
			typ = "str"
		case [][]byte:
			typ = "bin"
		case []bool:
			typ = "bool"
		case []decimal128.Num:
			typ = "dec"
		default:
			typ = "unk"
		}
		entries = append(entries, colEntry{name, typ})
		size += 1 + len(name) + 1 + len(typ) // comma + name + colon + typ
	}
	if len(entries) == 0 {
		return ""
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].name < entries[j].name })
	var sb strings.Builder
	sb.Grow(size)
	for i, e := range entries {
		if i > 0 {
			sb.WriteByte(',')
		}
		sb.WriteString(e.name)
		sb.WriteByte(':')
		sb.WriteString(e.typ)
	}
	return sb.String()
}

// getShard returns the shard for a given buffer key using FNV-1a hash
func (b *ArrowBuffer) getShard(bufferKey string) *bufferShard {
	// FNV-1a hash (fast, good distribution)
	hash := uint32(2166136261)
	for i := 0; i < len(bufferKey); i++ {
		hash ^= uint32(bufferKey[i])
		hash *= 16777619
	}
	return b.shards[hash%b.shardCount]
}

// The recovery latch word (ArrowBuffer.latch).
const (
	// latchFlushFailed: a flush failed since the last reset, so rows it held
	// are only in the WAL.
	latchFlushFailed uint64 = 1 << 0
	// latchRecoveryPending arms the same recovery for a reason that is NOT a
	// flush failure: a recovery pass that kept a file or failed a barrier. It
	// is a separate bit because the flush-failure bit's other reader is the
	// shutdown WAL purge, which reports it as "investigate the buffer flush
	// errors logged above" — an Error naming logs that do not exist when
	// nothing flushed badly (#1170). Retention is right either way; the
	// attribution was not.
	latchRecoveryPending uint64 = 1 << 1
	latchBits                   = latchFlushFailed | latchRecoveryPending
	// latchGenShift: the generation is the word >> 2. Every mark adds one, so
	// a reset can tell whether anything was marked since its caller read the
	// generation. 2^62 marks cannot wrap.
	latchGenShift = 2
)

// Test seams around ResetFlushFailure's commit (#1938), nil in production:
// resetBeforeCommit runs after the generation check and before the word is
// swapped, resetAfterCommit after the swap is tried, on both of its outcomes.
var resetBeforeCommit, resetAfterCommit func(b *ArrowBuffer)

// mark adds one to the generation and sets bit, in one swap of the word.
func (b *ArrowBuffer) mark(bit uint64) {
	for {
		old := b.latch.Load()
		if b.latch.CompareAndSwap(old, (old+1<<latchGenShift)|bit) {
			return
		}
	}
}

// HasFlushFailure reports whether a WAL recovery pass is warranted: a flush has
// failed since the last reset (e.g. an S3 outage that cleared buffers), or an
// earlier recovery pass left work behind. Used by the periodic WAL maintenance
// goroutine. The disjunction is why splitting the two reasons apart did not
// change when recovery runs.
func (b *ArrowBuffer) HasFlushFailure() bool {
	return b.latch.Load()&latchBits != 0
}

// FlushFailureGeneration returns the generation used to make recovery-latch
// resets conditional on no newer flush failure having happened in the meantime.
func (b *ArrowBuffer) FlushFailureGeneration() uint64 {
	return b.latch.Load() >> latchGenShift
}

// FlushFailureState returns both reasons of the latch and its generation from
// one load (#1938). A DELETE refuses on either reason, naming the one it saw,
// and passes the generation to FlushScopeAndWaitSince as its baseline, so a
// flush failing after this read refuses the DELETE too: separate reads of
// the reasons and the generation let a failure land between them unseen.
func (b *ArrowBuffer) FlushFailureState() (flushFailed, recoveryPending bool, generation uint64) {
	w := b.latch.Load()
	return w&latchFlushFailed != 0, w&latchRecoveryPending != 0, w >> latchGenShift
}

// flushFailed reports the flush-failure reason alone (Close, the shutdown purge).
func (b *ArrowBuffer) flushFailed() bool { return b.latch.Load()&latchFlushFailed != 0 }

// recoveryPending reports the recovery-pending reason alone.
func (b *ArrowBuffer) recoveryPending() bool { return b.latch.Load()&latchRecoveryPending != 0 }

// ResetFlushFailure clears the recovery latch only if no new flush failure has
// been recorded since expectedGeneration was read. This prevents a successful
// recovery pass from clearing a concurrent failure.
//
// The clear is one swap from the exact word that carried expectedGeneration
// to that generation with no reason set. Every mark adds one to the
// generation, so a mark that lands between the load and the swap fails the
// swap, and the latch keeps it. Nothing is cleared and then restored, so no
// reader ever sees the latch clear while a failure is outstanding (#1938).
// It used to store false into two flags, re-check the generation and restore
// them, and a DELETE that read the flags in between went ahead.
//
// The #1170 split holds: a refused reset keeps each reason exactly as it was,
// so a pending recovery is never turned into a flush failure — asserting a
// flush failure that did not happen is what that split fixed — nor a real
// flush failure into a pending recovery.
func (b *ArrowBuffer) ResetFlushFailure(expectedGeneration uint64) bool {
	old := b.latch.Load()
	if old>>latchGenShift != expectedGeneration {
		return false
	}
	if resetBeforeCommit != nil {
		resetBeforeCommit(b)
	}
	ok := b.latch.CompareAndSwap(old, expectedGeneration<<latchGenShift)
	if resetAfterCommit != nil {
		resetAfterCommit(b)
	}
	return ok
}

// MarkWALRecoveryPending marks buffered or replayed data as needing another
// recovery pass without attributing the failure to a storage flush.
func (b *ArrowBuffer) MarkWALRecoveryPending() {
	b.mark(latchRecoveryPending)
}

// RetainedForWALRecoveryOnly reports whether the shutdown WAL purge must be
// skipped solely because a recovery pass is still outstanding — every signal
// that means records were LOST is clear.
//
// The shutdown purge uses it to pick its message: a genuine flush failure keeps
// the Error that tells the operator to investigate flush logs, and this case
// gets a Warn naming the real cause. Retention is identical either way.
func (b *ArrowBuffer) RetainedForWALRecoveryOnly() bool {
	return b.recoveryPending() &&
		!b.closeFailed.Load() &&
		!b.flushFailed() &&
		b.walOnlyRecords.Load() == 0 &&
		b.closeFlushClean.Load()
}

// beginAsyncFlushTask registers a flush of the buffer key (database/
// measurement). An empty key is fenced by every barrier, scoped or not.
func (b *ArrowBuffer) beginAsyncFlushTask(key string) uint64 {
	b.asyncFlushMu.Lock()
	if b.asyncFlushChanged == nil {
		b.asyncFlushChanged = make(chan struct{})
	}
	if b.asyncFlushPending == nil {
		b.asyncFlushPending = make(map[uint64]string)
	}
	b.asyncFlushNext++
	taskID := b.asyncFlushNext
	b.asyncFlushPending[taskID] = key
	b.asyncFlushMu.Unlock()
	return taskID
}

func (b *ArrowBuffer) completeAsyncFlushTask(taskID uint64) {
	if taskID == 0 {
		return
	}
	b.asyncFlushMu.Lock()
	if _, ok := b.asyncFlushPending[taskID]; ok {
		delete(b.asyncFlushPending, taskID)
		if b.asyncFlushChanged != nil {
			close(b.asyncFlushChanged)
		}
		b.asyncFlushChanged = make(chan struct{})
	}
	b.asyncFlushMu.Unlock()
}

func (b *ArrowBuffer) asyncFlushFence() uint64 {
	b.asyncFlushMu.Lock()
	fence := b.asyncFlushNext
	b.asyncFlushMu.Unlock()
	return fence
}

func (b *ArrowBuffer) waitForAsyncFlushTasksThrough(ctx context.Context, fence uint64) error {
	for {
		pending, changed := b.asyncFlushState(fence, nil)
		if !pending {
			return nil
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-changed:
		}
	}
}

// asyncFlushState reports whether a task at or below fence is still pending,
// counting only tasks whose key match accepts (nil: every task; an empty key
// always counts), and the channel closed at the next completion.
func (b *ArrowBuffer) asyncFlushState(fence uint64, match func(key string) bool) (bool, <-chan struct{}) {
	b.asyncFlushMu.Lock()
	defer b.asyncFlushMu.Unlock()
	if b.asyncFlushChanged == nil {
		b.asyncFlushChanged = make(chan struct{})
	}
	for taskID, key := range b.asyncFlushPending {
		if taskID <= fence && (match == nil || key == "" || match(key)) {
			return true, b.asyncFlushChanged
		}
	}
	return false, b.asyncFlushChanged
}

// markFlushFailure records that buffered data could not be persisted and must
// be recovered from WAL.
// publishBufferMetrics mirrors the buffer's internal counters into the
// exported metrics. The buffer has always tracked these; they were simply
// never published, leaving arc_buffer_flushes_total, records_written,
// records_buffered and queue_depth permanently zero (#802).
//
// Called after a flush completes and whenever the flush queue depth changes.
// The flush-record counters use a separate lock to keep each counter transition
// and its exported gauges consistent across concurrent workers.
func (b *ArrowBuffer) publishBufferMetrics() {
	m := metrics.Get()
	m.SetBufferFlushes(b.totalFlushes.Load())
	m.SetBufferRecordsWritten(b.totalRecordsWritten.Load())
	m.SetBufferQueueDepth(b.queueDepth.Load())
	m.SetBufferErrors(b.totalErrors.Load())
	m.SetBufferRecordsBuffered(b.currentBufferedRecords())
	b.publishFlushRecordMetrics()
}

func (b *ArrowBuffer) publishFlushRecordMetrics() {
	b.flushRecordMetricsMu.Lock()
	defer b.flushRecordMetricsMu.Unlock()
	b.publishFlushRecordMetricsLocked()
}

func (b *ArrowBuffer) publishFlushRecordMetricsLocked() {
	m := metrics.Get()
	m.SetBufferRecordsQueued(b.queuedRecords.Load())
	m.SetBufferRecordsInflight(b.inflightRecords.Load())
}

func (b *ArrowBuffer) adjustFlushRecordMetrics(queuedDelta, inflightDelta int64) {
	b.flushRecordMetricsMu.Lock()
	defer b.flushRecordMetricsMu.Unlock()
	b.queuedRecords.Add(queuedDelta)
	b.inflightRecords.Add(inflightDelta)
	b.publishFlushRecordMetricsLocked()
}

func (b *ArrowBuffer) markFlushTaskInFlight(task flushTask) {
	count := int64(task.recordCount)
	b.adjustFlushRecordMetrics(-count, count)
}

func (b *ArrowBuffer) finishQueuedFlushTask(task flushTask) {
	b.adjustFlushRecordMetrics(-int64(task.recordCount), 0)
}

func (b *ArrowBuffer) finishFlushTask(task flushTask) {
	b.adjustFlushRecordMetrics(0, -int64(task.recordCount))
}

// res collects the task's outcome for task tracking (#1760); nil when off.
func (b *ArrowBuffer) flushTrackedTask(ctx context.Context, task flushTask, res *taskResult) error {
	defer b.finishFlushTask(task)
	defer b.releaseFlushTask(task)
	return b.flushRecordsAsync(ctx, task.bufferKey, task.database, task.measurement, task.records, task.recordCount, task.walHashes, task.group, task.bufferedAt, res)
}

func (b *ArrowBuffer) publishBufferMemoryMetrics() {
	m := metrics.Get()
	bytes := b.bufferBytesBuffered.Load()
	m.SetBufferBytesBuffered(bytes)
	m.SetBufferMemoryLimit(int64(b.memoryLimitBytes))
	m.SetBufferOldestAge(b.oldestUnflushedAge())
	m.SetBufferMemoryPressure(b.checkBufferMemoryPressure(bytes))
}

func (b *ArrowBuffer) checkBufferMemoryPressure(bytes int64) bool {
	thresholdBytes := b.memoryLimitBytes / 2
	if b.memoryLimitBytes%2 != 0 {
		thresholdBytes++
	}
	pressure := b.memoryLimitBytes > 0 && bytes > 0 && uint64(bytes) >= thresholdBytes
	if pressure {
		if b.bufferMemoryWarning.CompareAndSwap(false, true) {
			m := metrics.Get()
			m.SetBufferMemoryLimit(int64(b.memoryLimitBytes))
			b.logger.Warn().
				Int64("buffered_bytes", bytes).
				Uint64("memory_limit_bytes", b.memoryLimitBytes).
				Int("threshold_percent", bufferMemoryWarningPercent).
				Int("max_buffer_size", b.config.MaxBufferSize).
				Int("max_buffer_age_ms", b.config.MaxBufferAgeMS).
				Msg("Ingest buffers are using a large share of available memory; lower max_buffer_size or max_buffer_age_ms to flush sooner, at the cost of more smaller Parquet files")
		}
	} else if b.memoryLimitBytes == 0 || uint64(bytes) < b.memoryLimitBytes*bufferMemoryRearmPercent/100 {
		b.bufferMemoryWarning.Store(false)
	}
	return pressure
}

func (b *ArrowBuffer) oldestUnflushedAge() time.Duration {
	var oldest time.Time
	for i := range b.shards {
		shard := b.shards[i]
		shard.mu.RLock()
		for _, start := range shard.bufferStartTimes {
			if oldest.IsZero() || start.Before(oldest) {
				oldest = start
			}
		}
		shard.mu.RUnlock()
	}

	b.flushTimesMu.Lock()
	for _, start := range b.flushTimes {
		if oldest.IsZero() || start.Before(oldest) {
			oldest = start
		}
	}
	b.flushTimesMu.Unlock()
	if oldest.IsZero() {
		return 0
	}
	age := time.Since(oldest)
	if age < 0 {
		return 0
	}
	return age
}

func (b *ArrowBuffer) trackFlush(start time.Time) uint64 {
	if start.IsZero() {
		start = time.Now().UTC()
	}
	id := b.nextFlushID.Add(1)
	b.flushTimesMu.Lock()
	if b.flushTimes == nil {
		b.flushTimes = make(map[uint64]time.Time)
	}
	b.flushTimes[id] = start
	b.flushTimesMu.Unlock()
	return id
}

func (b *ArrowBuffer) untrackFlush(id uint64) {
	if id == 0 {
		return
	}
	b.flushTimesMu.Lock()
	delete(b.flushTimes, id)
	b.flushTimesMu.Unlock()
}

func estimateTypedColumnBatchBytes(batch *TypedColumnBatch) int64 {
	if batch == nil {
		return 0
	}
	var total int64
	for _, column := range batch.Data {
		switch values := column.(type) {
		case []int64:
			total += int64(len(values)) * 8
		case []float64:
			total += int64(len(values)) * 8
		case []bool:
			total += int64(len(values))
		case []decimal128.Num:
			total += int64(len(values)) * 16
		case []string:
			total += int64(len(values)) * int64(unsafe.Sizeof(string("")))
			for _, value := range values {
				total += int64(len(value))
			}
		case [][]byte:
			total += int64(len(values)) * int64(unsafe.Sizeof([]byte(nil)))
			for _, value := range values {
				total += int64(len(value))
			}
		case []interface{}:
			total += int64(len(values)) * int64(unsafe.Sizeof(interface{}(nil)))
			for _, value := range values {
				switch value := value.(type) {
				case string:
					total += int64(len(value))
				case []byte:
					total += int64(len(value))
				}
			}
		}
	}
	for _, valid := range batch.Validity {
		total += int64(len(valid))
	}
	return total
}

func estimateBufferedBatchesBytes(batches []interface{}) int64 {
	var total int64
	for _, batch := range batches {
		if typed, ok := batch.(*TypedColumnBatch); ok {
			total += typed.estimatedBytes
		}
	}
	return total
}

func (b *ArrowBuffer) releaseFlushTask(task flushTask) {
	b.untrackFlush(task.trackingID)
	b.bufferBytesBuffered.Add(-task.estimatedBytes)
}

// countDeferredBuffers counts buffers whose records no worker could take. Also
// published as the arc_buffer_deferred_buffers gauge.
func (b *ArrowBuffer) countDeferredBuffers() int64 {
	var total int64
	for i := range b.shards {
		shard := b.shards[i]
		shard.mu.RLock()
		total += int64(len(shard.deferredKeys))
		shard.mu.RUnlock()
	}
	return total
}

// currentBufferedRecords sums the records sitting in every shard's buffers.
// This is the backpressure signal operators actually want: records accepted
// but not yet written to storage.
func (b *ArrowBuffer) currentBufferedRecords() int64 {
	var total int64
	for shardIdx := range b.shards {
		shard := b.shards[shardIdx]
		shard.mu.RLock()
		for _, n := range shard.bufferRecordCounts {
			total += int64(n)
		}
		shard.mu.RUnlock()
	}
	return total
}

// newFlushContext returns the context a flush runs under: derived from
// flushParent, so neither Close()'s b.cancel() nor a client disconnect can
// abort a write whose records are already out of the buffer.
//
// It carries no deadline of its own (#1692). flushTimeout bounds each FILE of
// the flush instead (fileContext): a multi-hour flush writes one file per hour,
// one after another, and a single deadline over all of them failed any flush
// of more than ~1,100 hours at ~25 ms per same-region S3 PUT, however healthy
// each write was. The flush as a whole is bounded by Close(), which cancels
// flushParent when its own budget runs out, and flushPartitionedData stops
// between hour files once that happens.
//
// The nil guard covers tests that hand-build &ArrowBuffer{} without calling
// NewArrowBuffer, and none of those tests should have to know that a flush
// needs a parent.
func (b *ArrowBuffer) newFlushContext() (context.Context, context.CancelFunc) {
	parent := b.flushParent
	if parent == nil {
		parent = context.Background()
	}
	return context.WithCancel(parent)
}

// fileContext bounds the work for one file of a flush by flushTimeout: its
// Parquet encode, the storage write, the field-schema registration (whose
// registry reads and writes storage) and the WAL row checkpoint (#1692). The
// tiering registration gets a flushTimeout of its own, on a context that is
// not cancelled with the flush (#1693, #1933): a file's write and its tiering
// record can together take two. Before #1692 one flushTimeout covered all of
// that for every file of the flush together (and the merge before it).
//
// It derives from the ctx it is given, never from b.flushParent: Close()'s own
// flushes run on closeFlushContext (WithoutCancel(flushParent) plus the close
// budget) after flushParent may already be cancelled.
//
// NOTE on what the timeout actually bounds: it is only as effective as the
// backend. LocalBackend.Write ignores its context entirely, so on the OSS
// default backend a write in progress runs to completion regardless. The
// timeout is a real bound for S3 and Azure, whose SDKs are context-aware.
func (b *ArrowBuffer) fileContext(ctx context.Context) (context.Context, context.CancelFunc) {
	if ctx == nil {
		ctx = context.Background()
	}
	timeout := b.flushTimeout
	if timeout <= 0 {
		timeout = 30 * time.Second
	}
	return context.WithTimeout(ctx, timeout)
}

// SetCloseBudget bounds how long Close() may take in total, including the wait
// for in-flight flushes. main.go passes the validated server.shutdown_timeout
// duration right after construction.
//
// This bounds Close() alone. The shutdown coordinator runs every hook before
// any component and invokes a component's Close with no context, checking its
// own deadline only between components, so Close cannot see how much of the
// overall budget the hooks already spent. If they overran it and the
// coordinator skips the buffer entirely, Close never runs, closeFlushClean is
// never set, and CloseFlushedCleanly reports false — the WAL is retained,
// which is the safe direction.
func (b *ArrowBuffer) SetCloseBudget(d time.Duration) {
	if d <= 0 {
		return
	}
	b.closeBudget = d
}

// closeDeadlineBudget is the effective budget for a Close(): the configured one
// when set, otherwise a single flushTimeout, which is what one storage write is
// already allowed to take.
func (b *ArrowBuffer) closeDeadlineBudget() time.Duration {
	if b.closeBudget > 0 {
		return b.closeBudget
	}
	if b.flushTimeout > 0 {
		return b.flushTimeout
	}
	return 30 * time.Second
}

func (b *ArrowBuffer) markFlushFailure() {
	b.totalErrors.Add(1)
	b.mark(latchFlushFailed)
	metrics.Get().IncBufferFlushFailures()
}

// getSortKeys returns sort keys for a measurement.
// Users configure ADDITIONAL sort columns - "time" is always appended automatically.
// This ensures data is always sorted by time within each partition.
func (b *ArrowBuffer) getSortKeys(measurement string) []string {
	var keys []string

	// Check measurement-specific config
	if measurementKeys, exists := b.sortKeysConfig[measurement]; exists {
		keys = measurementKeys
	} else {
		// Use default
		keys = b.defaultSortKeys
	}

	// Always ensure "time" is the last sort key
	// Skip adding if already present (backwards compatibility with legacy configs)
	for _, k := range keys {
		if k == "time" {
			return keys
		}
	}

	// Append "time" - users configure ADDITIONAL sort keys only. Into a new
	// slice: keys is the shared config slice, and appending in place would
	// write into its spare capacity from concurrent flushes.
	out := make([]string, len(keys), len(keys)+1)
	copy(out, keys)
	return append(out, "time")
}

// getDecimalColumns returns the decimal column config for a measurement.
// Falls back to default config if no measurement-specific config exists.
func (b *ArrowBuffer) getDecimalColumns(measurement string) map[string]config.DecimalSpec {
	if specs, exists := b.decimalConfig[measurement]; exists {
		return specs
	}
	return b.defaultDecimalConfig
}

// DecimalColumns is the measurement's configured decimal columns
// (ingest.decimal_columns, else the defaults), nil when none. The map is
// shared and parsed once in NewArrowBuffer; callers must not modify it. The
// Parquet import uses it to store those columns at their spec (#2013).
func (b *ArrowBuffer) DecimalColumns(measurement string) map[string]config.DecimalSpec {
	return b.getDecimalColumns(measurement)
}

// HasDecimalColumns reports whether ANY measurement has decimal columns
// configured. The typed msgpack decode path is disabled entirely on such
// deployments: decimal conversion is config-driven and happens inside
// convertColumnsToTyped, and diverting per-measurement at decode time would
// need the measurement name before the columns are decoded (msgpack map key
// order is not guaranteed). Decimal deployments keep the generic path's
// exact semantics; everyone else gets the fast path.
//
// INVARIANT: decimalConfig and defaultDecimalConfig are parsed once in
// NewArrowBuffer and never mutated afterwards. The msgpack handler snapshots
// this value at construction (SetTypedDecodeEnabled); if decimal config ever
// becomes runtime-mutable, that snapshot must be revisited or decimal
// columns would silently take the typed path (signature without "dec" →
// wrong buffer keying).
func (b *ArrowBuffer) HasDecimalColumns() bool {
	return len(b.decimalConfig) > 0 || len(b.defaultDecimalConfig) > 0
}

// NewArrowBuffer creates a new Arrow buffer with automatic flushing
func NewArrowBuffer(cfg *config.IngestConfig, storage storage.Backend, logger zerolog.Logger) *ArrowBuffer {
	ctx, cancel := context.WithCancel(context.Background())

	// Flush I/O runs on a context that b.cancel() cannot reach, so a graceful
	// shutdown stops the background loops without aborting a storage write
	// whose records have already been removed from the buffer (#1007).
	// Close() cancels flushParent only if its own budget expires.
	flushParent, flushParentCancel := context.WithCancel(context.WithoutCancel(ctx))

	// Use configured values with sensible fallbacks
	flushWorkers := cfg.FlushWorkers
	if flushWorkers <= 0 {
		flushWorkers = 16 // Fallback if not configured
	}

	queueSize := cfg.FlushQueueSize
	if queueSize <= 0 {
		queueSize = 100 // Fallback if not configured
	}

	shardCount := cfg.ShardCount
	if shardCount <= 0 {
		shardCount = 32 // Fallback if not configured
	}

	// Parse sort keys config using shared function
	sortKeysConfig, defaultSortKeys, err := config.ParseSortKeys(*cfg)
	if err != nil {
		logger.Warn().Err(err).Msg("Invalid sort keys config, using defaults")
		sortKeysConfig = make(map[string][]string)
		defaultSortKeys = []string{"time"}
	}

	// Parse decimal column config
	decimalConfig, defaultDecimalConfig, err := config.ParseDecimalColumns(*cfg)
	if err != nil {
		logger.Warn().Err(err).Msg("Invalid decimal columns config, decimal support disabled")
		decimalConfig = make(map[string]map[string]config.DecimalSpec)
		defaultDecimalConfig = nil
	}

	// Parse flush timeout (default 30s)
	flushTimeout := time.Duration(cfg.FlushTimeoutSeconds) * time.Second
	if cfg.FlushTimeoutSeconds <= 0 {
		flushTimeout = 30 * time.Second
	}
	memoryLimitBytes, _, _ := sysmem.Limit()

	buffer := &ArrowBuffer{
		config:               cfg,
		storage:              storage,
		writer:               NewArrowWriter(cfg, logger),
		shards:               make([]*bufferShard, shardCount),
		shardCount:           uint32(shardCount),
		ctx:                  ctx,
		cancel:               cancel,
		drainCh:              make(chan struct{}, 1),
		flushParent:          flushParent,
		flushParentCancel:    flushParentCancel,
		flushTimer:           time.NewTimer(time.Duration(cfg.MaxBufferAgeMS) * time.Millisecond),
		flushDeadline:        time.Now().UTC().Add(time.Duration(cfg.MaxBufferAgeMS) * time.Millisecond),
		newBufferCh:          make(chan struct{}, 1),
		flushQueue:           make(chan flushTask, queueSize),
		flushWorkers:         flushWorkers,
		flushTimes:           make(map[uint64]time.Time),
		memoryLimitBytes:     memoryLimitBytes,
		maxBufferedBytes:     resolveMaxBufferedBytes(cfg, memoryLimitBytes),
		flushTimeout:         flushTimeout,
		maxBufferAge:         time.Duration(cfg.MaxBufferAgeMS) * time.Millisecond,
		sortKeysConfig:       sortKeysConfig,
		defaultSortKeys:      defaultSortKeys,
		decimalConfig:        decimalConfig,
		defaultDecimalConfig: defaultDecimalConfig,
		logger:               logger.With().Str("component", "arrow-buffer").Logger(),
		ambiguous:            newAmbiguousLedger(),
	}

	// Initialize shards
	for i := 0; i < shardCount; i++ {
		buffer.shards[i] = &bufferShard{
			buffers:            make(map[string][]interface{}),
			bufferStartTimes:   make(map[string]time.Time),
			bufferRecordCounts: make(map[string]int),
			bufferSchemas:      make(map[string]string),
			deferredKeys:       make(map[string]struct{}),
		}
	}

	// Start flush workers
	for i := 0; i < flushWorkers; i++ {
		buffer.wg.Add(1)
		go buffer.flushWorker(i)
	}

	// Start background flush
	buffer.wg.Add(1)
	go buffer.periodicFlush()

	// One drainer, regardless of worker count: its work is a bounded scan plus a
	// non-blocking enqueue, and serialising it keeps the oldest-first ordering
	// meaningful.
	buffer.wg.Add(1)
	go buffer.flushDrainer()

	// Publish buffer gauges on a fixed cadence (#802)
	buffer.wg.Add(1)
	go buffer.metricsSampler()

	// Removes late-landed copies of failed flush writes (#1635). Idle while
	// nothing is tracked, which is always without a WAL.
	buffer.wg.Add(1)
	go buffer.ambiguousSweeper()

	buffer.logger.Info().
		Int("max_buffer_size", cfg.MaxBufferSize).
		Int("max_buffer_age_ms", cfg.MaxBufferAgeMS).
		Str("compression", cfg.Compression).
		Int("shards", shardCount).
		Int("flush_workers", flushWorkers).
		Int("queue_size", queueSize).
		Dur("flush_timeout", flushTimeout).
		Msg("ArrowBuffer initialized with lock sharding and worker pool")

	return buffer
}

// SetWAL sets the WAL writer for durability
// When set, records are written to WAL before being buffered
func (b *ArrowBuffer) SetWAL(wal WALWriter) {
	b.wal = wal
	b.hasWAL.Store(wal != nil)
	b.logger.Info().Msg("WAL enabled for ArrowBuffer")
}

// SetTieringManager sets the tiering manager for automatic file registration.
// When set, newly written parquet files are automatically registered in tiering metadata.
// FieldSchemaRegistrar receives the Arrow schema of every Parquet file the
// buffer writes. Implemented by fieldschema.Registry; an interface so ingest
// tests can observe registrations without a storage-backed registry.
type FieldSchemaRegistrar interface {
	EnsureFile(ctx context.Context, database, measurement string, schema *arrow.Schema, tagColumns []string, storageKey string) error
}

// columnFoldsSource is implemented by a registrar that can tell, without
// I/O, which column spellings a measurement already has (#1342).
type columnFoldsSource interface {
	KnownColumnFolds(database, measurement string) map[string]string
}

// KnownColumns is, for database, the spelling each stored column of a
// measurement has (see KnownColumns), from the field schema registry; nil
// when there is no registry that can answer.
func (b *ArrowBuffer) KnownColumns(database string) KnownColumns {
	if b == nil {
		return nil
	}
	src, ok := b.fieldSchema.(columnFoldsSource)
	if !ok || src == nil {
		return nil
	}
	return func(measurement string) map[string]string {
		return src.KnownColumnFolds(database, measurement)
	}
}

// SetFieldSchema installs the field schema registrar (#914).
func (b *ArrowBuffer) SetFieldSchema(r FieldSchemaRegistrar) {
	b.fieldSchema = r
}

// registerFieldSchema folds a just-written file's schema into the
// measurement's anchor. The file is already durable; a registry failure is
// logged and never fails the flush.
func (b *ArrowBuffer) registerFieldSchema(ctx context.Context, database, measurement string, schema *arrow.Schema, tagColumns []string, storageKey string) {
	if b.fieldSchema == nil || schema == nil {
		return
	}
	if err := b.fieldSchema.EnsureFile(ctx, database, measurement, schema, tagColumns, storageKey); err != nil {
		b.logger.Warn().Err(err).
			Str("database", database).
			Str("measurement", measurement).
			Msg("Field schema registration failed; the file is written and registration retries on the next flush")
	}
}

// tierFileRecorder is the one call registerFileInTiering makes on the tiering
// metadata store (*tiering.MetadataStore satisfies it).
type tierFileRecorder interface {
	RecordFile(ctx context.Context, file *tiering.FileMetadata) error
}

func (b *ArrowBuffer) SetTieringManager(tm *tiering.Manager) {
	b.tieringManager = tm
	b.logger.Info().Msg("Tiering manager enabled for ArrowBuffer - files will be auto-registered")
}

// SetFileRegistrar sets the cluster-wide file manifest registrar.
// When set, newly written Parquet files are announced to the cluster manifest
// asynchronously (non-blocking) — used by peer replication to discover files
// that need to be pulled from other nodes.
func (b *ArrowBuffer) SetFileRegistrar(fr FileRegistrar) {
	b.fileRegistrar.Store(&fileRegistrarRef{fr})
	b.logger.Info().Msg("File registrar enabled for ArrowBuffer - files will be announced to cluster manifest")
}

// registerFileInTiering registers a newly written parquet file in the tiering metadata
// and (if enabled) announces it to the cluster-wide file manifest for peer replication.
// This allows the tiering system to track the file for future migration and query routing,
// and enables Enterprise peer replication to replicate the file to other cluster nodes.
//
// sha256Hex is a hex-encoded SHA-256 of the Parquet bytes, computed by the caller on the
// in-memory buffer immediately before the backend write. Peers validate downloaded bytes
// against this checksum.
//
// It reports whether the file is in the tiering metadata, or there is none
// (#1759): a failure is still only logged, and the flush still succeeds, but
// a cold-only measurement's reads leave the file out until the next tier
// scan, so a visible write's batches in it are not confirmed.
func (b *ArrowBuffer) registerFileInTiering(ctx context.Context, database, measurement, storagePath string, partitionTime time.Time, sizeBytes int64, sha256Hex string, cov *GroupCoverage) bool {
	// The file is stored and kept from here on (#1751). First, so the report
	// does not wait for the tiering and manifest writes below.
	b.fileRegistered(database, measurement, storagePath, sizeBytes)
	// Register in local tiering metadata (hot/cold tracking)
	metadata := b.tierRecorder
	if metadata == nil && b.tieringManager != nil {
		if md := b.tieringManager.GetMetadata(); md != nil { // not a typed nil in the interface
			metadata = md
		}
	}
	registered := true
	if metadata != nil {
		file := &tiering.FileMetadata{
			Path:          storagePath,
			Database:      database,
			Measurement:   measurement,
			PartitionTime: partitionTime,
			Tier:          tiering.TierHot,
			SizeBytes:     sizeBytes,
			CreatedAt:     time.Now().UTC(),
		}
		if err := metadata.RecordFile(ctx, file); err != nil {
			registered = false
			b.logger.Warn().Err(err).
				Str("path", storagePath).
				Str("database", database).
				Str("measurement", measurement).
				Msg("Failed to register file in tiering metadata")
		}
	}

	// Announce to cluster-wide file manifest (peer replication). Called on
	// the flush path: the registrar must not block on the network. The outbox
	// only appends here; syncRegistrations makes it durable, once per flush in
	// completeFlush and, for a multi-hour flush, once per hour file before
	// that file's row checkpoint (#1492, #1498).
	if ref := b.fileRegistrar.Load(); ref != nil && ref.FileRegistrar != nil {
		if cr, ok := ref.FileRegistrar.(CoverageFileRegistrar); ok && cov != nil {
			cr.RegisterCoveredFile(database, measurement, storagePath, partitionTime, sizeBytes, sha256Hex, cov)
			return registered
		}
		ref.RegisterFile(database, measurement, storagePath, partitionTime, sizeBytes, sha256Hex)
	}
	// No coverage registrar to settle the file: settle it here, or the group
	// would hold its WAL entries for the life of the process.
	cov.Settle(storagePath, CoverageAbandoned)
	return registered
}

// columnarToWALRecords converts columnar data to row-based records for WAL storage
// Each record includes database, measurement, and all column values
func (b *ArrowBuffer) columnarToWALRecords(database string, record *models.ColumnarRecord) []map[string]interface{} {
	if len(record.Columns) == 0 {
		return nil
	}

	// Find the number of rows from the first column
	var numRows int
	for _, col := range record.Columns {
		numRows = len(col)
		break
	}

	if numRows == 0 {
		return nil
	}

	// Convert columnar to row format (NULL cells: see allNil). The target keys
	// go in last, so a user column cannot replace them.
	keepNulls := make(map[string]bool, len(record.Columns))
	for colName, colData := range record.Columns {
		keepNulls[colName] = allNil(colData)
	}
	records := make([]map[string]interface{}, numRows)
	for i := 0; i < numRows; i++ {
		row := make(map[string]interface{}, len(record.Columns)+2)
		for colName, colData := range record.Columns {
			if i < len(colData) && (colData[i] != nil || keepNulls[colName]) {
				row[colName] = colData[i]
			}
		}
		row["_database"] = database
		row["_measurement"] = record.Measurement
		records[i] = row
	}

	return records
}

// rowsToColumnar converts a slice of row-format Records into a ColumnarRecord.
// This enables the MessagePack handler to accept row-format data and convert it
// to the columnar format expected by the Arrow writer.
//
// The conversion:
//   - time column: populated from Record.Timestamp (microseconds) or Record.Time
//   - Tag columns: stored directly by tag name (matches Line Protocol behavior)
//   - Field columns: stored directly by field name; a field named like a tag
//     of any row goes to "<name>_value"
//
// Each row gives each column at most one value. A row that cannot (two of its
// keys land in one column: a tag "x_value" or a literal field "x_value" next
// to a field "x" renamed for a tag "x"; or a tag or field named "time", the
// timestamp's column) is left out and returned in drops. Before, such a row
// made one column longer than the others: the write succeeded and its flush
// failed, or panicked, every time.
func (b *ArrowBuffer) rowsToColumnar(measurement string, rows []*models.Record) (*models.ColumnarRecord, []LPDrop) {
	if len(rows) == 0 {
		return &models.ColumnarRecord{
			Measurement: measurement,
			Columnar:    true,
			Columns:     make(map[string][]interface{}),
		}, nil
	}

	// Tag names of every row: a field named like one is written to
	// "<name>_value" (the naming line protocol uses per line).
	allTags := make(map[string]struct{})
	for _, row := range rows {
		for tag := range row.Tags {
			allTags[tag] = struct{}{}
		}
	}

	// Each kept row's cells by final column name.
	type rowCells struct {
		ts    int64
		cells map[string]interface{}
	}
	kept := make([]rowCells, 0, len(rows))
	tagCols := make(map[string]struct{})
	var timeKey, clash int
	var clashCol string
	for _, row := range rows {
		_, tagTime := row.Tags["time"]
		_, fieldTime := row.Fields["time"]
		if tagTime || fieldTime {
			timeKey++
			continue
		}
		cells := make(map[string]interface{}, len(row.Tags)+len(row.Fields))
		bad := false
		for tag, v := range row.Tags {
			cells[tag] = v
		}
		for field, v := range row.Fields {
			col := field
			if _, isTag := allTags[field]; isTag {
				col = field + "_value"
			}
			if _, taken := cells[col]; taken {
				bad, clashCol = true, col
				break
			}
			cells[col] = v
		}
		if bad {
			clash++
			continue
		}
		var ts int64
		switch {
		case row.Timestamp != 0:
			ts = row.Timestamp
		case !row.Time.IsZero():
			ts = row.Time.UnixMicro()
		default:
			ts = time.Now().UnixMicro()
		}
		for tag := range row.Tags {
			tagCols[tag] = struct{}{}
		}
		kept = append(kept, rowCells{ts: ts, cells: cells})
	}

	var drops []LPDrop
	if timeKey > 0 {
		drops = append(drops, LPDrop{Measurement: measurement, Reason: LPDropTime, Points: timeKey})
	}
	if clash > 0 {
		drops = append(drops, LPDrop{Measurement: measurement, Column: clashCol, Reason: LPDropSameColumn, Points: clash})
	}

	// Every column any kept row has a value for; one cell per row each.
	names := make(map[string]struct{})
	for _, r := range kept {
		for col := range r.cells {
			names[col] = struct{}{}
		}
	}
	columns := make(map[string][]interface{}, len(names)+1)
	times := make([]interface{}, len(kept))
	for i, r := range kept {
		times[i] = r.ts
	}
	columns["time"] = times
	for col := range names {
		vals := make([]interface{}, len(kept))
		for i, r := range kept {
			vals[i] = r.cells[col] // nil when the row has none: NULL
		}
		columns[col] = vals
	}

	// Collect tag column names for Parquet metadata (enables auto-dedup in compaction)
	tagColumns := make([]string, 0, len(tagCols))
	for tag := range tagCols {
		tagColumns = append(tagColumns, tag)
	}

	return &models.ColumnarRecord{
		Measurement: measurement,
		Columnar:    true,
		Columns:     columns,
		TagColumns:  tagColumns,
	}, drops
}

// Write adds records to the buffer (for MessagePack handler)
func (b *ArrowBuffer) Write(ctx context.Context, database string, records interface{}) error {
	// Checked once for the whole batch, so a fence cannot split it.
	if err := b.checkIngestGate(ctx); err != nil {
		return err
	}
	// Handle batch of records (from MessagePack decoder)
	recordList, ok := records.([]interface{})
	if !ok {
		return fmt.Errorf("expected []interface{}, got %T", records)
	}
	// Every record is dispatched, and row records converted, before any is
	// written: a write refused for its content (#440) then writes nothing.
	var rowRecordsByMeasurement map[string][]*models.Record
	for _, record := range recordList {
		switch r := record.(type) {
		case *models.ColumnarRecord, *TypedColumnarRecord:
		case *models.Record:
			// Lazy init: only allocate map when we actually have row records
			if rowRecordsByMeasurement == nil {
				rowRecordsByMeasurement = make(map[string][]*models.Record)
			}
			// Group row records by measurement for batch conversion
			rowRecordsByMeasurement[r.Measurement] = append(rowRecordsByMeasurement[r.Measurement], r)
		default:
			// FAIL LOUDLY: an unwired record type here means a decoder
			// produced a type this dispatch doesn't know — silently dropping
			// it would return 204 to the client while writing nothing, and
			// would also mean api/msgpack.go extractMeasurements skipped
			// measurement validation and RBAC for it. Refuse the write.
			b.totalErrors.Add(1)
			return fmt.Errorf("unknown record type %T in write dispatch (unwired decoder output)", record)
		}
	}
	// Converted dense, every column a cell per row: refused before any of
	// it is built when its keys would make that far more cells than values.
	if rowRecordsByMeasurement != nil {
		var all []*models.Record
		for _, rowRecords := range rowRecordsByMeasurement {
			all = append(all, rowRecords...)
		}
		if err := CheckDenseCells(all); err != nil {
			b.totalErrors.Add(1)
			return err
		}
	}
	// Convert grouped row records to columnar format. The conversion renames
	// a field named like a tag, so the type check below reads its output.
	var drops []LPDrop
	var converted []*models.ColumnarRecord
	for measurement, rowRecords := range rowRecordsByMeasurement {
		columnar, dropped := b.rowsToColumnar(measurement, rowRecords)
		drops = append(drops, dropped...)
		if len(columnar.Columns["time"]) == 0 {
			continue // every row was dropped
		}
		converted = append(converted, columnar)
	}
	if err := b.checkBatchTextBinary(database, recordList, converted); err != nil {
		return err
	}

	// The batch is written one record at a time, so a failure can follow
	// records already buffered (#1437). A record refused for its content
	// before the WAL (#440, #1342, #1424, #1475) is dropped and the others are
	// written, as line protocol does. Any other failure once something is
	// buffered stops the write with a WriteStoppedError, which says what was
	// written: the error itself would read as "nothing was written" (a
	// refusal promises that, and the MQTT subscriber resends the whole
	// message on one). A failure before anything is buffered is returned as
	// it is.
	//
	// Nothing below runs on the success path but the index: what was
	// written is worked out from the indexes when a write fails.
	var contentDropped []int // unit indexes, only when a content refusal happens
	var firstContentErr error
	// Every row drop is a row record: one record each in the decoder's unit.
	dropRecords := 0
	for _, d := range drops {
		dropRecords += d.Points
	}
	units := len(recordList) + len(converted)
	for i := 0; i < units; i++ {
		var err error
		if i < len(recordList) {
			switch r := recordList[i].(type) {
			case *models.ColumnarRecord:
				err = b.writeColumnar(ctx, database, r)
			case *TypedColumnarRecord:
				// Typed msgpack decode fast path: already converted, carries the
				// raw client bytes for the zero-copy WAL branch.
				err = b.writeTypedColumnarRaw(ctx, database, r.Measurement, r.Batch, r.NumRecords, r.RawPayload, false)
			default:
				continue // a row record: written below, converted
			}
		} else {
			err = b.writeColumnar(ctx, database, converted[i-len(recordList)])
		}
		if err == nil {
			continue
		}
		measurement, rows := batchUnit(recordList, converted, i)
		if isContentRefusal(err) {
			if firstContentErr == nil {
				firstContentErr = err
			}
			contentDropped = append(contentDropped, i)
			drops = append(drops, LPDrop{Measurement: measurement, Reason: err.Error(), Points: rows})
			dropRecords += int(unitRecords(recordList, i, rows))
			continue
		}
		// A refusal (a not-durable WAL entry, #1268) is not an ingest error: the
		// handler answers and logs it, sampled per reason.
		if !IsWriteRefusal(err) {
			b.logger.Error().Err(err).Str("measurement", measurement).Msg("Failed to write a MessagePack record")
			b.totalErrors.Add(1)
		}
		written, rowsWritten, recordsWritten := writtenUnits(recordList, converted, i, contentDropped)
		if len(written) == 0 {
			return err // nothing buffered: the answer stays true
		}
		return &WriteStoppedError{Err: err, RowsWritten: rowsWritten, RecordsWritten: recordsWritten,
			Written: written, StoppedAt: measurement, Drops: drops}
	}
	if firstContentErr != nil {
		if written, _, _ := writtenUnits(recordList, converted, units, contentDropped); len(written) == 0 {
			return firstContentErr // nothing written: refused for its content, as before
		}
	}
	if len(drops) > 0 {
		sort.Slice(drops, func(i, j int) bool {
			if drops[i].Measurement != drops[j].Measurement {
				return drops[i].Measurement < drops[j].Measurement
			}
			return drops[i].Reason < drops[j].Reason
		})
		return &PointsDroppedError{Drops: drops, Records: dropRecords}
	}

	return nil
}

// PointsDroppedError is Write's answer when it left out row records it could
// not write as one row each (see rowsToColumnar) and wrote all the others:
// the caller reports a partial write.
type PointsDroppedError struct {
	Drops []LPDrop
	// Records is how many of the request's records the drops are, in the
	// MessagePack decoder's unit: a row record each, or a whole columnar
	// record. Points counts rows, so a columnar record refused for its content
	// is many points but one record (#1437).
	Records int
}

func (e *PointsDroppedError) Error() string {
	n := 0
	for _, d := range e.Drops {
		n += d.Points
	}
	return fmt.Sprintf("%d points dropped, the others were written", n)
}

// WriteColumnarDirect writes columnar data directly to the buffer
// This is the preferred method for Line Protocol which already has columnar data
func (b *ArrowBuffer) WriteColumnarDirect(ctx context.Context, database, measurement string, columns map[string][]interface{}) error {
	if err := b.checkIngestGate(ctx); err != nil {
		return err
	}
	record := &models.ColumnarRecord{
		Measurement: measurement,
		Columns:     columns,
		Columnar:    true,
	}
	return b.writeColumnar(ctx, database, record)
}

// WriteColumnarRecord writes a pre-built ColumnarRecord to the buffer.
// Preserves TagColumns metadata for Parquet schema (enables auto-dedup in compaction).
func (b *ArrowBuffer) WriteColumnarRecord(ctx context.Context, database string, record *models.ColumnarRecord) error {
	if err := b.checkIngestGate(ctx); err != nil {
		return err
	}
	return b.writeColumnar(ctx, database, record)
}

// WriteColumnarDirectNoWAL writes columnar data into the buffer without
// appending it to the WAL, for rows that have NO WAL copy anywhere: a flush
// failure reports them as lost (#1377). WAL recovery must not use it — the
// rows it replays are still in the WAL file, which recovery keeps when the
// barrier flush fails — and uses WriteColumnarDirectReplay instead, with an
// empty identity for an untracked entry.
//
// It is a LIVE write for column names: the buffer refuses every name
// ColumnNameProblem refuses, NUL included. Only the WriteColumnarDirectReplay
// family writes an acknowledged NUL-named column; a caller replaying data an
// older binary accepted must use that family, not this.
func (b *ArrowBuffer) WriteColumnarDirectNoWAL(ctx context.Context, database, measurement string, columns map[string][]interface{}) error {
	return b.writeColumnarDirect(ctx, database, measurement, columns, "", nil, false, false)
}

func (b *ArrowBuffer) writeColumnarDirect(ctx context.Context, database, measurement string, columns map[string][]interface{}, walIdentity string, tagColumns []string, hasWALCopy, replay bool) error {
	var hashes []string
	if len(walIdentity) == walTrackedIdentityHexLen {
		hashes = []string{walIdentity}
	}
	return b.writeColumnarDirectWithHashes(ctx, database, measurement, columns, hashes, tagColumns, hasWALCopy, replay)
}

// writeColumnarDirectWithHashes writes columns that skip the WAL. replay says
// they are a WAL or stream entry an older binary may have acknowledged, held
// to the stored name rule (storedColumnNameProblem) rather than the live one.
func (b *ArrowBuffer) writeColumnarDirectWithHashes(ctx context.Context, database, measurement string, columns map[string][]interface{}, walHashes []string, tagColumns []string, hasWALCopy, replay bool) error {
	// #590: WAL crash replay feeds
	// RAW client payloads that never went through the live decode path's
	// post-processing. Apply it here so replayed data behaves exactly like
	// live-ingested data:
	//   - missing/empty time column → generate now-µs (the live path did
	//     this at original ingest; the WAL stores the client's original
	//     bytes WITHOUT the generated column, and without it the flush
	//     wrote nothing — silent data loss)
	//   - normalize timestamp units to µs (a seconds-precision client's
	//     entries otherwise land in 1970-era partitions via groupByHour)
	//   - sanitize strings to valid UTF-8 (invalid UTF-8 breaks DuckDB)
	// All three are idempotent for already-processed data.
	//
	// Structural validation mirrors decodeColumnar: today's inputs are
	// leader-validated (the WAL stores only payloads that passed the live
	// decode; replication is HMAC-authenticated), but a checksum-passing
	// corrupt entry with mismatched column lengths must not flow into the
	// typed conversion unchecked.
	numRecords := -1
	for colName, col := range columns {
		if numRecords == -1 {
			numRecords = len(col)
		} else if len(col) != numRecords {
			return fmt.Errorf("replayed columnar entry for %s: column length mismatch (expected %d, got %d for '%s')", measurement, numRecords, len(col), colName)
		}
	}
	if numRecords <= 0 {
		return fmt.Errorf("replayed columnar entry for %s: empty columns", measurement)
	}
	if _, ok := columns["time"]; !ok {
		b.logger.Warn().
			Str("measurement", measurement).
			Int("row_count", numRecords).
			Msg("Replayed data missing 'time' column - generating UTC timestamps")
		nowMicros := time.Now().UTC().UnixMicro()
		generated := make([]interface{}, numRecords)
		for i := range generated {
			generated[i] = nowMicros
		}
		columns["time"] = generated
	}
	if err := normalizeTimestampColumns(columns); err != nil {
		return fmt.Errorf("normalize replayed timestamps for %s: %w", measurement, err)
	}
	sanitizeColumnarStrings(columns)
	// A measurement name with "/" is not dropped like a column: the entry is
	// refused (writeColumnarInternalWithWALCopy) and handled as any failed
	// replay (#1475). Entry points validate measurement names, so none is
	// expected in a WAL.
	// A column a binary from before #1342 accepted under a name Arc cannot
	// read back would break the measurement: drop the column, keep the rows.
	if dropped := dropUnstorableColumns(columns); len(dropped) > 0 {
		b.logger.Error().
			Str("database", database).
			Str("measurement", measurement).
			Strs("columns", quoteColumnNames(dropped)).
			Int("rows", numRecords).
			Msg("Replayed WAL entry: dropped columns whose names cannot be stored; the rows are written without them")
	}

	record := &models.ColumnarRecord{
		Measurement: measurement,
		Columns:     columns,
		TagColumns:  tagColumns,
		Columnar:    true,
	}
	return b.writeColumnarRecord(ctx, database, record, true, walHashes, hasWALCopy, replay)
}

// WriteColumnarDirectReplay is WriteColumnarDirectNoWAL for WAL recovery, with
// one addition: it carries the identity of the WAL entry being replayed, so the
// re-buffered batch inherits it.
//
// That is what makes replay idempotent. A replayed batch writes nothing to the
// WAL (there is already a copy on disk — that is what is being replayed), so
// before this it also produced no flush checkpoint, and the entry was replayed
// again by every subsequent recovery pass. Any file recovery keeps — one poisoned
// entry is enough (#590) — therefore re-applied all of its healthy entries on
// every pass, and for tagless measurements compaction can never remove the
// duplicates. Inheriting the identity means the eventual flush checkpoints the
// ORIGINAL entry, and the next pass skips it.
//
// Pass the empty string to inherit nothing. The identity must cover exactly
// the records in this call. Bounded row replay supplies a versioned row-range
// identity; checkpointing its parent before all ranges flush would lose data.
func (b *ArrowBuffer) WriteColumnarDirectReplay(ctx context.Context, database, measurement string, columns map[string][]interface{}, walIdentity string) error {
	return b.WriteColumnarDirectReplayWithTagColumns(ctx, database, measurement, columns, walIdentity, nil)
}

// WriteColumnarDirectReplayWithTagColumns preserves MessagePack tag metadata
// while carrying the WAL identity into the replayed buffer.
func (b *ArrowBuffer) WriteColumnarDirectReplayWithTagColumns(ctx context.Context, database, measurement string, columns map[string][]interface{}, walIdentity string, tagColumns []string) error {
	if _, start, end, ok := wal.ParseRecoveryRowIdentity(walIdentity); ok {
		for _, column := range columns {
			if len(column) != end-start {
				return fmt.Errorf("replayed WAL row range length %d does not match column length %d", end-start, len(column))
			}
		}
		return b.writeColumnarDirectWithHashes(ctx, database, measurement, columns, []string{walIdentity}, tagColumns, true, true)
	}
	return b.writeColumnarDirect(ctx, database, measurement, columns, walIdentity, tagColumns, true, true)
}

// WriteTypedColumnarDirect writes a pre-typed column batch to the buffer,
// bypassing the []interface{} → typed conversion in convertColumnsToTyped.
// Used by format-specific parsers (e.g., TLE) that know column types at compile time.
func (b *ArrowBuffer) WriteTypedColumnarDirect(ctx context.Context, database, measurement string, batch *TypedColumnBatch, numRecords int) error {
	if err := b.checkIngestGate(ctx); err != nil {
		return err
	}
	return b.writeTypedColumnarInternal(ctx, database, measurement, batch, numRecords, false)
}

// walDropLogIntervalNano is the minimum interval between successive
// WAL-dropped Warn log emissions. Backpressure on a busy node can
// produce hundreds of dropped entries per second; one Warn per drop
// is log-spam. Operators get the rate from the totalWALDropped
// counter; the log line just signals "the degraded state is in
// effect, look at the counter."
const walDropLogIntervalNano = int64(time.Second)

// recordWALError classifies the error from a WAL append: a backpressure
// drop (wal.ErrWALDropped) is operationally distinct from a real I/O
// failure. Backpressure increments the dedicated totalWALDropped
// counter and emits a sampled Warn; other errors hit totalWALErrors
// and an unsampled Error log. The caller must NOT propagate the
// error — both paths leave the data buffered and the caller continues.
//
// fields is a small closure that adds context (db/measurement/size)
// to whichever logger ends up firing — keeps the call sites clean.
// walDurableAck reports whether the WAL acknowledges only durable entries
// (wal.ack_mode = "durable"): then any error on the WAL path refuses the write.
func (b *ArrowBuffer) walDurableAck() bool {
	d, ok := b.wal.(interface{ DurableAck() bool })
	return ok && d.DurableAck()
}

func (b *ArrowBuffer) recordWALError(err error, fields func(*zerolog.Event)) {
	if errors.Is(err, wal.ErrWALDropped) {
		b.totalWALDropped.Add(1)
		// Sampled Warn — at most one log line per walDropLogIntervalNano.
		now := time.Now().UnixNano()
		last := b.walDropLastLogNano.Load()
		if now-last >= walDropLogIntervalNano && b.walDropLastLogNano.CompareAndSwap(last, now) {
			ev := b.logger.Warn().Err(err).
				Int64("total_dropped", b.totalWALDropped.Load())
			if fields != nil {
				fields(ev)
			}
			ev.Msg("WAL backpressure: entries dropped on full async channel; data buffered in memory and will flush, but follower-side durability is degraded until backpressure clears")
		}
		return
	}
	b.totalWALErrors.Add(1)
	ev := b.logger.Error().Err(err)
	if fields != nil {
		fields(ev)
	}
	ev.Msg("WAL write failed - data may be lost on crash")
}

// enqueueOrDeferLocked handles a size-triggered flush. It MUST be called with
// shard.mu held, and it never blocks.
//
// Either the whole buffer is handed to a worker and its map entries are removed,
// or nothing is touched and the records stay where they are. That choice is the
// fix for #966 route 1: the old code extracted and deleted the buffer FIRST and
// only then attempted the send, so a full queue destroyed a batch built from
// many already-acknowledged writes. Nothing is extracted unless it has somewhere
// to go.
//
// Returns (queued, deferred). Both false means shutdown is in progress, where
// Close's own shard loop flushes the buffer and a deferral is not worth
// reporting.
//
// Why the send belongs under shard.mu: it is a non-blocking select, so it cannot
// deadlock, and holding the lock across it is what makes the decision atomic
// with respect to the buffer. It also removes the window that used to exist
// between extracting and enqueueing, in which a writer held records that were in
// no buffer, no queue and no flush.
//
// The pre-check on queue length matters for its own sake: without it, a buffer
// that is over the threshold while the queue is saturated would build a task and
// a context on every single write just to discard them.
func (b *ArrowBuffer) enqueueOrDeferLocked(
	shard *bufferShard,
	bufferKey, database, measurement string,
	totalBuffered int,
) (queued bool, deferred bool) {
	// The buffer may be gone. flushDrainer picks a key from a snapshot taken
	// under a DIFFERENT lock acquisition, so between its scan and this call the
	// key can be flushed by the age sweep, by a schema-change flush, by FlushAll,
	// or by an ordinary write. Without this check the task below would carry
	// records == nil with a stale recordCount, mergeBatches would fail with "no
	// batches to merge", and markFlushFailure would then trigger a full periodic
	// WAL recovery pass and leave CloseFlushedCleanly false for the rest of the
	// process lifetime — all on a healthy system.
	if _, exists := shard.buffers[bufferKey]; !exists {
		// Clear the whole entry, not just the marker: leaving bufferStartTimes,
		// bufferRecordCounts or bufferSchemas behind is the same phantom class the
		// swept-guard move in this change exists to eliminate, and the aged sweep
		// and next-deadline computation both walk bufferStartTimes.
		delete(shard.deferredKeys, bufferKey)
		delete(shard.bufferStartTimes, bufferKey)
		delete(shard.bufferRecordCounts, bufferKey)
		delete(shard.bufferSchemas, bufferKey)
		return false, false
	}

	closing := b.closing.Load()
	if closing || len(b.flushQueue) >= cap(b.flushQueue) {
		// Deferring during shutdown is normal and uninteresting: Close flushes
		// this buffer. Only a genuine queue-full deferral is worth counting.
		if !closing {
			b.markDeferredLocked(shard, bufferKey)
			return false, true
		}
		return false, false
	}

	switch res, _ := b.sendFlushLocked(shard, bufferKey, database, measurement, totalBuffered, false); res {
	case flushSent:
		return true, false
	case flushSendClosing:
		// Close cancelled b.ctx between the checks above and the send. The
		// records stay in the buffer for Close's shard loop.
		return false, false
	default:
		// Lost the race against another writer for the last slot.
		b.markDeferredLocked(shard, bufferKey)
		return false, true
	}
}

// flushSendResult is the outcome of sendFlushLocked.
type flushSendResult uint8

const (
	// flushSent: the task is queued and the buffer no longer owns its records.
	flushSent flushSendResult = iota
	// flushSendClosing: b.ctx was cancelled (Close); nothing was touched.
	flushSendClosing
	// flushSendLostSlot: the queue had no free slot; nothing was touched.
	flushSendLostSlot
)

// sendFlushLocked hands bufferKey's whole buffer to a flush worker with a
// non-blocking send, or touches nothing. Caller holds shard.mu (write); the
// forced caller has checked that the buffer has batches. It never marks the
// key deferred: that is the caller's decision, and the forced caller
// (ForceFlushKey, #1760) never makes it, so a forced attempt cannot leave a
// deferral behind.
//
// forced marks the task as holding a forced-task slot of the ledger; the
// caller reserved it and keeps ownership unless the result is flushSent.
// The id is the sent task's on flushSent, and zero otherwise.
func (b *ArrowBuffer) sendFlushLocked(
	shard *bufferShard,
	bufferKey, database, measurement string,
	totalBuffered int,
	forced bool,
) (flushSendResult, uint64) {
	// Hand the buffer's slice straight to the task rather than copying it. Safe
	// because the map entries are deleted below on success, so the next write to
	// this key starts a fresh slice and nothing appends to the one in flight.
	//
	// No context on the task: the worker builds the timeout when it receives it,
	// so the timeout measures the storage write and not the queue wait (#1006).
	task := flushTask{
		bufferKey:   bufferKey,
		database:    database,
		measurement: measurement,
		records:     shard.buffers[bufferKey],
		recordCount: totalBuffered,
		// Collect the WAL identities HERE, while the batches are still reachable
		// and the shard lock is held. The worker cannot do it later: the first
		// thing flushRecordsAsync does after merging is nil out every entry of
		// task.records, so the *TypedColumnBatch values carrying WALHashes are
		// gone by the time the flush succeeds.
		//
		// Omitting this left task.walHashes nil on every asynchronous flush, so
		// markWALFlushed returned immediately and no checkpoint was ever written
		// for the size-triggered path — recovery then replayed those entries
		// after a crash, which is #948 for the one path that carries production
		// ingest. Only flushBufferLocked (the age, schema-change, FlushAll and
		// Close path) was checkpointing.
		walHashes:      collectWALHashes(shard.buffers[bufferKey]),
		estimatedBytes: estimateBufferedBatchesBytes(shard.buffers[bufferKey]),
		trackingID:     b.trackFlush(shard.bufferStartTimes[bufferKey]),
		bufferedAt:     shard.bufferStartTimes[bufferKey],
		forced:         forced,
	}
	task.group = b.newFlushGroup(bufferKey, task.records, task.walHashes)
	queuedRecords := int64(task.recordCount)
	b.adjustFlushRecordMetrics(queuedRecords, 0)

	task.taskID = b.beginAsyncFlushTask(bufferKey)
	// Task tracking (#1760, key_flush_wait.go): the key's track stripe is
	// held across the non-blocking send, so the worker's resolution (R1),
	// which takes it, cannot run before this detach is recorded; and a send
	// that fails records nothing. Released before completeAsyncFlushTask on
	// the failure arms: asyncFlushMu is never taken under a track stripe.
	var ts *trackStripe
	if tr := b.tracking.Load(); tr != nil {
		ts = tr.stripe(bufferKey)
		ts.mu.Lock()
	}
	select {
	case b.flushQueue <- task:
		if ts != nil && sendSentHook != nil { // test seam, tracking on only
			sendSentHook(bufferKey)
		}
		b.queueDepth.Add(1)
		// Only now does the buffer stop owning these records.
		delete(shard.deferredKeys, bufferKey)
		delete(shard.buffers, bufferKey)
		delete(shard.bufferStartTimes, bufferKey)
		delete(shard.bufferRecordCounts, bufferKey)
		delete(shard.bufferSchemas, bufferKey)
		if ts != nil {
			// D1: recorded, and waiters joined, inside this shard.mu hold.
			ts.recordLocked(bufferKey, task.taskID)
			ts.mu.Unlock()
		}
		// A detach (D1, #1760): recorded inside this shard.mu hold, so
		// ForceFlushKey's re-check under the same lock always sees it.
		if l := b.ledger.Load(); l != nil {
			l.recordDetach(bufferKey, task.taskID)
		}
		return flushSent, task.taskID
	case <-b.ctx.Done():
		if ts != nil {
			ts.mu.Unlock()
		}
		b.completeAsyncFlushTask(task.taskID)
		b.adjustFlushRecordMetrics(-queuedRecords, 0)
		b.untrackFlush(task.trackingID)
		return flushSendClosing, 0
	default:
		if ts != nil {
			ts.mu.Unlock()
		}
		b.completeAsyncFlushTask(task.taskID)
		b.adjustFlushRecordMetrics(-queuedRecords, 0)
		b.untrackFlush(task.trackingID)
		return flushSendLostSlot, 0
	}
}

// signalDrain nudges flushDrainer. Non-blocking: the channel is an edge, not a
// queue, and the drainer re-reads real state when it wakes.
func (b *ArrowBuffer) signalDrain() {
	select {
	case b.drainCh <- struct{}{}:
	default:
	}
}

// flushDrainer re-enqueues buffers that were deferred because the flush queue
// was full, as soon as a slot frees.
//
// Without it a deferred buffer is picked up only by a later write to the same
// measurement, by the age-based sweep, or by Close. When ingest moves on to
// other measurements, that buffer sits while flush workers go idle — and the
// age sweep waits for a buffer's max age and runs one shard at a time, so it
// is the slowest way to drain anything.
//
// Two properties this loop must have, both learned the hard way:
//
//  1. **It must always reach its outer select.** Close sets b.closing, cancels
//     b.ctx, and only then waits on b.wg — and that wait has no timeout of its
//     own beyond the close budget. A drainer that spun in its inner loop would
//     keep Close from returning, the coordinator would skip the wal-purge and
//     wal components, and the WAL writer's final drain-and-sync would never run,
//     leaving a retained WAL missing its newest entries.
//  2. **It must never retry a buffer that refused to queue, but must skip past
//     one that vanished.** enqueueOrDeferLocked returns (false, _) for a full
//     queue, for shutdown, for losing the last slot, and for a buffer that no
//     longer exists. Retrying the first three is how this loop fails to
//     terminate; ENDING the pass on the fourth strands every other deferred
//     buffer, because a buffer removed by the age sweep or a schema-change flush
//     never touches flushQueue and so generates no signal to wake us again. The
//     two are told apart by whether the key is still in deferredKeys afterwards.
func (b *ArrowBuffer) flushDrainer() {
	defer b.wg.Done()

	for {
		select {
		case <-b.ctx.Done():
			return
		case <-b.drainCh:
			b.drainDeferredOnce()
		}
	}
}

// drainDeferredOnce enqueues deferred buffers, oldest first, and returns.
//
// A pass ends on whichever comes first: the attempt budget is spent, the queue is
// full, nothing is deferred, shutdown has begun, or a real buffer refused to
// queue. All of them are reachable — the budget in particular is the ordinary
// exit when starting from an empty queue, since cap(flushQueue) successful
// enqueues spend it before the queue-full check sees a full queue.
func (b *ArrowBuffer) drainDeferredOnce() {
	budget := cap(b.flushQueue)
	if budget < 1 {
		budget = 1
	}

	for attempt := 0; attempt < budget; attempt++ {
		// Re-checked every iteration, not just at the outer select: Close can
		// begin at any point during a drain pass.
		if b.closing.Load() || b.ctx.Err() != nil {
			return
		}
		if len(b.flushQueue) >= cap(b.flushQueue) {
			return
		}

		shard, key, ok := b.oldestDeferred()
		if !ok {
			return
		}

		database, measurement := splitDatabaseAndMeasurement(key)

		shard.mu.Lock()
		// recordCount is read under the lock rather than carried from the
		// snapshot: the snapshot came from a different acquisition and a write
		// may have grown the buffer since, so trusting it would under-report the
		// task's size.
		queued, _ := b.enqueueOrDeferLocked(shard, key, database, measurement, shard.bufferRecordCounts[key])
		// Still deferred means the buffer is real and simply could not be queued.
		// Gone means enqueueOrDeferLocked found no buffer and cleaned the marker,
		// i.e. something else flushed it between the scan and now.
		_, stillDeferred := shard.deferredKeys[key]
		shard.mu.Unlock()

		if queued {
			continue
		}
		if !stillDeferred {
			// The pick vanished. Move on to the next oldest rather than ending
			// the pass: this costs nothing and NOT doing it strands every other
			// deferred buffer, because a buffer removed by the age sweep or a
			// schema-change flush never touches flushQueue and so produces no
			// dequeue signal to wake us again.
			continue
		}
		// A real buffer that would not queue: the queue is full, we lost the last
		// slot, or shutdown began. Retrying this key is how the loop would fail
		// to terminate, so end the pass.
		return
	}
}

// oldestDeferred finds the deferred buffer with the earliest start time across
// all shards. Read-locks one shard at a time; no two shard locks are ever held
// at once anywhere in this file, and that stays true here.
//
// The result is a snapshot: by the time the caller takes the write lock the key
// may be gone. enqueueOrDeferLocked checks for that, which is why this can
// return a stale key safely.
func (b *ArrowBuffer) oldestDeferred() (*bufferShard, string, bool) {
	var (
		oldestShard *bufferShard
		oldestKey   string
		oldest      time.Time
		found       bool
	)
	for i := range b.shards {
		shard := b.shards[i]
		shard.mu.RLock()
		for key := range shard.deferredKeys {
			start, ok := shard.bufferStartTimes[key]
			if !ok {
				// Defensive, and deliberately not load-bearing. No path should
				// leave a deferred key without a start time now — the swept guard
				// moved ahead of the buffer initialisation in this change, and
				// every removal clears deferredKeys. If one ever does appear it is
				// unreachable from here, which is why the removals clear the
				// marker rather than relying on this skip.
				continue
			}
			if !found || start.Before(oldest) {
				oldestShard, oldestKey, oldest, found = shard, key, start, true
			}
		}
		shard.mu.RUnlock()
	}
	return oldestShard, oldestKey, found
}

// splitDatabaseAndMeasurement unpacks a buffer key for the drainer, which only
// has the key. Returns ("", "") for a malformed key, which enqueueOrDeferLocked
// then treats as a normal flush of whatever the buffer holds — the key itself is
// what identifies the buffer, and the pair is only used to build the task.
func splitDatabaseAndMeasurement(bufferKey string) (string, string) {
	parts := splitBufferKey(bufferKey)
	if len(parts) != 2 {
		return "", ""
	}
	return parts[0], parts[1]
}

// markDeferredLocked records that bufferKey's records are still in this shard
// because no worker could take them, so flushDrainer can come back for it.
// Caller holds shard.mu.
func (b *ArrowBuffer) markDeferredLocked(shard *bufferShard, bufferKey string) {
	shard.deferredKeys[bufferKey] = struct{}{}
	b.recordFlushDeferred()
	// The forced-flush budget refuses for max_buffer_age_ms after any
	// deferral (#1760). One atomic store, and only with the ledger on.
	if l := b.ledger.Load(); l != nil {
		l.noteDeferral()
	}

	// Wake the drainer for THIS deferral. Relying only on the worker's
	// dequeue signal loses a race: a writer can read a full queue, be
	// descheduled, have its token consumed by a drainer pass that finds nothing
	// deferred yet, and only then record the deferral — leaving an idle worker,
	// an empty queue, a deferred buffer and no pending signal. That is the
	// pre-#1008 behaviour, reached through the new code.
	//
	// Cheap even under sustained saturation: a woken drainer checks the queue
	// before it scans anything, so a wake with no room costs one channel receive.
	// Non-blocking, so holding shard.mu here is safe.
	b.signalDrain()
}

// recordFlushDeferred counts a deferral. Before #966 route 1 this condition
// silently dropped the batch, so this counter is the operator-visible
// replacement for a data loss.
func (b *ArrowBuffer) recordFlushDeferred() {
	b.totalFlushDeferred.Add(1)
	metrics.Get().IncIngestFlushDeferred()
}

// logFlushDeferred emits a sampled Warn, on the same sampler pattern as
// recordWALError: sustained backpressure defers on nearly every write to a hot
// measurement, and one line per deferral would bury the signal.
//
// Called OUTSIDE shard.mu.
func (b *ArrowBuffer) logFlushDeferred(bufferKey string, totalBuffered int) {
	now := time.Now().UnixNano()
	last := b.flushDeferredLastLogNano.Load()
	if now-last >= walDropLogIntervalNano && b.flushDeferredLastLogNano.CompareAndSwap(last, now) {
		b.logger.Warn().
			Str("buffer_key", bufferKey).
			Int("records", totalBuffered).
			Int64("deferred_total", b.totalFlushDeferred.Load()).
			Int64("queue_depth", b.queueDepth.Load()).
			Msg("Flush queue full; records retained in memory for a later flush")
	}
}

// schemaEvolutionMaxIters bounds the schema-evolution flush loop.
// Steady state: 1 iteration (no schema change). Adversarial state:
// rotating-schema writers could in principle trigger an unbounded
// loop because flushBufferLocked releases shard.mu for I/O and a
// concurrent writer can install a fresh schema in that window.
//
// Hitting the cap means at least 8 distinct schemas raced through
// the same (database, measurement) buffer in the time window of one
// flush — a sustained-churn signal, not transient. Surfacing this as
// ErrSchemaChurnExceeded lets the caller fail the request with a 503
// rather than committing a wide schema-mixed buffer to disk that
// query-side schema-on-read would then have to reconcile.
const schemaEvolutionMaxIters = 8

// ErrSchemaChurnExceeded is returned by flushOnSchemaChangeLocked when
// schemaEvolutionMaxIters is reached. Treat as a transient backpressure
// signal: the caller should reject the write with a retryable status
// (503) so upstream senders back off; the in-buffer rows for the older
// schemas have already been flushed to durable Parquet by the loop's
// per-iteration flushes, so there is no data loss — only a per-request
// failure under sustained schema-rotation churn.
var ErrSchemaChurnExceeded = errors.New("schema-evolution loop exceeded max iterations: sustained concurrent schema churn against the same (database, measurement)")

// ErrBufferClosing is returned by a write whose shard has already been flushed
// by Close(). Appending after the sweep would leave records that no flush ever
// reaches and that CloseFlushedCleanly does not count, so the write is refused
// instead. Handlers map it to 503: the node is shutting down, and the client
// should retry elsewhere rather than treat it as a permanent server error.
var ErrBufferClosing = errors.New("arrow buffer is closing: write refused")

// ErrIngestFenced is returned for a live write refused because this node may
// no longer be the cluster primary writer: it lost contact with the cluster
// leader, or another writer is the designated primary (#1207). Nothing was
// written, the WAL included, so a retry against the primary is safe.
var ErrIngestFenced = errors.New("ingest fenced: this node is not an available primary writer")

// ErrUnstorableColumnValue is returned for a columnar record whose values
// cannot be converted to typed columns (#1424): a column of mixed types, such
// as an integer column holding a string, a time column that is not numeric,
// or a value outside a decimal column's precision. The conversion runs before
// the WAL append (#1438), so nothing of the record was written, and the same
// record is refused on every attempt.
var ErrUnstorableColumnValue = errors.New("column value cannot be stored")

// SetLicenseWriteGate installs the license's ingestion stop: stopped reports
// whether live writes are refused (grace days 7-14). nil removes it.
func (b *ArrowBuffer) SetLicenseWriteGate(stopped func() bool) {
	if stopped == nil {
		b.licenseWriteGate.Store(nil)
		return
	}
	b.licenseWriteGate.Store(&stopped)
}

// SetIngestGate installs the check every live write passes before anything is
// written, the WAL included (#1207). It returns nil to admit, or an error
// wrapping ErrIngestFenced. Replay, recovery and replication paths are never
// gated.
func (b *ArrowBuffer) SetIngestGate(gate func() error) {
	b.ingestGate.Store(&gate)
}

// CheckIngestGate reports whether live writes are refused right now. A handler
// that writes one request as several buffer calls checks it once first, so a
// fence already closed refuses the whole request instead of part of it.
//
// It reserves nothing and does not mark the request admitted for disk
// pressure: a handler that writes a request uses AdmitRequest instead.
func (b *ArrowBuffer) CheckIngestGate() error { return b.checkIngestGate(context.Background()) }

// WALDiskGate is the WAL volume disk pressure gate (#676), wal.DiskMonitor
// in production.
type WALDiskGate interface {
	// Pressure reports whether live writes are refused now.
	Pressure() bool
	// Reserve admits a request of about n WAL bytes, charging them against
	// the free space until Release; false refuses it. Reservations of
	// concurrent requests see each other.
	Reserve(n int64) bool
	// Release returns reserved bytes not (or no longer) needed.
	Release(n int64)
}

// PressureFunc adapts a pressure check to a WALDiskGate that reserves
// nothing: Reserve admits whenever there is no pressure.
type PressureFunc func() bool

func (f PressureFunc) Pressure() bool     { return f() }
func (f PressureFunc) Reserve(int64) bool { return !f() }
func (f PressureFunc) Release(int64)      {}

// SetWALDiskGate installs the WAL volume disk pressure gate (#676). Nil
// removes it. Like the ingest gate, replay, recovery and replication paths
// are never gated.
func (b *ArrowBuffer) SetWALDiskGate(g WALDiskGate) {
	if g == nil {
		b.walDiskGate.Store(nil)
		return
	}
	b.walDiskGate.Store(&g)
}

// walDiskAdmittedKey carries the *walReservation of a request admitted as a
// whole (AdmitRequest).
type walDiskAdmittedKey struct{}

// refusalCountedKey marks a context whose refusal is already counted in
// arc_wal_disk_pressure_rejections_total, arc_wal_not_durable_rejections_total
// or arc_ingest_buffer_full_rejections_total: a retry of the same write (MQTT)
// must not count again.
type refusalCountedKey struct{}

// WithRefusalCounted returns ctx marked so a WAL disk pressure (#676) or
// buffer-full (#1468) refusal of a write under it is not counted again: a
// caller retrying one message counts it once.
func WithRefusalCounted(ctx context.Context) context.Context {
	return context.WithValue(ctx, refusalCountedKey{}, true)
}

// walReservation is the part of an admitted request's reserved WAL bytes not
// yet appended to the WAL. Appends consume it, so a byte is charged once:
// as a reservation until it is queued, then as queued.
type walReservation struct {
	gate WALDiskGate
	left atomic.Int64
}

// consume moves n appended bytes out of the reservation.
func (r *walReservation) consume(n int64) {
	for {
		left := r.left.Load()
		take := min(left, n)
		if take <= 0 {
			return
		}
		if r.left.CompareAndSwap(left, left-take) {
			r.gate.Release(take)
			return
		}
	}
}

// release returns whatever the request did not append. Idempotent.
func (r *walReservation) release() {
	if left := r.left.Swap(0); left > 0 {
		r.gate.Release(left)
	}
}

// consumeWALReservation charges n bytes just appended to the WAL to the
// request's reservation, if the write runs under one.
func consumeWALReservation(ctx context.Context, n int) {
	if r, ok := ctx.Value(walDiskAdmittedKey{}).(*walReservation); ok && n > 0 {
		r.consume(int64(n))
	}
}

func noRelease() {}

// AdmitRequest checks every gate once for a request and returns the context
// to write it under and a release to defer. walBytes is the best estimate of
// what the request appends to the WAL (its body, decompressed where known):
// it is reserved against the WAL volume's free space, so a large request, or
// several at once, cannot run the volume past its reserve, and released as
// the request's appends reach the WAL queue, or when release runs. Writes
// under the context skip their own disk pressure check, so pressure that
// starts part-way cannot leave the request half written; the ingest gate is
// still checked per call (AdmitWholeRequest checks it once). With no disk gate
// ctx is returned unchanged. A request is also refused, with ErrBufferFull,
// while the rows held for flushing are at ingest.max_buffered_bytes (#1468);
// that is checked here only, so an admitted request is never stopped by it
// part-way.
func (b *ArrowBuffer) AdmitRequest(ctx context.Context, walBytes int64) (context.Context, func(), error) {
	// Before the disk gate: a standalone node has none and returns below,
	// and a refusal here must not hold a WAL reservation (#1468).
	if err := b.PrecheckRequest(ctx); err != nil {
		return ctx, noRelease, err
	}
	gp := b.walDiskGate.Load()
	if gp == nil {
		return ctx, noRelease, nil
	}
	g := *gp
	walBytes = max(walBytes, 0)
	if !g.Reserve(walBytes) {
		countWALDiskRefusal(ctx)
		return ctx, noRelease, ErrWALDiskPressure
	}
	r := &walReservation{gate: g}
	r.left.Store(walBytes)
	return context.WithValue(ctx, walDiskAdmittedKey{}, r), r.release, nil
}

// PrecheckRequest runs the checks of AdmitRequest that need nothing from the
// request: the license write gate, the ingest gate (fence and stream-takeover
// pauses) and the buffered-bytes limit. A request refused by them is counted
// and refused as AdmitRequest refuses it. A handler calls it before it takes
// room under ingest.max_write_bytes_in_flight (#2031), so a write these
// refuse anyway is not decoded and parsed first, holding room other writes
// wait for. It reserves nothing: AdmitRequest still runs them all again.
func (b *ArrowBuffer) PrecheckRequest(ctx context.Context) error {
	if g := b.licenseWriteGate.Load(); g != nil && *g != nil && (*g)() {
		if counted, _ := ctx.Value(refusalCountedKey{}).(bool); !counted {
			metrics.Get().IncLicenseWriteRefusals()
		}
		return ErrLicenseWritesStopped
	}
	if g := b.ingestGate.Load(); g != nil && *g != nil {
		if err := (*g)(); err != nil {
			return err
		}
	}
	return b.admitBufferedBytes(ctx, b.maxBufferedBytes, true)
}

// fenceAdmittedKey marks a context whose request passed the ingest gate (the
// fence and stream-takeover pauses) as a whole (AdmitWholeRequest).
type fenceAdmittedKey struct{}

// AdmitWholeRequest is AdmitRequest for a request written as several buffer
// calls, such as a line-protocol body of several measurements: writes under
// the returned context skip the ingest gate (the fence and stream-takeover
// pauses) too, so it is checked once for the whole request, as
// ArrowBuffer.Write checks it for a MessagePack batch. Checked per call, a
// gate that closed part-way stopped the request after its earlier
// measurements were buffered, and a client resending it duplicated them
// (#1422). A request admitted before the gate closes is not refused by it
// part-way, however long its buffer calls take (schema-change flushes,
// durable WAL syncs). Other failures can still stop it part-way.
//
// A long-running write (an import) uses AdmitRequest instead, so the gate
// still stops it part-way. With no ingest gate (a standalone node) there is
// nothing to skip, and ctx is returned as AdmitRequest returns it.
func (b *ArrowBuffer) AdmitWholeRequest(ctx context.Context, walBytes int64) (context.Context, func(), error) {
	ctx, release, err := b.AdmitRequest(ctx, walBytes)
	if err != nil {
		return ctx, release, err
	}
	if g := b.ingestGate.Load(); g == nil || *g == nil {
		return ctx, release, nil
	}
	return context.WithValue(ctx, fenceAdmittedKey{}, true), release, nil
}

func countWALDiskRefusal(ctx context.Context) {
	if counted, _ := ctx.Value(refusalCountedKey{}).(bool); !counted {
		metrics.Get().IncWALDiskPressureRejections()
	}
}

func (b *ArrowBuffer) checkIngestGate(ctx context.Context) error {
	if g := b.ingestGate.Load(); g != nil && *g != nil {
		if admitted, _ := ctx.Value(fenceAdmittedKey{}).(bool); !admitted {
			if err := (*g)(); err != nil {
				return err
			}
		}
	}
	// Order matters for the common path: no gate, then no pressure, and only
	// under pressure the context lookup.
	if g := b.walDiskGate.Load(); g != nil && (*g).Pressure() {
		if _, admitted := ctx.Value(walDiskAdmittedKey{}).(*walReservation); admitted {
			return nil
		}
		countWALDiskRefusal(ctx)
		return ErrWALDiskPressure
	}
	return nil
}

// flushOnSchemaChangeLocked is the shared helper used by both columnar
// write paths to handle schema evolution under the shard lock.
//
// Caller MUST hold shard.mu. The loop terminates when either:
//  1. The bufferSchemas entry is absent or matches newSignature (steady
//     state — single iteration).
//  2. ctx is cancelled — return ctx.Err() so the caller can abort the
//     write entirely.
//  3. schemaEvolutionMaxIters is reached — return ErrSchemaChurnExceeded
//     so the caller can reject the write with a retryable status (HTTP
//     503). The per-iteration flushes inside the loop already wrote
//     older schemas' rows to durable Parquet, so there is no data loss —
//     only the current request fails under sustained schema-rotation
//     churn.
//
// flushBufferLocked is called inside the loop; it releases-and-
// reacquires shard.mu around its I/O. On flush error the buffer
// entry is still deleted, so the next iteration sees !exists and
// terminates cleanly.
func (b *ArrowBuffer) flushOnSchemaChangeLocked(
	ctx context.Context,
	shard *bufferShard,
	bufferKey, database, measurement, newSignature string,
) error {
	for i := 0; i < schemaEvolutionMaxIters; i++ {
		// ctx-aware: a cancelled request shouldn't be starved by
		// rotating-schema racers. Caller releases lock before
		// surfacing the error.
		if err := ctx.Err(); err != nil {
			return err
		}
		existingSignature, exists := shard.bufferSchemas[bufferKey]
		if !exists || existingSignature == newSignature {
			return nil
		}
		b.logger.Debug().
			Str("buffer_key", bufferKey).
			Str("old_schema", existingSignature).
			Str("new_schema", newSignature).
			Msg("Schema evolution detected, flushing buffer")

		// The flush I/O runs on flushParent, NOT on the request context: these
		// rows belong to whoever wrote them earlier, and a client disconnecting
		// mid-flush must not abort a flush of other clients' acknowledged rows
		// (#1007). The request context still governs the loop itself via the
		// ctx.Err() check above, so a disconnect is observed between
		// iterations rather than in the middle of a write.
		flushCtx, flushCancel := b.newFlushContext()
		err := b.flushBufferLocked(flushCtx, shard, bufferKey, database, measurement)
		flushCancel()
		if err != nil {
			b.logger.Debug().Err(err). // flushBufferLocked logged it (#1377)
							Str("buffer_key", bufferKey).
							Msg("Failed to flush buffer on schema change")
			// flushBufferLocked deletes the buffer entry even on
			// error — the next iteration sees !exists and exits.
		}
	}
	// Reached the iteration cap. Surface as a typed error so callers can
	// reject the request with a retryable 503 rather than silently
	// committing a wide schema-mixed buffer to disk. The per-iteration
	// flushes inside the loop already wrote the older schemas' rows to
	// durable Parquet, so there is no data loss — only this single
	// request fails under sustained schema-rotation churn.
	b.totalSchemaChurnExceeded.Add(1)
	b.logger.Warn().
		Str("buffer_key", bufferKey).
		Int("max_iters", schemaEvolutionMaxIters).
		Msg("Schema-evolution loop hit max iterations; rejecting write with ErrSchemaChurnExceeded")
	return ErrSchemaChurnExceeded
}

// writeColumnar writes a columnar record to the buffer
func (b *ArrowBuffer) writeColumnar(ctx context.Context, database string, record *models.ColumnarRecord) error {
	return b.writeColumnarInternal(ctx, database, record, false, "")
}

// writeColumnarInternal is writeColumnarInternalWithWALCopy for a record that
// is appended to the WAL here (skipWAL false), or replayed from it with
// inheritedWALIdentity set. A write that skips the WAL for any other reason
// has no copy and must call writeColumnarInternalWithWALCopy saying so: the
// flag decides whether a failed flush reports its rows as lost (#1377), and
// inferring it from skipWAL would call them recoverable.
func (b *ArrowBuffer) writeColumnarInternal(ctx context.Context, database string, record *models.ColumnarRecord, skipWAL bool, inheritedWALIdentity string) error {
	var inheritedWALHashes []string
	if skipWAL && len(inheritedWALIdentity) == walTrackedIdentityHexLen {
		inheritedWALHashes = []string{inheritedWALIdentity}
	}
	return b.writeColumnarInternalWithWALCopy(ctx, database, record, skipWAL, inheritedWALHashes, len(inheritedWALHashes) > 0)
}

func (b *ArrowBuffer) writeColumnarInternalWithWALCopy(ctx context.Context, database string, record *models.ColumnarRecord, skipWAL bool, inheritedWALHashes []string, inheritedWALCopy bool) error {
	return b.writeColumnarRecord(ctx, database, record, skipWAL, inheritedWALHashes, inheritedWALCopy, false)
}

// writeColumnarRecord is writeColumnarInternalWithWALCopy with replay
// explicit. skipWAL alone does not mean replay: WriteColumnarDirectNoWAL also
// skips the WAL and is a live write.
func (b *ArrowBuffer) writeColumnarRecord(ctx context.Context, database string, record *models.ColumnarRecord, skipWAL bool, inheritedWALHashes []string, inheritedWALCopy, replay bool) error {
	// Every ingest path refuses these names before here (#1342, #1475); this
	// is the backstop, before any WAL work, so a path that misses the check
	// fails the write instead of storing a column nothing can read back, or
	// a database or measurement its buffer key cannot tell apart from another.
	// A replay is held to the narrower stored rule that dropUnstorableColumns
	// has already applied: a NUL-named column an older binary acknowledged is
	// written as it was.
	if err := unstorableKeyError(database, record.Measurement); err != nil {
		return err
	}
	for name := range record.Columns {
		if err := unstorableColumnError(record.Measurement, name, replay); err != nil {
			return err
		}
	}
	// #440: a replayed entry was accepted when it was written; only a live
	// write is refused for changing a column between string and binary.
	if !skipWAL {
		if err := checkColumnsTextBinary(b.knownTextBinary(database, record.Measurement), record.Measurement, record.Columns); err != nil {
			return err
		}
		if err := checkColumnsTemporal(b.ColumnTypes(database, record.Measurement), record.Measurement, record.Columns); err != nil {
			return err
		}
	}
	// Create buffer key: database/measurement
	// OPTIMIZATION: String concatenation is faster than fmt.Sprintf (no reflection)
	// Unambiguous: neither name has a "/" (#1475 backstop above).
	bufferKey := database + "/" + record.Measurement

	// Convert []interface{} columns to typed arrays (optimized with zero-copy
	// fast paths). Before the WAL append, not after it: a value the
	// conversion refuses (a column of mixed types) refuses the write, and an
	// entry appended first would be replayed at the next start (#1438).
	// A replayed entry (skipWAL; WriteColumnarDirectNoWAL also passes it but
	// has no production caller) was accepted where it was written: a NaN or
	// an infinity in a declared decimal column is stored as NULL instead of
	// failing the entry and the rows after it (#2013); a live write is
	// refused for it. Any other value the column cannot hold still fails the
	// entry, as before.
	var typedColumns *TypedColumnBatch
	var numRecords int
	var err error
	if skipWAL {
		var nulled map[string]int
		typedColumns, numRecords, nulled, err = b.convertColumnsToTypedReplay(record.Measurement, record.Columns)
		if err == nil && len(nulled) > 0 {
			b.logReplayDecimalNulls(database, record.Measurement, nulled)
		}
	} else {
		typedColumns, numRecords, err = b.convertColumnsToTyped(record.Measurement, record.Columns)
	}
	if err != nil {
		return fmt.Errorf("%w: measurement %q: %v", ErrUnstorableColumnValue, record.Measurement, err)
	}
	// #1509, after every other content refusal so a write refused for its
	// columns or values does not claim the spelling (it creates the
	// directories). A replayed entry (skipWAL) was accepted where it was
	// written; only a live write is refused for its spelling.
	if !skipWAL {
		if err := b.nameSpellingRefusal(database, record.Measurement); err != nil {
			return err
		}
	}
	if len(record.RawPayload) > 0 {
		typedColumns.estimatedBytes = int64(len(record.RawPayload))
	} else {
		typedColumns.estimatedBytes = estimateTypedColumnBatchBytes(typedColumns)
	}

	// WAL: Write to WAL before buffering (if enabled)
	// Skip WAL during recovery to avoid re-writing recovered data
	walHashes := append([]string(nil), inheritedWALHashes...)
	hasWALCopy := inheritedWALCopy
	// A replayed entry writes nothing to the WAL — the copy being replayed is
	// already on disk — but it DOES carry that copy's identity, so the flush
	// that eventually persists it checkpoints the original entry and no later
	// recovery pass replays it again. Only a 32-hex tracked identity is
	// inherited: an untracked entry's identity is a 64-hex CONTENT hash, and
	// two legitimately identical payloads share it, so checkpointing one would
	// make recovery skip the other (#998 moved off content hashes for exactly
	// this reason). Untracked entries keep replaying as before.
	//
	// A coverage-enabled writer (#1207) only PREPARES the WAL entry here; it
	// is committed under the shard lock with the batch's coverage id, so a
	// write refused before the commit leaves nothing in the WAL.
	cs := b.coverage.Load()
	covered := cs != nil && !skipWAL && b.wal != nil && len(bufferKey) <= wal.MaxCoverageKeyLen
	var prep *wal.PreparedAppend
	// An uncovered queued write prepares its entry too (#1438): committed
	// under the shard lock, abandoned by a refusal before that.
	var trackedPrep *wal.PreparedAppend
	defer func() { trackedPrep.Abandon() }()
	var replayCov []CoveragePiece
	if cs != nil && skipWAL && len(inheritedWALHashes) == 1 {
		if piece, ok := replayPiece(ctx, bufferKey, inheritedWALHashes[0]); ok {
			replayCov = []CoveragePiece{piece}
		}
	}
	if covered {
		payload := record.RawPayload
		var err error
		if len(payload) == 0 {
			if walRecords := b.columnarToWALRecords(database, record); len(walRecords) > 0 {
				payload, err = msgpack.Marshal(walRecords)
			}
		}
		if err == nil && len(payload) > 0 {
			prep, err = cs.wal.PrepareCovered(database, bufferKey, payload)
			consumeWALReservation(ctx, len(payload))
		}
		if err != nil {
			b.recordWALError(err, func(ev *zerolog.Event) {
				ev.Str("database", database).
					Str("measurement", record.Measurement).
					Int("payload_size", len(payload))
			})
		}
		defer prep.Abandon()
	} else if b.wal != nil && !skipWAL {
		// ZERO-COPY PATH: Use raw msgpack bytes if available (avoids re-serialization)
		if len(record.RawPayload) > 0 {
			var err error
			trackedPrep, walHashes, hasWALCopy, err = b.appendUncoveredWAL(database, record.RawPayload)
			consumeWALReservation(ctx, len(record.RawPayload))
			if err != nil {
				// wal.ack_mode = "durable": the entry is not on disk (or never
				// reached the WAL), so this write is refused (retryable) before
				// it is buffered.
				if errors.Is(err, wal.ErrNotDurable) || b.walDurableAck() {
					return walNotDurable(ctx, err)
				}
				// Don't fail the write — WAL is for durability, not
				// correctness. recordWALError differentiates backpressure
				// drops (sampled Warn) from real I/O failures (unsampled
				// Error) so operators can alert on the right signal.
				b.recordWALError(err, func(ev *zerolog.Event) {
					ev.Str("database", database).
						Str("measurement", record.Measurement).
						Int("payload_size", len(record.RawPayload))
				})
			}
		} else {
			// FALLBACK: Convert columnar to row format for WAL storage
			// This path is used for LineProtocol or when raw bytes aren't available.
			walRecords := b.columnarToWALRecords(database, record)
			if len(walRecords) > 0 {
				// Row-format entries need the database envelope too. AppendTracked
				// historically wrote the raw row payload, so replication parsed
				// those entries with the receiver's "default" database (#889).
				rowPayload, marshalErr := msgpack.Marshal(walRecords)
				var err error
				if marshalErr != nil {
					err = marshalErr
				} else {
					trackedPrep, walHashes, hasWALCopy, err = b.appendUncoveredWAL(database, rowPayload)
				}
				consumeWALReservation(ctx, len(rowPayload))
				if err != nil {
					// wal.ack_mode = "durable": the entry is not on disk (or never
					// reached the WAL), so this write is refused (retryable) before
					// it is buffered.
					if errors.Is(err, wal.ErrNotDurable) || b.walDurableAck() {
						return walNotDurable(ctx, err)
					}
					b.recordWALError(err, func(ev *zerolog.Event) {
						ev.Str("database", database).
							Str("measurement", record.Measurement).
							Int("records", len(walRecords))
					})
				}
			}
		}
	}

	// From here to the line that puts this batch into shard.buffers, every
	// return abandons a write whose WAL append has already happened. One
	// deferred release covers all of them — including returns added later,
	// which is the point: releasing at each error site is a contract the next
	// edit silently breaks, and a single leaked identity pins the WAL purge
	// floor for the life of the process. PurgeFlushed stops at the first
	// retained file rather than skipping it, so nothing after that file is
	// reclaimed either and the WAL grows until the disk fills (#676).
	//
	// Retracted by checkpoint, not only released (#1438): the entry is in the
	// WAL while the write is refused, so without one a crash before the next
	// purge replays a write the client was told failed. The checkpoint also
	// releases the floor; if it cannot be written the release still happens.
	// Only a write that appended before the lock gets here with walHashes: a
	// queued uncovered or covered one prepared its entry and Abandons it.
	//
	// Only for identities this write MINTED. On the replay path walHashes is
	// the identity inherited from the entry being replayed (#1048), and that
	// identity belongs to a WAL file whose keep-or-delete decision is
	// recovery's — releasing it would drop the floor below a sequence that is
	// still legitimately unflushed, and the periodic flush-failure recovery
	// replays THIS process's own files, so the instance prefix matches and the
	// release really lands.
	bufferCommitted := skipWAL
	defer func() {
		if !bufferCommitted && len(walHashes) > 0 {
			b.retractRefusedWAL(walHashes)
		}
	}()

	// Propagate tag column names for Parquet metadata (enables auto-dedup in compaction)
	typedColumns.TagColumns = record.TagColumns
	// Propagate the continuous-query dedup marker (CQ output only — see ColumnarRecord.DedupTime)
	typedColumns.DedupTime = record.DedupTime
	typedColumns.WALHashes = walHashes
	typedColumns.hasWALCopy = hasWALCopy

	// Column signature for schema evolution detection (pre-computed in convertColumnsToTyped)
	newSignature := typedColumns.Signature
	if newSignature == "" && len(typedColumns.Data) > 0 {
		newSignature = getColumnSignature(typedColumns.Data)
	}

	// OPTIMIZATION: Get shard for this buffer key (lock sharding)
	shard := b.getShard(bufferKey)

	// OPTIMIZATION: Extract-then-flush pattern
	// Hold lock ONLY to extract records, flush outside lock
	var shouldFlush, flushDeferred bool

	// Looked up before the lock: a context chain walk (#1888). A visible
	// write's future-stamped rows are scanned here too, not under the lock
	// (#1759).
	outcome := flushOutcomeFrom(ctx)
	minFuture := visibleMinFuture(outcome, typedColumns)

	shard.mu.Lock()

	// Schema evolution detection: flush buffer if columns changed.
	// The loop guards against the I/O window inside flushBufferLocked
	// where a concurrent writer can install a third schema; see
	// flushOnSchemaChangeLocked for the full rationale.
	if err := b.flushOnSchemaChangeLocked(ctx, shard, bufferKey, database, record.Measurement, newSignature); err != nil {
		shard.mu.Unlock()
		return err
	}

	// Initialize buffer and record count if needed
	// Checked BEFORE the initialisation below, not after it. The old position
	// left bufferStartTimes, bufferRecordCounts and bufferSchemas entries behind
	// for a refused write, with no matching shard.buffers entry — a phantom the
	// age sweep and the next-deadline computation both walk over.
	// Refuse once Close() has swept THIS shard: anything appended after the
	// sweep is never flushed and is not counted by CloseFlushedCleanly, so the
	// shutdown WAL purge would delete its only other copy (#1007).
	//
	// The check belongs here, after flushOnSchemaChangeLocked and immediately
	// before the append with no unlock in between. A check right after
	// shard.mu.Lock() would be bypassed: flushBufferLocked releases and
	// re-acquires the lock around its I/O, so a writer could pass the check,
	// the schema flush could unlock, Close() could sweep this shard, and the
	// writer would then append into it.
	//
	// It is per-shard rather than the global b.closing flag on purpose; see
	// bufferShard.swept for why refusing on the global flag loses replicated
	// rows that have no WAL copy of their own.
	//
	// A write that appended its WAL entry before this lock (durable
	// acknowledgement, or a WAL that cannot prepare) retracts it by checkpoint
	// (#1438), so the refusal is true: nothing of it is stored or replayed. If
	// the retraction fails the record is WAL-only, as before: counted, so
	// CloseFlushedCleanly stays false, the shutdown purge is skipped and the
	// next start replays it.
	//
	// A covered write (#1207), or an uncovered queued one (#1438), only
	// prepared its WAL entry: the deferred Abandon discards it, so there is
	// nothing WAL-only to count. A replay (skipWAL) still is.
	if shard.swept {
		shard.mu.Unlock()
		retracted := false
		if !skipWAL && len(walHashes) > 0 {
			retracted = b.retractRefusedWAL(walHashes)
			walHashes = nil // handled: the deferred release must not run again
		}
		if !covered && trackedPrep == nil && !retracted {
			b.walOnlyRecords.Add(int64(numRecords))
			// Refused, not acknowledged: nothing is lost, but only a write
			// with a WAL copy is "preserved" (#1377).
			if hasWALCopy {
				metrics.Get().IncWALRecordsPreserved(int64(numRecords))
			}
		}
		return ErrBufferClosing
	}

	if _, exists := shard.buffers[bufferKey]; !exists {
		shard.bufferStartTimes[bufferKey] = time.Now().UTC()
		shard.bufferRecordCounts[bufferKey] = 0
		shard.bufferSchemas[bufferKey] = newSignature // Store schema for evolution detection
		// Tell periodicFlush to recompute its wakeup time for this new buffer.
		select {
		case b.newBufferCh <- struct{}{}:
		default:
		}
	}

	// Mint the coverage id and commit the prepared WAL entry with it (#1207).
	// Here, immediately before the append and under the same lock
	// acquisition, so a key's batches enter the buffer in cseq order.
	walErr := b.commitCoverageLocked(cs, covered, prep, shard, bufferKey, typedColumns, replayCov)
	// An uncovered queued write's prepared entry, at the same point: after
	// every check that can refuse the write, under the lock (#1438).
	if trackedPrep != nil {
		walErr = commitTrackedLocked(trackedPrep, typedColumns)
	}
	// An import's batch carries its outcome (#1888): the LP import writes
	// here when decimal columns are configured. A visible write's batch is
	// marked (#1759).
	countOutcome(outcome, typedColumns, numRecords, minFuture)
	// A visible write also records the key, for forcing its flush (#1759).
	noteVisibleKey(outcome, bufferKey)

	// Add typed columns to buffer (already converted via zero-copy fast paths)
	shard.buffers[bufferKey] = append(shard.buffers[bufferKey], typedColumns)
	// The buffer owns these records now, so the deferred release must not fire.
	b.bufferBytesBuffered.Add(typedColumns.estimatedBytes)
	bufferCommitted = true

	// CRITICAL FIX: Track count incrementally instead of O(n) loop
	shard.bufferRecordCounts[bufferKey] += numRecords
	totalBuffered := shard.bufferRecordCounts[bufferKey]

	// Check if buffer needs flush (size-based)
	if totalBuffered >= b.config.MaxBufferSize {
		shouldFlush, flushDeferred = b.enqueueOrDeferLocked(shard, bufferKey, database, record.Measurement, totalBuffered)
	}

	// Release lock IMMEDIATELY (lock held for <1ms)
	shard.mu.Unlock()
	b.checkBufferMemoryPressure(b.bufferBytesBuffered.Load())

	if walErr != nil {
		b.recordWALError(walErr, func(ev *zerolog.Event) {
			ev.Str("buffer_key", bufferKey).Int("records", numRecords)
		})
	}

	// Logging and metrics outside the lock: the send itself is non-blocking, but
	// there is no reason to hold a shard lock across zerolog formatting.
	if shouldFlush {
		metrics.Get().SetBufferQueueDepth(b.queueDepth.Load())
		b.logger.Info().
			Str("buffer_key", bufferKey).
			Int("total_records", totalBuffered).
			Int64("queue_depth", b.queueDepth.Load()).
			Msg("Buffer size exceeded, queued flush to worker pool")
	}
	if flushDeferred {
		b.logFlushDeferred(bufferKey, totalBuffered)
	}

	// OPTIMIZATION: Update metrics with atomic operations (lock-free!)
	b.totalRecordsBuffered.Add(int64(numRecords))

	b.logger.Debug().
		Str("buffer_key", bufferKey).
		Int("num_records", numRecords).
		Int("total_buffered", totalBuffered).
		Bool("flushing", shouldFlush).
		Msg("Added columnar data to buffer")

	// Return immediately (don't wait for flush to complete!)
	return nil
}

// writeTypedColumnarInternal writes a pre-typed column batch to the buffer.
// Mirrors writeColumnarInternal but skips convertColumnsToTyped since the batch
// is already typed ([]int64, []float64, []string). Used by format-specific parsers
// that know column types at compile time.
func (b *ArrowBuffer) writeTypedColumnarInternal(ctx context.Context, database, measurement string, typedColumns *TypedColumnBatch, numRecords int, skipWAL bool) error {
	return b.writeTypedColumnarRaw(ctx, database, measurement, typedColumns, numRecords, nil, skipWAL)
}

// writeTypedColumnarRaw is writeTypedColumnarInternal with an optional raw
// msgpack payload for the zero-copy WAL path. When rawPayload is non-empty
// the WAL stores the original client bytes (AppendRawWithMeta, same as
// writeColumnarInternal's fast path); otherwise the typed batch is
// encoded as row entries (encodeTypedWALRows), NULL cells left out.
// The typed msgpack decode path always supplies rawPayload.
func (b *ArrowBuffer) writeTypedColumnarRaw(ctx context.Context, database, measurement string, typedColumns *TypedColumnBatch, numRecords int, rawPayload []byte, skipWAL bool) error {
	// The #1342 and #1475 backstops; see writeColumnarInternalWithWALCopy.
	if err := unstorableKeyError(database, measurement); err != nil {
		return err
	}
	for name := range typedColumns.Data {
		if err := unstorableColumnError(measurement, name, false); err != nil { // typed writes are always live
			return err
		}
	}
	if !skipWAL {
		if err := checkTypedTextBinary(b.knownTextBinary(database, measurement), measurement, typedColumns); err != nil {
			return err
		}
		if err := checkTypedTemporal(b.ColumnTypes(database, measurement), measurement, typedColumns); err != nil {
			return err
		}
		// #1509, last of the content refusals; see writeColumnarInternalWithWALCopy.
		if err := b.nameSpellingRefusal(database, measurement); err != nil {
			return err
		}
	}
	// Unambiguous: neither name has a "/" (#1475 backstop above).
	bufferKey := database + "/" + measurement
	if len(rawPayload) > 0 {
		// The payload's size, but at least 8 bytes a cell: a NULL is one
		// byte of msgpack and a full cell in memory (Telegraf's columns are
		// mostly NULLs).
		typedColumns.estimatedBytes = max(int64(len(rawPayload)), int64(numRecords)*int64(len(typedColumns.Data))*8)
	} else if typedColumns.estimatedBytes <= 0 {
		typedColumns.estimatedBytes = estimateTypedColumnBatchBytes(typedColumns)
	}
	var walHashes []string
	hasWALCopy := false

	// Coverage-enabled writers prepare and commit under the shard lock; see
	// writeColumnarInternalWithWALHashes (#1207). This path has no replay
	// caller, so it never inherits coverage.
	cs := b.coverage.Load()
	covered := cs != nil && !skipWAL && b.wal != nil && len(bufferKey) <= wal.MaxCoverageKeyLen
	var prep *wal.PreparedAppend
	// An uncovered queued write prepares its entry too (#1438): committed
	// under the shard lock, abandoned by a refusal before that.
	var trackedPrep *wal.PreparedAppend
	defer func() { trackedPrep.Abandon() }()
	var replayCov []CoveragePiece
	if covered {
		payload := rawPayload
		var err error
		if len(payload) == 0 {
			payload, err = encodeTypedWALRows(database, measurement, typedColumns, numRecords, b.getDecimalColumns(measurement))
		}
		if err == nil && len(payload) > 0 {
			prep, err = cs.wal.PrepareCovered(database, bufferKey, payload)
			consumeWALReservation(ctx, len(payload))
		}
		if err != nil {
			b.recordWALError(err, func(ev *zerolog.Event) {
				ev.Str("database", database).
					Str("measurement", measurement).
					Int("payload_size", len(payload))
			})
		}
		defer prep.Abandon()
	} else if b.wal != nil && !skipWAL {
		if len(rawPayload) > 0 {
			var err error
			trackedPrep, walHashes, hasWALCopy, err = b.appendUncoveredWAL(database, rawPayload)
			consumeWALReservation(ctx, len(rawPayload))
			if err != nil {
				// wal.ack_mode = "durable": the entry is not on disk (or never
				// reached the WAL), so this write is refused (retryable) before
				// it is buffered.
				if errors.Is(err, wal.ErrNotDurable) || b.walDurableAck() {
					return walNotDurable(ctx, err)
				}
				b.recordWALError(err, func(ev *zerolog.Event) {
					ev.Str("database", database).
						Str("measurement", measurement).
						Int("payload_size", len(rawPayload))
				})
			}
		} else {
			rowPayload, marshalErr := encodeTypedWALRows(database, measurement, typedColumns, numRecords, b.getDecimalColumns(measurement))
			if len(rowPayload) > 0 || marshalErr != nil {
				// With the database envelope, as the columnar path writes its
				// row entries (#889), and charged to the request's WAL
				// reservation as appended (#676): uncharged, a long import held
				// its whole reservation while its WAL bytes also landed on the
				// volume, so the disk gate counted them twice.
				var err error
				if marshalErr != nil {
					err = marshalErr
				} else {
					trackedPrep, walHashes, hasWALCopy, err = b.appendUncoveredWAL(database, rowPayload)
				}
				consumeWALReservation(ctx, len(rowPayload))
				if err != nil {
					// wal.ack_mode = "durable": the entry is not on disk (or never
					// reached the WAL), so this write is refused (retryable) before
					// it is buffered.
					if errors.Is(err, wal.ErrNotDurable) || b.walDurableAck() {
						return walNotDurable(ctx, err)
					}
					b.recordWALError(err, func(ev *zerolog.Event) {
						ev.Str("database", database).
							Str("measurement", measurement).
							Int("records", numRecords)
					})
				}
			}
		}
	}
	typedColumns.WALHashes = walHashes
	typedColumns.hasWALCopy = hasWALCopy
	// From here to the line that puts this batch into shard.buffers, every
	// return abandons a write whose WAL append has already happened. One
	// deferred release covers all of them — including returns added later,
	// which is the point: releasing at each error site is a contract the next
	// edit silently breaks, and a single leaked identity pins the WAL purge
	// floor for the life of the process. PurgeFlushed stops at the first
	// retained file rather than skipping it, so nothing after that file is
	// reclaimed either and the WAL grows until the disk fills (#676).
	//
	// Retracted by checkpoint, not only released (#1438): the entry is in the
	// WAL while the write is refused, so without one a crash before the next
	// purge replays a write the client was told failed. The checkpoint also
	// releases the floor; if it cannot be written the release still happens.
	// Only a write that appended before the lock gets here with walHashes: a
	// queued uncovered or covered one prepared its entry and Abandons it.
	//
	// Only for identities this write MINTED. On the replay path walHashes is
	// the identity inherited from the entry being replayed (#1048), and that
	// identity belongs to a WAL file whose keep-or-delete decision is
	// recovery's — releasing it would drop the floor below a sequence that is
	// still legitimately unflushed, and the periodic flush-failure recovery
	// replays THIS process's own files, so the instance prefix matches and the
	// release really lands.
	bufferCommitted := skipWAL
	defer func() {
		if !bufferCommitted && len(walHashes) > 0 {
			b.retractRefusedWAL(walHashes)
		}
	}()

	// Column signature for schema evolution detection (pre-computed in convertColumnsToTyped)
	newSignature := typedColumns.Signature
	if newSignature == "" && len(typedColumns.Data) > 0 {
		newSignature = getColumnSignature(typedColumns.Data)
	}

	// Get shard for this buffer key (lock sharding)
	shard := b.getShard(bufferKey)

	var shouldFlush, flushDeferred bool

	// Looked up before the lock: a context chain walk (#1888). A visible
	// write's future-stamped rows are scanned here too, not under the lock
	// (#1759).
	outcome := flushOutcomeFrom(ctx)
	minFuture := visibleMinFuture(outcome, typedColumns)

	shard.mu.Lock()

	// Schema evolution detection: see flushOnSchemaChangeLocked.
	if err := b.flushOnSchemaChangeLocked(ctx, shard, bufferKey, database, measurement, newSignature); err != nil {
		shard.mu.Unlock()
		return err
	}

	// Initialize buffer and record count if needed
	// Checked BEFORE the initialisation below, not after it. The old position
	// left bufferStartTimes, bufferRecordCounts and bufferSchemas entries behind
	// for a refused write, with no matching shard.buffers entry — a phantom the
	// age sweep and the next-deadline computation both walk over.
	// Refuse once Close() has swept THIS shard: anything appended after the
	// sweep is never flushed and is not counted by CloseFlushedCleanly, so the
	// shutdown WAL purge would delete its only other copy (#1007).
	//
	// The check belongs here, after flushOnSchemaChangeLocked and immediately
	// before the append with no unlock in between. A check right after
	// shard.mu.Lock() would be bypassed: flushBufferLocked releases and
	// re-acquires the lock around its I/O, so a writer could pass the check,
	// the schema flush could unlock, Close() could sweep this shard, and the
	// writer would then append into it.
	//
	// It is per-shard rather than the global b.closing flag on purpose; see
	// bufferShard.swept for why refusing on the global flag loses replicated
	// rows that have no WAL copy of their own.
	//
	// A write that appended its WAL entry before this lock (durable
	// acknowledgement, or a WAL that cannot prepare) retracts it by checkpoint
	// (#1438), so the refusal is true: nothing of it is stored or replayed. If
	// the retraction fails the record is WAL-only, as before: counted, so
	// CloseFlushedCleanly stays false, the shutdown purge is skipped and the
	// next start replays it.
	//
	// A covered write (#1207), or an uncovered queued one (#1438), only
	// prepared its WAL entry: the deferred Abandon discards it, so there is
	// nothing WAL-only to count. A replay (skipWAL) still is.
	if shard.swept {
		shard.mu.Unlock()
		retracted := false
		if !skipWAL && len(walHashes) > 0 {
			retracted = b.retractRefusedWAL(walHashes)
			walHashes = nil // handled: the deferred release must not run again
		}
		if !covered && trackedPrep == nil && !retracted {
			b.walOnlyRecords.Add(int64(numRecords))
			// Refused, not acknowledged: nothing is lost, but only a write
			// with a WAL copy is "preserved" (#1377).
			if hasWALCopy {
				metrics.Get().IncWALRecordsPreserved(int64(numRecords))
			}
		}
		return ErrBufferClosing
	}

	if _, exists := shard.buffers[bufferKey]; !exists {
		shard.bufferStartTimes[bufferKey] = time.Now().UTC()
		shard.bufferRecordCounts[bufferKey] = 0
		shard.bufferSchemas[bufferKey] = newSignature
		// Tell periodicFlush to recompute its wakeup time for this new buffer.
		select {
		case b.newBufferCh <- struct{}{}:
		default:
		}
	}

	// Mint and commit; see writeColumnarInternalWithWALHashes.
	walErr := b.commitCoverageLocked(cs, covered, prep, shard, bufferKey, typedColumns, replayCov)
	// An uncovered queued write's prepared entry, at the same point: after
	// every check that can refuse the write, under the lock (#1438).
	if trackedPrep != nil {
		walErr = commitTrackedLocked(trackedPrep, typedColumns)
	}
	// An import's batch carries its outcome (#1888), counted after the
	// commit, which can still clear hasWALCopy. A visible write's batch is
	// marked (#1759).
	countOutcome(outcome, typedColumns, numRecords, minFuture)
	// A visible write also records the key, for forcing its flush (#1759).
	noteVisibleKey(outcome, bufferKey)

	// Add typed columns to buffer directly (no conversion needed)
	shard.buffers[bufferKey] = append(shard.buffers[bufferKey], typedColumns)
	b.bufferBytesBuffered.Add(typedColumns.estimatedBytes)
	// The buffer owns these records now, so the deferred release must not fire.
	bufferCommitted = true

	shard.bufferRecordCounts[bufferKey] += numRecords
	totalBuffered := shard.bufferRecordCounts[bufferKey]

	// Check if buffer needs flush (size-based)
	if totalBuffered >= b.config.MaxBufferSize {
		shouldFlush, flushDeferred = b.enqueueOrDeferLocked(shard, bufferKey, database, measurement, totalBuffered)
	}

	shard.mu.Unlock()
	b.checkBufferMemoryPressure(b.bufferBytesBuffered.Load())

	if walErr != nil {
		b.recordWALError(walErr, func(ev *zerolog.Event) {
			ev.Str("buffer_key", bufferKey).Int("records", numRecords)
		})
	}

	if shouldFlush {
		metrics.Get().SetBufferQueueDepth(b.queueDepth.Load())
		b.logger.Info().
			Str("buffer_key", bufferKey).
			Int("total_records", totalBuffered).
			Int64("queue_depth", b.queueDepth.Load()).
			Msg("Buffer size exceeded, queued flush to worker pool")
	}
	if flushDeferred {
		b.logFlushDeferred(bufferKey, totalBuffered)
	}

	b.totalRecordsBuffered.Add(int64(numRecords))

	b.logger.Debug().
		Str("buffer_key", bufferKey).
		Int("num_records", numRecords).
		Int("total_buffered", totalBuffered).
		Bool("flushing", shouldFlush).
		Msg("Added typed columnar data to buffer")

	return nil
}

// allNil reports whether every value of a column is nil.
//
// NULL cells in a row-form WAL entry: in a column with any value in the
// entry a NULL cell is left out of its row, and replay rebuilds it as NULL
// (WALRowsToColumns); a recovery batch holding none of the column's values
// then has no such column, rather than an all-NULL string column next to
// files where the column is a number (read_parquet union_by_name would type
// it VARCHAR). In a columnar entry (line protocol, msgpack) a column NULL in
// every row is written as explicit nils, so replay writes the all-NULL
// column the live write wrote (#337). A typed entry (imports) leaves it out
// too: its live write kept the column's type, which the row form cannot
// carry, and an all-NULL replay would come back as a string column. The time
// column is never NULL.
func allNil(col []interface{}) bool {
	for _, v := range col {
		if v != nil {
			return false
		}
	}
	return len(col) > 0
}

// encodeTypedWALRows encodes a TypedColumnBatch as a WAL row entry: the
// msgpack array of row maps msgpack.Marshal makes of one map per row (each
// column's cell, then "_database" and "_measurement"), written straight from
// the typed columns with no per-row maps or boxed cells. This is the WAL
// fallback for typed batches without raw msgpack bytes: line-protocol writes
// and the CSV, Parquet, line-protocol and TLE imports. A NULL cell (Validity)
// is left out of its row, even in a column NULL in every row (see allNil).
// A column named like a target key is left out: the target keys win.
func encodeTypedWALRows(database, measurement string, batch *TypedColumnBatch, numRecords int, decimalCols map[string]config.DecimalSpec) ([]byte, error) {
	if numRecords == 0 {
		return nil, nil
	}
	type walCol struct {
		name  string
		data  interface{}
		valid []bool // nil: no NULLs
		scale int32
	}
	cols := make([]walCol, 0, len(batch.Data))
	for name, data := range batch.Data {
		if name == "_database" || name == "_measurement" {
			continue
		}
		c := walCol{name: name, data: data}
		// The time column is never NULL.
		if valid := batch.Validity[name]; name != "time" && len(valid) > 0 {
			c.valid = valid
		}
		if spec, ok := decimalCols[name]; ok {
			c.scale = spec.Scale
		}
		cols = append(cols, c)
	}
	sort.Slice(cols, func(i, j int) bool { return cols[i].name < cols[j].name })
	present := func(c *walCol, i int) bool {
		if i < len(c.valid) && !c.valid[i] {
			return false
		}
		switch arr := c.data.(type) {
		case []int64:
			return i < len(arr)
		case []float64:
			return i < len(arr)
		case []string:
			return i < len(arr)
		case []bool:
			return i < len(arr)
		case []decimal128.Num:
			return i < len(arr)
		case [][]byte:
			return i < len(arr)
		}
		return false
	}

	var buf bytes.Buffer
	enc := msgpack.NewEncoder(&buf)
	if err := enc.EncodeArrayLen(numRecords); err != nil {
		return nil, err
	}
	for i := 0; i < numRecords; i++ {
		n := 2
		for k := range cols {
			if present(&cols[k], i) {
				n++
			}
		}
		if err := enc.EncodeMapLen(n); err != nil {
			return nil, err
		}
		for k := range cols {
			c := &cols[k]
			if !present(c, i) {
				continue
			}
			if err := enc.EncodeString(c.name); err != nil {
				return nil, err
			}
			var err error
			switch arr := c.data.(type) {
			case []int64:
				err = enc.EncodeInt64(arr[i])
			case []float64:
				err = enc.EncodeFloat64(arr[i])
			case []string:
				err = enc.EncodeString(arr[i])
			case []bool:
				err = enc.EncodeBool(arr[i])
			case [][]byte:
				// msgpack bin, which recovery decodes back to []byte. A
				// present value is never NULL: EncodeBytes(nil) would write
				// nil, so an empty value is written as a zero-length bin.
				if arr[i] == nil {
					err = enc.EncodeBytesLen(0)
				} else {
					err = enc.EncodeBytes(arr[i])
				}
			case []decimal128.Num:
				// WAL stores decimals as float64 (lossy but WAL is recovery-only)
				f, _ := arr[i].ToBigFloat(c.scale).Float64()
				err = enc.EncodeFloat64(f)
			}
			if err != nil {
				return nil, err
			}
		}
		if err := enc.EncodeString("_database"); err != nil {
			return nil, err
		}
		if err := enc.EncodeString(database); err != nil {
			return nil, err
		}
		if err := enc.EncodeString("_measurement"); err != nil {
			return nil, err
		}
		if err := enc.EncodeString(measurement); err != nil {
			return nil, err
		}
	}
	return buf.Bytes(), nil
}

// convertColumnsToTyped converts []interface{} columns to typed arrays with null tracking.
// Returns a TypedColumnBatch where Validity maps track which values are null (false=null).
// Columns with no nil values have no entry in Validity (all valid).
// ZERO-COPY OPTIMIZATION: Try bulk type assertion first before element-by-element conversion
func (b *ArrowBuffer) convertColumnsToTyped(measurement string, columns map[string][]interface{}) (*TypedColumnBatch, int, error) {
	batch, n, _, err := b.convertColumnsToTypedMode(measurement, columns, false)
	return batch, n, err
}

// convertColumnsToTypedReplay is convertColumnsToTyped for a replayed entry
// (WAL recovery, a claimed or republished stream record): a NaN or an infinity in a column ingest.decimal_columns
// declares is stored as NULL instead of failing the entry, and nulled maps
// each such column to the number of values nulled. Such a value is one no
// DECIMAL can hold: a NaN a release before #2013 accepted, or a string
// infinity v26.09.x appended to the WAL before converting, must not stop the
// replay of the rows after it (#2013). Unlike the #440/#1509 replay
// exemptions, which keep the data, this changes it; like the #1342 replay
// column drop, it is logged at Error. Every other refusal (a value the spec
// cannot hold, a non-numeric string, a spec added after the entry was
// written) fails the entry as before, so its bytes stay in the WAL for a
// retry or the .wal.failed quarantine; a stream record that fails stays
// unreplayable: left to its origin by a claimant (claimant.go), its rows
// parked by a republish (republish.go). A stream record holding a
// NaN, which main converted and published as a meaningless decimal, is
// published with NULL; its log line, like the #1342 one beside it, counts
// every row of the record, before Keep.
func (b *ArrowBuffer) convertColumnsToTypedReplay(measurement string, columns map[string][]interface{}) (*TypedColumnBatch, int, map[string]int, error) {
	return b.convertColumnsToTypedMode(measurement, columns, true)
}

func (b *ArrowBuffer) convertColumnsToTypedMode(measurement string, columns map[string][]interface{}, replay bool) (*TypedColumnBatch, int, map[string]int, error) {
	var nulled map[string]int
	typed := make(map[string]interface{})
	validity := make(map[string][]bool)
	var numRecords int

	// Look up decimal column config for this measurement (nil if none configured)
	decimalCols := b.getDecimalColumns(measurement)

	for name, col := range columns {
		if len(col) == 0 {
			continue
		}

		// Set record count from first column
		if numRecords == 0 {
			numRecords = len(col)
		}

		// Check if this column is declared as decimal — override normal type inference
		if decimalCols != nil {
			if spec, isDecimal := decimalCols[name]; isDecimal {
				arr, valid, n, err := convertToDecimal128Slice(col, spec.Precision, spec.Scale, replay)
				if err != nil {
					return nil, 0, nil, fmt.Errorf("decimal conversion error in column '%s': %w", name, err)
				}
				if n > 0 {
					if nulled == nil {
						nulled = make(map[string]int)
					}
					nulled[name] = n
				}
				typed[name] = arr
				if valid != nil {
					validity[name] = valid
				}
				continue
			}
		}

		// Infer type from first non-nil value
		firstVal := firstNonNil(col)
		if firstVal == nil {
			// Every value is nil, so there is nothing to infer a type from.
			// Dropping the column would make it vanish from this batch's
			// parquet file; a column that is all-nil in every batch would then
			// never exist at all, and querying it fails to bind instead of
			// returning NULLs (#337).
			//
			// Emit it as an all-null string column instead. The value is
			// correct either way — every entry is NULL — and string is the
			// safe placeholder: a later batch carrying real values writes its
			// own inferred type, and readers union across files by name
			// (read_parquet union_by_name=true), so the type only has to be
			// consistent within a file, not across them.
			//
			// Time is exempt: a partition whose time column is VARCHAR cannot be
			// compacted (TIMESTAMP != VARCHAR bind failure), so an all-nil time
			// is rejected here rather than written as a string. The msgpack path
			// already rejects it upstream in normalizeTimestamps, but this
			// function is the chokepoint every typed write passes through, so
			// the guard belongs here too.
			if name == "time" {
				return nil, 0, nil, fmt.Errorf("time column contains only null values in measurement '%s' (writer must send an integer/float timestamp)", measurement)
			}

			arr := make([]string, len(col))
			valid := make([]bool, len(col)) // all false — every entry is NULL
			typed[name] = arr
			validity[name] = valid
			continue
		}

		// The "time" column is always int64 microseconds → Arrow Timestamp.
		// Force it here so a client that sends time as a string (or float) can
		// never produce a VARCHAR/DOUBLE time parquet file, which would make a
		// partition un-compactable (TIMESTAMP != VARCHAR bind failure). The
		// msgpack columnar path already normalizes time via normalizeTimestamps,
		// but this is the single chokepoint every typed write passes through, so
		// enforce it here regardless of source. No extra pass: it replaces the
		// generic type switch for this one column. Reject (not coerce) a
		// non-numeric time so the bad writer is surfaced loudly at ingest.
		if name == "time" {
			if _, ok := firstVal.(string); ok {
				return nil, 0, nil, fmt.Errorf("time column must be numeric epoch, got string in measurement '%s' (writer must send an integer/float timestamp, not a string)", measurement)
			}
			arr := make([]int64, len(col))
			for i, v := range col {
				// Fast path: time is overwhelmingly int64 in production, so a
				// direct assertion avoids toInt64's call + multi-case type
				// switch on the hot path. Fall back to toInt64 for other
				// numeric kinds (float64, uints from some msgpack decoders).
				if ts, ok := v.(int64); ok {
					arr[i] = ts
					continue
				}
				// Reject null time: groupByHour reads the time slice directly
				// (no validity check), so a nil would become 0 and silently
				// route the record to the 1970-01-01 partition.
				if v == nil {
					return nil, 0, nil, fmt.Errorf("time column cannot contain null values in measurement '%s'", measurement)
				}
				ts, ok := toInt64(v)
				if !ok {
					return nil, 0, nil, fmt.Errorf("time column value %T not convertible to int64 in measurement '%s'", v, measurement)
				}
				arr[i] = ts
			}
			typed[name] = arr
			continue
		}

		// FAST PATH: Try zero-copy bulk conversion first (fails fast on nils or mixed types).
		// If zero-copy succeeds, no nils exist and no validity bitmap is needed.
		switch firstVal.(type) {
		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
			if arr, ok := b.tryInt64ZeroCopy(col); ok {
				typed[name] = arr
				continue
			}
			// Zero-copy failed (has nils or mixed types) — single-pass conversion with validity
			arr := make([]int64, len(col))
			valid := make([]bool, len(col))
			hasNils := false
			for i, v := range col {
				if v == nil {
					hasNils = true
					continue
				}
				valid[i] = true
				val, ok := toInt64(v)
				if !ok {
					return nil, 0, nil, fmt.Errorf("cannot convert %T to int64 in column '%s'", v, name)
				}
				arr[i] = val
			}
			typed[name] = arr
			if hasNils {
				validity[name] = valid
			}

		case float32, float64:
			if arr, ok := b.tryFloat64ZeroCopy(col); ok {
				typed[name] = arr
				continue
			}
			arr := make([]float64, len(col))
			valid := make([]bool, len(col))
			hasNils := false
			for i, v := range col {
				if v == nil {
					hasNils = true
					continue
				}
				valid[i] = true
				val, ok := toFloat64(v)
				if !ok {
					return nil, 0, nil, fmt.Errorf("cannot convert %T to float64 in column '%s'", v, name)
				}
				arr[i] = val
			}
			typed[name] = arr
			if hasNils {
				validity[name] = valid
			}

		case []byte:
			// Preserve binary bytes exactly. A nil interface is SQL NULL,
			// while an empty []byte is a valid zero-length binary value.
			arr := make([][]byte, len(col))
			var valid []bool

			for i, v := range col {
				if v == nil {
					if valid == nil {
						valid = make([]bool, len(col))
						for j := 0; j < i; j++ {
							valid[j] = true
						}
					}
					continue
				}

				value, ok := v.([]byte)
				if !ok {
					return nil, 0, nil, fmt.Errorf(
						"unexpected type in binary column '%s': %T",
						name, v,
					)
				}

				arr[i] = value
				if valid != nil {
					valid[i] = true
				}
			}

			typed[name] = arr
			if valid != nil {
				validity[name] = valid
			}

		case string:
			if arr, ok := b.tryStringZeroCopy(col); ok {
				typed[name] = arr
				continue
			}
			arr := make([]string, len(col))
			valid := make([]bool, len(col))
			hasNils := false
			for i, v := range col {
				if v == nil {
					hasNils = true
					continue
				}
				valid[i] = true
				str, ok := v.(string)
				if !ok {
					return nil, 0, nil, fmt.Errorf("unexpected type in string column '%s': %T", name, v)
				}
				arr[i] = str
			}
			typed[name] = arr
			if hasNils {
				validity[name] = valid
			}

		case bool:
			if arr, ok := b.tryBoolZeroCopy(col); ok {
				typed[name] = arr
				continue
			}
			arr := make([]bool, len(col))
			valid := make([]bool, len(col))
			hasNils := false
			for i, v := range col {
				if v == nil {
					hasNils = true
					continue
				}
				valid[i] = true
				bval, ok := v.(bool)
				if !ok {
					return nil, 0, nil, fmt.Errorf("unexpected type in bool column '%s': %T", name, v)
				}
				arr[i] = bval
			}
			typed[name] = arr
			if hasNils {
				validity[name] = valid
			}

		default:
			return nil, 0, nil, fmt.Errorf("unsupported column type for '%s': %T", name, firstVal)
		}
	}

	batch := &TypedColumnBatch{Data: typed, Validity: validity, Signature: getColumnSignature(typed)}
	return batch, numRecords, nulled, nil
}

// nonFiniteDecimalError is the refusal of a NaN or an infinity: a value no
// DECIMAL of any precision can hold, whatever the column's spec. It is the
// only refusal a replayed entry turns into NULL (#2013); every other one
// (a value the spec cannot hold, a non-numeric string, an unsupported type)
// still fails the entry, which keeps its bytes for a retry or the .wal.failed
// quarantine. Its text is the text the value was refused with before.
type nonFiniteDecimalError struct{ msg string }

func (e *nonFiniteDecimalError) Error() string { return e.msg }

func isNonFiniteDecimal(err error) bool {
	var nf *nonFiniteDecimalError
	return errors.As(err, &nf)
}

// DecimalFromFloat is decimal128.FromFloat64, which returns a garbage value
// and no error for NaN; NaN is refused like a value that does not fit (#2013).
// NaN and ±Inf are refused as non-finite (see nonFiniteDecimalError).
func DecimalFromFloat(f float64, precision, scale int32) (decimal128.Num, error) {
	if math.IsNaN(f) {
		return decimal128.Num{}, &nonFiniteDecimalError{"NaN cannot be stored as a decimal"}
	}
	num, err := decimal128.FromFloat64(f, precision, scale)
	if err != nil && math.IsInf(f, 0) {
		return decimal128.Num{}, &nonFiniteDecimalError{err.Error()}
	}
	return num, err
}

// decimalExponentShortcut settles, without decimal128.FromString, a string
// whose exponent is so large that FromString's big.Float parse costs memory
// in proportion to it (#2013 review: "1e100000000" allocated ~120 MB and
// "1e-100000000" ~80 MB per value; "1e700000000" panicked). It only gives
// the answer FromString gives: a non-zero mantissa with a huge positive
// exponent does not fit any decimal128 (FromString refused it or panicked),
// and one with a huge negative exponent rounds to 0 at any scale (FromString
// stored 0). The slack of 80 digits beyond the mantissa's length keeps both
// verdicts certain; values nearer the boundary go to FromString as before,
// and so does an exponent big.ParseFloat refuses before computing
// (parsedExponentInRange), where FromString is cheap. A
// zero mantissa is cheap for FromString and left to it. 'p'/'P' (a binary
// exponent, which big.ParseFloat accepts) is scaled to decimal digits
// conservatively.
func decimalExponentShortcut(v string, scale int32) (handled bool, err error) {
	// A byte loop, not strings.LastIndexAny: this runs for every string value
	// of a declared decimal column, and LastIndexAny decodes runes and calls
	// IndexByte per byte (+15% on the string conversion, measured in a benchmark).
	i := len(v) - 1
	for ; i >= 0; i-- {
		if c := v[i]; c == 'e' || c == 'E' || c == 'p' || c == 'P' {
			break
		}
	}
	if i <= 0 || i == len(v)-1 {
		return false, nil
	}
	mant, exp := v[:i], v[i+1:]
	neg := false
	switch exp[0] {
	case '-':
		neg = true
		exp = exp[1:]
	case '+':
		exp = exp[1:]
	}
	if exp == "" {
		return false, nil
	}
	const capMag = int64(1) << 40
	var mag int64
	for j := 0; j < len(exp); j++ {
		c := exp[j]
		if c < '0' || c > '9' {
			return false, nil // malformed: FromString reports it cheaply
		}
		if mag < capMag {
			mag = mag*10 + int64(c-'0')
		}
	}
	if v[i] == 'p' || v[i] == 'P' {
		mag = mag * 30103 / 100000 // 2^mag ≥ 10^(mag·log10 2), rounded down
	}
	// The exponent is checked before the mantissa is read: an ordinary
	// exponent (below 80 digits) returns here without scanning it.
	slack := int64(len(mant)) + 80
	if neg && mag <= slack+int64(scale) || !neg && mag <= slack+38 {
		return false, nil
	}
	if !plainNonZeroMantissa(mant) {
		return false, nil // zero, or not a plain number: FromString decides
	}
	if !parsedExponentInRange(mant, v[i+1:]) {
		// big.ParseFloat refuses it before computing anything ("exponent
		// overflow", or an exponent past int64): cheap, and its answer.
		return false, nil
	}
	if neg {
		return true, nil // rounds to 0, as FromString stored it
	}
	// FromString's own refusal text for a value past 127 bits.
	return true, errors.New("bitlen too large for decimal128")
}

// parsedExponentInRange reports whether big.ParseFloat, given the plain
// mantissa m (validated by plainNonZeroMantissa) and the exponent text e,
// gets a binary exponent within [big.MinExp, big.MaxExp]: it computes
// bitlen(M) - (digits after the point) + exponent, M being the mantissa's
// digits as an integer, and refuses the value outright outside that range
// (math/big floatconv.go). bitlen(M) is bounded from the count of
// significant digits; only an exponent within those few bits of a limit
// needs the exact bitlen, from a big.Int (linear in the mantissa's length,
// far cheaper than FromString's big.Float there).
func parsedExponentInRange(m, e string) bool {
	exp, err := strconv.ParseInt(e, 10, 64)
	if err != nil || exp < -(1<<40) || exp > 1<<40 {
		// big.ParseFloat refuses an exponent past int64 too, and one this
		// far past the int32 range whatever the mantissa; bounding it here
		// also keeps the arithmetic below from wrapping.
		return false
	}
	if m != "" && (m[0] == '+' || m[0] == '-') {
		m = m[1:]
	}
	var sig, frac int64
	dot, started := false, false
	for j := 0; j < len(m); j++ {
		switch c := m[j]; {
		case c == '.':
			dot = true
			continue
		case c != '0':
			started = true
		}
		if dot {
			frac++
		}
		if started {
			sig++
		}
	}
	const log2of10 = 3.321928094887362
	lo := int64(float64(sig-1)*log2of10) - 1 // bitlen(M) ≥ bitlen(10^(sig-1))
	hi := int64(float64(sig)*log2of10) + 2   // bitlen(M) ≤ bitlen(10^sig)
	e2lo, e2hi := lo-frac+exp, hi-frac+exp
	if e2lo >= big.MinExp && e2hi <= big.MaxExp {
		return true
	}
	if e2hi < big.MinExp || e2lo > big.MaxExp {
		return false
	}
	digits := make([]byte, 0, sig)
	for j := 0; j < len(m); j++ {
		if m[j] != '.' {
			digits = append(digits, m[j])
		}
	}
	n, ok := new(big.Int).SetString(string(digits), 10)
	if !ok {
		return false
	}
	e2 := int64(n.BitLen()) - frac + exp
	return e2 >= big.MinExp && e2 <= big.MaxExp
}

// DecimalFromString is decimal128.FromString, which panics on "inf", "+inf",
// "-inf", "Inf", "+Inf" and "-Inf" (big.Float parses them as an infinity and the nil
// Int it yields is dereferenced): one such value in a write took the process
// down where nothing recovers it, such as an MQTT message (#2013). Other
// spellings ("Infinity", "INF", "NaN", "nan") were already refused with an
// error. Every infinity and NaN spelling is refused here with the same error,
// as non-finite (nonFiniteDecimalError). A huge exponent is settled by
// decimalExponentShortcut before FromString: "1e700000000" panicked there
// too. The recover is a backstop, so a library panic on a value is that
// value's refusal (an ordinary one, never non-finite: an unknown panic fails
// a replayed entry rather than nulling its value).
func DecimalFromString(v string, precision, scale int32) (num decimal128.Num, err error) {
	if maybeInfOrNaN(v) {
		if f, perr := strconv.ParseFloat(strings.TrimSpace(v), 64); perr == nil && (math.IsInf(f, 0) || math.IsNaN(f)) {
			// The refusal keeps the text FromString gave the spellings it
			// already refused ("number has no digits" for "Infinity",
			// "INF", "NaN", ...); only those it panicked on get a new one.
			msg := fmt.Sprintf("%q cannot be stored as a decimal", v)
			func() {
				defer func() { _ = recover() }()
				if _, ferr := decimal128.FromString(v, precision, scale); ferr != nil {
					msg = ferr.Error()
				}
			}()
			return decimal128.Num{}, &nonFiniteDecimalError{msg}
		}
	}
	if handled, serr := decimalExponentShortcut(v, scale); handled {
		return decimal128.Num{}, serr
	}
	defer func() {
		if r := recover(); r != nil {
			num, err = decimal128.Num{}, fmt.Errorf("%q cannot be stored as a decimal", v)
		}
	}()
	return decimal128.FromString(v, precision, scale)
}

// plainNonZeroMantissa reports whether m is an optional sign, then digits with
// at most one '.', with at least one non-zero digit: the only mantissas
// decimalExponentShortcut answers for. Anything else (spaces, underscores,
// letters, a second exponent) is left to FromString, which refuses it.
func plainNonZeroMantissa(m string) bool {
	if m != "" && (m[0] == '+' || m[0] == '-') {
		m = m[1:]
	}
	dot, nonZero := false, false
	for j := 0; j < len(m); j++ {
		switch c := m[j]; {
		case c == '.':
			if dot {
				return false
			}
			dot = true
		case c >= '1' && c <= '9':
			nonZero = true
		case c == '0':
		default:
			return false
		}
	}
	return nonZero
}

// logReplayDecimalNulls logs, once per replayed batch, the NaN and infinity
// values of declared decimal columns stored as NULL (written before #2013
// refused them). At Error, like the #1342 replay column drop: the replay
// changed acknowledged data, and this line is the only record of it.
func (b *ArrowBuffer) logReplayDecimalNulls(database, measurement string, nulled map[string]int) {
	ev := b.logger.Error().Str("database", database).Str("measurement", measurement)
	for col, n := range nulled {
		ev = ev.Int("nulled_"+col, n)
	}
	ev.Msg("Replayed entry: NaN or infinity values in decimal columns (ingest.decimal_columns) cannot be stored as DECIMAL and were stored as NULL; the rest of the entry is replayed")
}

// maybeInfOrNaN reports whether v, after spaces and a sign, starts like an
// infinity or NaN spelling (i, I, n, N), so the ParseFloat check runs only
// for those.
func maybeInfOrNaN(v string) bool {
	// A byte loop rather than strings.TrimLeft with a cutset: this runs for
	// every string value of a declared decimal column.
	for i := 0; i < len(v); i++ {
		switch v[i] {
		case ' ', '\t', '\n', '\r', '+', '-':
			continue
		case 'i', 'I', 'n', 'N':
			return true
		}
		return false
	}
	return false
}

// convertToDecimal128Slice converts a []interface{} column to []decimal128.Num.
// Accepts float64, float32, int64, int*, uint*, and string values.
// Returns the typed array, optional validity bitmap (nil if no nulls), the
// number of NaN or infinity values stored as NULL (lenient only: a replayed
// WAL entry or stream record, #2013; a live write is refused, and so is every other value in
// either mode), and error.
func convertToDecimal128Slice(col []interface{}, precision, scale int32, lenient bool) ([]decimal128.Num, []bool, int, error) {
	arr := make([]decimal128.Num, len(col))
	var valid []bool
	nulled := 0

	for i, v := range col {
		if v == nil {
			if valid == nil {
				valid = make([]bool, len(col))
				for j := 0; j < i; j++ {
					valid[j] = true
				}
			}
			continue
		}
		if valid != nil {
			valid[i] = true
		}

		var num decimal128.Num
		var err error

		switch val := v.(type) {
		case float64:
			num, err = DecimalFromFloat(val, precision, scale)
		case float32:
			num, err = DecimalFromFloat(float64(val), precision, scale)
		case int64:
			num, err = decimal128.FromString(strconv.FormatInt(val, 10), precision, scale)
		case int:
			num, err = decimal128.FromString(strconv.FormatInt(int64(val), 10), precision, scale)
		case int32:
			num, err = decimal128.FromString(strconv.FormatInt(int64(val), 10), precision, scale)
		case int16:
			num, err = decimal128.FromString(strconv.FormatInt(int64(val), 10), precision, scale)
		case int8:
			num, err = decimal128.FromString(strconv.FormatInt(int64(val), 10), precision, scale)
		case uint64:
			num, err = decimal128.FromString(strconv.FormatUint(val, 10), precision, scale)
		case uint:
			num, err = decimal128.FromString(strconv.FormatUint(uint64(val), 10), precision, scale)
		case uint32:
			num, err = decimal128.FromString(strconv.FormatUint(uint64(val), 10), precision, scale)
		case uint16:
			num, err = decimal128.FromString(strconv.FormatUint(uint64(val), 10), precision, scale)
		case uint8:
			num, err = decimal128.FromString(strconv.FormatUint(uint64(val), 10), precision, scale)
		case string:
			num, err = DecimalFromString(val, precision, scale)
		default:
			return nil, nil, 0, fmt.Errorf("cannot convert %T to decimal128 at row %d", v, i)
		}

		if err != nil {
			// Only a NaN or an infinity is nulled on replay; any other
			// refusal fails the entry, live or replayed (#2013 review H1).
			if !lenient || !isNonFiniteDecimal(err) {
				return nil, nil, 0, fmt.Errorf("row %d: %w", i, err)
			}
			if valid == nil {
				valid = make([]bool, len(col))
				for j := 0; j < i; j++ {
					valid[j] = true
				}
			}
			valid[i] = false
			nulled++
			continue
		}
		arr[i] = num
	}

	return arr, valid, nulled, nil
}

// ZERO-COPY HELPERS: Try bulk type assertion for homogeneous arrays

// tryInt64ZeroCopy attempts zero-copy conversion for homogeneous int64 arrays.
// Single-pass: allocates and fills in one scan. Returns nil on first nil/type-mismatch,
// paying only the GC cost of discarding the partial allocation — which is rare in practice.
func (b *ArrowBuffer) tryInt64ZeroCopy(col []interface{}) ([]int64, bool) {
	arr := make([]int64, len(col))
	for i, v := range col {
		if v == nil {
			return nil, false
		}
		val, ok := v.(int64)
		if !ok {
			return nil, false
		}
		arr[i] = val
	}
	return arr, true
}

// tryFloat64ZeroCopy attempts zero-copy conversion for homogeneous float64 arrays.
// Single-pass: allocates and fills in one scan.
func (b *ArrowBuffer) tryFloat64ZeroCopy(col []interface{}) ([]float64, bool) {
	arr := make([]float64, len(col))
	for i, v := range col {
		if v == nil {
			return nil, false
		}
		val, ok := v.(float64)
		if !ok {
			return nil, false
		}
		arr[i] = val
	}
	return arr, true
}

// tryStringZeroCopy attempts zero-copy conversion for homogeneous string arrays.
// Single-pass: allocates and fills in one scan.
func (b *ArrowBuffer) tryStringZeroCopy(col []interface{}) ([]string, bool) {
	arr := make([]string, len(col))
	for i, v := range col {
		if v == nil {
			return nil, false
		}
		val, ok := v.(string)
		if !ok {
			return nil, false
		}
		arr[i] = val
	}
	return arr, true
}

// tryBoolZeroCopy attempts zero-copy conversion for homogeneous bool arrays.
// Single-pass: allocates and fills in one scan.
func (b *ArrowBuffer) tryBoolZeroCopy(col []interface{}) ([]bool, bool) {
	arr := make([]bool, len(col))
	for i, v := range col {
		if v == nil {
			return nil, false
		}
		val, ok := v.(bool)
		if !ok {
			return nil, false
		}
		arr[i] = val
	}
	return arr, true
}

// periodicFlush runs in the background and flushes old buffers.
// It uses a self-adjusting timer that fires exactly when the oldest buffer is due
// to expire, eliminating the phase-misalignment lag of a fixed-period ticker.
// metricsSampler refreshes the buffer gauges on a fixed cadence.
//
// The counters (flushes, records written) can be published when a flush
// completes, but arc_buffer_records_buffered is a live gauge: it must reflect
// records sitting in the buffer *right now*. Publishing it only after a flush
// would always report 0, because the flush is what empties the buffer — which
// is exactly the backpressure case an operator needs to see (#802).
//
// One second is fine-grained enough to catch a growing backlog and coarse
// enough that the shard scan (a read-lock per shard over a small map) is
// irrelevant next to ingest work.
func (b *ArrowBuffer) metricsSampler() {
	defer b.wg.Done()

	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()

	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			b.publishBufferMetrics()
			b.publishBufferMemoryMetrics()
			b.observeBufferedBytes(b.bufferBytesBuffered.Load())
			// Only on the sampler, not inside publishBufferMetrics:
			// publishBufferMetrics also runs once per flushed file, and this
			// walks every shard under RLock — 32 lock round-trips per flush on
			// locks writers contend for, for a gauge that needs 1 Hz.
			metrics.Get().SetBufferDeferredBuffers(b.countDeferredBuffers())
			metrics.Get().SetFlushFailureLatchAge(b.sampleLatchAge(time.Now()))
		}
	}
}

// sampleLatchAge is one sampler tick of the latch-age gauge (#1938): how long
// the WAL recovery latch has been set, the time every DELETE on this node has
// been refused. The sampler owns the start stamp: the first tick that sees
// the latch set stamps it, a tick that sees it clear zeroes it, and neither a
// mark nor a reset writes it, so no sample reports a stamp a racing writer
// has not finished. Resolution is one tick. An episode that clears and sets
// again between two ticks reads as one continuing episode, overstated by at
// most the earlier one's length.
//
// Without a WAL it is 0: nothing clears the latch there (there is no
// recovery pass), and a DELETE does not consult it.
func (b *ArrowBuffer) sampleLatchAge(now time.Time) time.Duration {
	if !b.hasWAL.Load() || b.latch.Load()&latchBits == 0 {
		b.latchSetAt = 0
		return 0
	}
	if b.latchSetAt == 0 {
		b.latchSetAt = now.UnixNano()
	}
	return time.Duration(now.UnixNano() - b.latchSetAt)
}

func (b *ArrowBuffer) periodicFlush() {
	defer b.wg.Done()

	for {
		select {
		case <-b.ctx.Done():
			return

		case <-b.newBufferCh:
			// A new buffer was created. Only reset the timer if the oldest
			// buffer's expiry is earlier than the currently scheduled deadline.
			// In practice this only triggers the idle→active transition: once
			// the timer is armed, a new buffer (expiry = now+maxAge) is always
			// later than any existing buffer's expiry, so the condition is false
			// and we skip the expensive shard scan entirely.
			nextDeadline := b.computeNextFlushDeadline()
			if nextDeadline.Before(b.flushDeadline) {
				if !b.flushTimer.Stop() {
					select {
					case <-b.flushTimer.C:
					default:
					}
				}
				b.flushDeadline = nextDeadline
				b.flushTimer.Reset(time.Until(nextDeadline))
			}

		case <-b.flushTimer.C:
			b.flushAgedBuffers()
			// After the sweep, outside every shard hold: the ledger's
			// last-detach entries past their retention (#1759).
			if l := b.ledger.Load(); l != nil {
				l.maybePrune()
			}
			// Rearm the timer for the next oldest buffer expiry.
			b.flushDeadline = b.computeNextFlushDeadline()
			b.flushTimer.Reset(time.Until(b.flushDeadline))
		}
	}
}

// computeNextFlushDeadline returns the absolute time when the oldest buffered
// key is due to be flushed. If no buffers exist it returns now+maxAge so the
// goroutine sleeps until a new buffer signals it via newBufferCh.
// Returning an absolute time avoids drift from a second time.Now() call at
// the call site.
func (b *ArrowBuffer) computeNextFlushDeadline() time.Time {
	now := time.Now().UTC()
	maxAge := b.maxBufferAge
	earliest := now.Add(maxAge) // default when no buffers exist

	// A key whose previous aged write still runs is skipped by the sweep
	// (#1695); counting it here would make the deadline now and spin
	// periodicFlush. Its write's end nudges the loop instead. Read once, not
	// per buffered key under every shard lock: almost always empty (nil). A
	// key whose write ends after this read is covered by that nudge.
	inFlight := b.agedInFlightKeys()
	for _, shard := range b.shards {
		shard.mu.RLock()
		for key, startTime := range shard.bufferStartTimes {
			if _, skip := inFlight[key]; skip {
				continue
			}
			if expiry := startTime.Add(maxAge); expiry.Before(earliest) {
				earliest = expiry
			}
		}
		shard.mu.RUnlock()
	}

	// Clamp to at least 1ms in the future so Reset never gets zero/negative.
	if earliest.Before(now.Add(time.Millisecond)) {
		return now.Add(time.Millisecond)
	}
	return earliest
}

// flushAgedBuffers flushes buffers that have exceeded max age.
//
// Each aged buffer is written straight to storage, not through flushQueue, so
// aged data never waits behind size-triggered flushes and never takes a slot a
// writer needs (#1632). The sweep has flush_workers write slots of its own; it
// takes slots BEFORE extracting buffers (as many as are free, one scan of the
// shard for them), extracts one buffer per slot, and starts each write
// without waiting for it (#1695). Waiting for each batch of writes, as the
// sweep did, let one multi-hour backfill (minutes since #1692 bounds each hour
// file, not the flush) hold up age-based flushing of every buffer on the node.
// Slot first, because extraction removes the buffer and registers its flush:
// a buffer extracted and then left waiting for a slot would be in neither the
// buffer nor storage, and fenced by every barrier for its key.
//
// "The sweep returned" therefore no longer means "the aged data was written".
// Close does not rely on it: it waits for b.wg, which every detached write
// holds, before its own shard sweep. A key whose previous aged write still
// runs is not extracted again: one slow backfill cannot take every slot, and
// its new rows wait in the buffer for the next sweep after that write ends.
func (b *ArrowBuffer) flushAgedBuffers() {
	now := time.Now().UTC()
	threshold := b.maxBufferAge
	slots := b.agedSweepSlots()

	for shardIdx := range b.shards {
		shard := b.shards[shardIdx]
		for {
			// Stop once Close() has begun and leave the rest to Close()'s own
			// shard loop, checked between extractions so its shutdown bound
			// holds. What is already extracted is still written.
			if b.closing.Load() {
				b.logger.Info().
					Int("shard", shardIdx).
					Msg("Aged-buffer sweep stopping: buffer is closing, remaining buffers left to Close()")
				return
			}
			// Blocks until a write ends; every write is bounded (flush
			// timeout per file, Close's budget cancels flushParent). Not on
			// b.ctx: Close sets closing before cancelling it, checked above
			// once a slot frees.
			slots <- struct{}{}
			// Then every other slot free right now, so one scan of the shard
			// under its lock extracts up to that many buffers rather than one
			// scan per buffer.
			held := 1
			for held < cap(slots) {
				select {
				case slots <- struct{}{}:
					held++
					continue
				default:
				}
				break
			}
			batch := b.extractAged(shard, shardIdx, now, threshold, held)
			for i := len(batch); i < held; i++ {
				<-slots // slots this scan found nothing for
			}
			if len(batch) == 0 {
				break // the shard has no aged buffer left
			}
			for _, a := range batch {
				b.startAgedWrite(a, slots)
			}
			if len(batch) < held {
				break // fewer aged buffers than free slots: the shard is done
			}
		}
	}
}

// startAgedWrite writes one extracted aged buffer on its own goroutine, which
// holds one sweep slot and a b.wg count until the write returns. Called on
// the sweep goroutine, which holds its own b.wg count (periodicFlush), so
// Close's Wait cannot see zero in between.
func (b *ArrowBuffer) startAgedWrite(a agedFlush, slots chan struct{}) {
	b.wg.Add(1)
	b.agedWG.Add(1)
	go func(a agedFlush) {
		defer b.wg.Done()
		defer b.agedWG.Done()
		defer func() { <-slots }()
		defer b.agedWriteDone(a.key)
		// Its own flushParent-derived context: Close() cancelling
		// b.ctx must not abort an aged write mid-way, because the
		// buffer entry is already gone (#1007).
		flushCtx, flushCancel := b.newFlushContext()
		defer flushCancel()
		if err := b.writeExtracted(flushCtx, a.e, a.key, a.database, a.measurement); err != nil {
			b.logger.Debug().Err(err).Str("buffer_key", a.key).Msg("Failed to flush aged buffer") // writeExtracted logged it (#1377)
		}
	}(a)
}

// agedFlush is one buffer the aged sweep extracted.
type agedFlush struct {
	e                          *extractedFlush
	key, database, measurement string
}

func (b *ArrowBuffer) agedSweepSlots() chan struct{} {
	b.agedSlotsOnce.Do(func() {
		n := b.flushWorkers
		if n <= 0 {
			n = 1
		}
		b.agedSlots = make(chan struct{}, n)
	})
	return b.agedSlots
}

// extractAged extracts up to max aged buffers of the shard that have no aged
// write in flight, under one hold of the shard lock, and marks their keys in
// flight. Stops early once Close has begun.
func (b *ArrowBuffer) extractAged(shard *bufferShard, shardIdx int, now time.Time, threshold time.Duration, max int) []agedFlush {
	shard.mu.Lock()
	defer shard.mu.Unlock()
	var out []agedFlush
	for key, startTime := range shard.bufferStartTimes {
		if len(out) == max || b.closing.Load() {
			return out
		}
		age := now.Sub(startTime)
		if age < threshold || b.agedKeyInFlight(key) {
			continue
		}
		parts := splitBufferKey(key)
		if len(parts) != 2 {
			b.logger.Error().Str("buffer_key", key).Msg("Invalid buffer key format")
			continue
		}
		b.logger.Info().
			Str("buffer_key", key).
			Dur("age", age).
			Dur("threshold", threshold).
			Int("shard", shardIdx).
			Msg("Flushing aged buffer")
		e := b.extractBufferLocked(shard, key)
		if e == nil {
			continue
		}
		b.agedMu.Lock()
		if b.agedInFlight == nil {
			b.agedInFlight = make(map[string]struct{})
		}
		b.agedInFlight[key] = struct{}{}
		b.agedMu.Unlock()
		out = append(out, agedFlush{e: e, key: key, database: parts[0], measurement: parts[1]})
	}
	return out
}

// agedInFlightKeys is a copy of the keys with an aged write in flight, nil
// when there are none.
func (b *ArrowBuffer) agedInFlightKeys() map[string]struct{} {
	b.agedMu.Lock()
	defer b.agedMu.Unlock()
	if len(b.agedInFlight) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(b.agedInFlight))
	for k := range b.agedInFlight {
		out[k] = struct{}{}
	}
	return out
}

func (b *ArrowBuffer) agedKeyInFlight(key string) bool {
	b.agedMu.Lock()
	_, ok := b.agedInFlight[key]
	b.agedMu.Unlock()
	return ok
}

// agedWriteDone clears the key and nudges periodicFlush: the key was left out
// of the flush deadline while its write ran, and may be due now.
func (b *ArrowBuffer) agedWriteDone(key string) {
	b.agedMu.Lock()
	delete(b.agedInFlight, key)
	b.agedMu.Unlock()
	select {
	case b.newBufferCh <- struct{}{}:
	default:
	}
}

// splitBufferKey splits "database/measurement" into [database, measurement]
func splitBufferKey(key string) []string {
	// Find first slash to split database/measurement
	for i, c := range key {
		if c == '/' {
			return []string{key[:i], key[i+1:]}
		}
	}
	return []string{key}
}

// flushRecordsAsync performs fire-and-forget flush in background goroutine
// OPTIMIZATION: This is launched as a goroutine and doesn't block the write path
// flushWorker processes flush tasks from the queue
// OPTIMIZATION: Bounded worker pool prevents goroutine explosion
func (b *ArrowBuffer) flushWorker(workerID int) {
	defer b.wg.Done()

	b.logger.Info().Int("worker_id", workerID).Msg("Flush worker started")

	for {
		select {
		case <-b.ctx.Done():
			b.logger.Info().Int("worker_id", workerID).Msg("Flush worker stopping")
			return
		case task, ok := <-b.flushQueue:
			if !ok {
				// Channel closed during shutdown
				return
			}
			b.runQueuedFlushTask(workerID, task)
		}
	}
}

// runQueuedFlushTask flushes one task a worker took off the queue.
func (b *ArrowBuffer) runQueuedFlushTask(workerID int, task flushTask) {
	defer b.completeAsyncFlushTask(task.taskID)
	// Deferred so that no exit, a panic included, leaks the slot (#1760).
	defer b.releaseForcedTask(task)

	metrics.Get().SetBufferQueueDepth(b.queueDepth.Add(-1))
	b.markFlushTaskInFlight(task)
	// Signal here, not only after the flush: the queue slot frees at
	// RECEIVE, so waiting for completion delays the drain by a whole
	// flush time and lets the write path win the slot instead.
	b.signalDrain()

	b.logger.Debug().
		Int("worker_id", workerID).
		Str("buffer_key", task.bufferKey).
		Int("records", task.recordCount).
		Int64("queue_depth", b.queueDepth.Load()).
		Msg("Worker processing flush task")

	// Build the context HERE, not at enqueue: the per-file timeouts
	// (fileContext, #1692) must measure the storage work, not the time
	// this task waited in the queue (#1006). It derives from flushParent, so Close() cancelling
	// b.ctx does not abort a write already in progress (#1007).
	flushCtx, flushCancel := b.newFlushContext()
	defer flushCancel()
	tr := b.tracking.Load()
	var res *taskResult
	if tr != nil {
		res = new(taskResult)
	}
	// Error is already logged and recorded by flushRecordsAsync via
	// markFlushFailure; the worker has nowhere to return it to.
	_ = b.flushTrackedTask(flushCtx, task, res)
	// R1 (#1760): resolved here, never in a defer, so a panicking flush
	// stays unresolved and its waiter times out instead of answering.
	if tr != nil {
		tr.resolve(task.bufferKey, task.taskID, res.outcome())
	}
}

func flushRecordRows(record interface{}) (int, bool) {
	var columns map[string]interface{}
	switch r := record.(type) {
	case *TypedColumnBatch:
		if r == nil {
			return 0, false
		}
		columns = r.Data
	case map[string]interface{}:
		columns = r
	default:
		return 0, false
	}
	times, ok := columns["time"].([]int64)
	return len(times), ok
}

// recordsWithoutWALCopy counts rows extracted for a flush that have no
// complete WAL copy to replay. The expected count lets malformed/legacy batch
// shapes fail closed rather than reporting those rows as recoverable.
func recordsWithoutWALCopy(records []interface{}, expectedRows int) int {
	remaining := expectedRows
	if remaining < 0 {
		remaining = 0
	}
	lost := 0
	for _, record := range records {
		rows, known := flushRecordRows(record)
		if !known {
			return lost + remaining
		}
		if rows > remaining {
			rows = remaining
		}
		hasWALCopy := false
		if batch, ok := record.(*TypedColumnBatch); ok && batch != nil {
			hasWALCopy = batch.hasWALCopy
		}
		if !hasWALCopy {
			lost += rows
		}
		remaining -= rows
	}
	return lost + remaining
}

func (b *ArrowBuffer) logFlushFailure(err error, bufferKey string, recordCount, recordsWithoutWAL int) {
	event := b.logger.Error().Err(err).
		Str("buffer_key", bufferKey)
	// A multi-hour flush that stored some hour files first (#1492, #1693):
	// those rows are in storage (and, with a WAL, checkpointed), so they are
	// neither replayed nor lost.
	var partial *flushPartialError
	if errors.As(err, &partial) {
		recordCount -= partial.StoredRows
		recordsWithoutWAL = partial.LostWithoutWAL
		event.Int("records_stored", partial.StoredRows).Int("files_stored", partial.StoredFiles)
	}
	event.Int("records", recordCount)
	if recordsWithoutWAL > 0 {
		metrics.Get().IncBufferRecordsDropped(int64(recordsWithoutWAL))
		event.Int("records_without_wal", recordsWithoutWAL).
			Msg("Flush failed; rows without a WAL copy were lost")
		return
	}
	// "A WAL copy" means the WAL accepted the entry. With wal.sync_mode async a
	// write the WAL writer then fails is lost too; it logs that failure itself.
	event.Msg("Flush failed; rows remain in the WAL and are replayed by the next recovery pass (wal.recovery_interval_seconds) or on restart")
}

// flushRecordsAsync merges and writes one extracted batch.
//
// It returns an error as well as recording the failure through
// markFlushFailure: Close() drains the queue and flushes each remaining task
// itself, and it has to know WHICH tasks failed in order to count only those as
// WAL-only. markFlushFailure alone cannot say — the latch's flush-failure bit
// is process-wide with no per-task attribution.
func (b *ArrowBuffer) flushRecordsAsync(ctx context.Context, bufferKey, database, measurement string, records []interface{}, recordCount int, walHashes []string, group *flushGroup, bufferedAt time.Time, res *taskResult) error {
	if parts := b.splitForCoverage(bufferKey, records); parts != nil {
		// Each class is its own group and file set (flush_split.go); the
		// group built for the whole buffer is never announced.
		for i := range records {
			records[i] = nil // the parts hold them
		}
		var first error
		for _, p := range parts {
			if err := b.flushRecordsAsync(ctx, bufferKey, database, measurement, p.records, p.rows, p.walHashes, p.group, bufferedAt, res); err != nil && first == nil {
				first = err
			}
		}
		return first
	}
	startTime := time.Now()
	noWALRows := recordsWithoutWALCopy(records, recordCount)
	tally := outcomeTallyOf(records) // #1888, #1759; read before the records are released
	var needParts []walNeedPart      // #1635; read before the records are released
	if b.wal != nil {
		needParts = walNeedPartsOf(records)
	}

	// Merge typed column batches
	merged, err := b.mergeBatchesForFlush(measurement, records)

	// MEMORY FIX: Clear batch references immediately after merge to allow GC
	// The merged map now owns all the data, original batches can be collected
	for i := range records {
		records[i] = nil
	}

	if err != nil {
		b.logFlushFailure(err, bufferKey, recordCount, noWALRows)
		b.noteOutcomeFailure(tally, err)
		b.markFlushFailure()
		res.fail() // #1760
		group.failed()
		return err
	}

	// Flush with data timestamp partitioning
	merged.flushIDs = walHashes // #1646
	merged.bufferedAt = bufferedAt
	if err := b.flushWithDataTimePartitioning(ctx, bufferKey, database, measurement, merged, recordCount, startTime, group); err != nil {
		need, named := walNeedParts(needParts)
		b.noteFailedWrite(err, need, named)
		b.logFlushFailure(err, bufferKey, recordCount, noWALRows)
		b.noteOutcomeFailure(tally, err)
		b.markFlushFailure()
		res.fail() // #1760
		group.failed()
		return err
	}
	b.completeFlush(walHashes, group)
	b.noteOutcomeSettled(tally, !merged.tierUnregistered) // #1759; never deferred
	res.settle(!merged.tierUnregistered)                  // #1760
	return nil
}

// FileRegistrationSyncer is implemented by a FileRegistrar whose RegisterFile
// only appends to a journal (the cluster registration outbox, #1209). Its
// SyncRegistrations makes those appends durable.
type FileRegistrationSyncer interface {
	SyncRegistrations() error
}

// completeFlush runs once a flush's files are written and registered. The
// registrations are made durable before the WAL checkpoint, so the WAL cannot
// drop rows whose file the cluster has no durable record of (#1209). One
// sync here per flush, and none without a WAL; a multi-hour flush also synced
// once per hour file, before that file's row checkpoint (#1492, #1498,
// flushPartitionedData).
//
// A covered flush (#1207) checkpoints without releasing the purge floor: the
// group releases its WAL entries once every file has settled in the outbox.
func (b *ArrowBuffer) completeFlush(walHashes []string, group *flushGroup) {
	b.syncRegistrations()
	// The rows of walHashes are stored and registered: a failed write that
	// was waiting for them may now have its late copy removed (#1635). On
	// that evidence alone, as the checkpoint below is, whatever its outcome.
	b.ambiguous.stored(walHashes)
	if group != nil {
		if len(walHashes) > 0 {
			if err := group.cs.wal.MarkFlushedRetained(walHashes); err != nil {
				b.logger.Error().Err(err).Int("entries", len(walHashes)).Msg("Failed to write WAL flush checkpoint")
			}
		}
		group.checkpointDone()
		return
	}
	b.markWALFlushed(walHashes)
}

// syncRegistrations makes the registrations appended so far durable, before
// the checkpoint that stops their rows replaying (#1209). Without a WAL there
// is no checkpoint to order the sync before, and the unsynced append already
// survives a process crash; skipping it saves serial flushes (Close, the aged
// sweep) one more fsync each, on top of the file and directory fsyncs the
// local backend's Write already pays (#1618).
func (b *ArrowBuffer) syncRegistrations() {
	ref := b.fileRegistrar.Load()
	if ref == nil || b.wal == nil {
		return
	}
	if syncer, ok := ref.FileRegistrar.(FileRegistrationSyncer); ok {
		if err := syncer.SyncRegistrations(); err != nil {
			// Checkpointing anyway is deliberate. The registrations are
			// still held in memory and register in this process; only a
			// crash before that loses them, leaving a file this writer
			// alone can query. Withholding the checkpoint would replay
			// these rows into a second file instead: duplicates on every
			// node.
			b.logger.Error().Err(err).Msg("Failed to persist file registrations before the WAL checkpoint")
		}
	}
}

// checkpointRows writes the durable checkpoint for row ranges whose rows are
// in a stored, registered hour file of a flush still in progress (#1492), so a
// crash before the flush's own checkpoint replays only the rows of the files
// not yet written. A row identity never moves the purge floor (the parent's
// sequence stays pending until completeFlush checkpoints it), so this cannot
// let the WAL reclaim an unflushed entry.
//
// Admission is bounded by ctx and blocks (MarkFlushedContext): the drop-on-full
// enqueue of MarkFlushed loses nearly every checkpoint under the sustained
// load a backfill is. A checkpoint that is still refused or times out is
// counted and dropped: its rows replay as they did before, nothing is lost.
//
// "Stored" is storage.Write having returned, the same standard the flush's
// own checkpoint relies on: the local backend fsyncs the file and its
// directory before it returns (#1618), and an object store has the object
// once the PUT returns, so the checkpoint never outlives the data in a power
// loss.
//
// The wait counts against the hour file's context (fileContext,
// ingest.flush_timeout_seconds) like its storage write does: a backfill flush
// of many hours pays one WAL sync per hour here, each within its own file's
// bound (#1692). Reports whether a checkpoint was written; false with no
// ids means the file had no rows the map could name (walRowSpans).
func (b *ArrowBuffer) checkpointRows(ctx context.Context, ids []string) bool {
	if len(ids) == 0 || b.wal == nil {
		return false
	}
	var err error
	switch w := b.wal.(type) {
	case interface {
		MarkFlushedContext(context.Context, []string) error
	}:
		err = w.MarkFlushedContext(ctx, ids)
	case trackedWALWriter:
		err = w.MarkFlushed(ids)
	default:
		return false
	}
	if err != nil {
		metrics.Get().IncWALRowCheckpointsDropped()
		b.logger.Warn().Err(err).Int("ranges", len(ids)).Msg("WAL row checkpoint for a stored hour file was not written; a crash before the flush completes replays its rows")
		return false
	}
	metrics.Get().IncWALRowCheckpointsWritten()
	return true
}

// flushPartialError is a multi-hour flush that failed after storing and
// registering some of its hour files: with a WAL also checkpointed (#1492),
// without one the stored files are their rows' only copy (#1693). The rows
// in those files are not lost and are not replayed; logFlushFailure reports
// the rest.
type flushPartialError struct {
	Err              error
	StoredRows       int
	StoredFiles      int
	LostWithoutWAL   int  // rows with no WAL copy that are in no stored file
	StoredWithoutWAL int  // stored rows with no WAL copy (all of them without a WAL)
	Checkpointed     bool // the stored rows were checkpointed in the WAL
}

func (e *flushPartialError) Error() string {
	what := "stored"
	if e.Checkpointed {
		what = "stored and checkpointed"
	}
	return fmt.Sprintf("%v (after %d rows in %d hour files were %s)", e.Err, e.StoredRows, e.StoredFiles, what)
}

func (e *flushPartialError) Unwrap() error { return e.Err }

func (b *ArrowBuffer) markWALFlushed(hashes []string) {
	if len(hashes) == 0 || b.wal == nil {
		return
	}
	tracked, ok := b.wal.(trackedWALWriter)
	if !ok {
		return
	}
	if err := tracked.MarkFlushed(hashes); err != nil {
		b.logger.Error().Err(err).Int("entries", len(hashes)).Msg("Failed to write WAL flush checkpoint")
		// The data IS in storage; only its checkpoint is missing. Holding the
		// purge floor here would be waiting for a flush that already
		// happened, and MarkFlushed writes its batches in order, so a failure
		// part-way leaves every later identity pinned forever. Release them:
		// the cost of a missing checkpoint is that recovery may replay the
		// entry, which #1048 made idempotent — a duplicate risk, not a loss
		// risk — whereas a pinned floor stops the WAL reclaiming anything.
		tracked.ForgetTracked(hashes)
	}
}

// flushWithDataTimePartitioning partitions data by data timestamps (async path)
func (b *ArrowBuffer) flushWithDataTimePartitioning(ctx context.Context, bufferKey, database, measurement string, merged *TypedColumnBatch, recordCount int, startTime time.Time, group *flushGroup) error {
	return b.flushPartitionedData(ctx, bufferKey, database, measurement, merged, recordCount, flushTypeAsync, startTime, group)
}

// flushPartitionedData is the shared core logic for partitioning and writing data by hour boundaries
// Called by both async (flushWithDataTimePartitioning) and sync (flushBufferLockedDataTime) paths
// Uses hash-based grouping to partition by hour, then sorts each hour independently
func (b *ArrowBuffer) flushPartitionedData(ctx context.Context, bufferKey, database, measurement string, merged *TypedColumnBatch, recordCount int, flushType string, startTime time.Time, group *flushGroup) error {
	// Get decimal column config for this measurement (nil if none configured)
	decimalCols := b.getDecimalColumns(measurement)

	// Extract time column (doesn't need to be sorted yet)
	times, ok := merged.Data["time"].([]int64)
	if !ok || len(times) == 0 {
		return fmt.Errorf("no time data in batch")
	}

	// The DATE/TIMESTAMP type of each epoch-microsecond column the
	// measurement stores (#2013). Held from the decision through the
	// files' field schema registration, against a types=native admission.
	typeLock := b.typeLock(database + "/" + measurement)
	typeLock.RLock()
	defer typeLock.RUnlock()
	columnTypes := b.flushColumnTypes(ctx, database, measurement, merged.Data)
	b.coerceTemporalColumns(database, measurement, merged, columnTypes)

	// Sort keys for this flush: "time" plus the configured keys the flush has
	// a column for (see flushSortKeys). After the time check, so a flush
	// without time fails with that error rather than a sort-key log.
	sortKeys := b.flushSortKeys(database, measurement, merged.Data)

	// Cheap O(n) min/max scan to decide single- vs multi-hour. The full per-hour
	// bucketing (groupByHour) allocates an index slice covering every row and is only
	// needed when the flush actually spans multiple hours — which the common live-ingest
	// case (all rows in the current hour) never does. Deferring it past the single-hour
	// check saved ~15GB of bucket-index allocation per the 2026-06-22 profile.
	// Two unconditional comparisons (not else-if) on purpose: live ingest arrives
	// monotonically ascending, so `t < globalMin` is reliably false and `t > globalMax`
	// reliably true — both branches are near-perfectly predicted and run in parallel.
	// An else-if makes the second comparison data-dependent on the first and measured
	// ~24% slower on ascending input (benchmarked 5M rows: 1.25ms vs 1.55ms).
	globalMin, globalMax := times[0], times[0]
	for _, t := range times {
		if t < globalMin {
			globalMin = t
		}
		if t > globalMax {
			globalMax = t
		}
	}

	minTime := time.UnixMicro(globalMin).UTC()
	maxTime := time.UnixMicro(globalMax).UTC()

	// The tag names written to the files' arc:tags metadata: only names
	// compaction can use (#1258). The field-schema registry still gets the
	// names as sent, for column ordering.
	fileTags := b.fileTagColumns(database, measurement, merged)

	// Log warning if data is significantly old or in the future. Separate
	// checks on the matching end: a batch can hold both, and a future row is
	// the latest one, not the earliest.
	now := time.Now().UTC()
	if minTime.Before(now.AddDate(0, 0, -7)) {
		b.logger.Warn().
			Time("data_time", minTime).
			Str("buffer_key", bufferKey).
			Msg("Data timestamp is >7 days old - possible backfill or clock skew")
	}
	if maxTime.After(now.Add(time.Hour)) && b.warnOncePerMinute("future-1h", database, measurement, now) {
		b.logger.Warn().
			Time("data_time", maxTime).
			Str("buffer_key", bufferKey).
			Msg("Data timestamp is >1 hour in future - possible clock skew")
	}
	if maxTime.After(now.Add(b.futureMargin())) {
		b.countFutureStamped(database, measurement, times, now)
	}

	// OPTIMIZATION: If batch fits within single hour, skip splitting
	// Check if min and max fall within the same hour
	minHour := minTime.Truncate(time.Hour)
	maxHour := maxTime.Truncate(time.Hour)
	if minHour.Equal(maxHour) {
		// Single hour - sort once and write one file
		sorted := b.sortFlushBatch(database, measurement, merged, sortKeys)

		ctx, cancelFile := b.fileContext(ctx) // #1692: one file, one flushTimeout (its tiering record gets its own, #1933)
		defer cancelFile()

		parquetData, fileSchema, err := b.writer.writeParquetColumnarWithSchema(ctx, measurement, sorted.Data, sorted.Validity, fileTags, sorted.DedupTime, decimalCols, columnTypes)
		if err != nil {
			return fmt.Errorf("failed to write Parquet: %w", err)
		}

		storagePath := b.generateStoragePath(database, measurement, minTime)

		// Compute SHA-256 of the Parquet buffer before the backend write so the
		// hash lands in the cluster manifest with the same commit that announces
		// the file. Peers use this to verify bytes pulled from the origin.
		// The buffer is already in memory; this is an O(n) scan of ~MB of data.
		parquetSum := sha256.Sum256(parquetData)
		parquetSumHex := hex.EncodeToString(parquetSum[:])

		b.recordFlushIntent(storagePath, int64(len(parquetData)), merged.flushIDs)
		if err := b.storage.Write(ctx, storagePath, parquetData); err != nil {
			// The write may still land (#1635): name the key for noteFailedWrite.
			// And report it, as a file that is there would be: if it did
			// land, queries must not keep a list made without it (#1757);
			// if it did not, they list once more for nothing.
			b.filePublished(database, measurement, minTime)
			return &failedStorageWrite{err: fmt.Errorf("failed to write to storage: %w", err), path: storagePath, size: int64(len(parquetData))}
		}
		// The file is readable from here: tell the query layer before
		// anything else, so no query plans without it for longer (#1757).
		b.filePublished(database, measurement, minTime)
		observePublishDelay(merged.bufferedAt)
		b.registerFieldSchema(ctx, database, measurement, fileSchema, sorted.TagColumns, storagePath)

		// Register file in tiering metadata for query routing. On a fresh
		// context, as the multi-hour path does (#1698/#1700): the file's
		// context has been spent on the PUT, and a slow one must not starve
		// the tiering record. Nor cancelled with the flush: a PUT that
		// completed as Close's budget ran out (LocalBackend ignores its
		// context) is stored. Without the row, the file is left out of a
		// cold-only measurement's reads until the next tier scan.
		regCtx, cancelReg := b.fileContext(context.WithoutCancel(ctx))
		if !b.registerFileInTiering(regCtx, database, measurement, storagePath, minTime, int64(len(parquetData)), parquetSumHex, groupCoverage(group, 1)) {
			merged.tierUnregistered = true // #1759
		}
		cancelReg()

		b.totalRecordsWritten.Add(int64(recordCount))
		b.totalFlushes.Add(1)
		b.publishBufferMetrics()

		flushDuration := time.Since(startTime)
		msgType := getFlushMessageType(flushType)

		b.logger.Info().
			Str("buffer_key", bufferKey).
			Str("storage_path", storagePath).
			Int("records", recordCount).
			Int("size_bytes", len(parquetData)).
			Dur("flush_duration", flushDuration).
			Strs("sort_keys", sortKeys).
			Msgf("%s completed (single hour, data_time)", msgType)

		return nil
	}

	// Multiple hours - now (and only now) build the per-hour index buckets. This is the
	// allocation-heavy path, but a multi-hour flush is the uncommon backfill/clock-skew
	// case, so paying for the full bucketing here keeps the common single-hour path cheap.
	hourBuckets, _, _, err := groupByHour(times)
	if err != nil {
		return fmt.Errorf("failed to group by hour: %w", err)
	}

	// Process each hour bucket independently
	b.logger.Info().
		Str("buffer_key", bufferKey).
		Int("num_hours", len(hourBuckets)).
		Int("total_records", recordCount).
		Msg("Splitting batch across multiple hour partitions")

	// Each hour file is registered and its rows checkpointed in the WAL as
	// soon as it is stored (#1492), so a crash before the flush's own
	// checkpoint replays only the hours not yet written, not the whole flush.
	// Registration before the checkpoint, and durable (syncRegistrations),
	// because a checkpointed row that is in no registered file is a row the
	// cluster cannot see and nothing replays (#1209).
	//
	// Registration used to wait for every hour to succeed, so that a later
	// hour's failure did not leave a registered file whose rows the WAL then
	// replayed into a second file. The checkpoint is what makes registering
	// early safe: the registered hour's rows are no longer replayed. (If the
	// checkpoint itself is dropped, replay writes them again: the at-least-
	// once case this used to be for every multi-hour flush.)
	//
	// On a coverage-enabled writer (#1207, #1498) each hour file registers
	// with the group's coverage for that file, as the deferred loop did, so
	// the manifest sees what it saw before, only sooner. The group announces
	// its files at the first stored hour and finishes as before when every
	// file has settled and the checkpoint is written. A flush that fails
	// after storing some hours tells the group (storedPartially): it settles
	// the tracker with the stored rows once those files' outcomes are in,
	// and never releases its tokens, since the other hours are still only in
	// the WAL; recovery releases the parent sequences once it has replayed
	// them, and the group releases its tokens through no path (not even a
	// refused file's resolution). The outbox hold on the group's batches
	// (every stored file's record carries the whole group's ranges) ends
	// when the last stored file leaves the outbox, registered or resolved;
	// from then on the unflushed hours are protected by the parent sequences
	// alone, as on a writer without coverage.
	//
	// Without a WAL (#1693) each hour file is registered as it is stored too,
	// for a different reason: nothing replays its rows, so a stored file is
	// their only copy and registering it later, or never (a later hour
	// failing), only hides it from tiering and the cluster manifest. There is
	// no checkpoint and no coverage then, and no per-hour sync: registrations
	// are not synced without a WAL (syncRegistrations), an unsynced outbox
	// append survives a process crash. Only a WAL-on flush whose merged batch
	// has no row map at all (a layout the merge did not produce: spans nil
	// above) still registers after the last hour: recovery replays the whole
	// flush into new files, and an early-registered file beside its replayed
	// twin would double its rows.
	spans := merged.walSpans
	if spans != nil && spans.rows != len(times) {
		spans = nil // a layout the merge did not produce: name nothing
	}
	perHour := b.wal != nil && spans != nil
	early := perHour || b.wal == nil // register each hour file as stored (#1492, #1693)
	var storedRows, storedFiles int
	var writtenAt []bool // positions of the merged batch now in a stored file
	if early {
		writtenAt = make([]bool, len(times))
	}
	var cov *GroupCoverage // announced at the first stored hour, or after the loop
	// Stored hour files whose registration waits for the last hour (#1697),
	// with what replay must store before one of them may be removed.
	var deferredStored []deferredHandOver
	partial := func(err error) error {
		// Before the early return: a flush that stored only deferred files
		// must still hand them over (#1697).
		hctx, hcancel := b.fileContext(context.WithoutCancel(ctx))
		b.handOverDeferred(hctx, bufferKey, spans, deferredStored)
		hcancel()
		if storedFiles == 0 {
			return err
		}
		group.storedPartially(group.storedPieces(spans, writtenAt), storedFiles)
		lost := spans.lostWithoutCopy(writtenAt)
		storedNoCopy := spans.storedWithoutCopy(writtenAt)
		if spans == nil && b.wal == nil {
			// Defensive: a merged batch with no row map and no WAL (not a
			// layout the merge produces today). No row has a WAL copy, so
			// every row not in a stored file is lost, which lostWithoutCopy
			// cannot see without spans.
			lost = len(times) - storedRows
			storedNoCopy = storedRows
		}
		return &flushPartialError{Err: err, StoredRows: storedRows, StoredFiles: storedFiles, LostWithoutWAL: lost, StoredWithoutWAL: storedNoCopy, Checkpointed: perHour}
	}

	type tieringEntry struct {
		storagePath string
		bucketTime  time.Time
		sizeBytes   int64
		sha256Hex   string
		records     int
		pieces      []CoveragePiece
	}
	written := make([]tieringEntry, 0, len(hourBuckets))
	flushCtx := ctx // the closure below shadows ctx with the hour file's

	// Which hour files register as they are stored (#1492, #1693) and which
	// wait for the last hour (#1697). With a WAL, a file registered early
	// must have every row checkpointed with it: a row it holds that the
	// checkpoint cannot name is replayed if a later hour fails, into a second
	// file beside the registered one. Such a file is deferred: stored, not
	// registered, no row checkpoint and no flush intent (an intent naming
	// some of its rows would let recovery adopt it, skip those rows and keep
	// the rest twice, #1646); registered after the last hour, before the
	// flush's own checkpoint; and, if the flush fails part-way, handed to the
	// ambiguous-write ledger (#1635), which removes it only once replay has
	// stored every row it holds. Deferred only when that need can be named:
	// a file with a row that has no WAL copy is that row's only copy, and a
	// row whose record carries no tracked token (a content hash, an
	// identity-less recovery replay) cannot be matched by replay; those files
	// keep the early path and its at-least-once replay. Deferred hours are
	// written last, so a failure on an early hour leaves nothing to hand over.
	type hourPlan struct {
		id       int64
		bucket   *hourBucket
		deferred bool
	}
	plans := make([]hourPlan, 0, len(hourBuckets))
	for hourID, bucket := range hourBuckets {
		hp := hourPlan{id: hourID, bucket: bucket}
		if perHour {
			// No allocation here: the checkpoint ranges are built per hour
			// below, a deferred file's need only if the flush fails.
			_, hp.deferred = spans.classifyHour(bucket.indices, maxRowCheckpointRanges)
		}
		plans = append(plans, hp)
	}
	sort.SliceStable(plans, func(i, j int) bool {
		if plans[i].deferred != plans[j].deferred {
			return !plans[i].deferred
		}
		return plans[i].id < plans[j].id
	})

	for _, hp := range plans {
		hourID, bucket := hp.id, hp.bucket
		// Stop between hour files once the flush is cancelled (Close() cancels
		// flushParent when its budget runs out): LocalBackend.Write ignores its
		// context, so without this the loop would keep storing files whose
		// registration and checkpoint then fail on the cancelled context.
		if err := ctx.Err(); err != nil {
			return partial(fmt.Errorf("flush stopped before hour %d: %w", hourID, err))
		}
		// Each hour file has its own flushTimeout (#1692).
		fileCtx, cancelFile := b.fileContext(ctx)
		err := func(ctx context.Context) error {
			defer cancelFile()
			// Save count before clearing indices
			splitRecordCount := len(bucket.indices)

			// Extract rows for this hour using the index list
			hourBatch := sliceTypedColumnBatchByIndices(merged, bucket.indices)

			// Sort this hour's data by configured sort keys
			sorted := b.sortFlushBatch(database, measurement, hourBatch, sortKeys)

			// Write Parquet file for this hour
			parquetData, fileSchema, err := b.writer.writeParquetColumnarWithSchema(ctx, measurement, sorted.Data, sorted.Validity, fileTags, sorted.DedupTime, decimalCols, columnTypes)
			if err != nil {
				return partial(fmt.Errorf("failed to write Parquet for hour %d: %w", hourID, err))
			}

			// Use bucket's minTime for path generation (convert hourID to time only here)
			bucketTime := hourIDToTime(hourID)
			storagePath := b.generateStoragePath(database, measurement, bucketTime)

			// Compute SHA-256 of the Parquet buffer for peer replication checksum.
			// See the single-hour branch above for rationale.
			parquetSum := sha256.Sum256(parquetData)
			parquetSumHex := hex.EncodeToString(parquetSum[:])

			var ranges []string // the row checkpoint (early path, #1492)
			if perHour && !hp.deferred {
				ranges = spans.rangesIn(bucket.indices)
				// Only with the row map: the file's own rows are named. Without
				// it the flush's identities name rows of every hour file, and
				// adopting one file would skip the others' rows (#1646). Never
				// for a deferred file (above).
				b.recordFlushIntent(storagePath, int64(len(parquetData)), ranges)
			}
			if err := b.storage.Write(ctx, storagePath, parquetData); err != nil {
				// The write may still land (#1635): reported as if it had
				// (#1757, as on the single-hour path).
				b.filePublished(database, measurement, bucketTime)
				// With the row map, name this
				// file's rows; without it the flush's identities cover them.
				fw := &failedStorageWrite{err: fmt.Errorf("failed to write to storage for hour %d: %w", hourID, err), path: storagePath, size: int64(len(parquetData))}
				if perHour {
					// Every row of the file named, or none: a row left out
					// would be deleted with the file once the others are
					// stored again. Empty is never recorded. A deferred file
					// is named by its need (#1697).
					fw.rows = []string{}
					if hp.deferred {
						if need, ok := spans.deferredNeed(bucket.indices); ok {
							fw.rows = need
						}
					} else if rangeRows(ranges) == len(bucket.indices) {
						fw.rows = ranges
					}
				}
				return partial(fw)
			}
			// Readable from here, whether it is registered now or after the
			// last hour (#1757).
			b.filePublished(database, measurement, bucketTime)
			b.registerFieldSchema(ctx, database, measurement, fileSchema, sorted.TagColumns, storagePath)

			if early && !hp.deferred {
				observePublishDelay(merged.bufferedAt)
				if cov == nil {
					cov = groupCoverage(group, len(hourBuckets)) // nil without coverage (always without a WAL)
				}
				// Its own bound, as the deferred loop below gives it: the hour
				// file's context has been spent on the PUT, and a slow one
				// must not starve the tiering record.
				// Not cancelled with the flush either: a PUT that completed
				// as Close's budget ran out (LocalBackend ignores its
				// context) is stored, and without a WAL its only copy.
				regCtx, cancelReg := b.fileContext(context.WithoutCancel(flushCtx))
				if !b.registerFileInTiering(regCtx, database, measurement, storagePath, bucketTime, int64(len(parquetData)), parquetSumHex, cov.forFile(group.piecesAt(bucket.indices))) {
					merged.tierUnregistered = true // #1759
				}
				cancelReg()
				checkpointed := false
				if perHour {
					b.syncRegistrations()
					b.ambiguous.stored(ranges) // #1635, as in completeFlush
					checkpointed = b.checkpointRows(ctx, ranges)
				}
				for _, i := range bucket.indices {
					writtenAt[i] = true
				}
				storedRows += splitRecordCount
				storedFiles++
				b.totalRecordsWritten.Add(int64(splitRecordCount))
				b.totalFlushes.Add(1)
				ev := b.logger.Info().
					Str("buffer_key", bufferKey).
					Str("storage_path", storagePath).
					Int64("hour_id", hourID).
					Int("records", splitRecordCount).
					Int("size_bytes", len(parquetData))
				if perHour {
					ev = ev.Int("row_ranges", len(ranges)).Bool("rows_checkpointed", checkpointed)
				}
				ev.Msg("Wrote hour partition and registered it")
				return nil
			}

			written = append(written, tieringEntry{
				storagePath: storagePath,
				bucketTime:  bucketTime,
				sizeBytes:   int64(len(parquetData)),
				sha256Hex:   parquetSumHex,
				records:     splitRecordCount,
				pieces:      group.piecesAt(bucket.indices),
			})
			if hp.deferred {
				size := int64(len(parquetData))
				deferredStored = append(deferredStored, deferredHandOver{
					path: storagePath, size: size, indices: bucket.indices,
					// Registers it as the post-loop pass would, without the
					// flush's coverage group (long settled by then), if its
					// rows are not seen replayed (deferredWriteMaxAge, Close)
					// or the ledger cannot take it.
					register: func(ctx context.Context) {
						b.registerFileInTiering(ctx, database, measurement, storagePath, bucketTime, size, parquetSumHex, nil)
						b.syncRegistrations()
					},
				})
			}

			b.logger.Info().
				Str("buffer_key", bufferKey).
				Str("storage_path", storagePath).
				Int64("hour_id", hourID).
				Int("records", splitRecordCount).
				Int("size_bytes", len(parquetData)).
				Bool("deferred", hp.deferred).
				Msg("Wrote hour partition")
			return nil
		}(fileCtx)
		if err != nil {
			return err
		}
	}

	// All hours written successfully — now register the files that waited:
	// every file without a WAL row map, and the deferred ones (#1697). The
	// flush's own sync and checkpoint follow in completeFlush (#1209).
	totalWritten := storedRows
	if cov == nil {
		// Exactly once per flush: a group is announced by its first
		// registration, and a flush whose every file was deferred registers
		// none until here (#1697). groupCoverage mints a new group each call.
		cov = groupCoverage(group, len(hourBuckets))
	}
	for _, e := range written {
		// Its own bound (#1692), and not cancelled with the flush: the file
		// is stored and its rows are about to be checkpointed (#1698).
		regCtx, cancelReg := b.fileContext(context.WithoutCancel(flushCtx))
		// Observed here and not at its write: a file that waited is only
		// kept once every hour of the flush is stored (publish_delay.go).
		observePublishDelay(merged.bufferedAt)
		if !b.registerFileInTiering(regCtx, database, measurement, e.storagePath, e.bucketTime, e.sizeBytes, e.sha256Hex, cov.forFile(e.pieces)) {
			merged.tierUnregistered = true // #1759
		}
		cancelReg()
		totalWritten += e.records
	}

	// The early files counted themselves as they were stored.
	b.totalRecordsWritten.Add(int64(totalWritten - storedRows))
	b.totalFlushes.Add(int64(len(written)))
	b.publishBufferMetrics()

	flushDuration := time.Since(startTime)
	msgType := getFlushMessageType(flushType)

	b.logger.Info().
		Str("buffer_key", bufferKey).
		Int("num_files", len(hourBuckets)).
		Int("total_records", totalWritten).
		Dur("flush_duration", flushDuration).
		Msgf("%s completed (multi-hour split, data_time)", msgType)

	return nil
}

// flushPartSync flushes one class of a split synchronous flush.
func (b *ArrowBuffer) flushPartSync(ctx context.Context, bufferKey, database, measurement string, p flushPart, res *taskResult) error {
	tally := outcomeTallyOf(p.records) // #1888, #1759
	merged, err := b.mergeBatchesForFlush(measurement, p.records)
	if err != nil {
		b.logFlushFailure(err, bufferKey, p.rows, recordsWithoutWALCopy(p.records, p.rows))
		b.noteOutcomeFailure(tally, err)
		b.markFlushFailure()
		res.fail() // #1760
		p.group.failed()
		return fmt.Errorf("failed to merge batches: %w", err)
	}
	merged.flushIDs = p.walHashes // #1646
	merged.bufferedAt = p.bufferedAt
	if err := b.flushBufferLockedDataTime(ctx, bufferKey, database, measurement, merged, p.rows, time.Now().UTC(), p.group); err != nil {
		need, named := walNeedOf(p.records)
		b.noteFailedWrite(err, need, named)
		b.logFlushFailure(err, bufferKey, p.rows, recordsWithoutWALCopy(p.records, p.rows))
		b.noteOutcomeFailure(tally, err)
		b.markFlushFailure()
		res.fail() // #1760
		p.group.failed()
		return err
	}
	b.completeFlush(p.walHashes, p.group)
	b.noteOutcomeSettled(tally, !merged.tierUnregistered) // #1759; never deferred
	res.settle(!merged.tierUnregistered)                  // #1760
	return nil
}

// flushBufferLocked writes buffered data to Parquet and storage (synchronous version for periodic flush)
// Note: Caller must hold shard.mu lock
func (b *ArrowBuffer) flushBufferLocked(ctx context.Context, shard *bufferShard, bufferKey, database, measurement string) error {
	e := b.extractBufferLocked(shard, bufferKey)
	if e == nil {
		return nil
	}
	// Release lock before expensive operations
	shard.mu.Unlock()
	if flushUnlockedHook != nil {
		flushUnlockedHook(bufferKey)
	}
	err := b.writeExtracted(ctx, e, bufferKey, database, measurement)
	// Re-acquire lock for caller
	shard.mu.Lock()
	return err
}

// extractedFlush is a buffer taken out of its shard for a synchronous write:
// everything flushBufferLocked does under shard.mu, carried to the I/O that
// runs without it. Split out so the aged sweep can extract every aged buffer
// of a shard under one lock hold and then write them concurrently (#1632).
type extractedFlush struct {
	records        []interface{}
	recordCount    int
	walHashes      []string
	group          *flushGroup
	trackingID     uint64
	estimatedBytes int64
	taskID         uint64
	bufferedAt     time.Time // the buffer's start time (publish_delay.go)
}

// extractBufferLocked removes bufferKey's batches from the shard and registers
// the write that will carry them, or returns nil when there is nothing to
// write (clearing any stale tracking entries). Caller holds shard.mu and MUST
// pass a non-nil result to writeExtracted: the records are no longer in the
// buffer, and the async-flush task registered here is completed only there.
func (b *ArrowBuffer) extractBufferLocked(shard *bufferShard, bufferKey string) *extractedFlush {
	batches, exists := shard.buffers[bufferKey]
	if !exists || len(batches) == 0 {
		// Clean up stale tracking entries even if buffer is empty.
		//
		// deferredKeys has to go too. A key left here with no bufferStartTimes
		// entry is UNCOLLECTABLE: oldestDeferred skips any key whose start time is
		// missing, so it is never selected, and only a selected key reaches the
		// cleanup in enqueueOrDeferLocked. It would then sit in
		// arc_buffer_deferred_buffers and GetStats forever.
		delete(shard.deferredKeys, bufferKey)
		delete(shard.buffers, bufferKey)
		delete(shard.bufferStartTimes, bufferKey)
		delete(shard.bufferRecordCounts, bufferKey)
		delete(shard.bufferSchemas, bufferKey)
		return nil
	}

	// Get record count before clearing buffer
	recordCount := shard.bufferRecordCounts[bufferKey]
	walHashes := collectWALHashes(batches)
	e := &extractedFlush{
		recordCount:    recordCount,
		walHashes:      walHashes,
		group:          b.newFlushGroup(bufferKey, batches, walHashes),
		trackingID:     b.trackFlush(shard.bufferStartTimes[bufferKey]),
		estimatedBytes: estimateBufferedBatchesBytes(batches),
		bufferedAt:     shard.bufferStartTimes[bufferKey],
	}

	// Extract records to flush (hold lock for minimal time)
	e.records = make([]interface{}, len(batches))
	copy(e.records, batches)

	// Clear buffer immediately
	delete(shard.deferredKeys, bufferKey)
	delete(shard.buffers, bufferKey)
	delete(shard.bufferStartTimes, bufferKey)
	delete(shard.bufferRecordCounts, bufferKey)
	delete(shard.bufferSchemas, bufferKey)

	// Account for direct (aged/periodic) storage writes as well as queued ones.
	// Register before releasing shard.mu so a concurrent recovery fence cannot
	// miss this flush after observing the extracted buffer as empty.
	e.taskID = b.beginAsyncFlushTask(bufferKey)
	// A detach (D2, #1760): recorded inside the caller's shard.mu hold, like
	// D1, and never on the empty-cleanup return above (no rows left).
	if l := b.ledger.Load(); l != nil {
		l.recordDetach(bufferKey, e.taskID)
	}
	// D2 task tracking (#1760): recorded inside the caller's shard.mu hold.
	// Not after the caller's unlock (flushBufferLocked, extractAged): a
	// snapshot in that gap would see the key neither buffered nor in flight.
	if tr := b.tracking.Load(); tr != nil {
		tr.record(bufferKey, e.taskID)
	}

	// The records have left the buffer and never enter the flush queue, so
	// they count as in flight until the write ends; otherwise no gauge sees a
	// synchronous flush (FlushAll, the flush before a DELETE, Close) at all.
	b.adjustFlushRecordMetrics(0, int64(recordCount))
	return e
}

// writeExtracted writes an extracted buffer. Called WITHOUT shard.mu. Always
// completes the task and releases the accounting extractBufferLocked took.
func (b *ArrowBuffer) writeExtracted(ctx context.Context, e *extractedFlush, bufferKey, database, measurement string) error {
	recordCount, recordsToFlush, walHashes, group := e.recordCount, e.records, e.walHashes, e.group
	defer func() {
		b.untrackFlush(e.trackingID)
		b.bufferBytesBuffered.Add(-e.estimatedBytes)
	}()
	defer b.adjustFlushRecordMetrics(0, -int64(recordCount))
	tr := b.tracking.Load()
	var res *taskResult
	if tr != nil {
		res = new(taskResult)
	}
	// R2 (#1760): every path below resolves, then completes; never deferred,
	// so a panicking write stays unresolved.
	completeTask := func() {
		if tr != nil {
			tr.resolve(bufferKey, e.taskID, res.outcome())
		}
		b.completeAsyncFlushTask(e.taskID)
	}

	if parts := b.splitForCoverage(bufferKey, recordsToFlush); parts != nil {
		// Each class is its own group and file set (flush_split.go).
		var first error
		for _, p := range parts {
			p.bufferedAt = e.bufferedAt
			if err := b.flushPartSync(ctx, bufferKey, database, measurement, p, res); err != nil && first == nil {
				first = err
			}
		}
		completeTask()
		return first
	}

	// Merge typed column batches
	tally := outcomeTallyOf(recordsToFlush) // #1888, #1759
	merged, err := b.mergeBatchesForFlush(measurement, recordsToFlush)
	if err != nil {
		b.logFlushFailure(err, bufferKey, recordCount, recordsWithoutWALCopy(recordsToFlush, recordCount))
		b.noteOutcomeFailure(tally, err)
		b.markFlushFailure()
		res.fail() // #1760
		group.failed()
		completeTask()
		return fmt.Errorf("failed to merge batches: %w", err)
	}

	// Flush with data timestamp partitioning
	startTime := time.Now().UTC()
	merged.flushIDs = walHashes // #1646
	merged.bufferedAt = e.bufferedAt
	if err := b.flushBufferLockedDataTime(ctx, bufferKey, database, measurement, merged, recordCount, startTime, group); err != nil {
		need, named := walNeedOf(recordsToFlush)
		b.noteFailedWrite(err, need, named)
		b.logFlushFailure(err, bufferKey, recordCount, recordsWithoutWALCopy(recordsToFlush, recordCount))
		b.noteOutcomeFailure(tally, err)
		b.markFlushFailure()
		res.fail() // #1760
		group.failed()
		completeTask()
		return err
	}
	b.completeFlush(walHashes, group)
	b.noteOutcomeSettled(tally, !merged.tierUnregistered) // #1759; never deferred, before the task completes
	res.settle(!merged.tierUnregistered)                  // #1760
	completeTask()
	return nil
}

// flushBufferLockedDataTime flushes with data_time partitioning (sync path)
func (b *ArrowBuffer) flushBufferLockedDataTime(ctx context.Context, bufferKey, database, measurement string, merged *TypedColumnBatch, recordCount int, startTime time.Time, group *flushGroup) error {
	return b.flushPartitionedData(ctx, bufferKey, database, measurement, merged, recordCount, flushTypeSync, startTime, group)
}

// mergeBatches merges multiple column batches into a single TypedColumnBatch.
// OPTIMIZATION: Pre-allocate merged arrays to avoid O(n²) append reallocations
// Handles sparse columns (schema evolution) by marking missing positions as null via validity bitmaps.
func (b *ArrowBuffer) mergeBatches(batches []interface{}) (*TypedColumnBatch, error) {
	if len(batches) == 0 {
		return nil, fmt.Errorf("no batches to merge")
	}

	// If only one batch, return it directly
	if len(batches) == 1 {
		if tcb, ok := batches[0].(*TypedColumnBatch); ok {
			tcb.walSpans = walRowSpansOf(batches)
			return tcb, nil
		}
		// Legacy: bare map without validity (e.g. from WAL replay)
		if cols, ok := batches[0].(map[string]interface{}); ok {
			return &TypedColumnBatch{Data: cols, Validity: nil}, nil
		}
		return nil, fmt.Errorf("invalid batch type: %T", batches[0])
	}

	// PHASE 1: Calculate total rows from time column and collect column type info
	type colInfo struct {
		colType string // "int64", "float64", "string", "bool", "decimal128"
	}
	colTypes := make(map[string]colInfo)
	totalRows := 0

	// Track which columns have validity bitmaps and which batches have which columns
	hasAnyValidity := false

	// Union of tag columns across all batches (for Parquet metadata)
	tagColumnSet := make(map[string]struct{})
	// Dedup-time marker: the merged output carries it if ANY batch did. It
	// marks continuous-query output, which opts the file into exact-row dedup
	// at compaction (#1232) — and exact-row dedup never deletes a row that
	// differs from the others, so marking a mix is safe.
	mergedDedupTime := false

	// First pass: count total rows using time column
	for _, batch := range batches {
		var cols map[string]interface{}
		switch b := batch.(type) {
		case *TypedColumnBatch:
			cols = b.Data
			if len(b.Validity) > 0 {
				hasAnyValidity = true
			}
			for _, tag := range b.TagColumns {
				tagColumnSet[tag] = struct{}{}
			}
			if b.DedupTime {
				mergedDedupTime = true
			}
		case map[string]interface{}:
			cols = b
		default:
			return nil, fmt.Errorf("invalid batch type: %T", batch)
		}

		// Count rows from time column (always present)
		if timeCol, ok := cols["time"].([]int64); ok {
			totalRows += len(timeCol)
		}

		// Collect column types
		for name, col := range cols {
			if unstoredColumn(name) {
				continue // never written, and its type may differ per batch
			}
			if _, seen := colTypes[name]; !seen {
				var ct string
				switch col.(type) {
				case []int64:
					ct = "int64"
				case []float64:
					ct = "float64"
				case []string:
					ct = "string"
				case [][]byte:
					ct = "binary"
				case []bool:
					ct = "bool"
				case []decimal128.Num:
					ct = "decimal128"
				default:
					return nil, fmt.Errorf("unsupported column type: %T", col)
				}
				colTypes[name] = colInfo{colType: ct}
			}
		}
	}

	// Determine if we need validity tracking.
	// Needed if: any batch already has validity, OR columns are sparse across batches.
	// Check sparsity: if any batch doesn't have all columns, those positions are null.
	hasSparseColumns := false
	for _, batch := range batches {
		var cols map[string]interface{}
		switch b := batch.(type) {
		case *TypedColumnBatch:
			cols = b.Data
		case map[string]interface{}:
			cols = b
		}
		stored := 0
		for name := range cols {
			if !unstoredColumn(name) {
				stored++
			}
		}
		if stored < len(colTypes) {
			hasSparseColumns = true
			break
		}
	}
	needsValidity := hasAnyValidity || hasSparseColumns

	// PHASE 2: Pre-allocate ALL columns to totalRows (handles sparse columns)
	merged := make(map[string]interface{}, len(colTypes))
	var mergedValidity map[string][]bool
	if needsValidity {
		mergedValidity = make(map[string][]bool, len(colTypes))
	}

	for name, info := range colTypes {
		switch info.colType {
		case "int64":
			merged[name] = make([]int64, totalRows)
		case "float64":
			merged[name] = make([]float64, totalRows)
		case "string":
			merged[name] = make([]string, totalRows)
		case "binary":
			merged[name] = make([][]byte, totalRows)
		case "bool":
			merged[name] = make([]bool, totalRows)
		case "decimal128":
			merged[name] = make([]decimal128.Num, totalRows)
		}
		if needsValidity {
			// Initialize all positions as invalid (null). Positions with data get set to true below.
			mergedValidity[name] = make([]bool, totalRows)
		}
	}

	// PHASE 3: Copy data at correct row offsets (not per-column offsets)
	rowOffset := 0
	for _, batch := range batches {
		var cols map[string]interface{}
		var batchValidity map[string][]bool
		switch b := batch.(type) {
		case *TypedColumnBatch:
			cols = b.Data
			batchValidity = b.Validity
		case map[string]interface{}:
			cols = b
		}

		// Determine batch size from time column
		batchRows := 0
		if timeCol, ok := cols["time"].([]int64); ok {
			batchRows = len(timeCol)
		}

		// Copy each column's data at the current row offset
		for name, col := range cols {
			if unstoredColumn(name) {
				continue
			}
			switch v := col.(type) {
			case []int64:
				copy(merged[name].([]int64)[rowOffset:], v)
			case []float64:
				copy(merged[name].([]float64)[rowOffset:], v)
			case []string:
				copy(merged[name].([]string)[rowOffset:], v)
			case [][]byte:
				copy(merged[name].([][]byte)[rowOffset:], v)
			case []bool:
				copy(merged[name].([]bool)[rowOffset:], v)
			case []decimal128.Num:
				copy(merged[name].([]decimal128.Num)[rowOffset:], v)
			}

			// Copy validity bitmap for this column
			if needsValidity {
				dest := mergedValidity[name][rowOffset : rowOffset+batchRows]
				if batchValidity != nil {
					srcValid, ok := batchValidity[name]
					if ok && srcValid != nil {
						// Batch has explicit validity for this column — copy it
						copy(dest, srcValid)
					} else {
						// Either the column has no validity entry, or entry is nil
						// (contract: nil entry = all valid). Either way: all valid.
						for i := range dest {
							dest[i] = true
						}
					}
				} else {
					// Batch has no validity tracking at all → all valid
					for i := range dest {
						dest[i] = true
					}
				}
			}
		}
		// Sparse columns that don't exist in this batch keep validity=false (null)
		// at positions [rowOffset : rowOffset+batchRows] — no action needed.

		rowOffset += batchRows
	}

	// Optimization: strip validity entries that are all-true (no nulls)
	if mergedValidity != nil {
		for name, valid := range mergedValidity {
			allValid := true
			for _, v := range valid {
				if !v {
					allValid = false
					break
				}
			}
			if allValid {
				delete(mergedValidity, name)
			}
		}
		if len(mergedValidity) == 0 {
			mergedValidity = nil
		}
	}

	// Collect merged tag columns
	var mergedTagColumns []string
	if len(tagColumnSet) > 0 {
		mergedTagColumns = make([]string, 0, len(tagColumnSet))
		for tag := range tagColumnSet {
			mergedTagColumns = append(mergedTagColumns, tag)
		}
	}

	return &TypedColumnBatch{Data: merged, Validity: mergedValidity, TagColumns: mergedTagColumns, DedupTime: mergedDedupTime, walSpans: walRowSpansOf(batches)}, nil
}

// sortColumnsByTime sorts all columns by the time column in-place
// Returns the sorted columns and any error encountered
func sortColumnsByTime(columns map[string]interface{}) (map[string]interface{}, error) {
	// Delegate to multi-key sort with just "time" key
	return sortColumnsByKeys(columns, []string{"time"})
}

// sortColumnsByKeys sorts columns by multiple keys (e.g., sensor_id, then time)
// Returns the sorted columns and any error encountered
func sortColumnsByKeys(columns map[string]interface{}, sortKeys []string) (map[string]interface{}, error) {
	sorted, _, err := sortColumnsByKeysWithPermutation(columns, sortKeys)
	return sorted, err
}

// sortColumnsByKeysWithPermutation sorts columns and returns the permutation indices used.
// The permutation can be applied to validity bitmaps or other parallel arrays by the caller,
// avoiding a second sort pass. nil indices with a nil error mean the rows were already in
// order (the identity) and the columns are returned as they are.
func sortColumnsByKeysWithPermutation(columns map[string]interface{}, sortKeys []string) (map[string]interface{}, []int, error) {
	if len(sortKeys) == 0 {
		return nil, nil, fmt.Errorf("no sort keys provided")
	}

	// FAST PATH: Time-only sort (most common case) - avoid multi-key overhead
	if len(sortKeys) == 1 && sortKeys[0] == "time" {
		sorted, indices, err := sortColumnsByTimeOnlyWithPermutation(columns)
		return sorted, indices, err
	}

	// Validate all sort keys exist and cache column pointers
	cachedCols := make([]interface{}, len(sortKeys))
	for i, key := range sortKeys {
		col, exists := columns[key]
		if !exists {
			return nil, nil, fmt.Errorf("sort key column not found: %s", key)
		}
		cachedCols[i] = col
	}

	// Get first column to determine row count
	var n int
	for _, col := range columns {
		switch c := col.(type) {
		case []int64:
			n = len(c)
		case []float64:
			n = len(c)
		case []string:
			n = len(c)
		case [][]byte:
			n = len(c)
		case []bool:
			n = len(c)
		case []decimal128.Num:
			n = len(c)
		}
		if n > 0 {
			break
		}
	}

	if n == 0 {
		return columns, nil, nil
	}

	// Stable linear-time sort by the keys (see sort_multikey.go). nil
	// indices means already in order: the identity, as the time-only path
	// returns.
	indices, ok := multiKeyPermutation(cachedCols, n)
	if ok && indices == nil {
		return columns, nil, nil
	}
	if !ok {
		// A key column of a type the linear sort does not handle: the
		// comparison sort, as before.
		indices = make([]int, n)
		for i := range indices {
			indices[i] = i
		}
		sort.Slice(indices, func(i, j int) bool {
			return compareMultiKeyCached(cachedCols, indices[i], indices[j])
		})
	}

	// Apply permutation to all columns
	result := make(map[string]interface{}, len(columns))
	for colName, colData := range columns {
		result[colName] = applyPermutation(colData, indices)
	}

	return result, indices, nil
}

// sortColumnsByTimeOnly is an optimized path for time-only sorting.
// Avoids the multi-key comparator overhead for the common case.
func sortColumnsByTimeOnly(columns map[string]interface{}) (map[string]interface{}, error) {
	sorted, _, err := sortColumnsByTimeOnlyWithPermutation(columns)
	return sorted, err
}

// sortColumnsByTimeOnlyWithPermutation sorts by time and returns the permutation used.
// Returns nil indices when data is already sorted (no permutation needed).
func sortColumnsByTimeOnlyWithPermutation(columns map[string]interface{}) (map[string]interface{}, []int, error) {
	timeCol, exists := columns["time"]
	if !exists {
		return nil, nil, fmt.Errorf("time column not found")
	}

	times, ok := timeCol.([]int64)
	if !ok {
		return nil, nil, fmt.Errorf("time column is not []int64")
	}

	n := len(times)
	if n == 0 {
		return columns, nil, nil
	}

	// Compute the time-ordering permutation. permuteByTime returns nil when the
	// data is already sorted (identity), letting callers skip rematerialization.
	indices := permuteByTime(times)
	if indices == nil {
		return columns, nil, nil // already sorted — nil indices signals identity permutation
	}

	// Apply permutation to all columns
	result := make(map[string]interface{}, len(columns))
	for colName, colData := range columns {
		result[colName] = applyPermutation(colData, indices)
	}

	return result, indices, nil
}

// radixSkipThreshold: below this row count the comparison sort wins (radix's fixed
// per-pass overhead isn't amortized), so permuteByTime uses sort.Slice for small buffers.
const radixSkipThreshold = 4096

// permuteByTime returns the permutation that sorts times ascending, or nil when the
// data is already sorted (identity permutation — callers skip rematerialization).
//
// The merged 5M-row flush buffer is, under concurrent producers, effectively unordered:
// rows from many in-flight batches interleave at the row level as they append to the
// shared buffer (the 2026-06-22 profile measured ~2.5M sorted runs in a 5M-row buffer,
// i.e. no exploitable run structure). The previous closure-based sort.Slice cost ~6.9%
// of total CPU on this path. The keys are int64 microsecond timestamps, so an LSD radix
// sort wins decisively (no comparisons; the near-constant high bytes are skipped per
// pass): measured ~5x faster than sort.Slice (796ms -> 157ms on 5M rows). Negative
// (pre-epoch) timestamps are handled via radixSortBias.
//
// The already-sorted check is kept first: in-order single-producer ingest stays an O(n)
// scan with zero permutation work.
func permuteByTime(times []int64) []int {
	n := len(times)
	if n == 0 {
		return nil
	}

	// FAST PATH: already sorted (single in-order producer) — identity permutation.
	alreadySorted := true
	for i := 1; i < n; i++ {
		if times[i] < times[i-1] {
			alreadySorted = false
			break
		}
	}
	if alreadySorted {
		return nil
	}

	// Small buffers: comparison sort beats radix's fixed per-pass cost.
	if n < radixSkipThreshold {
		return permuteByTimeSort(times)
	}

	return radixPermuteByTime(times)
}

// permuteByTimeSort is the comparison-sort path for small buffers.
func permuteByTimeSort(times []int64) []int {
	n := len(times)
	indices := make([]int, n)
	for i := range indices {
		indices[i] = i
	}
	sort.Slice(indices, func(i, j int) bool {
		return times[indices[i]] < times[indices[j]]
	})
	return indices
}

// radixSortBias maps a signed int64 to its order-preserving unsigned key by flipping the
// sign bit: int64 min -> 0, int64 max -> max. This lets an unsigned LSD radix sort produce
// correct ascending order even when timestamps are negative (pre-1970, which Line Protocol
// and MessagePack both accept — see #312). Without it, negatives' set sign bit would sort
// them after positives.
func radixSortBias(t int64) uint64 {
	return uint64(t) ^ 0x8000000000000000 // flip the sign bit
}

// radixPermuteByTime returns the ascending-time permutation via an LSD radix sort over
// the int64 timestamps (8 passes of 8 bits), using radixSortBias so negative (pre-epoch)
// timestamps order correctly. Passes where every key shares one byte value are skipped,
// which makes the near-constant high-order bytes (all timestamps near "now") almost free.
// Stable, which keeps equal-timestamp rows in arrival order.
func radixPermuteByTime(times []int64) []int {
	n := len(times)
	if n == 0 {
		// Defensive: permuteByTime already short-circuits empty input, but guard here
		// too so a direct caller can't trip the times[src[0]] index below.
		return nil
	}
	src := make([]int, n)
	for i := range src {
		src[i] = i
	}
	dst := make([]int, n)

	var count [256]int
	for shift := uint(0); shift < 64; shift += 8 {
		count = [256]int{}
		for _, ix := range src {
			count[(radixSortBias(times[ix])>>shift)&0xff]++
		}
		// Skip this pass if all keys fall in a single bucket (e.g. constant high bytes).
		if count[(radixSortBias(times[src[0]])>>shift)&0xff] == n {
			continue
		}
		sum := 0
		for i := 0; i < 256; i++ {
			c := count[i]
			count[i] = sum
			sum += c
		}
		for _, ix := range src {
			b := (radixSortBias(times[ix]) >> shift) & 0xff
			dst[count[b]] = ix
			count[b]++
		}
		src, dst = dst, src
	}
	return src
}

// compareMultiKeyCached compares two rows by multiple sort keys using cached column pointers
// This avoids map lookups on every comparison (called O(n log n) times)
func compareMultiKeyCached(cachedCols []interface{}, i, j int) bool {
	for _, col := range cachedCols {
		switch c := col.(type) {
		case []int64:
			if c[i] < c[j] {
				return true
			}
			if c[i] > c[j] {
				return false
			}
			// Equal, continue to next key

		case []float64:
			if c[i] < c[j] {
				return true
			}
			if c[i] > c[j] {
				return false
			}

		case []string:
			if c[i] < c[j] {
				return true
			}
			if c[i] > c[j] {
				return false
			}

		case [][]byte:
			cmp := bytes.Compare(c[i], c[j])
			if cmp < 0 {
				return true
			}
			if cmp > 0 {
				return false
			}

		case []bool:
			if !c[i] && c[j] { // false < true
				return true
			}
			if c[i] && !c[j] {
				return false
			}

		case []decimal128.Num:
			if c[i].Less(c[j]) {
				return true
			}
			if c[i].Greater(c[j]) {
				return false
			}
		}
	}

	// All keys equal
	return false
}

// applyPermutation reorders a column according to permutation indices
func applyPermutation(colData interface{}, indices []int) interface{} {
	switch col := colData.(type) {
	case []int64:
		result := make([]int64, len(indices))
		for i, idx := range indices {
			result[i] = col[idx]
		}
		return result

	case []float64:
		result := make([]float64, len(indices))
		for i, idx := range indices {
			result[i] = col[idx]
		}
		return result

	case []string:
		result := make([]string, len(indices))
		for i, idx := range indices {
			result[i] = col[idx]
		}
		return result

	case [][]byte:
		result := make([][]byte, len(indices))
		for i, idx := range indices {
			result[i] = col[idx]
		}
		return result

	case []bool:
		result := make([]bool, len(indices))
		for i, idx := range indices {
			result[i] = col[idx]
		}
		return result

	case []decimal128.Num:
		result := make([]decimal128.Num, len(indices))
		for i, idx := range indices {
			result[i] = col[idx]
		}
		return result

	default:
		return colData // Unknown type, return as-is
	}
}

// sortTypedColumnBatchByKeys sorts a TypedColumnBatch by the given keys,
// keeping validity bitmaps aligned with the reordered data.
// Uses the permutation returned by sortColumnsByKeysWithPermutation to avoid
// a second sort pass when validity bitmaps need reordering.
//
// On error it returns the batch unchanged with the error; the caller decides
// what to write. It used to return the batch silently, so a key the flush had
// no column for wrote the file unsorted, not even by time.
func sortTypedColumnBatchByKeys(batch *TypedColumnBatch, sortKeys []string) (*TypedColumnBatch, error) {
	sorted, indices, err := sortColumnsByKeysWithPermutation(batch.Data, sortKeys)
	if err != nil {
		return batch, err
	}

	// nil indices means data was already sorted — no permutation needed
	if indices == nil || batch.Validity == nil {
		return &TypedColumnBatch{Data: sorted, Validity: batch.Validity, TagColumns: batch.TagColumns, DedupTime: batch.DedupTime, Signature: batch.Signature}, nil
	}

	// Apply the same permutation to validity bitmaps (no second sort)
	sortedValidity := make(map[string][]bool, len(batch.Validity))
	for name, valid := range batch.Validity {
		// Per TypedColumnBatch contract, a nil entry means "all valid" — preserve as nil.
		if valid == nil {
			sortedValidity[name] = nil
			continue
		}
		newValid := make([]bool, len(indices))
		for i, idx := range indices {
			newValid[i] = valid[idx]
		}
		sortedValidity[name] = newValid
	}

	return &TypedColumnBatch{Data: sorted, Validity: sortedValidity, TagColumns: batch.TagColumns, DedupTime: batch.DedupTime, Signature: batch.Signature}, nil
}

// sortFlushBatch sorts a flush's rows for writing. It never drops data: if the
// sort by the flush's keys fails, it logs (once a minute per measurement) and
// sorts by time alone, and if that fails too, it writes the rows as they are.
// A safety net: with keys from flushSortKeys (every one resolved against the
// flush's columns) and "time" checked as []int64, the sort has no error left
// to return today; this keeps a future one from writing a file unsorted.
func (b *ArrowBuffer) sortFlushBatch(database, measurement string, batch *TypedColumnBatch, sortKeys []string) *TypedColumnBatch {
	sorted, err := sortTypedColumnBatchByKeys(batch, sortKeys)
	if err == nil {
		return sorted
	}
	if b.warnOncePerMinute("sort-failed", database, measurement, time.Now()) {
		b.logger.Error().Err(err).
			Str("database", database).
			Str("measurement", measurement).
			Strs("sort_keys", sortKeys).
			Msg("Sorting a flush by its sort keys failed; writing it sorted by time only")
	}
	if len(sortKeys) == 1 && sortKeys[0] == "time" {
		return batch
	}
	if byTime, err := sortTypedColumnBatchByKeys(batch, []string{"time"}); err == nil {
		return byTime
	}
	return batch
}

// flushSortKeys returns the sort keys for a flush of measurement: its
// configured keys that the flush has a column for, then "time". A key with no
// column cannot be sorted on; it is left out of this flush rather than failing
// the whole sort. Names match case-insensitively, as compaction (DuckDB) binds
// them, and the flush's own spelling is used. A key configured for this
// measurement in ingest.sort_keys and missing is logged at Warn once a minute;
// one from ingest.default_sort_keys at Debug, since measurements without that
// column are normal (compaction leaves it out of the partition's order too).
// A key resolving to a column already in the list is dropped, so "Time" or
// a key listed twice does not take the multi-key sort for a time-only one.
// The result is a new slice when anything changed; otherwise it may be the
// shared config slice, which callers only read.
func (b *ArrowBuffer) flushSortKeys(database, measurement string, data map[string]interface{}) []string {
	keys := b.getSortKeys(measurement)
	var lower map[string]string // built only if a key is not an exact match
	var resolved, missing []string
	changed := false
	for i, key := range keys {
		if _, ok := data[key]; ok {
			if resolved != nil {
				resolved = append(resolved, key)
			}
			continue
		}
		if lower == nil {
			lower = make(map[string]string, len(data))
			for name := range data {
				// Two columns that differ only in case: take the smaller
				// name, so the choice does not depend on map order. Ingest
				// refuses such twins within a write and against flushed
				// files (#1342), but not across writes still in the buffer
				// (two requests each with one spelling, of any format), nor
				// when the stored spellings are unknown (field-schema
				// registry off, or no entry for the measurement); data
				// written before #1342 has them too. DuckDB may bind the
				// other one in compaction, which is harmless for an order.
				l := FoldColumnName(name)
				if prev, ok := lower[l]; !ok || name < prev {
					lower[l] = name
				}
			}
		}
		if resolved == nil {
			resolved = append(make([]string, 0, len(keys)), keys[:i]...)
		}
		changed = true
		if name, ok := lower[FoldColumnName(key)]; ok {
			resolved = append(resolved, name)
		} else {
			missing = append(missing, key)
		}
	}
	if !changed {
		return keys
	}
	resolved = dedupeKeys(resolved)
	if len(missing) == 0 {
		return resolved
	}
	_, explicit := b.sortKeysConfig[measurement]
	lvl := zerolog.DebugLevel
	if explicit {
		lvl = zerolog.WarnLevel
	}
	// Check the level before the limiter: with Debug off, a default key most
	// measurements lack would otherwise touch the limiter on every flush.
	if b.logger.GetLevel() <= lvl && b.warnOncePerMinute("sort-key-missing", database, measurement, time.Now()) {
		b.logger.WithLevel(lvl).Str("database", database).
			Str("measurement", measurement).
			Strs("missing_sort_keys", missing).
			Strs("sort_keys", resolved).
			Msg("Flushing without sort keys this data has no column for")
	}
	return resolved
}

// dedupeKeys removes repeated names, keeping the first, in place.
func dedupeKeys(keys []string) []string {
	out := keys[:0]
	for _, k := range keys {
		if !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	return out
}

// sliceTypedColumnBatchByIndices extracts rows from a TypedColumnBatch by index list,
// keeping validity bitmaps aligned.
func sliceTypedColumnBatchByIndices(batch *TypedColumnBatch, indices []int) *TypedColumnBatch {
	slicedData := sliceColumnsByIndices(batch.Data, indices)

	if batch.Validity == nil {
		return &TypedColumnBatch{Data: slicedData, Validity: nil, TagColumns: batch.TagColumns, DedupTime: batch.DedupTime, Signature: batch.Signature}
	}

	slicedValidity := make(map[string][]bool, len(batch.Validity))
	for name, valid := range batch.Validity {
		// Per TypedColumnBatch contract, a nil entry means "all valid" — preserve as nil.
		if valid == nil {
			slicedValidity[name] = nil
			continue
		}
		newValid := make([]bool, len(indices))
		validLen := len(valid)
		for i, idx := range indices {
			if idx < validLen {
				newValid[i] = valid[idx]
			}
			// else: out-of-bounds stays false (null)
		}
		slicedValidity[name] = newValid
	}

	return &TypedColumnBatch{Data: slicedData, Validity: slicedValidity, TagColumns: batch.TagColumns, DedupTime: batch.DedupTime, Signature: batch.Signature}
}

// microPerHour is the number of microseconds in one hour (3600 * 1,000,000)
const microPerHour = int64(3600_000_000)

// hourBucket represents a collection of row indices belonging to a specific hour
// Used for hash-based grouping that doesn't require globally sorted data
type hourBucket struct {
	hourID  int64 // Hour identifier (microseconds / microPerHour)
	indices []int // Row indices belonging to this hour
	minTime int64 // Minimum timestamp in this hour (microseconds)
	maxTime int64 // Maximum timestamp in this hour (microseconds)
}

// hourIDToTime converts an hourID back to a time.Time for path generation
func hourIDToTime(hourID int64) time.Time {
	return time.UnixMicro(hourID * microPerHour).UTC()
}

// HourBucketID returns the hour bucket for a microsecond timestamp, using
// floor division so the bucket is the hour that actually contains the
// timestamp. Plain integer division truncates toward zero, which puts
// pre-epoch (negative) timestamps in the wrong hour — e.g. a timestamp 1µs
// before the epoch would map to hour 0 (1970-01-01 00:00) instead of hour -1
// (1969-12-31 23:00), misfiling the row's partition (#312). For t >= 0 this
// is identical to t / microPerHour.
func HourBucketID(microTime int64) int64 {
	h := microTime / microPerHour
	// Sign check first so the modulo is short-circuited away for the common
	// non-negative case on the per-row ingest hot path.
	if microTime < 0 && microTime%microPerHour != 0 {
		h--
	}
	return h
}

// groupByHour groups row indices by hour and tracks min/max times
// Works correctly regardless of whether data is globally sorted by time
// Returns: map of hourID -> bucket, global min time, global max time
// Uses HourBucketID for fast, allocation-free hour extraction (no time.Time)
func groupByHour(times []int64) (map[int64]*hourBucket, int64, int64, error) {
	if len(times) == 0 {
		return nil, 0, 0, fmt.Errorf("empty time column")
	}

	buckets := make(map[int64]*hourBucket)
	globalMin := times[0]
	globalMax := times[0]

	// Cache the last hour's bucket to skip the map lookup for consecutive
	// same-hour timestamps. Data enters the buffer in arrival order, which for
	// a typical time-series writer is near-chronological, so the cache hits on
	// the vast majority of rows. Benchmark (1M rows): ordered ~8.0ms → ~3.6ms
	// (2.2x); the only loss is ~5% on heavily hour-interleaved input (e.g.
	// multi-tag secondary-sort spread across many hours in one flush).
	var lastID int64
	var lastBucket *hourBucket

	// Single pass: group by hour and track min/max
	for i, t := range times {
		// Update global min/max
		if t < globalMin {
			globalMin = t
		}
		if t > globalMax {
			globalMax = t
		}

		// Fast hour extraction (no time.Time allocation). Floor division so
		// pre-epoch (negative) timestamps bucket into the hour that contains
		// them rather than truncating toward the epoch (#312).
		hourID := HourBucketID(t)

		// Get or create bucket, reusing the cached one on a same-hour run.
		var bucket *hourBucket
		if i > 0 && hourID == lastID {
			bucket = lastBucket
		} else {
			var exists bool
			bucket, exists = buckets[hourID]
			if !exists {
				bucket = &hourBucket{
					hourID:  hourID,
					indices: make([]int, 0, 100), // Pre-allocate some capacity
					minTime: t,
					maxTime: t,
				}
				buckets[hourID] = bucket
			}
			lastID = hourID
			lastBucket = bucket
		}

		// Update bucket min/max (the newly-created bucket already has t as
		// both, so these comparisons are no-ops on first insert).
		if t < bucket.minTime {
			bucket.minTime = t
		}
		if t > bucket.maxTime {
			bucket.maxTime = t
		}

		// Add row index to bucket
		bucket.indices = append(bucket.indices, i)
	}

	return buckets, globalMin, globalMax, nil
}

// sliceColumnsByIndices extracts rows from all columns based on a list of indices
// Returns a new column map with only the selected rows
// Handles sparse columns (columns shorter than indices) by using zero values for out-of-bounds access
func sliceColumnsByIndices(columns map[string]interface{}, indices []int) map[string]interface{} {
	result := make(map[string]interface{}, len(columns))

	for colName, colData := range columns {
		switch col := colData.(type) {
		case []int64:
			newCol := make([]int64, len(indices))
			colLen := len(col)
			for i, idx := range indices {
				if idx < colLen {
					newCol[i] = col[idx]
				}
				// else: leave as zero value (sparse column handling)
			}
			result[colName] = newCol

		case []float64:
			newCol := make([]float64, len(indices))
			colLen := len(col)
			for i, idx := range indices {
				if idx < colLen {
					newCol[i] = col[idx]
				}
				// else: leave as zero value (sparse column handling)
			}
			result[colName] = newCol

		case []string:
			newCol := make([]string, len(indices))
			colLen := len(col)
			for i, idx := range indices {
				if idx < colLen {
					newCol[i] = col[idx]
				}
				// else: leave as empty string (sparse column handling)
			}
			result[colName] = newCol

		case [][]byte:
			binarySlice := make([][]byte, len(indices))
			for i, idx := range indices {
				if idx < len(col) {
					binarySlice[i] = col[idx]
				}
			}
			result[colName] = binarySlice

		case []bool:
			newCol := make([]bool, len(indices))
			colLen := len(col)
			for i, idx := range indices {
				if idx < colLen {
					newCol[i] = col[idx]
				}
				// else: leave as false (sparse column handling)
			}
			result[colName] = newCol

		case []decimal128.Num:
			newCol := make([]decimal128.Num, len(indices))
			colLen := len(col)
			for i, idx := range indices {
				if idx < colLen {
					newCol[i] = col[idx]
				}
			}
			result[colName] = newCol

		default:
			// Unknown type, copy as-is
			result[colName] = colData
		}
	}

	return result
}

// flushNameNow is the clock a flushed file's name is read from; a test
// freezes it.
var flushNameNow = time.Now

// SetFutureStampMargin sets the margin rows may be stamped past their flush
// before file-level time pruning can hide them (query.
// file_time_pruning_margin_seconds). Safe while ingest runs. The pruner
// keeps its own copy (PartitionPruner.SetFileTimePruning); a configuration
// reload must set both.
func (b *ArrowBuffer) SetFutureStampMargin(d time.Duration) {
	// The pruner raises a margin under a second to one; match it.
	b.futureStampMargin.Store(int64(normalizeFutureMargin(d)))
}

func (b *ArrowBuffer) futureMargin() time.Duration {
	if d := time.Duration(b.futureStampMargin.Load()); d > 0 {
		return d
	}
	return 300 * time.Second
}

// countFutureStamped counts the rows a live-hour query can miss with
// file-level time pruning on: stamped more than the margin past this flush
// and still in the flush's hour. A row in a later hour lands in that hour's
// directory, where its file is kept as anomalous, so it is not counted. now
// is taken before the file is named, so the count errs high.
func (b *ArrowBuffer) countFutureStamped(database, measurement string, times []int64, now time.Time) {
	lo, hi := futureStampWindow(now, b.futureMargin())
	if lo >= hi {
		return
	}
	n := 0
	for _, t := range times {
		if t > lo && t < hi {
			n++
		}
	}
	if n == 0 {
		return
	}
	metrics.Get().AddIngestFutureStampedRows(n)
	if !b.warnOncePerMinute("future-margin", database, measurement, now) {
		return
	}
	b.logger.Warn().
		Str("database", database).
		Str("measurement", measurement).
		Int("rows", n).
		Dur("margin", b.futureMargin()).
		Msg("Rows stamped more than query.file_time_pruning_margin_seconds ahead of this node's clock, in the current hour: with file-level time pruning on (the default), a query starting after the flush can miss them until the hour closes. Check the writers' clocks")
}

// warnOncePerMinute rate-limits a warning per kind and measurement. Two
// flushes racing past the check may both warn; that is harmless.
func (b *ArrowBuffer) warnOncePerMinute(kind, database, measurement string, now time.Time) bool {
	key := kind + "|" + database + "/" + measurement // neither name has a "/" (#1475)
	nowNano := now.UnixNano()
	if v, ok := b.futureStampWarned.Load(key); ok && nowNano-v.(int64) < int64(time.Minute) {
		return false
	}
	b.futureStampWarned.Store(key, nowNano)
	return true
}

// generateStoragePath creates a hierarchical storage path for partition pruning
// Format: {database}/{measurement}/{YYYY}/{MM}/{DD}/{HH}/{measurement}_{timestamp}_{nanos}.parquet
//
// This hierarchical structure enables DuckDB to skip entire directories when querying time ranges:
// - Query all of November: read_parquet('s3://bucket/db/cpu/2025/11/*/*/*.parquet')
// - Query specific day: read_parquet('s3://bucket/db/cpu/2025/11/25/*/*.parquet')
// - Query specific hour: read_parquet('s3://bucket/db/cpu/2025/11/25/16/*.parquet')
func (b *ArrowBuffer) generateStoragePath(database, measurement string, partitionTime time.Time) string {
	// Hierarchical partitioning: year/month/day/hour
	year := partitionTime.Format("2006")
	month := partitionTime.Format("01")
	day := partitionTime.Format("02")
	hour := partitionTime.Format("15")

	// Filename includes measurement, timestamp, and nanos. Flush workers run
	// concurrently, so the clock alone repeats; storage.NameTime makes the
	// stamp unique in the process (#1282).
	now := storage.NameTime(flushNameNow())
	timestamp := now.Format("20060102_150405")
	nanos := now.UnixNano() % 1_000_000_000

	return fmt.Sprintf("%s/%s/%s/%s/%s/%s/%s_%s_%09d.parquet",
		database, measurement, year, month, day, hour, measurement, timestamp, nanos)
}

// FlushAll flushes all buffered data to storage
func (b *ArrowBuffer) FlushAll(ctx context.Context) error {
	b.logger.Info().Msg("Flushing all buffers...")
	err := b.flushMatching(ctx, nil)
	b.logger.Info().Msg("All buffers flushed")
	return err
}

// FlushScope is FlushAll for the buffers of one database: what they hold is
// flushed now, as FlushAll does. It does not wait for flushes already
// queued. A bulk import calls it when its rows are not flushing fast enough
// on their own (#1070 follow-up).
func (b *ArrowBuffer) FlushScope(ctx context.Context, database string) error {
	return b.flushMatching(ctx, func(key string) bool { return keyInScope(key, database, "") })
}

// FlushMeasurements is FlushAll for the buffers of the given measurements of
// one database. A bulk import ends with it: every row the import wrote is in
// those buffers, and with imports running side by side a node-wide flush per
// import would cut every other writer's buffers into small files (#1429).
func (b *ArrowBuffer) FlushMeasurements(ctx context.Context, database string, measurements []string) error {
	if len(measurements) == 0 {
		return nil
	}
	want := make(map[string]struct{}, len(measurements))
	for _, m := range measurements {
		want[m] = struct{}{}
	}
	return b.flushMatching(ctx, func(key string) bool {
		parts := splitBufferKey(key)
		if len(parts) != 2 || parts[0] != database {
			return false
		}
		_, ok := want[parts[1]]
		return ok
	})
}

// IsDecimalColumn reports whether a column of a measurement is configured
// as decimal (ingest.decimal_columns): its values are converted to decimal
// whatever their type.
func (b *ArrowBuffer) IsDecimalColumn(measurement, column string) bool {
	_, ok := b.getDecimalColumns(measurement)[column]
	return ok
}

func (b *ArrowBuffer) flushMatching(ctx context.Context, match func(key string) bool) error {

	var lastErr error

	// Flush all buffers in all shards
	for shardIdx := range b.shards {
		shard := b.shards[shardIdx]

		shard.mu.Lock()

		// Copy keys to avoid modifying map while iterating
		keys := make([]string, 0, len(shard.buffers))
		for key := range shard.buffers {
			if match == nil || match(key) {
				keys = append(keys, key)
			}
		}

		for _, key := range keys {
			// The caller's context is honoured BETWEEN buffers only. A buffer is
			// extracted before its I/O starts, so abandoning a flush in progress
			// would lose it — the caller's cancellation must not reach the write
			// itself (#1007).
			if err := ctx.Err(); err != nil {
				shard.mu.Unlock()
				b.logger.Warn().Err(err).Msg("FlushAll stopping between buffers: caller context done")
				return err
			}

			parts := splitBufferKey(key)
			if len(parts) != 2 {
				b.logger.Error().Str("buffer_key", key).Msg("Invalid buffer key format during flush")
				continue
			}

			flushCtx, flushCancel := b.newFlushContext()
			err := b.flushBufferLocked(flushCtx, shard, key, parts[0], parts[1])
			flushCancel()
			if err != nil {
				b.logger.Debug().Err(err).Str("buffer_key", key).Msg("Failed to flush buffer") // flushBufferLocked logged it (#1377)
				lastErr = err
			}
			// flushBufferLocked returns with the lock held (re-acquires after I/O)
		}

		shard.mu.Unlock()
	}
	return lastErr
}

// NewRecoveryFlushBarrier captures the failure generation BEFORE replay starts.
// An async replay flush can fail and finish before BeforeDelete is called;
// waiting for its completion alone cannot prove that its data reached storage.
// Use one returned barrier for every batch in a recovery pass, then create a
// new one for the next pass so an older failure does not prevent a healthy retry.
func (b *ArrowBuffer) NewRecoveryFlushBarrier() func(context.Context) error {
	generation := b.FlushFailureGeneration()
	return func(ctx context.Context) error {
		if err := b.FlushAllAndWait(ctx); err != nil {
			return err
		}
		if current := b.FlushFailureGeneration(); current != generation {
			return fmt.Errorf("flush failed during WAL recovery (generation %d -> %d); retaining replayed files", generation, current)
		}
		return nil
	}
}

// FlushAllAndWait snapshots buffer keys, hands their records to the existing
// bounded worker pool, and fences those tasks plus earlier queued/direct
// flushes. No shard lock is held while waiting for queue capacity or storage.
// A timeout or first flush failure stops admission: unsubmitted records stay
// in buffers; admitted tasks keep their normal independent I/O deadlines and
// WAL identities. The barrier's total wait budget is one flushTimeout (or the
// caller's earlier deadline), not one timeout per measurement. A flush is no
// longer capped at one flushTimeout (#1692), and this unscoped barrier waits
// for every earlier task: while a backfill flush of many hour files runs, on
// any database, it fails at its budget, and WAL recovery keeps its files until
// a later pass completes (so the WAL purge waits for the backfill).
// FlushScopeAndWait fences only its own keys (#1695), so a row DELETE (local,
// cluster or peer flush) or a cluster CQ watermark flush waits only for a
// flush of its own scope, and answers an error naming that scope if one
// outlasts its budget. Two limits remain: any flush failure, of any key,
// during the wait fails a scoped barrier too (the failure generation is
// global), and a worker pool saturated by size-triggered flushes still queues
// the scope's own tasks behind them. Every caller fails safe and changes
// nothing. Returning an error never proves durability and must not permit WAL
// deletion. Recovery must also use NewRecoveryFlushBarrier to cover failures
// that completed before this call.
func (b *ArrowBuffer) FlushAllAndWait(ctx context.Context) error {
	return b.flushAndWait(ctx, nil, nil, nil)
}

// FlushScopeAndWait is FlushAllAndWait for the buffer keys of one database
// (measurement "" = all of them): a row DELETE flushes the rows acknowledged
// before it, so it sees them in files (#1207 d1). It returns, per key, the
// last coverage sequence minted when the key's buffer was handed to the
// flush, read under the same lock: every batch at or below it is in the
// flush, every batch above it in a later one, so no file holds batches on
// both sides of it.
func (b *ArrowBuffer) FlushScopeAndWait(ctx context.Context, database, measurement string) (map[string]uint64, error) {
	return b.flushScopeAndWait(ctx, database, measurement, nil)
}

// FlushScopeAndWaitSince is FlushScopeAndWait that fails if the failure
// generation is not baseline: at entry, during the wait, or before it
// returns. A DELETE passes the generation of the FlushFailureState it
// checked (#1938), so a flush failure between that check and this call
// refuses it; FlushScopeAndWait reads its own generation here and would
// already count that failure.
func (b *ArrowBuffer) FlushScopeAndWaitSince(ctx context.Context, database, measurement string, baseline uint64) (map[string]uint64, error) {
	return b.flushScopeAndWait(ctx, database, measurement, &baseline)
}

func (b *ArrowBuffer) flushScopeAndWait(ctx context.Context, database, measurement string, baseline *uint64) (map[string]uint64, error) {
	marks := map[string]uint64{}
	err := b.flushAndWait(ctx, func(key string) bool { return keyInScope(key, database, measurement) }, marks, baseline)
	return marks, err
}

func keyInScope(key, database, measurement string) bool {
	parts := splitBufferKey(key)
	return len(parts) == 2 && parts[0] == database && (measurement == "" || parts[1] == measurement)
}

// flushAndWait fails if the failure generation moves from baseline; nil reads
// it at entry.
func (b *ArrowBuffer) flushAndWait(ctx context.Context, match func(key string) bool, marks map[string]uint64, baseline *uint64) error {
	if ctx == nil {
		ctx = context.Background()
	}
	budget := b.flushTimeout
	if budget <= 0 {
		budget = 30 * time.Second
	}
	if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > budget {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, budget)
		defer cancel()
	}
	generation := b.FlushFailureGeneration()
	if baseline != nil {
		generation = *baseline
	}
	check := func() error {
		if err := ctx.Err(); err != nil {
			return err
		}
		if b.closing.Load() {
			return ErrBufferClosing
		}
		if b.FlushFailureGeneration() != generation {
			if baseline != nil {
				// A DELETE's flush (#1938). Without a WAL the failed flush's
				// rows have no copy to recover from.
				if !b.hasWAL.Load() {
					return fmt.Errorf("a flush failed while the rows before the delete were flushed")
				}
				return fmt.Errorf("a flush failed while the rows before the delete were flushed; they wait for WAL recovery")
			}
			return fmt.Errorf("flush failed while waiting for WAL recovery barrier; retaining replayed files")
		}
		return nil
	}
	if err := check(); err != nil {
		return err
	}
	b.flushBarrierOnce.Do(func() { b.flushBarrierGate = make(chan struct{}, 1) })
	// Fast path also avoids installing a cancellation waiter when uncontended.
	select {
	case b.flushBarrierGate <- struct{}{}:
	default:
		select {
		case b.flushBarrierGate <- struct{}{}:
		case <-ctx.Done():
			return fmt.Errorf("waiting for another flush barrier to finish handing off its flushes: %w", ctx.Err())
		}
	}
	// The gate serializes the snapshot and admission below, where two
	// barriers contend for every shard lock and the queue (#1118). It is
	// released once the fence is read, not after the wait: the wait only
	// reads task state, and holding the gate through it made every barrier
	// wait for the slowest one in front, so a DELETE on one database waited
	// for another database's backfill flush (#1695).
	gateHeld := true
	releaseGate := func() {
		if gateHeld {
			gateHeld = false
			<-b.flushBarrierGate
		}
	}
	defer releaseGate()

	locked := 0
	defer func() {
		for i := locked - 1; i >= 0; i-- {
			b.shards[i].mu.Unlock()
		}
	}()
	for i := range b.shards {
		b.shards[i].mu.Lock()
		locked++
	}
	type pendingBuffer struct {
		shard *bufferShard
		key   string
	}
	var snapshot []pendingBuffer
	for shardIdx := range b.shards {
		shard := b.shards[shardIdx]
		for key := range shard.buffers {
			if match == nil || match(key) {
				snapshot = append(snapshot, pendingBuffer{shard: shard, key: key})
			}
		}
		if marks != nil {
			// Keys with nothing buffered: every batch minted is in a file
			// or on its way. A buffered key's mark is read at its hand-off.
			for key, c := range shard.cseqs {
				if _, buffered := shard.buffers[key]; c > 0 && !buffered && match(key) {
					marks[key] = c
				}
			}
		}
	}
	for i := locked - 1; i >= 0; i-- {
		b.shards[i].mu.Unlock()
	}
	locked = 0

	for _, item := range snapshot {
		parts := splitBufferKey(item.key)
		if len(parts) != 2 {
			return fmt.Errorf("invalid buffer key %q", item.key)
		}
		for {
			// Observe completion before attempting admission so a completion
			// between the failed send and the wait cannot be missed.
			_, changed := b.asyncFlushState(^uint64(0), nil)
			if err := check(); err != nil {
				return err
			}
			item.shard.mu.Lock()
			_, exists := item.shard.buffers[item.key]
			queued := false
			if exists {
				queued, _ = b.enqueueOrDeferLocked(item.shard, item.key, parts[0], parts[1], item.shard.bufferRecordCounts[item.key])
			}
			if marks != nil && (!exists || queued) {
				if c := item.shard.cseqs[item.key]; c > 0 {
					marks[item.key] = c
				}
			}
			item.shard.mu.Unlock()
			if !exists || queued {
				break
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("waiting for flush queue space for this scope's buffers: %w", ctx.Err())
			case <-changed:
			}
		}
	}

	// Every snapshot key was either handed off here or by another flusher.
	// Those handoffs register under shard.mu before removing their buffers,
	// so their task IDs are all at or below this fence. Later writes need not
	// finish for this barrier to succeed.
	//
	// Scoped (#1695): with match set only tasks of matching keys are waited
	// for, with the same match the snapshot used. The marks above rely on
	// that: an unbuffered key's mark is right because its in-flight tasks are
	// fenced here.
	fence := b.asyncFlushFence()
	releaseGate()
	for {
		pending, changed := b.asyncFlushState(fence, match)
		if err := check(); err != nil {
			return b.barrierTimeout(err, match, pending)
		}
		if !pending {
			return nil
		}
		select {
		case <-ctx.Done():
			return b.barrierTimeout(ctx.Err(), match, true)
		case <-changed:
		}
	}
}

// barrierTimeout names what a barrier was still waiting for when its budget
// ran out: a flush of its scope (scoped, #1695) or an earlier flush of any
// key. Other errors are returned as they are.
func (b *ArrowBuffer) barrierTimeout(err error, match func(string) bool, pending bool) error {
	if !pending || !errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	if match != nil {
		return fmt.Errorf("a flush of this scope is still in progress: %w", err)
	}
	return fmt.Errorf("an earlier flush is still in progress: %w", err)
}

// Close stops the buffer and flushes everything it still holds.
//
// Ordering, and why each step is where it is:
//
//  1. Set b.closing. tryEnqueueFlush reads it to decide that no worker will take
//     a task, and the aged sweep reads it to stop extracting buffers. What it
//     already extracted is written by detached goroutines that hold b.wg
//     (#1695), which Close waits for below; at the half-budget flushParent
//     cancel those writes are cancelled with every other flush.
//  2. b.cancel() stops the background loops — the metrics sampler, the periodic
//     flush, and the workers' receive select. It does NOT reach flush I/O: every
//     flush context derives from flushParent (context.WithoutCancel), so a write
//     already in progress is waited for rather than aborted. Its records were
//     removed from the buffer when the task was built, so cancelling it would
//     lose them (#1007). The wait is bounded by the close budget; on expiry
//     flushParent is cancelled so ctx-aware backends give up and Close returns.
//  3. Mark each shard swept and flush its buffers, under the shard lock. Swept
//     is set BEFORE the flush, because flushBufferLocked releases the lock for
//     its I/O and a writer appending in that window would otherwise be lost.
//  4. Drain the flush queue and FLUSH what is in it. Previously those tasks were
//     discarded "in favour of WAL replay", which with the shipped
//     wal.enabled=false is loss on every graceful stop under load. No writer can
//     be mid-handoff here: the enqueue happens under shard.mu, and step 3 took
//     every shard lock, so a writer either completed its enqueue before its
//     shard was swept or was refused with ErrBufferClosing.
//  5. Decide whether the close was clean. Anything not confirmed written is
//     counted into walOnlyRecords, which makes CloseFlushedCleanly false and
//     keeps the shutdown WAL purge from deleting the only remaining copy (#803).
//
// We deliberately do NOT close(b.flushQueue): workers exit on b.ctx.Done(), and
// closing the channel would re-introduce the send-on-closed-channel race the
// closing flag was added to fix.
func (b *ArrowBuffer) Close() error {
	b.logger.Info().Msg("Closing ArrowBuffer...")

	// One deadline for the whole of Close, including the wait for in-flight
	// flushes. The coordinator calls this with no context and only checks its
	// own budget BETWEEN components, so a Close that does not return skips the
	// wal-purge and wal components — and wal.Writer.Close is what performs the
	// WAL's final drain-and-sync. Hanging here would retain a WAL missing its
	// newest entries, which is worse than the loss this change fixes.
	budget := b.closeDeadlineBudget()
	start := time.Now()
	// The budget is SPLIT, not spent wholly on whichever phase runs first.
	//
	// Waiting for in-flight flushes and flushing what is left are both bounded
	// by it, and either one can consume all of it. If the wait took the lot,
	// Close would reach the flush steps with nothing left and write nothing —
	// the same outcome as cancelling the flushes, which is what this change
	// exists to avoid. Half each: the wait gets a bounded chance to let
	// in-progress writes finish, and the flush steps keep a guaranteed slice.
	waitDeadline := start.Add(budget / 2)
	deadline := start.Add(budget)

	// Mark closing BEFORE cancelling so any writer past the shard
	// unlock observes either the flag (flushes inline) or the cancelled
	// ctx (Done arm fires, also flushes inline). Either path avoids the panic.
	b.closing.Store(true)

	// Stop periodic flush
	b.cancel()
	// The background anchor reads (warmFieldTypes) derive from b.ctx: they
	// end now. closing is set above; none starts after warmMu.
	b.warmMu.Lock()
	b.warmMu.Unlock() //nolint:staticcheck // a barrier: no Add after this
	b.warmWG.Wait()
	b.flushTimer.Stop()

	// Wait for the workers and the aged sweep to finish, bounded by the budget.
	//
	// Flush I/O no longer derives from b.ctx, so b.cancel() above does NOT
	// abort a storage write in progress — that is the point of the change. The
	// consequence is that this wait is not instant: a flush is bounded per file
	// (fileContext), not as a whole (#1692), which is why it has to respect the
	// budget: on expiry, cancel flushParent so context-aware backends abandon
	// their writes, a multi-hour flush stops before its next hour file, and the
	// workers return.
	//
	// Caveat worth knowing when reading a shutdown log: LocalBackend.Write does
	// not observe its context, so on the local backend the cancel does not cut
	// the file in progress short; the wait ends when that file is written.
	workersDone := make(chan struct{})
	go func() {
		b.wg.Wait()
		close(workersDone)
	}()
	budgetTimer := time.NewTimer(time.Until(waitDeadline))
	defer budgetTimer.Stop()
	select {
	case <-workersDone:
	case <-budgetTimer.C:
		b.logger.Error().
			Dur("budget", budget).
			Dur("wait_slice", budget/2).
			Msg("Close budget's wait slice expired; cancelling flushes in progress so the remaining buffers still get their share of the budget")
		if b.flushParentCancel != nil {
			b.flushParentCancel()
		}
		<-workersDone
	}

	b.logger.Info().Msg("All flush workers stopped, flushing remaining buffers")

	// Collect per-buffer flush failures rather than only logging them: the
	// shutdown WAL purge must not run when any buffer failed to reach storage
	// (#803).
	var flushErrs []error
	totalBuffers := 0
	// Records left unflushed because the budget ran out mid-close. Counted as
	// WAL-only so the close reports unclean and the shutdown purge is skipped.
	budgetExpiredRecords := 0
	budgetExpiredLost := 0

	// STEP 1: mark each shard swept, then flush every buffer in it.
	//
	// This runs BEFORE the queue drain below, so the drain sees a queue that no
	// shard can add to any more.
	for shardIdx := range b.shards {
		shard := b.shards[shardIdx]

		shard.mu.Lock()

		// Mark the shard swept BEFORE flushing it, not after.
		//
		// flushBufferLocked releases shard.mu for the whole merge-encode-write
		// and re-acquires it afterwards. If swept were set only at the end of
		// this loop, a writer could take the lock during that I/O window, pass
		// the swept check, and append either to a key that is not in the
		// snapshot below or to a key this loop has already flushed. Those rows
		// would then sit in shard.buffers forever: never written, never counted,
		// and CloseFlushedCleanly would still report clean, so the shutdown
		// purge would delete the WAL that held them. HTTP is already drained by
		// then, but MQTT, continuous queries and replication apply are not, so
		// that window is reached routinely rather than rarely.
		//
		// Setting it first closes the window completely: no append can land in
		// this shard from here on. A write that arrives is refused with
		// ErrBufferClosing and counted as WAL-only, which is recoverable. This
		// is still PER SHARD — shards this loop has not reached yet keep
		// accepting writes normally, which is what keeps replicated entries
		// (skipWAL, no second copy) from being refused for the whole of Close.
		shard.swept = true

		// Copy keys to avoid modifying map while iterating
		// (flushBufferLocked releases and re-acquires the lock during I/O)
		keys := make([]string, 0, len(shard.buffers))
		for key := range shard.buffers {
			keys = append(keys, key)
		}
		totalBuffers += len(keys)

		for _, key := range keys {
			parts := splitBufferKey(key)
			if len(parts) != 2 {
				b.logger.Error().Str("buffer_key", key).Msg("Invalid buffer key format during close")
				flushErrs = append(flushErrs, fmt.Errorf("invalid buffer key format: %q", key))
				continue
			}

			flushCtx, flushCancel, ok := b.closeFlushContext(deadline)
			if !ok {
				// Out of budget. Leave the rest in the buffer and count it, so
				// the close reports unclean and the WAL is retained for it.
				// Attempting it anyway with a fresh floor is what made Close
				// overrun and get the WAL writer's final sync skipped.
				unflushed := shard.bufferRecordCounts[key]
				lost := recordsWithoutWALCopy(shard.buffers[key], unflushed)
				budgetExpiredRecords += unflushed - lost
				budgetExpiredLost += lost
				continue
			}
			if err := b.flushBufferLocked(flushCtx, shard, key, parts[0], parts[1]); err != nil {
				b.logger.Debug().Err(err).Str("buffer_key", key).Msg("Failed to flush buffer during close") // flushBufferLocked logged it (#1377)
				flushErrs = append(flushErrs, fmt.Errorf("buffer %q: %w", key, err))
			}
			flushCancel()
			// flushBufferLocked returns with the lock held (re-acquires after I/O)
		}

		shard.mu.Unlock()
	}

	// STEP 2: drain the queue and FLUSH what is in it, instead of discarding it.
	//
	// These records were removed from shard.buffers at enqueue time, so the loop
	// above never saw them. Previously they were counted into walOnlyRecords and
	// thrown away "in favour of WAL replay", which with the shipped
	// wal.enabled=false default is simply loss on every graceful stop under
	// load (#1007).
	// Rows left unwritten at close are split by WAL copy (#1377): those with
	// one are replayed on next startup; those without (wal.enabled = false, or
	// an append that failed) are gone. Both keep the close unclean, so the
	// shutdown purge never removes a copy something still needs.
	if budgetExpiredRecords > 0 {
		b.logger.Error().
			Int("records", budgetExpiredRecords).
			Msg("Close budget expired with buffers still unflushed; records remain in the WAL and will be replayed on next startup")
		metrics.Get().IncWALRecordsPreserved(int64(budgetExpiredRecords))
		b.walOnlyRecords.Add(int64(budgetExpiredRecords))
	}
	if budgetExpiredLost > 0 {
		b.logger.Error().
			Int("records_without_wal", budgetExpiredLost).
			Msg("Close budget expired with buffers still unflushed; rows without a WAL copy were lost")
		metrics.Get().IncBufferRecordsDropped(int64(budgetExpiredLost))
		b.walOnlyRecords.Add(int64(budgetExpiredLost))
	}

	abandoned, abandonedLost := b.drainAndFlushQueue(deadline)
	if abandoned > 0 {
		b.logger.Error().
			Int("records", abandoned).
			Msg("Flush tasks could not be written during close; records remain in the WAL and will be replayed on next startup")
		metrics.Get().IncWALRecordsPreserved(int64(abandoned))
		b.walOnlyRecords.Add(int64(abandoned))
	}
	if abandonedLost > 0 {
		// Only tasks never attempted: an attempted one that failed has already
		// logged and counted its rows without a WAL copy (logFlushFailure).
		b.logger.Error().
			Int("records_without_wal", abandonedLost).
			Msg("Flush tasks could not be written during close; rows without a WAL copy were lost")
		metrics.Get().IncBufferRecordsDropped(int64(abandonedLost))
		b.walOnlyRecords.Add(int64(abandonedLost))
	}

	// Record whether every record reached durable storage. The WAL purge on
	// shutdown consults this via CloseFlushedCleanly: purging the WAL after a
	// failed flush destroys the only remaining copy of that data (#803).
	//
	// "Clean" requires three things, not just the synchronous flush:
	//   - no synchronous flush returned an error (flushErrs)
	//   - no records ended up WAL-only: rejected at enqueue, or still unwritten
	//     after the drain above (walOnlyRecords)
	//   - no earlier async flush failed (the latch's flush-failure bit)
	//
	// The recovery-pending bit is deliberately NOT consulted here. It means a recovery
	// pass is outstanding, not that this Close lost anything, and closeFailed is
	// LATCHING — folding it in would permanently mark the buffer as having lost
	// data and make RetainedForWALRecoveryOnly unable to ever distinguish the
	// two cases. CloseFlushedCleanly consults both, so the WAL is still
	// retained; only the attribution differs.
	//
	// The flag is latching: once a Close observes lost data it stays false for
	// the lifetime of the buffer. closeFailed guards that, so a second Close
	// (which finds no buffers left and no new errors) cannot report clean and
	// re-enable the purge — a repeat call cannot un-lose already-lost data.
	if len(flushErrs) > 0 || b.walOnlyRecords.Load() > 0 || b.flushFailed() {
		b.closeFailed.Store(true)
	}
	b.closeFlushClean.Store(!b.closeFailed.Load())

	// The flushes above may have stored the replayed rows of a failed write
	// whose late copy is now due for removal (#1635). What is left of the
	// budget, at most 10 s: storage is still open (it closes after the buffer).
	sweepBudget := time.Until(deadline)
	if sweepBudget > 10*time.Second {
		sweepBudget = 10 * time.Second
	}
	b.closeAmbiguousWrites(sweepBudget)

	b.logger.Info().
		Int64("total_records_written", b.totalRecordsWritten.Load()).
		Int64("total_flushes", b.totalFlushes.Load()).
		Int("failed_buffers", len(flushErrs)).
		Bool("flushed_cleanly", b.closeFlushClean.Load()).
		Bool("wal_retained", !b.CloseFlushedCleanly()).
		Msg("ArrowBuffer closed")

	if len(flushErrs) > 0 {
		return fmt.Errorf("ArrowBuffer close flushed %d of %d buffers: %w",
			totalBuffers-len(flushErrs), totalBuffers, errors.Join(flushErrs...))
	}

	return nil
}

// closeDrainParallelism caps how many drained tasks Close flushes at once.
//
// It is capped independently of flushWorkers because each concurrent flush
// merges a whole extracted batch (mergeBatches allocates a full copy), and
// flush_queue_size x max_buffer_size records can be a large transient at
// exactly the moment the process is shutting down under memory pressure.
const closeDrainParallelism = 4

// drainAndFlushQueue empties b.flushQueue and writes each task, returning the
// record count it could NOT write. The workers have returned by the time this
// runs, so nothing else receives from the queue and a non-blocking drain is
// race-free.
// drainAndFlushQueue returns the rows it could not write, split by WAL copy
// (#1377): unwritten rows with one, and rows without one from tasks it never
// attempted. A task attempted and failed reports its own rows without a copy
// through logFlushFailure, so those are not returned again.
func (b *ArrowBuffer) drainAndFlushQueue(deadline time.Time) (unwrittenWithWAL, lostUnattempted int) {
	var tasks []flushTask
drain:
	for {
		select {
		case task, ok := <-b.flushQueue:
			if !ok {
				// Not reachable today (the queue is never closed), but a
				// labelled break keeps this loop terminating if that changes —
				// a bare break would only exit the select.
				break drain
			}
			b.queueDepth.Add(-1)
			tasks = append(tasks, task)
		default:
			break drain
		}
	}
	if len(tasks) == 0 {
		return 0, 0
	}

	metrics.Get().SetBufferQueueDepth(b.queueDepth.Load())
	b.logger.Info().
		Int("tasks", len(tasks)).
		Msg("Flushing flush tasks that were still queued at close")

	parallel := b.flushWorkers
	if parallel > closeDrainParallelism {
		parallel = closeDrainParallelism
	}
	if parallel < 1 {
		parallel = 1
	}

	var (
		mu     sync.Mutex
		unwrit int
		lost   int
		wg     sync.WaitGroup // local: b.wg has already been waited on, and Close can be called twice
		slots  = make(chan struct{}, parallel)
	)

	for i := range tasks {
		task := tasks[i]
		slots <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer b.completeAsyncFlushTask(task.taskID)
			// Both paths below, the abandon and the flush, end here (#1760).
			defer b.releaseForcedTask(task)
			defer func() { <-slots }()

			// Built HERE, on slot acquisition, not when the task was drained:
			// a context created up front would burn its budget waiting for a
			// slot, which is #1006 all over again inside Close.
			// Counted before the task is flushed and released.
			noWAL := recordsWithoutWALCopy(task.records, task.recordCount)
			tr := b.tracking.Load()
			flushCtx, flushCancel, ok := b.closeFlushContext(deadline)
			if !ok {
				// Abandoned: a visible write's batches count as failed,
				// by WAL copy (#1759); an import's as before (#1888).
				b.noteOutcomeFailure(outcomeTallyOf(task.records), nil)
				// R4 (#1760): the abandoned task resolves failed.
				if tr != nil {
					tr.resolve(task.bufferKey, task.taskID, outcomeFailed)
				}
				b.finishQueuedFlushTask(task)
				b.releaseFlushTask(task)
				mu.Lock()
				unwrit += task.recordCount - noWAL
				lost += noWAL
				mu.Unlock()
				return
			}
			defer flushCancel()

			b.markFlushTaskInFlight(task)
			var res *taskResult
			if tr != nil {
				res = new(taskResult)
			}
			err := b.flushTrackedTask(flushCtx, task, res)
			// R3 (#1760): resolved here, not in a defer.
			if tr != nil {
				tr.resolve(task.bufferKey, task.taskID, res.outcome())
			}
			if err != nil {
				// Unwritten rows that the WAL still holds: the rows with a WAL
				// copy, less those a multi-hour flush stored before failing
				// (#1492, #1693). Only stored rows WITH a copy come off:
				// subtracting every stored row counted the copy-less ones
				// twice and went negative without a WAL, hiding other tasks'
				// unwritten rows. For a coverage-split flush the error is its
				// first failing part's, so the rows of parts that succeeded
				// are still counted as unwritten: an over-count, which leaves
				// Close unclean and keeps the WAL (the safe direction), as the
				// formula before #1693 did. Never an under-count.
				pending := task.recordCount - noWAL
				var partial *flushPartialError
				if errors.As(err, &partial) {
					pending -= partial.StoredRows - partial.StoredWithoutWAL
				}
				mu.Lock()
				unwrit += pending
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
	return unwrit, lost
}

// closeFlushContext builds the context for one flush performed by Close, and
// reports whether there is any budget left to perform it at all.
//
// Two things here are load-bearing, and getting either wrong reintroduces a bug
// this change exists to fix:
//
//  1. The parent is context.WithoutCancel(b.flushParent). When the budget
//     expires, Close cancels flushParent to unstick workers blocked in a
//     storage write — but Close's OWN remaining flushes must still be able to
//     run. Deriving them from the cancelled parent would make every one of them
//     start already Done, so Close would write nothing at all: worse than the
//     behaviour before this change, where the close loop used
//     context.Background() and b.cancel() could not reach it.
//  2. The timeout is the real remaining budget, with no floor. A floor would
//     let Close exceed its budget by (units of work x floor) — with a default
//     flush_queue_size of 100 and parallelism 4, a 2s floor alone is ~50s past
//     the deadline. Overrunning makes the coordinator skip the components after
//     the buffer, including the WAL writer's final drain-and-sync.
//
// ok is false once the deadline has passed; the caller must then count the work
// as unwritten rather than attempting it, so the WAL is retained for it.
func (b *ArrowBuffer) closeFlushContext(deadline time.Time) (ctx context.Context, cancel context.CancelFunc, ok bool) {
	remaining := time.Until(deadline)
	if remaining <= 0 {
		return nil, nil, false
	}
	parent := b.flushParent
	if parent == nil {
		parent = context.Background()
	}
	ctx, cancel = context.WithTimeout(context.WithoutCancel(parent), remaining)
	return ctx, cancel, true
}

// CloseFlushedCleanly reports whether every record this buffer accepted
// reached durable storage by the time Close() finished.
//
// It accounts for all three ways a record can fail to land:
//   - a synchronous flush error during Close()
//   - a record dropped to WAL-replay, either rejected at enqueue
//     (tryEnqueueFlush) or abandoned in the flush queue when Close() cancelled
//     the workers
//   - an earlier asynchronous flush failure (the latch's flush-failure bit)
//
// It returns false until Close() has run to completion, so a caller that
// consults it before Close() (or when Close() never ran, e.g. a shutdown that
// timed out before reaching the buffer component) conservatively treats the
// data as unflushed. It is latching: once false due to lost data it never
// returns true again for this buffer.
//
// That bias is deliberate. The only consumer is the shutdown WAL purge, and
// retaining a WAL that turns out to be redundant costs one idempotent replay,
// whereas purging a WAL that was still needed is unrecoverable data loss
// (#803).
func (b *ArrowBuffer) CloseFlushedCleanly() bool {
	// Re-read the live signals rather than trusting only the snapshot Close
	// took. HTTP is drained before this component closes, but MQTT, continuous
	// queries and replication apply can still be writing, so an inline flush
	// can fail after Close computed the flag. A stale "clean" here would purge
	// a WAL that is still needed.
	if b.closeFailed.Load() || b.flushFailed() || b.walOnlyRecords.Load() > 0 {
		return false
	}
	// An outstanding recovery pass also has to retain the WAL: the data it
	// replayed is buffered but unproven, or it never got read at all.
	if b.recoveryPending() {
		return false
	}
	return b.closeFlushClean.Load()
}

// GetStats returns buffer statistics
func (b *ArrowBuffer) GetStats() map[string]interface{} {
	// Count active buffers across all shards
	activeBuffers := 0
	for shardIdx := range b.shards {
		shard := b.shards[shardIdx]
		shard.mu.RLock()
		activeBuffers += len(shard.buffers)
		shard.mu.RUnlock()
	}

	// Read atomic values (lock-free!)
	return map[string]interface{}{
		"total_records_buffered":      b.totalRecordsBuffered.Load(),
		"total_records_written":       b.totalRecordsWritten.Load(),
		"total_flushes":               b.totalFlushes.Load(),
		"total_errors":                b.totalErrors.Load(),
		"total_wal_errors":            b.totalWALErrors.Load(),
		"total_wal_dropped":           b.totalWALDropped.Load(),
		"total_schema_churn_exceeded": b.totalSchemaChurnExceeded.Load(),
		// The field comment on totalFlushDeferred has claimed these were here
		// since #997; they were not.
		"total_flush_deferred": b.totalFlushDeferred.Load(),
		"deferred_buffers":     b.countDeferredBuffers(),
		"active_buffers":       activeBuffers,
		"flush_queue_depth":    b.queueDepth.Load(),
		"flush_workers":        b.flushWorkers,
	}
}

// WALMaxReservable is the most WAL bytes a request can ever reserve: the
// installed disk gate's MaxReservable when it has one (wal.DiskMonitor with
// wal.max_directory_mb set), otherwise 0, meaning no structural bound. A
// request above it is refused by every Reserve, however long its sender
// waits, so a handler answers it as too large rather than as pressure.
func (b *ArrowBuffer) WALMaxReservable() int64 {
	gp := b.walDiskGate.Load()
	if gp == nil {
		return 0
	}
	if g, ok := (*gp).(interface{ MaxReservable() int64 }); ok {
		return g.MaxReservable()
	}
	return 0
}
