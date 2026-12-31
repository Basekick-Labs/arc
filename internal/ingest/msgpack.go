package ingest

import (
	"fmt"
	"sync/atomic"
	"time"

	"github.com/Basekick-Labs/msgpack/v6"
	"github.com/basekick-labs/arc/pkg/models"
	"github.com/rs/zerolog"
)

// MessagePackDecoder handles decoding of MessagePack binary protocol
// Supports row format, columnar format (fastest), and batch format
type MessagePackDecoder struct {
	logger       zerolog.Logger
	totalDecoded atomic.Uint64
	totalErrors  atomic.Uint64

	// typedEnabled turns on the typed columnar fast path (see
	// tryDecodeColumnarTyped). Off by default; the msgpack handler enables
	// it when no decimal columns are configured (decimal-configured
	// deployments keep the generic path's exact semantics).
	typedEnabled bool
	typedHits    atomic.Uint64
	typedMisses  atomic.Uint64
}

// SetTypedDecodeEnabled toggles the typed columnar fast path. Not
// concurrency-safe with in-flight Decode calls — set once at wiring time.
func (d *MessagePackDecoder) SetTypedDecodeEnabled(enabled bool) {
	d.typedEnabled = enabled
}

// NewMessagePackDecoder creates a new MessagePack decoder
func NewMessagePackDecoder(logger zerolog.Logger) *MessagePackDecoder {
	return &MessagePackDecoder{
		logger: logger.With().Str("component", "msgpack-decoder").Logger(),
	}
}

// Decode decodes MessagePack binary data to records or columnar format
// Returns either []models.Record or []models.ColumnarRecord depending on input format
// The raw bytes are preserved in ColumnarRecord.RawPayload for zero-copy WAL
func (d *MessagePackDecoder) Decode(data []byte) (interface{}, error) {
	records, _, drops, err := d.DecodeWithDrops(data)
	if err == nil && len(drops) > 0 {
		n := 0
		for _, dr := range drops {
			n += dr.Points
		}
		return nil, fmt.Errorf("%d points cannot be written (use DecodeWithDrops to write the others)", n)
	}
	return records, err
}

// DecodeWithDrops is Decode for a writer: it also returns how many records
// the payload held (rows for row format, items for columnar) and the points
// the typed row decoder dropped (see tryDecodeRowsTyped), which the caller
// reports after writing the rest.
func (d *MessagePackDecoder) DecodeWithDrops(data []byte) (records interface{}, count int, drops []LPDrop, err error) {
	return d.DecodeWithDropsKnown(data, nil)
}

// DecodeWithDropsKnown is DecodeWithDrops whose typed row decoder also drops a
// point with a new column that differs only in letter case from a column
// known gives for its measurement (#1342). known may be nil.
func (d *MessagePackDecoder) DecodeWithDropsKnown(data []byte, known KnownColumns) (records interface{}, count int, drops []LPDrop, err error) {
	// TYPED FAST PATHS: columnar payloads (one map, an array, a batch) and
	// row-format payloads decode straight into typed column slices, skipping
	// the per-value interface boxing of the generic path (~12% of write CPU
	// at sustained 26M rec/s for columnar). Any shape they don't handle falls
	// through to the generic path, the authority on accept/reject, except a
	// write over the cell budget (ErrLPCellBudget), refused here because the
	// generic path would build the same dense batch.
	if d.typedEnabled && len(data) > 0 {
		if recs, ok := d.tryDecodeTyped(data); ok {
			d.typedHits.Add(1)
			d.totalDecoded.Add(uint64(len(recs)))
			return recs, len(recs), nil, nil
		}
		recs, rows, dropped, ok, err := d.tryDecodeRowsTyped(data, known)
		if err != nil {
			return nil, 0, nil, err
		}
		if ok {
			d.typedHits.Add(1)
			d.totalDecoded.Add(uint64(rows))
			return recs, rows, dropped, nil
		}
		d.typedMisses.Add(1)
	}
	var skipped itemDrops
	records, err = d.decodeGeneric(data, &skipped)
	if err != nil {
		return nil, 0, nil, err
	}
	// count includes the skipped items: the caller subtracts drops from it.
	if list, ok := records.([]interface{}); ok {
		return records, len(list) + skipped.points, skipped.drops, nil
	}
	return records, 1 + skipped.points, skipped.drops, nil
}

// appendDecoded appends an item's decoded records, spreading a nested batch's
// as the top-level map case does: the writer takes records, not a list of
// them (a nested batch appended whole was a 500), and the caller's record
// count is in records.
func appendDecoded(results []interface{}, result interface{}) []interface{} {
	if list, ok := result.([]interface{}); ok {
		return append(results, list...)
	}
	return append(results, result)
}

// LPDropItem is the reason for an item of a batch or a top-level array that
// could not be decoded. The item is dropped whole and the others are written,
// as a row the typed decoders drop is (#1434: these were skipped silently,
// and a request that lost items answered 204).
const LPDropItem = "an item of the batch or array could not be decoded"

// itemDrops collects the batch and array items decodeGeneric skips, one
// LPDrop per measurement and error, each item counted as one point.
type itemDrops struct {
	drops  []LPDrop
	points int
}

func (s *itemDrops) add(item interface{}, err error) {
	measurement := ""
	if m, ok := item.(map[string]interface{}); ok {
		measurement = msgpackItemMeasurement(m["m"])
	}
	reason := LPDropItem
	if err != nil {
		msg := err.Error()
		if len(msg) > 200 {
			msg = msg[:200] + "..."
		}
		reason += ": " + msg
	} else {
		reason += fmt.Sprintf(": not a map (%T)", item)
	}
	s.points++
	for i := range s.drops {
		if s.drops[i].Measurement == measurement && s.drops[i].Reason == reason {
			s.drops[i].Points++
			return
		}
	}
	s.drops = append(s.drops, LPDrop{Measurement: measurement, Reason: reason, Points: 1})
}

// msgpackItemMeasurement names a dropped item's measurement for the
// partial-write message, the way mapToPayload reads "m".
func msgpackItemMeasurement(v interface{}) string {
	switch m := v.(type) {
	case string:
		return m
	case int64, uint64, int8, int16, int32, uint8, uint16, uint32, int, uint:
		return fmt.Sprintf("measurement_%v", m)
	}
	return ""
}

// decodeGeneric decodes any accepted shape through interface{} values.
// Items of a batch or top-level array that cannot be decoded are skipped and
// recorded in skipped.
func (d *MessagePackDecoder) decodeGeneric(data []byte, skipped *itemDrops) (interface{}, error) {
	// NOTE: No bulk UTF-8 pre-validation here. MessagePack is a binary format —
	// the raw bytes contain type markers, length prefixes, and packed numerics
	// that are not valid UTF-8. Bulk validation would always fail, adding cost
	// with zero benefit. Per-field sanitization handles the extracted strings.
	// (Bulk pre-validation is used in the Line Protocol path where payloads ARE UTF-8.)

	// IMPORTANT: Decode to generic interface{} first to handle both map and array formats
	// Telegraf and other clients may send data in array-encoded format which would fail
	// if we try to decode directly into a struct
	// Lengths first: the library allocates a value's declared length before
	// reading it (see msgpackValueEnd).
	if !msgpackFramingOK(data) {
		d.totalErrors.Add(1)
		return nil, fmt.Errorf("failed to unmarshal msgpack: truncated payload or a declared length past its end")
	}
	var rawPayload interface{}
	if err := UnmarshalGeneric(data, &rawPayload); err != nil {
		d.totalErrors.Add(1)
		return nil, fmt.Errorf("failed to unmarshal msgpack: %w", err)
	}

	var results []interface{}

	// Process based on the payload type
	switch payload := rawPayload.(type) {
	case map[string]interface{}:
		// Standard map format - convert to MsgPackPayload and decode
		result, err := d.decodeMapPayload(payload, data, skipped)
		if err != nil {
			d.totalErrors.Add(1)
			return nil, err
		}
		if resultSlice, ok := result.([]interface{}); ok {
			results = append(results, resultSlice...)
		} else {
			results = append(results, result)
		}

	case []interface{}:
		// Array format - could be batch of records or a single array-encoded record
		for _, item := range payload {
			switch typedItem := item.(type) {
			case map[string]interface{}:
				result, err := d.decodeMapPayload(typedItem, nil, skipped)
				if err != nil {
					skipped.add(typedItem, err)
					continue
				}
				results = appendDecoded(results, result)
			default:
				skipped.add(item, nil)
			}
		}

	default:
		d.totalErrors.Add(1)
		return nil, fmt.Errorf("unsupported msgpack payload type: %T", rawPayload)
	}

	d.totalDecoded.Add(uint64(len(results)))
	return results, nil
}

// UnmarshalGeneric is msgpack.Unmarshal into an interface{}, with a panic in
// the decoder turned into an error: a map with a nil key (four bytes:
// 0x91 0x81 0xc0 0x30) panics inside the library's generic map decoding, and
// a malformed payload is the client's error, not a 500 with a stack trace.
// The HTTP and MQTT paths decode generic MessagePack through it. Callers check
// the framing first (MsgpackShape): it bounds the nesting, which a recover
// cannot.
func UnmarshalGeneric(data []byte, v *interface{}) (err error) {
	defer func() {
		if r := recover(); r != nil {
			err = fmt.Errorf("malformed payload: %v", r)
		}
	}()
	return msgpack.Unmarshal(data, v)
}

// decodeMapPayload decodes a map[string]interface{} payload
func (d *MessagePackDecoder) decodeMapPayload(payload map[string]interface{}, rawData []byte, skipped *itemDrops) (interface{}, error) {
	// Check for batch format
	if batch, ok := payload["batch"]; ok {
		if batchSlice, ok := batch.([]interface{}); ok {
			var results []interface{}
			for _, item := range batchSlice {
				itemMap, ok := item.(map[string]interface{})
				if !ok {
					skipped.add(item, nil)
					continue
				}
				result, err := d.decodeMapPayload(itemMap, nil, skipped)
				if err != nil {
					skipped.add(itemMap, err)
					continue
				}
				results = appendDecoded(results, result)
			}
			return results, nil
		}
	}

	// Convert map to MsgPackPayload struct
	msgPayload := d.mapToPayload(payload)

	// Decode item with raw data for zero-copy WAL
	return d.decodeItemWithRaw(msgPayload, rawData)
}

// mapToPayload converts a generic map to MsgPackPayload struct
func (d *MessagePackDecoder) mapToPayload(m map[string]interface{}) *models.MsgPackPayload {
	payload := &models.MsgPackPayload{}

	if v, ok := m["m"]; ok {
		payload.M = v
	}
	if v, ok := m["t"]; ok {
		payload.T = v
	}
	if v, ok := m["h"]; ok {
		payload.H = v
	}
	if v, ok := m["f"]; ok {
		payload.F = v
	}

	// Handle fields
	if fields, ok := m["fields"]; ok {
		if fieldsMap, ok := fields.(map[string]interface{}); ok {
			payload.Fields = fieldsMap
		}
	}

	// Handle tags
	if tags, ok := m["tags"]; ok {
		if tagsMap, ok := tags.(map[string]interface{}); ok {
			payload.Tags = make(map[string]string)
			for k, v := range tagsMap {
				if s, ok := v.(string); ok {
					payload.Tags[k] = s
				} else {
					payload.Tags[k] = fmt.Sprintf("%v", v)
				}
			}
		}
	}

	// Handle columns (columnar format)
	if columns, ok := m["columns"]; ok {
		if colsMap, ok := columns.(map[string]interface{}); ok {
			payload.Columns = make(map[string][]interface{})
			for k, v := range colsMap {
				if arr, ok := v.([]interface{}); ok {
					payload.Columns[k] = arr
				}
			}
		}
	}

	// Columnar tag keys explicitly distinguish tags from string fields.
	if rawTagKeys, ok := m["tag_keys"].([]interface{}); ok {
		payload.TagKeys = make([]string, 0, len(rawTagKeys))
		for _, value := range rawTagKeys {
			if tag, ok := value.(string); ok {
				payload.TagKeys = append(payload.TagKeys, tag)
			}
		}
	}

	// Handle batch
	if batch, ok := m["batch"]; ok {
		if batchSlice, ok := batch.([]interface{}); ok {
			payload.Batch = batchSlice
		}
	}

	return payload
}

// decodeItemWithRaw decodes a single item and passes raw bytes for zero-copy WAL
func (d *MessagePackDecoder) decodeItemWithRaw(payload *models.MsgPackPayload, rawData []byte) (interface{}, error) {
	// FAST PATH: Columnar format (zero-copy passthrough to Arrow and WAL)
	if payload.Columns != nil {
		return d.decodeColumnar(payload, rawData)
	}

	// LEGACY PATH: Row format (requires flattening, no zero-copy WAL)
	return d.decodeRow(payload)
}

// decodeColumnar handles columnar format (ZERO-COPY passthrough)
// Input:  {m: "cpu", columns: {time: [...], val: [...], region: [...]}}
// Output: ColumnarRecord with validated columns and optional raw bytes for WAL
func (d *MessagePackDecoder) decodeColumnar(payload *models.MsgPackPayload, rawData []byte) (*models.ColumnarRecord, error) {
	// Extract measurement
	measurement, err := d.extractMeasurement(payload.M)
	if err != nil {
		return nil, err
	}

	// Validate columns exist
	if len(payload.Columns) == 0 {
		return nil, fmt.Errorf("columnar format requires non-empty 'columns' dict")
	}

	// Validate all arrays have same length
	var numRecords int
	firstCol := true
	for colName, colData := range payload.Columns {
		if colData == nil {
			return nil, fmt.Errorf("column '%s' is nil", colName)
		}
		if firstCol {
			numRecords = len(colData)
			firstCol = false
		} else if len(colData) != numRecords {
			return nil, fmt.Errorf("columnar format: array length mismatch (expected %d, got %d for '%s')",
				numRecords, len(colData), colName)
		}
	}

	// Ensure 'time' column exists
	timeCol, hasTime := payload.Columns["time"]
	// The WAL must keep the time this write was acknowledged with (#1207): a
	// replay of the raw payload would generate the replay time instead, and
	// land the rows in another hour. Without a time column the WAL entry is
	// built from the decoded columns, generated time included.
	walPayload := rawData
	if !hasTime || timeCol == nil || len(timeCol) == 0 {
		walPayload = nil
		// Generate timestamps if missing - log warning so users know their data lacked timestamps
		d.logger.Warn().
			Str("measurement", measurement).
			Int("row_count", numRecords).
			Msg("Data missing 'time' column - generating UTC timestamps")

		now := time.Now().UTC()
		nowMicros := now.UnixMicro()
		timeCol = make([]interface{}, numRecords)
		for i := 0; i < numRecords; i++ {
			timeCol[i] = nowMicros
		}
		payload.Columns["time"] = timeCol
	}

	// Normalize timestamps to microseconds (Arrow's target precision)
	if err := d.normalizeTimestamps(payload.Columns); err != nil {
		return nil, fmt.Errorf("failed to normalize timestamps: %w", err)
	}

	// Sanitize string columns to ensure valid UTF-8 (prevents DuckDB query failures)
	sanitizedCount := d.sanitizeStringColumns(payload.Columns)
	if sanitizedCount > 0 {
		d.logger.Warn().
			Str("measurement", measurement).
			Int("sanitized_fields", sanitizedCount).
			Msg("Sanitized non-UTF8 characters in string columns")
	}

	return &models.ColumnarRecord{
		Measurement: measurement,
		Columnar:    true,
		Columns:     payload.Columns,
		TagColumns:  payload.TagKeys,
		TimeUnit:    "us",       // microseconds
		RawPayload:  walPayload, // Zero-copy: store original msgpack bytes for WAL
	}, nil
}

// decodeRow handles row format (legacy, requires flattening)
// Input:  {m: "cpu", t: 1633024800000, h: "server01", fields: {...}, tags: {...}}
// Output: Record with flattened structure
func (d *MessagePackDecoder) decodeRow(payload *models.MsgPackPayload) (*models.Record, error) {
	// Extract measurement
	measurement, err := d.extractMeasurement(payload.M)
	if err != nil {
		return nil, err
	}

	// Log warning if timestamp is missing
	if payload.T == nil {
		d.logger.Warn().
			Str("measurement", measurement).
			Msg("Row data missing timestamp - generating UTC timestamp")
	}

	// Extract timestamp
	timestamp, err := d.extractTimestamp(payload.T)
	if err != nil {
		return nil, err
	}

	// Host: h when sent as a string or an integer; otherwise the row's own
	// host tag; otherwise "unknown". extractHost returns "unknown" for a
	// missing or unusable h, which used to replace the row's host tag: the
	// Python client sends tags and never h, so every row was host=unknown.
	host := d.extractHost(payload.H)
	if _, usable := payload.H.(string); !usable && !isIntegerValue(payload.H) {
		if _, tagged := payload.Tags["host"]; tagged {
			host = "" // keep the host tag
		}
	}

	// Extract fields
	fields := payload.Fields
	if fields == nil {
		// Handle compact format (array fields)
		if payload.F != nil {
			fields = d.extractCompactFields(payload.F)
		} else {
			return nil, fmt.Errorf("missing required field 'fields' or 'f'")
		}
	}

	// Extract tags
	tags := payload.Tags
	if tags == nil {
		tags = make(map[string]string)
	}

	// Add host to tags if present
	if host != "" {
		tags["host"] = host
	}

	// Sanitize string fields to ensure valid UTF-8 (prevents DuckDB query failures)
	sanitizedCount := d.sanitizeStringFields(fields)
	if sanitizedCount > 0 {
		d.logger.Warn().
			Str("measurement", measurement).
			Int("sanitized_fields", sanitizedCount).
			Msg("Sanitized non-UTF8 characters in string fields")
	}

	return &models.Record{
		Measurement: measurement,
		Time:        timestamp,
		Fields:      fields,
		Tags:        tags,
	}, nil
}

// extractMeasurement extracts measurement name from payload
func (d *MessagePackDecoder) extractMeasurement(m interface{}) (string, error) {
	if m == nil {
		return "", fmt.Errorf("missing required field 'm' (measurement)")
	}

	switch v := m.(type) {
	case string:
		return v, nil
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return fmt.Sprintf("measurement_%v", v), nil
	default:
		return "", fmt.Errorf("invalid measurement type: %T", m)
	}
}

// extractTimestamp extracts and normalizes timestamp
// Auto-detects unit: seconds, milliseconds, or microseconds
func (d *MessagePackDecoder) extractTimestamp(t interface{}) (time.Time, error) {
	if t == nil {
		// Use current time if not provided
		return time.Now().UTC(), nil
	}

	var ts int64
	switch v := t.(type) {
	case int:
		ts = int64(v)
	case int8:
		ts = int64(v)
	case int16:
		ts = int64(v)
	case int32:
		ts = int64(v)
	case int64:
		ts = v
	case uint:
		ts = int64(v)
	case uint8:
		ts = int64(v)
	case uint16:
		ts = int64(v)
	case uint32:
		ts = int64(v)
	case uint64:
		ts = int64(v)
	case float32:
		ts = int64(v)
	case float64:
		ts = int64(v)
	default:
		return time.Time{}, fmt.Errorf("invalid timestamp type: %T", t)
	}

	// Auto-detect unit and convert to time.Time
	// Ranges (approximate for year 2026):
	//   Seconds:      ~1.7e9  (10 digits)
	//   Milliseconds: ~1.7e12 (13 digits)
	//   Microseconds: ~1.7e15 (16 digits)
	//   Nanoseconds:  ~1.7e18 (19 digits)
	if ts < 1e10 {
		// Seconds
		return time.Unix(ts, 0).UTC(), nil
	} else if ts < 1e13 {
		// Milliseconds
		return time.UnixMilli(ts).UTC(), nil
	} else if ts < 1e16 {
		// Microseconds
		return time.UnixMicro(ts).UTC(), nil
	} else {
		// Nanoseconds - convert to microseconds
		return time.UnixMicro(ts / 1000).UTC(), nil
	}
}

// extractHost extracts host identifier.
//
// A host is expected to be a string identifier. A numeric host is coerced
// into "host_<num>", which is almost always a sign of a misconfigured client —
// surface it at debug level so operators can spot it without flooding logs on
// the hot ingest path.
func (d *MessagePackDecoder) extractHost(h interface{}) string {
	if h == nil {
		return "unknown"
	}

	switch v := h.(type) {
	case string:
		return v
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		host := fmt.Sprintf("host_%v", v)
		d.logger.Debug().
			Str("host", host).
			Msg("msgpack: numeric host coerced to host_<num>")
		return host
	default:
		return "unknown"
	}
}

// isIntegerValue reports a Go integer of any width (a decoded msgpack int).
func isIntegerValue(v interface{}) bool {
	switch v.(type) {
	case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64:
		return true
	}
	return false
}

// extractCompactFields converts compact field array to map
func (d *MessagePackDecoder) extractCompactFields(f interface{}) map[string]interface{} {
	fields := make(map[string]interface{})

	switch v := f.(type) {
	case []interface{}:
		for i, val := range v {
			fields[fmt.Sprintf("field_%d", i)] = val
		}
	default:
		d.logger.Warn().Interface("type", fmt.Sprintf("%T", f)).Msg("Invalid compact fields format")
	}

	return fields
}

// normalizeTimestamps converts time column to microseconds IN-PLACE
// OPTIMIZATION: Single-pass algorithm that handles both type conversion and normalization
// Modifies values in-place to avoid allocating a new []interface{} slice
// This reduces GC pressure significantly under high load (6M+ RPS)
func (d *MessagePackDecoder) normalizeTimestamps(columns map[string][]interface{}) error {
	return normalizeTimestampColumns(columns)
}

// normalizeTimestampColumns is the package-level implementation, shared with
// the WAL-replay path (WriteColumnarDirectReplay, #590): raw WAL
// payloads are original client bytes that never went through the live decode
// path, so replay must apply identical normalization. Idempotent for values
// already in microseconds (multiplier 1).
func normalizeTimestampColumns(columns map[string][]interface{}) error {
	timeCol, exists := columns["time"]
	if !exists || len(timeCol) == 0 {
		return nil
	}

	// Detect unit from first value using consolidated helper
	firstVal, ok := toInt64Timestamp(timeCol[0])
	if !ok {
		return fmt.Errorf("invalid timestamp type in columnar format: %T", timeCol[0])
	}

	// Determine multiplier based on detected unit
	// Ranges (approximate for year 2026):
	//   Seconds:      ~1.7e9  (10 digits)
	//   Milliseconds: ~1.7e12 (13 digits)
	//   Microseconds: ~1.7e15 (16 digits)
	//   Nanoseconds:  ~1.7e18 (19 digits)
	var multiplier int64
	if firstVal < 1e10 {
		// Seconds → microseconds
		multiplier = 1_000_000
	} else if firstVal < 1e13 {
		// Milliseconds → microseconds
		multiplier = 1000
	} else if firstVal < 1e16 {
		// Already microseconds - still need to normalize types to int64
		multiplier = 1
	} else {
		// Nanoseconds → microseconds (divide by 1000)
		// We'll handle this specially since we need to divide, not multiply
		multiplier = -1000 // Negative signals division
	}

	// SINGLE-PASS: Convert and normalize in one iteration
	// For homogeneous int64 columns (common case), the type assertion is very fast
	// For mixed types, we fall back to the helper on first non-int64 value
	if multiplier < 0 {
		// Division case (nanoseconds → microseconds)
		divisor := -multiplier
		for i, val := range timeCol {
			if ts, ok := val.(int64); ok {
				timeCol[i] = ts / divisor
				continue
			}
			ts, ok := toInt64Timestamp(val)
			if !ok {
				return fmt.Errorf("invalid timestamp type at index %d: %T", i, val)
			}
			timeCol[i] = ts / divisor
		}
	} else {
		// Multiplication case (seconds/milliseconds → microseconds, or already microseconds)
		for i, val := range timeCol {
			// Fast path: direct int64 assertion (most common case)
			if ts, ok := val.(int64); ok {
				timeCol[i] = ts * multiplier
				continue
			}

			// Slow path: use helper for other numeric types
			ts, ok := toInt64Timestamp(val)
			if !ok {
				return fmt.Errorf("invalid timestamp type at index %d: %T", i, val)
			}
			timeCol[i] = ts * multiplier
		}
	}

	return nil
}

// toInt64Timestamp converts any numeric type to int64 for timestamp normalization
// Optimized version that only handles types commonly seen in timestamp columns
func toInt64Timestamp(v interface{}) (int64, bool) {
	switch val := v.(type) {
	case int64:
		return val, true
	case int:
		return int64(val), true
	case int32:
		return int64(val), true
	case uint:
		return int64(val), true
	case uint32:
		return int64(val), true
	case uint64:
		return int64(val), true
	case float64:
		return int64(val), true
	case float32:
		return int64(val), true
	case int8:
		return int64(val), true
	case int16:
		return int64(val), true
	case uint8:
		return int64(val), true
	case uint16:
		return int64(val), true
	default:
		return 0, false
	}
}

// sanitizeStringColumns sanitizes string values in columnar data to ensure valid UTF-8.
// This prevents DuckDB query failures caused by non-UTF-8 data in Parquet files.
// Returns count of sanitized fields for logging.
func (d *MessagePackDecoder) sanitizeStringColumns(columns map[string][]interface{}) int {
	return sanitizeColumnarStrings(columns)
}

// sanitizeColumnarStrings is the package-level implementation, shared with
// the WAL-replay/replication path (#590).
func sanitizeColumnarStrings(columns map[string][]interface{}) int {
	sanitizedCount := 0
	for _, colData := range columns {
		for i, val := range colData {
			if s, ok := val.(string); ok {
				sanitized, modified := SanitizeUTF8(s)
				if modified {
					colData[i] = sanitized
					sanitizedCount++
				}
			}
		}
	}
	return sanitizedCount
}

// sanitizeStringFields sanitizes string values in row-format fields to ensure valid UTF-8.
// This prevents DuckDB query failures caused by non-UTF-8 data in Parquet files.
// Returns count of sanitized fields for logging.
func (d *MessagePackDecoder) sanitizeStringFields(fields map[string]interface{}) int {
	sanitizedCount := 0
	for key, val := range fields {
		if s, ok := val.(string); ok {
			sanitized, modified := SanitizeUTF8(s)
			if modified {
				fields[key] = sanitized
				sanitizedCount++
			}
		}
	}
	return sanitizedCount
}

// GetStats returns decoder statistics
func (d *MessagePackDecoder) GetStats() map[string]interface{} {
	decoded := d.totalDecoded.Load()
	errors := d.totalErrors.Load()

	var errorRate float64
	if decoded > 0 {
		errorRate = float64(errors) / float64(decoded)
	}

	return map[string]interface{}{
		"total_decoded":       decoded,
		"total_errors":        errors,
		"error_rate":          errorRate,
		"typed_decode_hits":   d.typedHits.Load(),
		"typed_decode_misses": d.typedMisses.Load(),
	}
}
