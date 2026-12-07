package api

import (
	"context"
	"errors"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/gofiber/fiber/v2"
)

// parseImportTypes reads the types parameter of a Parquet import (#2013):
// empty or "legacy" keeps the types imports have always stored (DATE and
// TIMESTAMP columns as BIGINT epoch microseconds); "native" stores them as
// DATE and TIMESTAMP.
func parseImportTypes(v string) (bool, *importError) {
	switch v {
	case "", "legacy":
		return false, nil
	case "native":
		return true, nil
	}
	return false, &importError{StatusCode: fiber.StatusBadRequest, Message: fmt.Sprintf("invalid types %q (want native or legacy)", v)}
}

// parquetTemporalColumns is the file's DATE and TIMESTAMP columns other than
// the time column, with the type types=native stores each as: DATE, or
// TIMESTAMP at microseconds, in UTC when the file's timestamp has a zone
// (DuckDB's TIMESTAMP WITH TIME ZONE) and naive when it has none.
func parquetTemporalColumns(sc *arrow.Schema, timeColumn string) map[string]arrow.DataType {
	out := map[string]arrow.DataType{}
	for _, f := range sc.Fields() {
		if f.Name == timeColumn {
			continue
		}
		switch t := f.Type.(type) {
		case *arrow.TimestampType:
			nt := &arrow.TimestampType{Unit: arrow.Microsecond}
			if t.TimeZone != "" {
				nt.TimeZone = "UTC"
			}
			out[f.Name] = nt
		case *arrow.Date32Type, *arrow.Date64Type:
			out[f.Name] = arrow.FixedWidthTypes.Date32
		}
	}
	return out
}

// storedTemporalColumnError refuses a file whose column the measurement
// stores as DATE or TIMESTAMP when the file's column is not one: written,
// it would give the column a second type that no read or compaction of the
// partition could bind (#2013). Checked before anything is written.
func storedTemporalColumnError(sc *arrow.Schema, timeColumn, measurement string, stored map[string]arrow.DataType) *importError {
	if len(stored) == 0 {
		return nil
	}
	for _, f := range sc.Fields() {
		if f.Name == timeColumn {
			continue
		}
		st, ok := stored[f.Name]
		if !ok || !ingest.IsTemporalType(st) || ingest.IsTemporalType(f.Type) {
			continue
		}
		return &importError{
			StatusCode: fiber.StatusBadRequest,
			Message: fmt.Sprintf("column %q is stored as %s in measurement %q; the file holds it as %s, which the column cannot take",
				f.Name, ingest.TemporalTypeName(st), measurement, f.Type),
		}
	}
	return nil
}

// midnightColumns is the file's TIMESTAMP columns the measurement stores as
// DATE: each of their values must be a whole day.
func midnightColumns(fileTemporal, stored map[string]arrow.DataType) map[string]bool {
	var out map[string]bool
	for name, ft := range fileTemporal {
		st, ok := stored[name]
		if !ok || ft.ID() != arrow.TIMESTAMP {
			continue
		}
		if st.ID() == arrow.DATE32 || st.ID() == arrow.DATE64 {
			if out == nil {
				out = map[string]bool{}
			}
			out[name] = true
		}
	}
	return out
}

// notMidnightError refuses a timestamp that is not midnight UTC, for a
// column stored as DATE: storing it would drop its time of day.
func notMidnightError(us []int64, valid []bool) error {
	for i, v := range us {
		if valid != nil && !valid[i] {
			continue
		}
		if v%microsPerDay != 0 {
			return fmt.Errorf("row %d: the column is stored as DATE and this timestamp is not midnight UTC", i+1)
		}
	}
	return nil
}

// dateValueToMicros is the epoch microseconds of a DATE value (midnight UTC).
func dateValueToMicros(chunk arrow.Array, i int) (int64, error) {
	switch a := chunk.(type) {
	case *array.Date32:
		d := int64(a.Value(i))
		if d > maxDateDays || d < -maxDateDays {
			return 0, fmt.Errorf("date value out of range")
		}
		return d * microsPerDay, nil
	case *array.Date64:
		ms := int64(a.Value(i))
		if ms > maxDateDays*86_400_000 || ms < -maxDateDays*86_400_000 {
			return 0, fmt.Errorf("date value out of range")
		}
		return ms * 1_000, nil
	}
	return 0, fmt.Errorf("not a date column: %s", chunk.DataType())
}

// declareNativeColumns admits a types=native import (#2013); see
// ingest.ArrowBuffer.DeclareNativeColumns.
func (h *ImportHandler) declareNativeColumns(ctx context.Context, database, measurement string, cols map[string]arrow.DataType) *importError {
	err := h.arrowBuffer.DeclareNativeColumns(ctx, database, measurement, cols)
	if err == nil {
		return nil
	}
	status := fiber.StatusConflict
	if errors.Is(err, ingest.ErrNativeTypesRetry) || errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		status = fiber.StatusServiceUnavailable
	}
	return &importError{StatusCode: status, Message: err.Error()}
}
