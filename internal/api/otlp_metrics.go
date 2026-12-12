package api

import (
	"errors"
	"fmt"
	"math"
	"mime"
	"sort"
	"strconv"
	"strings"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/basekick-labs/arc/internal/cluster"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/basekick-labs/arc/internal/metrics"
	"github.com/basekick-labs/arc/internal/storage"
	"github.com/gofiber/fiber/v2"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const (
	otlpMetricsPath            = "/v1/metrics"
	otlpMetricsContentType     = "application/x-protobuf"
	otlpMetricsJSONContentType = "application/json"
	otlpMetricsProtocolName    = "OTLP metrics"
	maxOTLPMetricsDataPoints   = 1_000_000
	maxOTLPMetricsAttributes   = 1_000_000
	maxOTLPMetricsExpandedRows = 1_000_000
	otlpPartialSuccessMessage  = "Some data points could not be stored. Check that metric and attribute names and value types are compatible with the existing Arc tables."
)

var (
	errOTLPMetricsTooManyPoints = errors.New("OTLP metrics request exceeds 1 million data points")
	errOTLPMetricsTooManyAttrs  = errors.New("OTLP metrics request exceeds 1 million attributes")
	errOTLPMetricsTooManyCells  = errors.New("OTLP metrics request exceeds 4 million column cells")
	errOTLPMetricsTooManyRows   = errors.New("OTLP metrics request expands to more than 1 million stored rows")
	errOTLPMetricsTooManyBytes  = errors.New("OTLP metrics request exceeds the repeated attribute byte limit")
)

type otlpMetricRow struct {
	measurement string
	time        int64
	value       float64
	attrs       map[string]interface{}
}

type otlpMetricPoint struct {
	measurement string
	rows        []otlpMetricRow
	reason      string
	column      string
}

type otlpMetricBatch struct {
	records      map[string]*ingest.TypedColumnBatch
	measurements []string
	points       map[string]int
	drops        []ingest.LPDrop
	rejected     int
	rows         int
	walBytes     int64
}

// WriteOTLPMetrics accepts the OTLP/HTTP metrics signal using the standard
// /v1/metrics path and the same auth, forwarding, admission and WAL path as
// Arc's other write endpoints.
func (h *LineProtocolHandler) WriteOTLPMetrics(c *fiber.Ctx) error {
	if handled, err := refuseWaitVisible(c); handled {
		return err
	}
	database := c.Query("db", "default")
	if headerDB := c.Get("x-arc-database"); headerDB != "" {
		database = headerDB
	}
	database = strings.Clone(database)
	if !isValidDatabaseName(database) {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "invalid database name"})
	}
	if storage.IsWarehouseRootName(database) {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": warehouseDatabaseError(database)})
	}

	contentType, _, err := mime.ParseMediaType(c.Get("content-type", otlpMetricsContentType))
	if err != nil || (contentType != otlpMetricsContentType && contentType != otlpMetricsJSONContentType) {
		return c.Status(fiber.StatusUnsupportedMediaType).JSON(fiber.Map{"error": "Content-Type must be application/x-protobuf or application/json"})
	}
	encoding := strings.ToLower(strings.TrimSpace(c.Get("content-encoding")))
	if encoding != "" && encoding != "identity" && encoding != "gzip" {
		return c.Status(fiber.StatusUnsupportedMediaType).JSON(fiber.Map{"error": "Content-Encoding must be identity or gzip"})
	}

	switch WriteForwardDecision(h.router, c) {
	case ForwardAlreadyForwarded:
		return RespondAlreadyForwarded(c)
	case ForwardToPeer:
		fctx := h.router.Lifetime()
		req, release, err := BuildHTTPRequest(c, fctx)
		if err != nil {
			return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{"error": "Failed to prepare request for forwarding"})
		}
		defer release()
		resp, err := h.router.RouteWrite(fctx, req)
		if errors.Is(err, cluster.ErrLocalNodeCanHandle) {
			goto localProcessing
		}
		if err != nil {
			return respondWriteForwardError(c, err)
		}
		c.Locals(forwardedResponseLocal, true)
		return CopyResponse(c, resp)
	}

localProcessing:
	if handled, err := forwardStandbyWrite(h.router, c); handled {
		return err
	}
	rawBody := c.Request().Body()
	limit := h.remoteWritePayloadLimit()
	if len(rawBody) > limit {
		return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{"error": "OTLP metrics payload exceeds the configured limit"})
	}
	ticket, err := admitWrite(c, h.buffer, rawBody, limit, false)
	if err != nil {
		return respondWriteRefused(c, err)
	}
	defer ticket.release()

	body := rawBody
	if encoding == "gzip" {
		var codec string
		body, codec, err = decompressRequest(rawBody, limit)
		if err != nil {
			status := fiber.StatusBadRequest
			if isBodyTooLarge(err) {
				status = fiber.StatusRequestEntityTooLarge
			}
			return c.Status(status).JSON(fiber.Map{"error": fmt.Sprintf("Invalid gzip OTLP payload: %v", err)})
		}
		if codec != "gzip" {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": "Content-Encoding is gzip but the body is not gzip-compressed"})
		}
	}
	if int64(len(body)) > int64(limit) {
		return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{"error": "OTLP metrics payload exceeds the configured limit"})
	}
	if err := ticket.settle(c.Context(), int64(len(body))); err != nil {
		return respondWriteRefused(c, err)
	}

	request := &collectormetricsv1.ExportMetricsServiceRequest{}
	if contentType == otlpMetricsJSONContentType {
		err = protojson.Unmarshal(body, request)
	} else {
		err = proto.Unmarshal(body, request)
	}
	if err != nil {
		return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": fmt.Sprintf("Invalid OTLP metrics request: %v", err)})
	}

	batch, err := otlpMetricsRecords(request, database, writableKnownColumns(c, h.rbacManager, database, h.buffer.KnownColumns(database)), h.buffer, limit)
	if err != nil {
		status := fiber.StatusBadRequest
		if errors.Is(err, errOTLPMetricsTooManyPoints) || errors.Is(err, errOTLPMetricsTooManyAttrs) || errors.Is(err, errOTLPMetricsTooManyCells) || errors.Is(err, errOTLPMetricsTooManyBytes) || errors.Is(err, errOTLPMetricsTooManyRows) {
			status = fiber.StatusRequestEntityTooLarge
		}
		return c.Status(status).JSON(fiber.Map{"error": err.Error()})
	}
	if len(batch.measurements) > 0 && h.rbacManager != nil {
		if err := h.checkWritePermissions(c, database, batch.measurements); err != nil {
			return c.Status(fiber.StatusForbidden).JSON(fiber.Map{"error": err.Error()})
		}
	}
	for _, measurement := range batch.measurements {
		if err := h.buffer.CheckTypedTextBinary(database, measurement, batch.records[measurement]); err != nil {
			return c.Status(fiber.StatusBadRequest).JSON(fiber.Map{"error": err.Error()})
		}
	}
	if most := h.buffer.WALMaxReservable(); most > 0 && batch.walBytes > most {
		return c.Status(fiber.StatusRequestEntityTooLarge).JSON(fiber.Map{"error": "OTLP metrics request needs " + formatBytes(batch.walBytes) + " of WAL, more than wal.max_directory_mb allows"})
	}
	if batch.rows > 0 {
		writeCtx, release, err := h.buffer.AdmitWholeRequest(c.Context(), batch.walBytes)
		if err != nil {
			return respondWriteRefused(c, err)
		}
		defer release()
		written := 0
		writtenMeasurements := make([]string, 0, len(batch.measurements))
		for _, measurement := range batch.measurements {
			record := batch.records[measurement]
			n := len(record.Data["time"].([]int64))
			if err := lpWriteTyped(h.buffer, writeCtx, database, measurement, record, n); err != nil {
				if ingest.IsContentRefusal(err) {
					batch.rejected += batch.points[measurement]
					batch.drops = append(batch.drops, ingest.LPDrop{Measurement: measurement, Reason: err.Error(), Points: batch.points[measurement]})
					continue
				}
				metrics.Get().IncIngestErrors()
				return h.answerLPStop(c, otlpMetricsProtocolName, database, &lpStop{
					measurement: measurement, err: err, written: writtenMeasurements, rowsWritten: int64(written),
				}, batch.drops)
			}
			written += n
			writtenMeasurements = append(writtenMeasurements, measurement)
		}
		batch.rows = written
	}
	if batch.rows > 0 {
		m := metrics.Get()
		m.IncIngestRecords(int64(batch.rows))
		m.IncIngestBytes(int64(len(body)))
		m.IncIngestBatches()
	}
	if batch.rejected > 0 {
		logPointDrops(h.logger, otlpMetricsProtocolName, database, batch.drops)
		metrics.Get().IncIngestErrors()
	}
	return writeOTLPMetricsResponse(c, contentType, batch.rejected)
}

func writeOTLPMetricsResponse(c *fiber.Ctx, contentType string, rejected int) error {
	response := &collectormetricsv1.ExportMetricsServiceResponse{}
	if rejected > 0 {
		response.PartialSuccess = &collectormetricsv1.ExportMetricsPartialSuccess{
			RejectedDataPoints: int64(rejected),
			ErrorMessage:       otlpPartialSuccessMessage,
		}
	}
	if contentType == otlpMetricsJSONContentType {
		body, err := protojson.Marshal(response)
		if err != nil {
			return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{"error": "Could not encode OTLP response"})
		}
		c.Set("Content-Type", otlpMetricsJSONContentType)
		return c.Status(fiber.StatusOK).Send(body)
	}
	body, err := proto.Marshal(response)
	if err != nil {
		return c.Status(fiber.StatusInternalServerError).JSON(fiber.Map{"error": "Could not encode OTLP response"})
	}
	c.Set("Content-Type", otlpMetricsContentType)
	return c.Status(fiber.StatusOK).Send(body)
}

func otlpMetricsRecords(request *collectormetricsv1.ExportMetricsServiceRequest, database string, known ingest.KnownColumns, buffer *ingest.ArrowBuffer, limit int) (*otlpMetricBatch, error) {
	points := make([]otlpMetricPoint, 0)
	pointCount, attrCount := 0, 0
	expandedRows := 0
	pointLimitHit, attrLimitHit, rowLimitHit := false, false, false
	cellLimitHit := false
	expansionRowsByMeasurement := make(map[string]int64)
	columnsByMeasurement := make(map[string]map[string]struct{})
	materialisedCells := int64(0)
	addPoint := func(metricName string, timestamp uint64, attrs map[string]interface{}, attrErr error, specs []otlpMetricRow) {
		pointCount++
		if pointCount > maxOTLPMetricsDataPoints {
			pointLimitHit = true
			return
		}
		point := otlpMetricPoint{measurement: prometheusMeasurementName(metricName)}
		if attrErr != nil {
			point.reason = attrErr.Error()
			points = append(points, point)
			return
		}
		attrCount += len(attrs)
		if attrCount > maxOTLPMetricsAttributes {
			attrLimitHit = true
			return
		}
		if !isValidMeasurementName(point.measurement) {
			point.reason = "metric name is not a valid Arc measurement name"
			point.column = metricName
			points = append(points, point)
			return
		}
		if timestamp/1_000 > uint64(1<<63-1) {
			point.reason = "data point timestamp is outside Arc's supported range"
			point.column = "time"
			points = append(points, point)
			return
		}
		for name := range attrs {
			if name == "" || name[0] == '_' || name == prometheusValueColumn || ingest.ColumnNameProblem(name) != "" {
				point.reason = "attribute name cannot be stored by Arc"
				point.column = name
				break
			}
		}
		if point.reason == "" {
			if len(specs) > maxOTLPMetricsExpandedRows-expandedRows {
				rowLimitHit = true
				return
			}
			// Bound column materialisation before copying attributes into each
			// expanded histogram or summary row. The later type checks can drop
			// a point, so this is a conservative request-size guard.
			columns := columnsByMeasurement[point.measurement]
			if columns == nil {
				columns = make(map[string]struct{})
				columnsByMeasurement[point.measurement] = columns
			}
			newColumns := make(map[string]struct{}, len(attrs)+2)
			addColumn := func(name string) {
				if _, exists := columns[name]; exists {
					return
				}
				newColumns[name] = struct{}{}
			}
			for name := range attrs {
				addColumn(name)
			}
			for _, spec := range specs {
				for name := range spec.attrs {
					addColumn(name)
				}
			}
			oldRows := expansionRowsByMeasurement[point.measurement]
			oldCells := oldRows * int64(2+len(columns))
			newRows := oldRows + int64(len(specs))
			newCells := newRows * int64(2+len(columns)+len(newColumns))
			if materialisedCells-oldCells+newCells > maxRemoteWriteColumnCells {
				cellLimitHit = true
				return
			}
			materialisedCells = materialisedCells - oldCells + newCells
			expansionRowsByMeasurement[point.measurement] = newRows
			for name := range newColumns {
				columns[name] = struct{}{}
			}
			expandedRows += len(specs)
			for _, spec := range specs {
				rowAttrs := cloneOTLPAttributes(attrs)
				for key, value := range spec.attrs {
					rowAttrs[key] = value
				}
				point.rows = append(point.rows, otlpMetricRow{
					measurement: point.measurement,
					time:        int64(timestamp / 1_000), value: spec.value, attrs: rowAttrs,
				})
			}
		}
		points = append(points, point)
	}

	for _, resourceMetrics := range request.GetResourceMetrics() {
		resourceAttrs, resourceErr := otlpAttributes(resourceMetrics.GetResource().GetAttributes())
		for _, scopeMetrics := range resourceMetrics.GetScopeMetrics() {
			scopeAttrs, scopeErr := otlpAttributes(scopeMetrics.GetScope().GetAttributes())
			attrs := mergeOTLPAttributes(resourceAttrs, scopeAttrs)
			attrErr := firstOTLPError(resourceErr, scopeErr)
			for _, metric := range scopeMetrics.GetMetrics() {
				if metric == nil {
					continue
				}
				metricName := metric.GetName()
				switch data := metric.GetData().(type) {
				case *metricsv1.Metric_Gauge:
					for _, dp := range data.Gauge.GetDataPoints() {
						pointAttrs, pointErr := otlpAttributes(dp.GetAttributes())
						value, ok := otlpNumber(dp)
						specs := []otlpMetricRow{{value: value}}
						addPoint(metricName, dp.GetTimeUnixNano(), mergeOTLPAttributes(attrs, pointAttrs), firstOTLPError(attrErr, pointErr, otlpValueError(ok)), specs)
					}
				case *metricsv1.Metric_Sum:
					for _, dp := range data.Sum.GetDataPoints() {
						pointAttrs, pointErr := otlpAttributes(dp.GetAttributes())
						value, ok := otlpNumber(dp)
						addPoint(metricName, dp.GetTimeUnixNano(), mergeOTLPAttributes(attrs, pointAttrs), firstOTLPError(attrErr, pointErr, otlpValueError(ok)), []otlpMetricRow{{value: value}})
					}
				case *metricsv1.Metric_Histogram:
					for _, dp := range data.Histogram.GetDataPoints() {
						pointAttrs, pointErr := otlpAttributes(dp.GetAttributes())
						specs, dataErr := otlpHistogramRows(dp)
						addPoint(metricName, dp.GetTimeUnixNano(), mergeOTLPAttributes(attrs, pointAttrs), firstOTLPError(attrErr, pointErr, dataErr), specs)
					}
				case *metricsv1.Metric_ExponentialHistogram:
					for _, dp := range data.ExponentialHistogram.GetDataPoints() {
						pointAttrs, pointErr := otlpAttributes(dp.GetAttributes())
						specs, dataErr := otlpExponentialHistogramRows(dp)
						addPoint(metricName, dp.GetTimeUnixNano(), mergeOTLPAttributes(attrs, pointAttrs), firstOTLPError(attrErr, pointErr, dataErr), specs)
					}
				case *metricsv1.Metric_Summary:
					for _, dp := range data.Summary.GetDataPoints() {
						if dp == nil {
							addPoint(metricName, 0, attrs, firstOTLPError(attrErr, errors.New("summary data point is missing")), nil)
							continue
						}
						pointAttrs, pointErr := otlpAttributes(dp.GetAttributes())
						if len(dp.GetQuantileValues())+2 > maxOTLPMetricsExpandedRows {
							return nil, errOTLPMetricsTooManyRows
						}
						specs := []otlpMetricRow{
							{value: float64(dp.GetCount()), attrs: map[string]interface{}{"summary_field": "count"}},
							{value: dp.GetSum(), attrs: map[string]interface{}{"summary_field": "sum"}},
						}
						previousQuantile := -1.0
						for _, qv := range dp.GetQuantileValues() {
							if qv == nil {
								pointErr = firstOTLPError(pointErr, errors.New("summary quantile is missing"))
								continue
							}
							if qv.GetQuantile() < previousQuantile || qv.GetQuantile() < 0 || qv.GetQuantile() > 1 || math.IsNaN(qv.GetQuantile()) {
								pointErr = firstOTLPError(pointErr, errors.New("summary quantiles must be ordered in the range 0 to 1"))
							}
							previousQuantile = qv.GetQuantile()
							specs = append(specs, otlpMetricRow{value: qv.GetValue(), attrs: map[string]interface{}{"summary_field": "quantile", "quantile": qv.GetQuantile()}})
						}
						addPoint(metricName, dp.GetTimeUnixNano(), mergeOTLPAttributes(attrs, pointAttrs), firstOTLPError(attrErr, pointErr), specs)
					}
				}
			}
		}
	}
	if pointLimitHit {
		return nil, errOTLPMetricsTooManyPoints
	}
	if attrLimitHit {
		return nil, errOTLPMetricsTooManyAttrs
	}
	if rowLimitHit {
		return nil, errOTLPMetricsTooManyRows
	}
	if cellLimitHit {
		return nil, errOTLPMetricsTooManyCells
	}

	// Keep only points whose complete set of rows can be represented with one
	// stable column type per metric, including columns already in the table.
	filters := map[string]*ingest.RecordNameFilter{}
	for i := range points {
		point := &points[i]
		if point.reason != "" || len(point.rows) == 0 {
			continue
		}
		filter := filters[point.measurement]
		if filter == nil {
			filter = ingest.NewRecordNameFilter(known)
			filters[point.measurement] = filter
		}
		data := map[string]interface{}{"time": []int64{point.rows[0].time}, "value": []float64{point.rows[0].value}}
		for _, row := range point.rows {
			for name := range row.attrs {
				data[name] = []string{""}
			}
		}
		if !filter.Keep(&ingest.TypedColumnarRecord{
			Measurement: point.measurement,
			Batch:       &ingest.TypedColumnBatch{Data: data},
			NumRecords:  len(point.rows),
		}) {
			point.reason = "attribute name conflicts with Arc's existing column names"
			point.column = ""
		}
	}

	columnKinds := map[string]map[string]string{}
	knownTypes := map[string]map[string]string{}
	for i := range points {
		point := &points[i]
		if point.reason != "" || len(point.rows) == 0 {
			continue
		}
		if columnKinds[point.measurement] == nil {
			columnKinds[point.measurement] = map[string]string{"value": "float64"}
			knownTypes[point.measurement] = map[string]string{}
			if buffer != nil {
				for name, dt := range buffer.ColumnTypes(database, point.measurement) {
					knownTypes[point.measurement][name] = otlpArrowKind(dt)
				}
				for name, isBinary := range buffer.KnownTextBinaryColumns(database, point.measurement) {
					if isBinary {
						knownTypes[point.measurement][name] = "binary"
					} else {
						knownTypes[point.measurement][name] = "string"
					}
				}
			}
			if existing := knownTypes[point.measurement]["value"]; existing != "" && existing != "float64" {
				point.reason = "value column type differs from the existing table"
				point.column = "value"
			}
		}
		kinds := columnKinds[point.measurement]
		candidate := make(map[string]string)
		for _, row := range point.rows {
			for name, value := range row.attrs {
				kind := otlpKind(value)
				if kind == "" {
					point.reason, point.column = "attribute value type cannot be stored by Arc", name
					break
				}
				if old := candidate[name]; old != "" && old != kind {
					point.reason, point.column = "attribute values have incompatible types", name
					break
				}
				candidate[name] = kind
				if old := kinds[name]; old != "" && old != kind {
					point.reason, point.column = "attribute value type differs from another data point", name
					break
				}
				if old := knownTypes[point.measurement][name]; old != "" && old != kind {
					point.reason, point.column = "attribute value type differs from the existing table", name
					break
				}
			}
			if point.reason != "" {
				break
			}
		}
		if point.reason == "" {
			for name, kind := range candidate {
				kinds[name] = kind
			}
		}
	}

	pointCounts := make(map[string]int)
	keptRows := make([]otlpMetricRow, 0)
	for i := range points {
		point := &points[i]
		if point.reason != "" {
			point.rows = nil
			continue
		}
		if len(point.rows) > 0 {
			pointCounts[point.measurement]++
		}
		keptRows = append(keptRows, point.rows...)
		point.rows = nil
	}
	if len(keptRows) == 0 {
		batch := &otlpMetricBatch{records: map[string]*ingest.TypedColumnBatch{}}
		otlpCollectDrops(batch, points)
		return batch, nil
	}
	repeatedBytes := 0
	for _, row := range keptRows {
		for name, value := range row.attrs {
			repeatedBytes += len(name) + otlpRepeatedValueBytes(value)
			if repeatedBytes > limit {
				return nil, errOTLPMetricsTooManyBytes
			}
		}
	}

	// Group rows by measurement, then materialise typed columns and the exact
	// row-form WAL reservation used by the buffer's typed writer.
	rowsByMeasurement := map[string][]otlpMetricRow{}
	for _, row := range keptRows {
		rowsByMeasurement[row.measurement] = append(rowsByMeasurement[row.measurement], row)
	}
	measurements := make([]string, 0, len(rowsByMeasurement))
	for measurement := range rowsByMeasurement {
		measurements = append(measurements, measurement)
	}
	sort.Strings(measurements)
	batch := &otlpMetricBatch{records: make(map[string]*ingest.TypedColumnBatch), measurements: measurements, points: pointCounts}
	cellCount := 0
	for _, measurement := range measurements {
		rows := rowsByMeasurement[measurement]
		columnNames := map[string]string{"time": "int64", "value": "float64"}
		for _, row := range rows {
			for name, value := range row.attrs {
				columnNames[name] = otlpKind(value)
			}
		}
		cellCount += len(rows) * len(columnNames)
		if cellCount > maxRemoteWriteColumnCells {
			return nil, errOTLPMetricsTooManyCells
		}
		data := make(map[string]interface{}, len(columnNames))
		validity := make(map[string][]bool)
		data["time"] = make([]int64, len(rows))
		data["value"] = make([]float64, len(rows))
		for name, kind := range columnNames {
			if name == "time" || name == "value" {
				continue
			}
			switch kind {
			case "string":
				data[name] = make([]string, len(rows))
			case "binary":
				data[name] = make([][]byte, len(rows))
			case "int64":
				data[name] = make([]int64, len(rows))
			case "float64":
				data[name] = make([]float64, len(rows))
			case "bool":
				data[name] = make([]bool, len(rows))
			default:
				return nil, fmt.Errorf("unsupported OTLP attribute type %q", kind)
			}
			validity[name] = make([]bool, len(rows))
		}
		tagColumns := make([]string, 0, len(columnNames)-2)
		for i, row := range rows {
			data["time"].([]int64)[i] = row.time
			data["value"].([]float64)[i] = row.value
			for name, value := range row.attrs {
				validity[name][i] = true
				switch v := value.(type) {
				case string:
					data[name].([]string)[i] = v
				case []byte:
					data[name].([][]byte)[i] = v
				case int64:
					data[name].([]int64)[i] = v
				case float64:
					data[name].([]float64)[i] = v
				case bool:
					data[name].([]bool)[i] = v
				}
			}
		}
		for name := range columnNames {
			if name != "time" && name != "value" {
				tagColumns = append(tagColumns, name)
			}
		}
		sort.Strings(tagColumns)
		for name := range validity {
			all := true
			for _, present := range validity[name] {
				if !present {
					all = false
					break
				}
			}
			if all {
				delete(validity, name)
			}
		}
		batch.records[measurement] = &ingest.TypedColumnBatch{Data: data, Validity: validity, TagColumns: tagColumns}
		batch.rows += len(rows)
		for _, row := range rows {
			cellBytes := ingest.WALStringBytes("time") + ingest.WALNumberBytes + ingest.WALStringBytes("value") + ingest.WALNumberBytes
			cells := 2
			for name, value := range row.attrs {
				cellBytes += ingest.WALStringBytes(name) + otlpWALValueBytes(value)
				cells++
			}
			batch.walBytes += int64(ingest.WALRowBytes(database, measurement, cells, cellBytes))
		}
		batch.walBytes += int64(ingest.WALRowsHeaderBytes(len(rows)))
	}
	otlpCollectDrops(batch, points)
	return batch, nil
}

func otlpCollectDrops(batch *otlpMetricBatch, points []otlpMetricPoint) {
	dropAt := map[[3]string]int{}
	for _, point := range points {
		if point.reason == "" {
			continue
		}
		batch.rejected++
		key := [3]string{point.measurement, point.column, point.reason}
		if index, ok := dropAt[key]; ok {
			batch.drops[index].Points++
			continue
		}
		dropAt[key] = len(batch.drops)
		batch.drops = append(batch.drops, ingest.LPDrop{Measurement: point.measurement, Column: point.column, Reason: point.reason, Points: 1})
	}
}

func otlpAttributes(attributes []*commonv1.KeyValue) (map[string]interface{}, error) {
	result := make(map[string]interface{}, len(attributes))
	for _, attribute := range attributes {
		if attribute == nil || attribute.GetKey() == "" {
			return nil, errors.New("attribute has no key")
		}
		if _, duplicate := result[attribute.GetKey()]; duplicate {
			return nil, fmt.Errorf("duplicate attribute %q", attribute.GetKey())
		}
		value, err := otlpAttributeValue(attribute.GetValue())
		if err != nil {
			return nil, fmt.Errorf("attribute %q: %w", attribute.GetKey(), err)
		}
		result[attribute.GetKey()] = value
	}
	return result, nil
}

func otlpAttributeValue(value *commonv1.AnyValue) (interface{}, error) {
	if value == nil {
		return nil, errors.New("value is missing")
	}
	switch v := value.GetValue().(type) {
	case *commonv1.AnyValue_StringValue:
		return v.StringValue, nil
	case *commonv1.AnyValue_BoolValue:
		return v.BoolValue, nil
	case *commonv1.AnyValue_IntValue:
		return v.IntValue, nil
	case *commonv1.AnyValue_DoubleValue:
		return v.DoubleValue, nil
	case *commonv1.AnyValue_BytesValue:
		return append([]byte(nil), v.BytesValue...), nil
	default:
		return nil, errors.New("only scalar attribute values are supported")
	}
}

func otlpNumber(point *metricsv1.NumberDataPoint) (float64, bool) {
	if point == nil {
		return 0, false
	}
	switch v := point.Value.(type) {
	case *metricsv1.NumberDataPoint_AsDouble:
		return v.AsDouble, true
	case *metricsv1.NumberDataPoint_AsInt:
		return float64(v.AsInt), true
	default:
		return 0, false
	}
}

func otlpHistogramRows(dp *metricsv1.HistogramDataPoint) ([]otlpMetricRow, error) {
	if dp == nil || len(dp.GetBucketCounts()) != len(dp.GetExplicitBounds())+1 {
		return nil, errors.New("histogram bucket counts do not match explicit bounds")
	}
	if len(dp.GetBucketCounts())+4 > maxOTLPMetricsExpandedRows {
		return nil, errOTLPMetricsTooManyRows
	}
	var bucketTotal uint64
	for i, count := range dp.GetBucketCounts() {
		if i < len(dp.GetExplicitBounds()) && (math.IsNaN(dp.GetExplicitBounds()[i]) || math.IsInf(dp.GetExplicitBounds()[i], 0)) {
			return nil, errors.New("histogram bounds must be finite")
		}
		if i > 0 && i < len(dp.GetExplicitBounds()) && dp.GetExplicitBounds()[i-1] >= dp.GetExplicitBounds()[i] {
			return nil, errors.New("histogram bounds must be strictly increasing")
		}
		if math.MaxUint64-bucketTotal < count {
			return nil, errors.New("histogram bucket count overflows uint64")
		}
		bucketTotal += count
	}
	if bucketTotal != dp.GetCount() {
		return nil, errors.New("histogram bucket counts do not add up to count")
	}
	specs := []otlpMetricRow{
		{value: float64(dp.GetCount()), attrs: map[string]interface{}{"histogram_field": "count"}},
		{value: dp.GetSum(), attrs: map[string]interface{}{"histogram_field": "sum"}},
	}
	if dp.Min != nil {
		specs = append(specs, otlpMetricRow{value: dp.GetMin(), attrs: map[string]interface{}{"histogram_field": "min"}})
	}
	if dp.Max != nil {
		specs = append(specs, otlpMetricRow{value: dp.GetMax(), attrs: map[string]interface{}{"histogram_field": "max"}})
	}
	for i, count := range dp.GetBucketCounts() {
		bound := "+Inf"
		if i < len(dp.GetExplicitBounds()) {
			bound = strconv.FormatFloat(dp.GetExplicitBounds()[i], 'g', -1, 64)
		}
		specs = append(specs, otlpMetricRow{value: float64(count), attrs: map[string]interface{}{"histogram_field": "bucket", "le": bound}})
	}
	return specs, nil
}

func otlpExponentialHistogramRows(dp *metricsv1.ExponentialHistogramDataPoint) ([]otlpMetricRow, error) {
	if dp == nil {
		return nil, errors.New("exponential histogram data point is missing")
	}
	negativeCount, positiveCount := 0, 0
	if dp.GetNegative() != nil {
		negativeCount = len(dp.GetNegative().GetBucketCounts())
	}
	if dp.GetPositive() != nil {
		positiveCount = len(dp.GetPositive().GetBucketCounts())
	}
	if negativeCount+positiveCount+5 > maxOTLPMetricsExpandedRows {
		return nil, errOTLPMetricsTooManyRows
	}
	if dp.GetScale() < -10 || dp.GetScale() > 20 {
		return nil, errors.New("exponential histogram scale must be between -10 and 20")
	}
	var bucketTotal uint64 = dp.GetZeroCount()
	for _, buckets := range []*metricsv1.ExponentialHistogramDataPoint_Buckets{dp.GetNegative(), dp.GetPositive()} {
		if buckets == nil {
			continue
		}
		for _, count := range buckets.GetBucketCounts() {
			if math.MaxUint64-bucketTotal < count {
				return nil, errors.New("exponential histogram bucket count overflows uint64")
			}
			bucketTotal += count
		}
	}
	if bucketTotal != dp.GetCount() {
		return nil, errors.New("exponential histogram bucket counts do not add up to count")
	}
	specs := []otlpMetricRow{
		{value: float64(dp.GetCount()), attrs: map[string]interface{}{"histogram_field": "count"}},
		{value: dp.GetSum(), attrs: map[string]interface{}{"histogram_field": "sum"}},
	}
	if dp.Min != nil {
		specs = append(specs, otlpMetricRow{value: dp.GetMin(), attrs: map[string]interface{}{"histogram_field": "min"}})
	}
	if dp.Max != nil {
		specs = append(specs, otlpMetricRow{value: dp.GetMax(), attrs: map[string]interface{}{"histogram_field": "max"}})
	}
	if dp.GetZeroCount() > 0 {
		specs = append(specs, otlpMetricRow{value: float64(dp.GetZeroCount()), attrs: map[string]interface{}{"histogram_field": "bucket", "le": strconv.FormatFloat(dp.GetZeroThreshold(), 'g', -1, 64)}})
	}
	base := math.Exp2(-float64(dp.GetScale()))
	appendBuckets := func(buckets *metricsv1.ExponentialHistogramDataPoint_Buckets, positive bool) {
		if buckets == nil {
			return
		}
		for i, count := range buckets.GetBucketCounts() {
			index := float64(int64(buckets.GetOffset()) + int64(i))
			bound := math.Exp2((index + 1) * base)
			if !positive {
				bound = -math.Exp2(index * base)
			}
			le := strconv.FormatFloat(bound, 'g', -1, 64)
			if math.IsInf(bound, 1) {
				le = "+Inf"
			} else if math.IsInf(bound, -1) {
				le = "-Inf"
			}
			specs = append(specs, otlpMetricRow{value: float64(count), attrs: map[string]interface{}{"histogram_field": "bucket", "le": le}})
		}
	}
	appendBuckets(dp.GetNegative(), false)
	appendBuckets(dp.GetPositive(), true)
	return specs, nil
}

func otlpKind(value interface{}) string {
	switch value.(type) {
	case string:
		return "string"
	case []byte:
		return "binary"
	case int64:
		return "int64"
	case float64:
		return "float64"
	case bool:
		return "bool"
	default:
		return ""
	}
}

func otlpArrowKind(dataType arrow.DataType) string {
	if dataType == nil {
		return ""
	}
	switch dataType.ID() {
	case arrow.STRING, arrow.LARGE_STRING:
		return "string"
	case arrow.BINARY, arrow.LARGE_BINARY:
		return "binary"
	case arrow.INT64:
		return "int64"
	case arrow.FLOAT64:
		return "float64"
	case arrow.BOOL:
		return "bool"
	default:
		return "unsupported-existing-type"
	}
}

func otlpWALValueBytes(value interface{}) int {
	switch v := value.(type) {
	case string:
		return ingest.WALStringBytes(v)
	case []byte:
		return otlpMsgpackBinarySize(len(v))
	case int64, float64:
		return ingest.WALNumberBytes
	case bool:
		return 1
	default:
		return 0
	}
}

func otlpRepeatedValueBytes(value interface{}) int {
	switch v := value.(type) {
	case string:
		return len(v)
	case []byte:
		return len(v)
	case int64, float64:
		return 8
	case bool:
		return 1
	default:
		return 0
	}
}

func otlpMsgpackBinarySize(n int) int {
	switch {
	case n <= 0xff:
		return 2 + n
	case n <= 0xffff:
		return 3 + n
	default:
		return 5 + n
	}
}

func mergeOTLPAttributes(base, override map[string]interface{}) map[string]interface{} {
	merged := cloneOTLPAttributes(base)
	for key, value := range override {
		merged[key] = value
	}
	return merged
}

func cloneOTLPAttributes(source map[string]interface{}) map[string]interface{} {
	copy := make(map[string]interface{}, len(source))
	for key, value := range source {
		copy[key] = value
	}
	return copy
}

func firstOTLPError(errs ...error) error {
	for _, err := range errs {
		if err != nil {
			return err
		}
	}
	return nil
}

func otlpValueError(ok bool) error {
	if !ok {
		return errors.New("number data point has no value")
	}
	return nil
}
