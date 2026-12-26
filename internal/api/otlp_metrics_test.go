package api

import (
	"bytes"
	"compress/gzip"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/Basekick-Labs/msgpack/v6"
	"github.com/basekick-labs/arc/internal/ingest"
	"github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	collectormetricsv1 "go.opentelemetry.io/proto/otlp/collector/metrics/v1"
	commonv1 "go.opentelemetry.io/proto/otlp/common/v1"
	metricsv1 "go.opentelemetry.io/proto/otlp/metrics/v1"
	resourcev1 "go.opentelemetry.io/proto/otlp/resource/v1"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

const otlpMetricsTestTime = uint64(1_700_000_000_123_456_789)

func TestOTLPMetricsRecordsMapAllDataTypesToExporterLayout(t *testing.T) {
	request := otlpMetricsAllTypesRequest(otlpMetricsTestTime)
	batch, err := otlpMetricsRecords(request, "d", nil, nil, 1<<20)
	require.NoError(t, err)
	require.Equal(t, 17, batch.rows)
	require.Equal(t, []string{"cpu_usage", "latency", "request_count", "request_total", "temperature_offset", "work_duration"}, batch.measurements)

	gauge := batch.records["cpu_usage"]
	require.Equal(t, []int64{int64(otlpMetricsTestTime / 1_000)}, gauge.Data["time"])
	require.Equal(t, []float64{4}, gauge.Data["value"])
	require.Equal(t, []string{"datapoint"}, gauge.Data["service.name"])
	require.Equal(t, []string{"scope-value"}, gauge.Data["scope.attr"])

	histogram := batch.records["latency"]
	require.Equal(t, []string{"count", "sum", "min", "max", "bucket", "bucket"}, histogram.Data["histogram_field"])
	require.Equal(t, []string{"", "", "", "", "1", "+Inf"}, histogram.Data["le"])
	require.Equal(t, []string{"histogram_field", "le", "scope.attr", "service.name"}, histogram.TagColumns)

	compressedHistogram := batch.records["work_duration"]
	require.Equal(t, []string{"count", "sum", "bucket", "bucket"}, compressedHistogram.Data["histogram_field"])
	require.Equal(t, []string{"", "", "0", "2"}, compressedHistogram.Data["le"])

	summary := batch.records["request_total"]
	require.Equal(t, []string{"count", "sum", "quantile", "quantile"}, summary.Data["summary_field"])
	require.Equal(t, []float64{0, 0, 0.5, 0.9}, summary.Data["quantile"])
}

func TestOTLPMetricsHTTPAcceptsGzippedProtobufAndReturnsPartialSuccess(t *testing.T) {
	rig := newLPWriteRig(t, nil)
	request := &collectormetricsv1.ExportMetricsServiceRequest{ResourceMetrics: []*metricsv1.ResourceMetrics{{
		ScopeMetrics: []*metricsv1.ScopeMetrics{{Metrics: []*metricsv1.Metric{{
			Name: "http.requests",
			Data: &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: []*metricsv1.NumberDataPoint{
				{TimeUnixNano: otlpMetricsTestTime, Value: &metricsv1.NumberDataPoint_AsInt{AsInt: 7}, Attributes: []*commonv1.KeyValue{otlpTestStringAttribute("time", "reserved"), otlpTestStringAttribute("path", "/bad")}},
				{TimeUnixNano: otlpMetricsTestTime, Value: &metricsv1.NumberDataPoint_AsInt{AsInt: 8}, Attributes: []*commonv1.KeyValue{otlpTestStringAttribute("path", "/ok")}},
			}}},
		}}}},
	}}}
	encoded, err := proto.Marshal(request)
	require.NoError(t, err)
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	_, err = writer.Write(encoded)
	require.NoError(t, err)
	require.NoError(t, writer.Close())

	httpRequest := httptest.NewRequest(http.MethodPost, "/v1/metrics?db=d", &compressed)
	httpRequest.Header.Set("Content-Type", otlpMetricsContentType)
	httpRequest.Header.Set("Content-Encoding", "gzip")
	response, err := rig.app.Test(httpRequest, -1)
	require.NoError(t, err)
	defer response.Body.Close()
	responseBody, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode, string(responseBody))
	require.Equal(t, otlpMetricsContentType, response.Header.Get("Content-Type"))
	var partial collectormetricsv1.ExportMetricsServiceResponse
	require.NoError(t, proto.Unmarshal(responseBody, &partial))
	require.EqualValues(t, 1, partial.GetPartialSuccess().GetRejectedDataPoints())
	require.Contains(t, partial.GetPartialSuccess().GetErrorMessage(), "Some data points")

	rows, types := rig.stored(t)
	require.Equal(t, map[string]int64{"http_requests": 1}, rows)
	require.Equal(t, "utf8", types["http_requests"]["path"])
}

func TestOTLPMetricsHTTPAcceptsJSON(t *testing.T) {
	rig := newLPWriteRig(t, nil)
	encoded, err := protojson.Marshal(otlpMetricsAllTypesRequest(otlpMetricsTestTime))
	require.NoError(t, err)
	req := httptest.NewRequest(http.MethodPost, "/v1/metrics?db=d", bytes.NewReader(encoded))
	req.Header.Set("Content-Type", "application/json")
	resp, err := rig.app.Test(req, -1)
	require.NoError(t, err)
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, resp.StatusCode, string(body))
	require.Equal(t, otlpMetricsJSONContentType, resp.Header.Get("Content-Type"))
	var decoded collectormetricsv1.ExportMetricsServiceResponse
	require.NoError(t, protojson.Unmarshal(body, &decoded))
	require.Nil(t, decoded.PartialSuccess)

	rows, _ := rig.stored(t)
	require.Equal(t, map[string]int64{
		"cpu_usage": 1, "latency": 6, "request_count": 1, "request_total": 4, "temperature_offset": 1, "work_duration": 4,
	}, rows)
}

func TestOTLPMetricsRecordsRejectsAnIncompatiblePointOnly(t *testing.T) {
	request := &collectormetricsv1.ExportMetricsServiceRequest{ResourceMetrics: []*metricsv1.ResourceMetrics{{
		ScopeMetrics: []*metricsv1.ScopeMetrics{{Metrics: []*metricsv1.Metric{{
			Name: "requests.total",
			Data: &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: []*metricsv1.NumberDataPoint{
				{TimeUnixNano: otlpMetricsTestTime, Value: &metricsv1.NumberDataPoint_AsDouble{AsDouble: 1.5}, Attributes: []*commonv1.KeyValue{otlpTestStringAttribute("zone", "west")}},
				{TimeUnixNano: otlpMetricsTestTime, Value: &metricsv1.NumberDataPoint_AsDouble{AsDouble: 2.5}, Attributes: []*commonv1.KeyValue{otlpTestIntAttribute("zone", 4)}},
			}}},
		}}}},
	}}}
	batch, err := otlpMetricsRecords(request, "d", nil, nil, 1<<20)
	require.NoError(t, err)
	require.Equal(t, 1, batch.rows)
	require.Equal(t, 1, batch.rejected)
	require.Equal(t, []string{"west"}, batch.records["requests_total"].Data["zone"])
}

func TestOTLPMetricsRecordsBoundsExpandedColumnCells(t *testing.T) {
	points := make([]*metricsv1.NumberDataPoint, 2_100)
	for i := range points {
		points[i] = &metricsv1.NumberDataPoint{
			TimeUnixNano: otlpMetricsTestTime,
			Value:        &metricsv1.NumberDataPoint_AsInt{AsInt: int64(i)},
			Attributes:   []*commonv1.KeyValue{otlpTestStringAttribute(fmt.Sprintf("tag_%04d", i), "value")},
		}
	}
	request := &collectormetricsv1.ExportMetricsServiceRequest{ResourceMetrics: []*metricsv1.ResourceMetrics{{
		ScopeMetrics: []*metricsv1.ScopeMetrics{{Metrics: []*metricsv1.Metric{{
			Name: "requests.total", Data: &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: points}},
		}}}},
	}}}
	_, err := otlpMetricsRecords(request, "d", nil, nil, 1<<20)
	require.ErrorIs(t, err, errOTLPMetricsTooManyCells)
}

func BenchmarkOTLPMetricsMappingVsMessagePackDecode(b *testing.B) {
	request := otlpMetricsBenchmarkRequest(256)
	otlpBody, err := proto.Marshal(request)
	if err != nil {
		b.Fatal(err)
	}
	times := make([]int64, 256)
	values := make([]float64, 256)
	labels := make([]string, 256)
	for i := range times {
		times[i] = int64(otlpMetricsTestTime/1_000) + int64(i)
		values[i] = float64(i)
		labels[i] = "api"
	}
	msgpackBody, err := msgpack.Marshal(map[string]interface{}{
		"m": "requests_total",
		"columns": map[string]interface{}{
			"time": times, "value": values, "service.name": labels,
		},
	})
	if err != nil {
		b.Fatal(err)
	}
	decoder := ingest.NewMessagePackDecoder(zerolog.Nop())
	decoder.SetTypedDecodeEnabled(true)
	b.Run("OTLP protobuf decode and mapping", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			decoded := &collectormetricsv1.ExportMetricsServiceRequest{}
			if err := proto.Unmarshal(otlpBody, decoded); err != nil {
				b.Fatal(err)
			}
			if _, err := otlpMetricsRecords(decoded, "d", nil, nil, 100<<20); err != nil {
				b.Fatal(err)
			}
		}
	})
	b.Run("MessagePack typed column decode", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			if _, _, _, err := decoder.DecodeWithDrops(msgpackBody); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func otlpMetricsAllTypesRequest(timestamp uint64) *collectormetricsv1.ExportMetricsServiceRequest {
	resourceAttrs := []*commonv1.KeyValue{otlpTestStringAttribute("service.name", "resource")}
	scopeAttrs := []*commonv1.KeyValue{
		otlpTestStringAttribute("service.name", "scope"),
		otlpTestStringAttribute("scope.attr", "scope-value"),
	}
	pointAttrs := []*commonv1.KeyValue{otlpTestStringAttribute("service.name", "datapoint")}
	return &collectormetricsv1.ExportMetricsServiceRequest{ResourceMetrics: []*metricsv1.ResourceMetrics{{
		Resource: &resourcev1.Resource{Attributes: resourceAttrs},
		ScopeMetrics: []*metricsv1.ScopeMetrics{{Scope: &commonv1.InstrumentationScope{Attributes: scopeAttrs}, Metrics: []*metricsv1.Metric{
			{Name: "cpu.usage", Data: &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: []*metricsv1.NumberDataPoint{{TimeUnixNano: timestamp, Value: &metricsv1.NumberDataPoint_AsInt{AsInt: 4}, Attributes: pointAttrs}}}}},
			{Name: "request.count", Data: &metricsv1.Metric_Sum{Sum: &metricsv1.Sum{IsMonotonic: true, DataPoints: []*metricsv1.NumberDataPoint{{TimeUnixNano: timestamp, Value: &metricsv1.NumberDataPoint_AsDouble{AsDouble: 12.5}, Attributes: pointAttrs}}}}},
			{Name: "temperature.offset", Data: &metricsv1.Metric_Sum{Sum: &metricsv1.Sum{DataPoints: []*metricsv1.NumberDataPoint{{TimeUnixNano: timestamp, Value: &metricsv1.NumberDataPoint_AsInt{AsInt: -1}, Attributes: pointAttrs}}}}},
			{Name: "latency", Data: &metricsv1.Metric_Histogram{Histogram: &metricsv1.Histogram{DataPoints: []*metricsv1.HistogramDataPoint{{
				TimeUnixNano: timestamp, Count: 3, Sum: proto.Float64(4), Min: proto.Float64(0), Max: proto.Float64(3), BucketCounts: []uint64{1, 2}, ExplicitBounds: []float64{1}, Attributes: pointAttrs,
			}}}}},
			{Name: "work.duration", Data: &metricsv1.Metric_ExponentialHistogram{ExponentialHistogram: &metricsv1.ExponentialHistogram{DataPoints: []*metricsv1.ExponentialHistogramDataPoint{{
				TimeUnixNano: timestamp, Count: 3, Sum: proto.Float64(2.5), ZeroCount: 1, Positive: &metricsv1.ExponentialHistogramDataPoint_Buckets{Offset: 0, BucketCounts: []uint64{2}}, Attributes: pointAttrs,
			}}}}},
			{Name: "request.total", Data: &metricsv1.Metric_Summary{Summary: &metricsv1.Summary{DataPoints: []*metricsv1.SummaryDataPoint{{
				TimeUnixNano: timestamp, Count: 2, Sum: 4, QuantileValues: []*metricsv1.SummaryDataPoint_ValueAtQuantile{{Quantile: 0.5, Value: 1}, {Quantile: 0.9, Value: 3}}, Attributes: pointAttrs,
			}}}}},
		}}},
	}}}
}

func otlpMetricsBenchmarkRequest(count int) *collectormetricsv1.ExportMetricsServiceRequest {
	points := make([]*metricsv1.NumberDataPoint, count)
	for i := range points {
		points[i] = &metricsv1.NumberDataPoint{
			TimeUnixNano: otlpMetricsTestTime + uint64(i*1_000),
			Value:        &metricsv1.NumberDataPoint_AsDouble{AsDouble: float64(i)},
			Attributes:   []*commonv1.KeyValue{otlpTestStringAttribute("service.name", "api")},
		}
	}
	return &collectormetricsv1.ExportMetricsServiceRequest{ResourceMetrics: []*metricsv1.ResourceMetrics{{
		ScopeMetrics: []*metricsv1.ScopeMetrics{{Metrics: []*metricsv1.Metric{{
			Name: "requests.total", Data: &metricsv1.Metric_Gauge{Gauge: &metricsv1.Gauge{DataPoints: points}},
		}}}},
	}}}
}

func otlpTestStringAttribute(key, value string) *commonv1.KeyValue {
	return &commonv1.KeyValue{Key: key, Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_StringValue{StringValue: value}}}
}

func otlpTestIntAttribute(key string, value int64) *commonv1.KeyValue {
	return &commonv1.KeyValue{Key: key, Value: &commonv1.AnyValue{Value: &commonv1.AnyValue_IntValue{IntValue: value}}}
}
