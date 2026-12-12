# OpenTelemetry metrics

Arc accepts OTLP metrics over HTTP at `POST /v1/metrics`. The endpoint accepts
the OTLP protobuf (`application/x-protobuf`) and JSON (`application/json`)
encodings, with optional gzip compression. OTLP gRPC is not supported.

The database defaults to `default`. Select another database with `?db=...` or
the `x-arc-database` header; the header takes precedence. When authentication
is enabled, send a token with write permission for that database. In a
cluster, Arc routes the request to a writer node.

## OpenTelemetry Collector

The Collector's stock `otlphttp` exporter can send metrics directly to Arc:

```yaml
exporters:
  otlphttp/arc:
    metrics_endpoint: http://arc:8000/v1/metrics?db=otel
    compression: gzip
    headers:
      Authorization: "Bearer ${env:ARC_WRITE_TOKEN}"

service:
  pipelines:
    metrics:
      receivers: [otlp]
      exporters: [otlphttp/arc]
```

Set `ARC_WRITE_TOKEN` in the Collector environment. If Arc authentication is
disabled, remove the `Authorization` header. The exporter sends protobuf by
default; it can also send JSON.

## Tables and columns

Each metric name becomes a measurement. Characters other than ASCII letters,
digits and `_` are replaced with `_`, as in
[arc-opentelemetry-exporter](https://github.com/basekick-labs/arc-opentelemetry-exporter):
`system.cpu.time` is stored as `system_cpu_time`. Metric points use a float64
`value` column and a microsecond-resolution `time` column.

Resource, instrumentation-scope and data-point attributes become columns and
are marked as tags. Scalar strings, numbers, booleans and bytes keep their
types. More specific attributes replace a resource or scope attribute with
the same name. Missing attributes are null. Attribute names are checked
against Arc's existing table columns. Attributes named `time` or `value`,
names starting with `_`, and list or map values cannot be stored.

Gauge and sum points each produce one row. Histogram and exponential-histogram
points use the `histogram_field` column for `count`, `sum`, optional `min` and
`max`, and bucket rows. Bucket bounds are strings in `le`, with `+Inf` for the
last explicit histogram bucket. Summary points use `summary_field` for
`count`, `sum` and `quantile`, with the quantile in a `quantile` column. This
keeps the table layout used by arc-opentelemetry-exporter.

## Limits and partial success

The compressed and decoded request bodies are bounded by
`server.max_payload_size`, up to 100 MB. A request is also limited to 1
million data points, 1 million attributes, 1 million expanded rows and 4
million materialised column cells. Tag names and values repeated across the
expanded rows are limited by the same payload cap. With the WAL enabled,
Arc reserves the space the rows need before writing them.

Points Arc cannot store are reported in the OTLP
`partialSuccess.rejectedDataPoints` response field. The response remains HTTP
200, as required by OTLP; clients should inspect `partialSuccess` rather than
retry the whole request. A malformed or oversized request receives an HTTP
error and writes no points.
