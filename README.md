# Arc

**The open-source time-series lakehouse.**

[![Ingestion](https://img.shields.io/badge/ingestion-38M%2B%20rec%2Fs-brightgreen)](https://github.com/basekick-labs/arc)
[![Query](https://img.shields.io/badge/query-25.3M%20rows%2Fs-blue)](https://github.com/basekick-labs/arc)
[![Go](https://img.shields.io/badge/go-1.26+-00ADD8?logo=go)](https://go.dev)
[![License](https://img.shields.io/badge/license-AGPL--3.0-blue)](LICENSE)

[![Docs](https://img.shields.io/badge/docs-basekick.net-blue?logo=gitbook)](https://docs.basekick.net/arc)
[![Website](https://img.shields.io/badge/website-basekick.net-orange?logo=firefox)](https://basekick.net)
[![Discord](https://img.shields.io/badge/discord-join-7289da?logo=discord)](https://discord.gg/nxnWfUxsdm)
[![GitHub](https://img.shields.io/github/stars/basekick-labs/arc?style=social)](https://github.com/basekick-labs/arc)

[![Grump found nothing to complain about](https://grump.run/badge.svg)](https://grump.run/?utm_source=github&utm_medium=readme&utm_campaign=basekick-arc)

**Keep every telemetry reading. Query the whole history.**

Hot data fast for live dashboards. Cold history cheap in your own bucket. One SQL across both. Telegraf and InfluxDB Line Protocol in, Parquet out, published as Apache Iceberg tables your Snowflake, Databricks and Athena already read.

Arc is a SQL-native time-series database built so you never have to downsample or delete history to afford it: 38M+ records/sec ingestion, standard Parquet on infrastructure you own, one Go binary. AGPL-3.0.

> **Prefer a UI?** [**Arc Launchpad**](https://github.com/Basekick-Labs/launchpad) is a self-hosted web console for the Arc instances you run — SQL console, schema explorer, logs, monitoring, and management for tokens, retention, alerts, continuous queries, and MQTT ingestion. Deploy it alongside Arc with Docker Compose. [Docs](https://docs.basekick.net/launchpad).
>
> **Prefer a terminal?** [**arcli**](https://github.com/Basekick-Labs/arcli) is the Arc command line — named connections, SQL queries with table, JSON, CSV or Arrow output, line-protocol and MessagePack writes, bulk imports, and admin for tokens, retention, continuous queries, backups and compaction. `brew install basekick-labs/tap/arcli`, or deb, rpm, Arch and Docker. [Docs](https://docs.basekick.net/arcli).

---

## Keeping telemetry is harder than collecting it

Machines, services, vehicles, and devices produce data continuously. Most stacks downsample it after 30 days and delete it after 90. The rest goes to a second system nobody wanted to build.

- **History disappears.** Retention limits force you to pick between cost and detail. The reading you need for the failure analysis is the one you deleted.
- **Two systems for one dataset.** A time-series database for recent data, a lake for history, a pipeline between them, two copies to pay for and keep in sync.
- **Your data is stuck.** Proprietary formats and query languages mean every analyst and every warehouse needs an export job first.
- **Migration friction.** Existing agents, dashboards, and Line Protocol writers make changing databases risky.

Arc is built for teams that want to keep the data, query the whole history, and start with a small deployment. It combines high-throughput ingestion, automatic Parquet storage and compaction, analytical SQL, Iceberg tables, retention policies, and continuous queries in one binary.

**Built for aerospace telemetry. Useful anywhere machines never stop producing data.**

---

## Hot for dashboards. Cold in your bucket. Read by your warehouse.

One copy of the data, three ways to use it:

- **Hot.** Recent data, flushed to Parquet within seconds (optionally behind a write-ahead log). Grafana, alerts and live SQL read it directly.
- **Cold.** Compacted Parquet in your object storage (S3, GCS, Azure Blob, or any S3-compatible store), at object storage prices. Keep it for years, at full resolution. The same SQL reaches hot and cold.
- **Your engines.** The same files, published as Apache Iceberg tables and registered in AWS Glue or Arc's own Iceberg REST catalog. Snowflake, Databricks, Athena, Redshift, BigQuery, Trino, Spark and DuckDB read them where they sit.

No Kafka, no Flink, no compaction cron, no export job. Automated hot/cold tiering (moving older files from local disk to a cheaper store on a schedule) is an Arc Enterprise feature; see [Read your data with other engines](#read-your-data-with-other-engines-iceberg) for the Iceberg side.

---

## What Arc is (and isn't)

Arc is the open-source time-series lakehouse: a complete time-series database with an ingestion pipeline, Parquet storage engine, compaction system, SQL query layer, Iceberg export, retention policy manager, continuous query scheduler, and telemetry integrations, all in one binary. It uses DuckDB as its query engine, while Arc adds the pieces needed to run a durable ingestion and analytics service: high-throughput writes with automatic Parquet flushing, background compaction, scheduled compute, data lifecycle management, authentication, backup and restore, and enterprise clustering.

Arc is **not a wrapper**. You don't bring your own ingestion, compaction, or retention policies. Arc provides the full stack.

### Why teams evaluate Arc

- **Keep full-resolution history** instead of choosing between retention and cost.
- **Use standard SQL** with window functions, CTEs, joins, and analytical aggregations.
- **Own the files**: Arc stores data as open Apache Parquet on local disk, S3, Google Cloud Storage, Azure Blob, or any S3-compatible store (SeaweedFS, R2, MinIO, ...).
- **Feed your warehouse without a pipeline**: the same Parquet files are published as Apache Iceberg tables, so Snowflake, Databricks, Athena and other engines read them in place.
- **Start small**: run one binary on a laptop, edge box, or server before adding enterprise clustering.
- **Migrate gradually**: use InfluxDB Line Protocol and Telegraf-compatible ingestion to dual-write and validate before cutover.

### When Arc may not be the right choice

- If your workload is primarily transactional relational data and already fits comfortably in PostgreSQL, start by evaluating TimescaleDB.
- If you need a mature metrics-only replacement for Prometheus and depend on PromQL, evaluate VictoriaMetrics.
- If your organization cannot approve AGPL-3.0 software, use Arc Enterprise's commercial license or choose an Apache-licensed alternative.
- If you need the largest established community and the lowest adoption risk, Arc is newer than TimescaleDB, VictoriaMetrics, and QuestDB.

```sql
-- Telemetry: hourly sensor summary across a full history
SELECT
  device_id,
  DATE_TRUNC('hour', timestamp) AS hour,
  AVG(value) AS average_value,
  MIN(value) AS minimum_value,
  MAX(value) AS maximum_value
FROM telemetry.sensor_readings
WHERE timestamp > NOW() - INTERVAL '30 days'
GROUP BY device_id, hour
ORDER BY hour DESC;

-- Telemetry: correlate readings with device metadata
SELECT
  d.site,
  r.device_id,
  AVG(r.value) AS average_value
FROM telemetry.sensor_readings AS r
JOIN telemetry.devices AS d ON d.device_id = r.device_id
WHERE r.timestamp > NOW() - INTERVAL '24 hours'
GROUP BY d.site, r.device_id;
```

**Standard SQL. Window functions, CTEs, joins, aggregations. No proprietary query language.**

## Start with the workload you already have

Arc accepts **InfluxDB Line Protocol** directly, so existing Telegraf inputs can write to Arc without changing the collection layer. A low-risk migration usually looks like this:

1. Point a small slice of ingestion at Arc, or dual-write to both systems.
2. Compare the data and query results over an overlapping time window.
3. Move one dashboard or workload at a time.
4. Decommission the old database only after a full retention cycle has passed.

See the [InfluxDB migration guide](https://basekick.net/migrate/influxdb), or compare Arc with [TimescaleDB](https://basekick.net/compare/timescaledb), [InfluxDB](https://basekick.net/compare/influxdb), [ClickHouse](https://basekick.net/compare/clickhouse), and [Elasticsearch](https://basekick.net/compare/elasticsearch).

---

## Read your data with other engines (Iceberg)

Arc publishes each measurement as an Apache Iceberg table over the Parquet files it already wrote. Nothing is copied: the Iceberg metadata describes Arc's own files, and Arc keeps it current as data arrives, compacts and expires.

```toml
[iceberg]
enabled = true
rest_catalog_enabled = true   # read-only Iceberg REST catalog at /iceberg (Snowflake, Trino, Spark, PyIceberg, DuckDB)

[iceberg.glue]                # S3 only: register every table in AWS Glue
enabled = true                # (Athena, Redshift, EMR, Snowflake, Databricks through Glue federation)
```

- Each Arc database is a namespace (a Glue database), each measurement a table, and new rows reach the table about a minute after they're written.
- Arc maintains the tables it writes: it merges small files, expires old snapshots and removes unreferenced metadata. Engines only read.
- The Iceberg export has run on local storage since 26.09.1. The REST catalog and AWS Glue registration ship in 27.01.1.

Walkthroughs: [Databricks through AWS Glue](https://basekick.net/blog/databricks-zero-copy-iceberg-glue) · [Power BI through OneLake](https://basekick.net/blog/power-bi-zero-copy-iceberg-onelake) · [Spark](https://basekick.net/blog/arc-apache-iceberg-export), and every engine as its guide is published on [basekick.net/integrations](https://basekick.net/integrations). Full reference: [Apache Iceberg guide](https://docs.basekick.net/arc/integrations/apache-iceberg/) and [basekick.net/iceberg](https://basekick.net/iceberg).

---

## **Live Demo**
See Arc in action: [https://basekick.net/demos](https://basekick.net/demos)

---

## Performance

Benchmarked on Apple MacBook Pro M3 Max (14 cores, 36GB RAM, 1TB NVMe).
Test config: 12 concurrent workers, 1000-record batches, columnar data.

### Ingestion (October 2026)

| Protocol | Throughput | p50 Latency | p99 Latency |
|----------|------------|-------------|-------------|
| MessagePack Columnar | **38.1M rec/s** | 0.26ms | 1.19ms |
| MessagePack + Zstd | 30.3M rec/s | 0.35ms | 1.23ms |
| MessagePack + GZIP | 26.4M rec/s | 0.39ms | 1.36ms |
| Line Protocol | 9.3M rec/s | 1.07ms | 3.38Ms |

All rows measured over a 60-second sustained run. The MessagePack Columnar row is
**2,288,281,000 records ingested in 60 seconds** — and that's not rows streamed into
a memory buffer: every record was received over HTTP, decoded, time-sorted, and
durably written to disk as queryable Parquet, at 0.26ms median latency, on a laptop.

These numbers ship in **27.01.1**. Since 26.09.1 (34.0M, 24.9M, 24.6M and 4.7M
rec/s): line-protocol writes parse straight into typed columns (#1299), and
flushes copy each column once less on the way to Parquet.

26.09.1 stopped dictionary-encoding Parquet at ingest (compaction re-encodes
files anyway) and made the msgpack columnar path decode payloads directly into
typed column arrays, eliminating per-value allocations — see the 26.09.1
release notes.

### Compaction

Automatic background compaction merges small Parquet files into optimized larger files:

| Metric | Before | After | Reduction |
|--------|--------|-------|-----------|
| Files | 43 | 1 | 97.7% |
| Size | 372 MB | 36 MB | **90.4%** |

Benefits:
- **10x storage reduction** via better compression and encoding
- **Faster queries** - scan 1 file vs 43 files
- **Lower cloud costs** - less storage, fewer API calls

### Query (October 2026)

Arc speaks three wire formats from the same query engine. **Arrow IPC** is the throughput leader for analytical clients (Grafana, pyarrow, polars) that can take an Arrow dependency — zero-copy from the engine's internal columnar buffers. **MessagePack** (columnar, stable as of 26.09.1) is the choice for clients that don't speak Arrow but want smaller bytes and faster decode than JSON — same envelope shape as JSON, native binary types for timestamps and binary columns. **JSON** stays the default for ergonomic compatibility.

An optional Arrow Flight SQL listener exposes the same read-only query path over gRPC for ADBC and other Flight SQL clients. See the [Flight SQL guide](docs/operations/flight-sql.md) for setup and authentication.

Benchmark: Arc 27.01.1 (main at b4d98a31, October 2026), M3 Max, `query_suite` from arc-benchmarks, 5 iterations per query, latency is p50 in milliseconds. One session, one dataset: a 532.6M-row `cpu` measurement (60 s of `sustained_bench` msgpack ingest spread over 24 hours, hourly-compacted: 25 hour partitions, 100 files), so the three columns are apples-to-apples.

| Query | JSON (ms) | MessagePack (ms) | Arrow IPC (ms) | msgpack vs JSON | Arrow vs JSON |
|-------|----------:|-----------------:|---------------:|----------------:|--------------:|
| COUNT(*) — 532.6M rows | 52.9 | 52.1 | 52.5 | 1.02x | 1.01x |
| SELECT LIMIT 10K | 12.3 | 12.5 | 11.9 | 0.99x | 1.04x |
| SELECT LIMIT 100K | 18.9 | 17.4 | 14.9 | 1.09x | **1.27x** |
| SELECT LIMIT 500K | 43.9 | 38.9 | 27.5 | 1.13x | **1.60x** |
| SELECT LIMIT 1M | 71.6 | **65.4** | **39.6** | 1.09x | **1.81x** |
| Time Range (1h) LIMIT 10K — no rows in window¹ | 2.6 | 2.7 | 3.1 | 0.96x | 0.84x |
| Time Range (7d) LIMIT 10K | 13.6 | 13.5 | 12.9 | 1.01x | 1.05x |
| Time Bucket (1h, 7d) | 605 | 606 | 612 | 1.00x | 0.99x |
| Date Trunc (day, 30d) | 605 | 609 | 608 | 0.99x | 1.00x |
| GROUP BY host | 502 | 501 | 500 | 1.00x | 1.00x |
| GROUP BY host + hour | 835 | 836 | 836 | 1.00x | 1.00x |

**Best throughput on LIMIT 1M (1M-row payload, single connection):**
- Arrow IPC: **25.3M rows/sec** (39.6ms)
- MessagePack: **15.3M rows/sec** (65.4ms)
- JSON: **14.0M rows/sec** (71.6ms)

¹ The newest data is two hours old, so the window is empty. Arc 27.01.1 answers it from the newest partition alone (it filters to zero rows) instead of reading the whole measurement, as before (49 ms); measured on main at 2eecb2d1.

**Notes on the table:** the wire-format differences show on response-heavy queries (≥100k rows) where encoding dominates the per-request wall time. For aggregations (Time Bucket, Date Trunc, GROUP BY) the response is a few rows and DuckDB execution is nearly all of the wall time; all three formats converge. Arrow IPC copies the engine's column buffers. Since 27.01.1 every format streams straight to the socket, and JSON and MessagePack are encoded on several cores (JSON by batch, MessagePack by column run, handed to encoder goroutines and written in order); MessagePack's typed columnar encoder keeps it ahead of JSON on large results.

The MessagePack endpoint is **stable** as of 26.09.1: its response shape and type vocabulary are a published contract pinned by a golden test, so clients can bind to them. It's the best general-purpose format for a client not using Arrow directly — columnar, typed, and it accepts SHOW statements, which the Arrow endpoint doesn't. See the 26.09.1 release notes for the wire-format contract.

---

## Single binary. Zero dependencies.

Arc deploys as one self-contained executable: DuckDB and its dependencies are linked in, and on Linux it needs only the system C library (glibc 2.34 or newer) and `libgcc_s`, which every distro ships. No JVM, no Python environment, no PostgreSQL cluster to manage, no ZooKeeper ensemble to babysit. Run it on a laptop, a factory edge box, an on-premises server, or a Kubernetes cluster. Same binary, same config surface.

- **Air-gap ready**: No external services required at runtime. No license server, no cloud dependency.
- **Edge to cloud**: Deploy at the tactical edge, in a sovereign cloud, or on-premises.
- **Minimal footprint**: One process. Memory usage proportional to active workload, not fleet size.

---

## Quick Start

```bash
# Build
make build

# Run
./arc

# Verify
curl http://localhost:8000/health
```

---

## Installation

### Docker

```bash
# Docker Hub
docker run -d \
  -p 8000:8000 \
  -v arc-data:/app/data \
  basekicklabs/arc:latest

# or GitHub Container Registry
docker run -d \
  -p 8000:8000 \
  -v arc-data:/app/data \
  ghcr.io/basekick-labs/arc:latest
```

Multi-arch images (`linux/amd64` + `linux/arm64`) are published to both registries on every release.

### macOS (Homebrew)

```bash
brew install basekick-labs/tap/arc
```

Apple Silicon. DuckDB is statically linked, so there are no runtime dependencies. (Use `brew install --formula arc` if you tap first, to disambiguate from the `arc` browser cask.)

Linux packages run on glibc 2.34 or newer: Ubuntu 22.04+, Debian 12+, RHEL/Rocky/Alma 9+, Amazon Linux 2023, Fedora 35+. Ubuntu 20.04 and RHEL 8 are not supported.

### Debian/Ubuntu

```bash
wget https://github.com/basekick-labs/arc/releases/download/v26.09.4/arc_26.09.4_amd64.deb
sudo dpkg -i arc_26.09.4_amd64.deb
sudo systemctl enable arc && sudo systemctl start arc
```

### RHEL/Fedora

The RPMs are signed with the Basekick Labs package key from 26.09.4, fingerprint `3E39 9CF8 F5D2 EF9A A9A5 36EF 7629 7AF0 8CBA B6FE` (check it with `gpg --show-keys RPM-GPG-KEY-basekick`). Earlier RPMs are unsigned, and `dnf` installs them with a warning. Fedora 45 and later refuse an unsigned package with plain `rpm -i`.

```bash
sudo rpm --import https://raw.githubusercontent.com/Basekick-Labs/arc/main/deploy/packaging/RPM-GPG-KEY-basekick
wget https://github.com/basekick-labs/arc/releases/download/v26.09.4/arc-26.09.4-1.x86_64.rpm
sudo dnf install -y ./arc-26.09.4-1.x86_64.rpm
sudo systemctl enable arc && sudo systemctl start arc
```

### Arch Linux

Works on Arch Linux and Arch-based distros such as Omarchy (x86_64 and aarch64).

```bash
wget https://github.com/basekick-labs/arc/releases/download/v26.09.4/arc-26.09.4-1-x86_64.pkg.tar.zst
sudo pacman -U arc-26.09.4-1-x86_64.pkg.tar.zst
sudo systemctl enable arc && sudo systemctl start arc
```

### Kubernetes (Helm)

```bash
helm install arc https://github.com/basekick-labs/arc/releases/download/v26.09.4/arc-26.09.4.tgz
```

### Build from Source

```bash
# Prerequisites: Go 1.26+

# Clone and build
git clone https://github.com/basekick-labs/arc.git
cd arc
make build

# Or build directly with Go (the duckdb_arrow tag is required)
go build -tags=duckdb_arrow ./cmd/arc

# Run
./arc
```

### FIPS 140-3 Build

For US defense/federal and other regulated environments, Arc ships an optional
**`arc-fips`** build: the same source at the same version, compiled against the
CMVP-certified Go Cryptographic Module and run in FIPS-only mode. Pick the
`-fips` artifact instead of the standard one.

```bash
# Binary — download arc-fips-linux-amd64 (or -arm64) from the release
# Container — same repos, -fips tag suffix:
docker run -d -p 8000:8000 -v arc-data:/app/data ghcr.io/basekick-labs/arc:VERSION-fips
# or basekicklabs/arc:VERSION-fips

# Build from source:
make build-fips      # -> arc-fips (GOFIPS140=v1.0.0, -tags=duckdb_arrow,fips)
```

The FIPS build reports the same version as the standard build and logs
`"fips_mode":true` at startup. **Cutover note:** existing bcrypt-hashed API
tokens must be rotated when moving to the FIPS build (it stores new tokens with
PBKDF2 and fails bcrypt verification closed). The Go Cryptographic Module is
CMVP-certified; Arc itself is not a CMVP-listed module. See the
[FIPS 140-3 mode guide](https://docs.basekick.net/arc/configuration/fips/).

---

## Ecosystem & Integrations

| Tool | Description | Link |
|------|-------------|------|
| **Arc Launchpad** | Self-hosted web UI: SQL console, schema explorer, logs, monitoring, and management for tokens, retention, alerts, continuous queries, MQTT ingestion, and teams | [GitHub](https://github.com/Basekick-Labs/launchpad) · [Docs](https://docs.basekick.net/launchpad) |
| **arcli** | Command-line client: connection profiles, SQL queries (table, JSON, CSV, Arrow), writes and bulk imports, and admin for tokens, retention, continuous queries, backups, compaction and logs. Homebrew, deb/rpm/Arch, Docker | [GitHub](https://github.com/Basekick-Labs/arcli) · [Docs](https://docs.basekick.net/arcli) |
| **VS Code Extension** | Browse databases, run queries, visualize results | [Marketplace](https://marketplace.visualstudio.com/items?itemName=basekick-labs.arc-db-manager) |
| **Grafana Data Source** | Native Grafana plugin for dashboards and alerting | [GitHub](https://github.com/Basekick-Labs/grafana-arc-datasource) |
| **Telegraf Output Plugin** | Ship data from 300+ Telegraf inputs directly to Arc | [Docs](https://docs.influxdata.com/telegraf/v1/output-plugins/arc/) |
| **Python SDK** | Query and ingest from Python applications | [PyPI](https://pypi.org/project/arc-tsdb-client/) |
| **Superset Dialect (JSON)** | Apache Superset connector using JSON transport | [GitHub](https://github.com/Basekick-Labs/arc-superset-dialect) |
| **Superset Dialect (Arrow)** | Apache Superset connector using Arrow transport | [GitHub](https://github.com/Basekick-Labs/arc-superset-arrow) |
| **Iceberg engines** | Snowflake, Databricks, Athena, Redshift, BigQuery, Trino, Spark, DuckDB and Power BI read Arc's tables in place, through AWS Glue or Arc's REST catalog | [Guide](https://docs.basekick.net/arc/integrations/apache-iceberg/) · [All integrations](https://basekick.net/integrations) |

---

## Features

### Core Capabilities
- **Columnar storage**: Parquet format with full analytical SQL engine
- **Iceberg tables**: every measurement published as an Apache Iceberg table over the same files, with Arc-managed compaction and snapshot expiry; read-only REST catalog and AWS Glue registration (27.01.1)
- **Workloads**: Industrial IoT, manufacturing, energy, fleet telemetry, aerospace, observability, and event analytics

- **Ingestion**: MessagePack columnar (fastest), [Prometheus Remote Write 1.0](docs/integrations/prometheus-remote-write.md), [OpenTelemetry metrics](docs/integrations/opentelemetry-metrics.md), InfluxDB Line Protocol, MQTT, TLE (satellite telemetry)
- **Query**: Full analytical SQL; JSON, columnar MessagePack, and Apache Arrow IPC responses
- **Compaction**: Tiered (hourly/daily) automatic Parquet file merging —
  10x storage reduction; see [hourly compaction tuning](docs/operations/compaction.md)
- **Data Lifecycle**: Retention policies, continuous queries, tiered hot/cold storage (Arc Enterprise)
- **Durability**: Optional write-ahead log (WAL), backup and restore; [WAL recovery monitoring](docs/operations/wal-recovery.md)
- **Storage**: Local filesystem, S3 and S3-compatible object stores (SeaweedFS, R2, MinIO, ...), Google Cloud Storage, Azure Blob
- **Auth**: Token-based authentication with in-memory caching
- **Data Management**: GDPR-compliant delete operations
- **Observability**: Prometheus metrics, structured logging, graceful shutdown
- **Reliability**: Circuit breakers, retry with exponential backoff
- **Supply chain**: SBOM (SPDX + CycloneDX), Trivy scans, cosign-signed releases, SLSA L3 provenance
- **FIPS 140-3**: Optional `arc-fips` build against the CMVP-certified Go Cryptographic Module — see [Installation](#fips-140-3-build)
- **Edge Sync** (new in 26.09.1): Spoke-to-hub data transport for disconnected operations, over the network or via signed air-gap bundles. Network spokes retain the manual trigger; a valid paid license also schedules sync. Configure `edge_sync.spoke.sync_interval` (default `5m`) and `edge_sync.spoke.sync_retry_interval` (default `30s`) to set the success and retry cadence.

---

## Configuration

Arc uses TOML configuration with environment variable overrides.

```toml
[server]
host = "0.0.0.0"
port = 8000

[storage]
backend = "local"        # local, s3, azure, gcs
local_path = "./data/arc"

[ingest]
max_buffer_age_ms = 5000   # flush a buffer at most this old
max_buffer_size = 50000

[auth]
enabled = true
```

Environment variables use `ARC_` prefix:

```bash
export ARC_SERVER_PORT=8000
export ARC_STORAGE_BACKEND=s3
export ARC_AUTH_ENABLED=true
```

See [arc.toml](./arc.toml) for complete configuration reference.

---

## Project Structure

```
arc/
├── cmd/arc/              # Application entry point
├── internal/
│   ├── api/              # HTTP handlers (Fiber) — query, write, import, TLE, admin
│   ├── audit/            # Audit logging for API operations
│   ├── auth/             # Token authentication and RBAC
│   ├── backup/           # Backup and restore (data, metadata, config)
│   ├── circuitbreaker/   # Resilience patterns (retry, backoff)
│   ├── cluster/          # Raft consensus, node roles, peer file replication, standby stream
│   ├── compaction/       # Tiered hourly/daily Parquet file merging
│   ├── config/           # TOML configuration with env var overrides
│   ├── database/         # Query engine and connection management
│   ├── governance/       # Per-token query quotas and rate limiting
│   ├── ingest/           # MessagePack, Line Protocol, TLE, Arrow writer
│   ├── license/          # License validation and feature gating
│   ├── logger/           # Structured logging (zerolog)
│   ├── metrics/          # Prometheus metrics
│   ├── mqtt/             # MQTT subscriber — topic-to-measurement ingestion
│   ├── pruning/          # Query-time partition pruning
│   ├── queryregistry/    # Active/completed query tracking
│   ├── scheduler/        # Continuous queries and retention policies
│   ├── shutdown/         # Graceful shutdown coordinator
│   ├── sql/              # SQL parsing utilities
│   ├── storage/          # Local, S3, Azure backends
│   ├── telemetry/        # Usage telemetry
│   ├── tiering/          # Hot/cold storage lifecycle management
│   └── wal/              # Write-ahead log
├── pkg/models/           # Shared data structures (Record, ColumnarRecord)
├── benchmarks/           # Performance benchmarking suites
├── deploy/               # Docker Compose and Kubernetes configs
├── helm/                 # Helm charts
├── scripts/              # Utility scripts (analysis, backfill, debugging)
├── arc.toml              # Configuration file
├── Makefile              # Build commands
└── go.mod
```

---

## Development

```bash
make deps           # Install dependencies
make build          # Build binary
make run            # Run without building
make test           # Run tests
make test-coverage  # Run tests with coverage
make bench          # Run benchmarks
make lint           # Run linter
make fmt            # Format code
make clean          # Clean build artifacts
```

---

## License

Arc is licensed under the **GNU Affero General Public License v3.0 (AGPL-3.0)**.

- Free to use, modify, and distribute
- If you modify Arc and run it as a service, you must share your changes under AGPL-3.0

For commercial licensing, contact: **enterprise@basekick.net**

---

## Contributors

Want to join this list? See [CONTRIBUTING.md](CONTRIBUTING.md) and the [`good first issue`](https://github.com/Basekick-Labs/arc/issues?q=is%3Aissue+is%3Aopen+label%3A%22good+first+issue%22) queue.

Thanks to everyone who has contributed code to Arc:

- [@schotime](https://github.com/schotime) (Adam Schroder) — Data-time partitioning, compaction API triggers, UTC fixes, bare-JOIN SQL rewriting fix
- [@khalid244](https://github.com/khalid244) — S3 partition pruning improvements, multi-line SQL query support
- [@SAY-5](https://github.com/SAY-5) (Sai Asish Y) — MQTT nil-guard hardening (handlers + manager) with regression coverage
- [@mvanhorn](https://github.com/mvanhorn) (Matt Van Horn) — backup/restore concurrency fix: atomic admission guard so competing operations get 409 instead of silently queuing
- [@bferanmi806-sketch](https://github.com/bferanmi806-sketch) (Enoch) — Iceberg reliability series (#663–#667): version hints published only after metadata copies land, reconcile-interval validation at config load, unreadable-database skip during reconciliation, SQLite WAL/SHM 0600 hardening, empty-measurement negative caching; compaction job-history retention fix (#679); periodic file replication reconciliation with readiness-safe self-healing (#697)
- [@Thundercloud12](https://github.com/Thundercloud12) (Keerthan Poojary) — Azure not-found error detection via errors.As, covering joined multi-errors (#670); PREPARE/EXECUTE blocked by the read-SQL validator as defense-in-depth (#767); MQTT restart TOCTOU fix with nil-placeholder slot reservation and 409 on concurrent restart (#766); subscriber install made a compare-and-swap on that reservation so a delete or shutdown racing a start can no longer leak a live subscriber, tested through an in-process MQTT broker (#788); RBAC checks every case-distinct table reference a query names (#832)
- [@atirna](https://github.com/atirna) (Atirna) — live SQLite backup/restore safety: VACUUM INTO snapshots for backups, rename-swap restores with stale sidecar removal, restart-required signaling (#678, #689); WAL chunking for oversized wide-row payloads with offset-based zero-copy splitting (#696); Helm startup probe protecting long WAL replay from liveness crash loops (#700)
- [@mah1104ahm](https://github.com/mah1104ahm) (M Ahmed) — bounded local storage directory cache (#674), tier-cache expiry pruning (#675), MQTT shutdown unsubscribe awaits with persisted subscription status (#673), pre-26.06.1 token upgrade runbook (#672)
- [@copacabanaservice01](https://github.com/copacabanaservice01) — calendar-day S3 range path generation across DST transitions (#690)
- [@be-student](https://github.com/be-student) — extracted the Arrow IPC stream loop into a testable helper with leak-checked regression coverage for disconnects, cancellation, and decimal-cast cleanup (#706)
- [@MrBeldum](https://github.com/MrBeldum) (Daniel) — configured query timeout applied to the measurement endpoint, with request-scoped cancellation and 504 handling on both query paths (#701)
- [@pujitha24](https://github.com/pujitha24) (Pujitha Paladugu) — tiered query routing pushed into SQL instead of filtering file metadata in Go (#707), replicate-sync handshake now authenticating the binary-framing capability flag (#715), file puller no longer treats a crash-stranded full-size `.part` as a present file (#965), `ListStaged` reports only partials its own `DeleteStaged` accepts so abandoned-partial reclaim stops warning on legacy illegal keys (#906)
- [@lecodev-26](https://github.com/lecodev-26) — numeric MessagePack host coercion logged at debug level, with an allocation-free log path verified under parallel ingest (#769); line-protocol WAL entries carry their database envelope, so replicated rows land in the database they were written to instead of `default` (#1055); the tiering files endpoint rejects a negative `limit` instead of panicking on a negative slice bound (#1051)
- [@drakeo338](https://github.com/drakeo338) — proposed the source-side WAL envelope for line-protocol entries that #1055 shipped (#889)
- [@efegokdemir](https://github.com/efegokdemir) (Efe) — one shared DuckDB string-literal quoting helper across the query, delete, retention and parallel-executor paths, replacing four drifting copies (#780); retention now reports data files its listings hide, with one inventory pass per policy and no abort on an invalid measurement name (#775); edge-sync spoke IDs with a colon rejected at registration, closing the one gap between the key contract and the cluster manifest validator (#776); tiering metadata store: redundant mutex removed and tier-cache fills ordered against invalidation by a generation counter (#777); the last two copies of the DuckDB string-literal escape routed through the shared helper, dropping compaction's backslash doubling (#782); backup tells a temp-file write failure apart from an unreadable source through the classifier shared with restore (#784); edge-sync hub bounds incoming paths by the key they actually become and answers 400 instead of a retryable 503 (#783); Iceberg export refuses to publish a table whose Parquet data files are hidden from the storage listing, naming the files (#785); compaction cleans exactly the job-owned temp directory instead of sweeping by partition prefix (#786); manifest register, delete and batch applies honour the caller's deadline through the leader-forwarding round trip (#787), per-peer WAL replication lag gauges (#908), backups skip a source key whose destination would overrun the storage key limit instead of failing (#903); a full flush queue no longer discards an acknowledged batch — records stay buffered until a worker is free, with a sampled warning and `arc_ingest_flush_deferred_total` reporting what used to be a silent drop (#966); continuous-query create and update apply Arc's database-name rule, and update reports an omitted database separately from an invalid one (#995); compaction's de-duplication row count read from the Parquet file metadata that actually carries it, so the dedup-ratio log fires for the first time (#1019); a panic in the experimental arcx Arrow IPC stream writer now marks the response incomplete with an invalid-IPC marker and an `Arc-Stream-Truncated` trailer, instead of ending at a batch boundary that clients read as complete (#904); experimental arcx Arrow IPC queries are registered before the engine is chosen, so they carry an `X-Arc-Query-ID`, appear in active-query tracking and history, propagate registry cancellation, and dispose of their entry on success, failure, timeout or a recovered panic rather than staying listed as running (#911); WAL recovery replays only entries whose batch had not yet reached Parquet, through a per-entry tracked identity and a checkpoint written after the flush is confirmed — closing the permanent duplicate-row bug for tagless measurements, where compaction can never dedup (#948); same-name token-create conflicts no longer counted or logged as rejected entries at every restart (#973); a delete-API rewrite after a writer failover names the rewriting node as the file's origin (#984); a Raft manifest batch is applied under one lock so readers never see a half-applied compaction (#910); a snapshot restore announces the files it dropped so a rejoined node removes the replicas the cluster deleted while it was away (#983); a replica refreshes a file whose manifest content changes while it is being pulled, with the FSM signalling content changes separately from registrations and a verified copy kept until the successor lands (#907); delete API WHERE validation scans a string-literal-masked clause, so values containing SQL words or punctuation can be deleted again (#937, landed via #1079); the measurement endpoint's where pre-filter matches keywords as whole words on a literal-masked clause, so values and identifiers containing SQL words are accepted again (#988); reclaiming the Iceberg manifest metadata that expired snapshots leave behind — implemented independently in #923, three weeks ahead of the fix that shipped for the same issue (#835); the enterprise crash smokes verify acknowledged records survive WAL replay, rejecting an idle kill target or a crash that never triggered (#1004); each compaction subprocess capped at the lower of the licence core count and the cores Arc may actually use, after the automatic thread default is resolved (#1043); the automatic compaction thread count divided by max(2, compaction.max_concurrent) instead of always halving, so raising concurrency no longer gives every subprocess half the cores - and by dropping the quota test the first draft used, the fix reaches cpuset-limited containers, where NumCPU already shrinks and a quota comparison sees nothing (#1041); local-backend compaction reads each Parquet input from its existing path instead of first copying it into the compaction temp directory, cutting sampled peak temp-directory usage from 1.88 MB to 0.36 MB on a 42-file partition, with the streaming path kept for S3 and Azure and the concurrent-input-deletion behaviour defined and tested (#990)
- [@alexeymoskalev-devops](https://github.com/alexeymoskalev-devops) — compaction candidates preview lists each measurement once and hands the listing to every tier, after finding and documenting why the scheduled cycle must not share listings across tiers (#789)
- [@TayfurYldz](https://github.com/TayfurYldz) — DECIMAL query results stay JSON numbers on the JSON output path: aggregates such as SUM and AVG over integer columns are cast to int64 or double before encoding instead of being stringified (#831)
- [@jallegri](https://github.com/jallegri) — hourly-compaction minimum-files rationale corrected to the actual ingest flush triggers (#838)
- [@0utsights](https://github.com/0utsights) (John Surles) — audit middleware copies every Fiber request-backed string and the handler detail map before the background writer serialises the event, with a buffer-reuse regression covering each field (#871)

And a thank-you to community members whose bug reports drove fixes:

- [@bjarneksat](https://github.com/bjarneksat) — reported the line-protocol null-field handling bug fixed in 26.03.1
- [@rexpository](https://github.com/rexpository) — reported the edge-sync spoke-ID namespace collision fixed in 26.09.2 (#737), and ongoing security research across the cluster, auth and edge-sync boundaries
