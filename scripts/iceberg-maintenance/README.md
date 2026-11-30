# iceberg-maintenance

Feeds the same rows to three Iceberg tables for a day and records what each table looks like to an outside engine:

| Table | Writer | Commits |
|---|---|---|
| A | Arc, defaults plus `iceberg.ingest_export_interval=12` | every 12 s |
| B | A naive streaming writer: PyIceberg `add_files` (fast append) of the Parquet files Arc flushed, server-side copied into its own prefix. No compaction, snapshot expiry, manifest merge or metadata cleanup; every PyIceberg property left at its default. | every 12 s, one thread per table |
| C | Arc, defaults plus `iceberg.ingest_export_interval=180` | every 180 s |

Results from the first run (24 h on AWS, 2026-11-27/28): [basekick.net/blog/iceberg-maintenance-24-hours](https://basekick.net/blog/iceberg-maintenance-24-hours).

## What it records

`observer.py` reads only what an outside engine can read: S3 objects and, for B, its catalog pointer. Each stream goes to its own JSONL file under `OUT`:

- `versions.jsonl`: every table version of every table as it is published. That covers snapshot count, live data files, records, manifests and metadata.json size. Arc tables are followed through `version-hint.text`. A commit the hint never named (a reconcile pass that commits twice) is read from Iceberg's own `NNNNN-<uuid>.metadata.json` and marked `unpublished`.
- `storage.jsonl`: objects and bytes under each table's metadata and data prefixes, every 5 min.
- `orphans.jsonl`: data files on storage the current snapshot does not name, named files missing from storage, and, for Arc tables, metadata no retained metadata.json reaches, including the count past Arc's 1 h sweep grace. Every 15 min.
- `queries.jsonl`: at :20 past every hour, cold DuckDB queries on the cpu table, one fresh process per query, three repetitions per table:
  - `q_hour`: a per-host aggregate over the last complete hour;
  - `q_old`: the same aggregate over an hour Arc has compacted by then;
  - `q_full`: `count(*), sum()` over the whole table.
- `reader.jsonl`: a count over the most recent hour every 30 s, one thread per table.
- `metrics.jsonl`: Arc's `arc_iceberg_*` and `arc_compaction*` series every minute.

`loader.py` sends Telegraf-shaped line protocol at a fixed rate: `HOSTS` hosts, each sending cpu (one row per core), mem and disk once a second. The default of 150 hosts is 1,050 rows/s. Every second's rows go to both Arcs in one request each.

## Run it

You need an Arc binary built with `-tags=duckdb_arrow`, Python 3.12 with `requirements.txt`, and a bucket. On EC2 an instance role is enough. For SeaweedFS or another S3-compatible store, set `S3_ENDPOINT` and the keys.

```bash
pip install -r scripts/iceberg-maintenance/requirements.txt
ARC_BIN=./arc OUT=$HOME/run BUCKET=my-bucket S3_REGION=us-east-1 ARC_SHA=$(git rev-parse --short HEAD) \
  scripts/iceberg-maintenance/run.sh start
# ... a day later
OUT=$HOME/run BUCKET=my-bucket scripts/iceberg-maintenance/run.sh stop
python scripts/iceberg-maintenance/report.py $HOME/run   # hourly.csv, hourly-<table>.csv, Markdown summary
python scripts/iceberg-maintenance/chart.py  $HOME/run   # chart-*.png
```

`run.sh` starts each Arc in its own directory under `OUT`, passing only the settings it lists, with telemetry off. `NO_C=1` skips table C.

Each table has its own prefix in the bucket: `a12/` (A), `naive/` (B) and `c180/` (C). Keep them apart. An Arc whose storage root contains another table's files treats them as databases of its own and exports them too. The first run (2026-11-27) had A rooted at the bucket, so A also exported C's and B's files on its timed passes. That was extra work for A, and it is why A's `arc_iceberg_export_lag_seconds` showed bursts of 150 s observations every 5 minutes (#1979). A's own tables, and the numbers the post reports for them, were not affected.

Smoke runs only: `TIME_OFFSET_S=-7200` stamps rows two hours in the past. Arc still won't compact an hour until its newest file is an hour old, by wall clock, so this alone does not bring the first compaction forward.

## Reading the numbers

- 12 s is not Arc's default (60 s). The run sets it to match B's commit rate.
- On an Arc table, snapshot expiry, version pruning and the orphan sweep run on the reconcile pass (`iceberg.reconcile_interval`, 300 s), not on each 12 s append. Snapshots climb between passes, and a pass that removes a file expires every older snapshot.
- Hourly compaction waits until an hour's newest file is an hour old, so about two hours of small ingest files are live at any time. The daily tier needs 24 h and does not run within a one-day run.
- The reader reads only the most recent hour, which compaction never touches. It does not exercise the window in which a query planned on the snapshot before a compaction can hit a deleted file.
- The query timings come from the same machine that runs both Arcs and the baseline. A query round after `stop`, with nothing else running, is the clean comparison.
