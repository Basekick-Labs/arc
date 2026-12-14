# Arc OSS — Single Node, S3-Backed (bundled SeaweedFS)

One Arc container backed by a bundled SeaweedFS for S3-compatible storage. Still a single Arc node — just with object storage instead of a local disk. Swap SeaweedFS for AWS S3 / R2 / Tigris / Azure by removing the `seaweedfs` service and pointing at your own endpoint.

A one-shot `seaweedfs-init` service pre-creates the `arc-data` bucket. SeaweedFS would create it on the first write anyway, but read-only API calls issued before any data is written would hit `NoSuchBucket` and answer 500 until [#945](https://github.com/Basekick-Labs/arc/issues/945) lands.

## Architecture

```
┌──────────────┐      ┌──────────────┐
│     Arc      │─────▶│  SeaweedFS   │
│  (port 8000) │      │  (port 8333) │
└──────────────┘      └──────────────┘
```

## Usage

```bash
# Optional: override the SeaweedFS S3 credentials + pre-set the admin token
export SEAWEEDFS_ACCESS_KEY=arcstore
export SEAWEEDFS_SECRET_KEY=$(openssl rand -hex 32)
export ARC_AUTH_BOOTSTRAP_TOKEN=$(openssl rand -hex 32)

docker compose up -d

# Write data
curl -X POST "http://localhost:8000/write?db=mydb" \
  -H "Authorization: Bearer $ARC_AUTH_BOOTSTRAP_TOKEN" \
  -d 'cpu,host=server01 usage=42.5'

# Query
curl -X POST http://localhost:8000/api/v1/query \
  -H "Authorization: Bearer $ARC_AUTH_BOOTSTRAP_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"sql": "SELECT * FROM mydb.cpu"}'

# SeaweedFS master UI — cluster/volume status
open http://localhost:9333

# Browse the bucket contents with any S3 client (credentials default to
# arcadmin/arcadmin123 unless you exported the overrides above):
AWS_ACCESS_KEY_ID=${SEAWEEDFS_ACCESS_KEY:-arcadmin} \
AWS_SECRET_ACCESS_KEY=${SEAWEEDFS_SECRET_KEY:-arcadmin123} \
  aws --endpoint-url http://localhost:8333 s3 ls s3://arc-data/ --recursive
```

## Pointing at external S3 / R2 / Tigris / Azure

1. Remove the `seaweedfs` service and the `depends_on.seaweedfs` block
2. Replace the `ARC_STORAGE_S3_*` values with your credentials and endpoint:

```yaml
      ARC_STORAGE_S3_ENDPOINT: "https://s3.us-east-1.amazonaws.com"
      ARC_STORAGE_S3_PATH_STYLE: "false"
      ARC_STORAGE_S3_USE_SSL: "true"
      ARC_STORAGE_S3_ACCESS_KEY: "${AWS_ACCESS_KEY_ID}"
      ARC_STORAGE_S3_SECRET_KEY: "${AWS_SECRET_ACCESS_KEY}"
```

Keep `ARC_STORAGE_S3_PATH_STYLE: "false"` for AWS. The image's built-in `arc.toml` turns path-style addressing on (what SeaweedFS and MinIO need), so leaving the variable out keeps it on, and against AWS every read then fails with `403 AccessDenied`.

An endpoint written with `https://` or `http://` is used with that scheme, for writes and queries; `ARC_STORAGE_S3_USE_SSL` only applies to an endpoint written without one (`host:port`).

## When to use this example

- Testing the S3 code path locally before going to production
- Single-host deployments where you want object-storage durability (snapshots, bucket versioning) instead of a local volume
- Stepping stone to Enterprise clustered deployments, which share a single bucket across nodes (see [`../enterprise-shared/`](../enterprise-shared/))

For a local-disk variant see [`../oss-local/`](../oss-local/); for a Traefik-fronted OSS setup see [`../oss-traefik/`](../oss-traefik/).
