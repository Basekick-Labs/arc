"""Shared settings for the Iceberg maintenance run.

Everything comes from the environment so the same scripts run against
SeaweedFS on a laptop and against S3 on EC2:

  BUCKET        bucket Arc and the baseline write to (required)
  S3_ENDPOINT   empty for AWS; http://127.0.0.1:8333 for SeaweedFS
  S3_REGION     default us-east-1
  ARC_URL       Arc A (12 s exports), default http://127.0.0.1:18800
  ARC_PREFIX_A  storage.s3_prefix of Arc A (default a12)
  ARC_URL_C     Arc C (3 min exports), default http://127.0.0.1:18801; empty = no arm C
  ARC_PREFIX_C  storage.s3_prefix of Arc C (default c180)

Every table lives under its own prefix (a12/, naive/, c180/). An Arc whose
storage root contained another table's prefix would take those files for
databases of its own and export them too.
  ARC_TOKEN     bearer token, the same on both Arcs
  ARC_DB        Arc database (default telemetry)
  MEASUREMENTS  comma-separated (default cpu,mem,disk)
  OUT           directory for every result file (required)
  BASE_PREFIX   key prefix of the baseline table (default naive)
"""

import json
import os
import time

BUCKET = os.environ.get("BUCKET", "")
S3_ENDPOINT = os.environ.get("S3_ENDPOINT", "")
S3_REGION = os.environ.get("S3_REGION", "us-east-1")
ARC_URL = os.environ.get("ARC_URL", "http://127.0.0.1:18800")
ARC_PREFIX_A = os.environ.get("ARC_PREFIX_A", "a12").strip("/")
ARC_URL_C = os.environ.get("ARC_URL_C", "http://127.0.0.1:18801")
ARC_PREFIX_C = os.environ.get("ARC_PREFIX_C", "c180").strip("/")
ARC_TOKEN = os.environ.get("ARC_TOKEN", "")
# The Arc arms: name -> (URL, key prefix of its storage root).
ARC_ARMS = {"A": (ARC_URL, ARC_PREFIX_A + "/" if ARC_PREFIX_A else "")}
if ARC_URL_C:
    ARC_ARMS["C"] = (ARC_URL_C, ARC_PREFIX_C + "/")
ARC_DB = os.environ.get("ARC_DB", "telemetry")
MEASUREMENTS = [m for m in os.environ.get("MEASUREMENTS", "cpu,mem,disk").split(",") if m]
OUT = os.environ.get("OUT", "")
BASE_PREFIX = os.environ.get("BASE_PREFIX", "naive")
# Smoke runs only: stamp rows this many seconds off now (negative = past), so an
# hour old enough for compaction exists within minutes. 0 for the real run.
TIME_OFFSET_S = float(os.environ.get("TIME_OFFSET_S", "0"))
BASE_CATALOG = os.path.join(OUT, "baseline-catalog.db") if OUT else ""


def s3():
    import boto3
    from botocore.config import Config

    kw = {"region_name": S3_REGION, "config": Config(retries={"max_attempts": 10, "mode": "adaptive"})}
    if S3_ENDPOINT:
        kw["endpoint_url"] = S3_ENDPOINT
        kw["aws_access_key_id"] = os.environ.get("AWS_ACCESS_KEY_ID", "any")
        kw["aws_secret_access_key"] = os.environ.get("AWS_SECRET_ACCESS_KEY", "any")
    return boto3.client("s3", **kw)


def arc_table_prefix(m, arm="A"):
    """Key prefix of an Arc arm's Iceberg table (warehouse layout, warehouse = storage root)."""
    return f"{ARC_ARMS[arm][1]}arc_{ARC_DB}.db/{m}/"


def arc_data_prefix(m, arm="A"):
    return f"{ARC_ARMS[arm][1]}{ARC_DB}/{m}/"


def base_table_prefix(m):
    # PyIceberg's SqlCatalog puts a table at <warehouse>/<namespace>/<table>.
    return f"{BASE_PREFIX}/{ARC_DB}/{m}/"


def base_data_prefix(m):
    return f"{BASE_PREFIX}/data/{m}/"


def split_s3(uri):
    # s3://bucket/key, s3a://, or a bare key
    for scheme in ("s3://", "s3a://"):
        if uri.startswith(scheme):
            b, _, k = uri[len(scheme):].partition("/")
            return b, k
    return BUCKET, uri


def get_bytes(client, key):
    return client.get_object(Bucket=BUCKET, Key=key)["Body"].read()


def list_objects(client, prefix):
    p = client.get_paginator("list_objects_v2")
    for page in p.paginate(Bucket=BUCKET, Prefix=prefix):
        for o in page.get("Contents", []):
            yield o


def append_jsonl(name, rec):
    rec.setdefault("ts", time.time())
    with open(os.path.join(OUT, name), "a") as f:
        f.write(json.dumps(rec, separators=(",", ":")) + "\n")


def duckdb_connect():
    import duckdb

    con = duckdb.connect()
    con.execute("INSTALL httpfs; LOAD httpfs; INSTALL iceberg; LOAD iceberg;")
    if S3_ENDPOINT:
        host = S3_ENDPOINT.split("://", 1)[1]
        con.execute(
            f"""CREATE SECRET s (TYPE s3, KEY_ID 'any', SECRET 'any', ENDPOINT '{host}',
                URL_STYLE 'path', USE_SSL {'true' if S3_ENDPOINT.startswith('https') else 'false'},
                REGION '{S3_REGION}')"""
        )
    else:
        con.execute(f"CREATE SECRET s (TYPE s3, PROVIDER credential_chain, REGION '{S3_REGION}')")
    return con
