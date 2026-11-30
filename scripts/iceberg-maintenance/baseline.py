"""Table B: a naive streaming writer with no maintenance.

Every TICK seconds, for each measurement, it copies the ingest Parquet files
Arc has flushed since the last tick (server-side S3 copy, so the bytes are
identical) into its own prefix and registers them with one PyIceberg
fast-append commit (add_files). Same rows, same files, same day(time)
partitioning, same store as Arc's table.

What it never does: compact, expire snapshots, merge manifests, delete old
metadata files or sweep orphans. All PyIceberg table properties stay at their
defaults, which is what a writer gets unless someone adds a maintenance job.

One thread per table. Every commit is appended to OUT/baseline.jsonl with
its duration; a commit that runs past the next tick logs a "behind" event.
"""

import os
import sys
import time
from datetime import datetime, timedelta, timezone

import pyarrow.parquet as pq
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.transforms import DayTransform

from common import (TIME_OFFSET_S, ARC_DB, BASE_CATALOG, BASE_PREFIX, BUCKET, MEASUREMENTS, S3_ENDPOINT, S3_REGION,
                    append_jsonl, arc_data_prefix, base_data_prefix, list_objects, s3)

TICK = float(os.environ.get("BASE_TICK", "12"))


def catalog():
    props = {
        "uri": f"sqlite:///{BASE_CATALOG}",
        "warehouse": f"s3://{BUCKET}/{BASE_PREFIX}",
        "s3.region": S3_REGION,
    }
    if S3_ENDPOINT:
        props.update({
            "s3.endpoint": S3_ENDPOINT,
            "s3.access-key-id": os.environ.get("AWS_ACCESS_KEY_ID", "any"),
            "s3.secret-access-key": os.environ.get("AWS_SECRET_ACCESS_KEY", "any"),
            "s3.force-virtual-addressing": "false",
        })
    return SqlCatalog("naive", **props)


def is_ingest_file(key):
    return key.endswith(".parquet") and not key.endswith("_compacted.parquet") and not key.endswith("_daily.parquet")


def hour_prefixes(m):
    now = datetime.now(timezone.utc) + timedelta(seconds=TIME_OFFSET_S)
    for t in (now - timedelta(hours=1), now):
        yield f"{arc_data_prefix(m)}{t:%Y/%m/%d/%H}/"


def ensure_table(cat, m, sample_uri):
    ident = (ARC_DB, m)
    try:
        return cat.load_table(ident)
    except NoSuchTableError:
        pass
    cat.create_namespace_if_not_exists(ARC_DB)
    from pyarrow import fs as pafs

    if S3_ENDPOINT:
        s3fs = pafs.S3FileSystem(endpoint_override=S3_ENDPOINT, region=S3_REGION, scheme="http" if S3_ENDPOINT.startswith("http:") else "https",
                                 access_key=os.environ.get("AWS_ACCESS_KEY_ID", "any"),
                                 secret_key=os.environ.get("AWS_SECRET_ACCESS_KEY", "any"))
    else:
        s3fs = pafs.S3FileSystem(region=S3_REGION)
    schema = pq.read_schema(sample_uri.replace("s3://", ""), filesystem=s3fs)
    tbl = cat.create_table(ident, schema=schema)
    with tbl.update_spec() as u:
        u.add_field("time", DayTransform(), "time_day")
    return cat.load_table(ident)


def run_table(m):
    """One thread per table, so a slow commit on one table never delays another's."""
    cli = s3()
    cat = catalog()
    seen = set()
    # A restart picks up where it left off: what is already in B's data prefix was registered.
    for o in list_objects(cli, base_data_prefix(m)):
        seen.add(o["Key"][len(base_data_prefix(m)):])
    have_table = False
    next_tick = time.time()
    while True:
        now = time.time()
        if now < next_tick:
            time.sleep(next_tick - now)
        next_tick += TICK
        try:
            new = []
            for prefix in hour_prefixes(m):
                for o in list_objects(cli, prefix):
                    rel = o["Key"][len(arc_data_prefix(m)):]
                    if is_ingest_file(o["Key"]) and rel not in seen:
                        new.append((o["Key"], rel))
        except Exception as e:  # noqa: BLE001
            append_jsonl("baseline.jsonl", {"m": m, "error": "list: " + str(e)[:400]})
            continue
        if not new:
            continue
        t0 = time.time()
        uris = []
        try:
            for key, rel in new:
                dst = base_data_prefix(m) + rel
                cli.copy_object(Bucket=BUCKET, Key=dst, CopySource={"Bucket": BUCKET, "Key": key})
                uris.append(f"s3://{BUCKET}/{dst}")
            if not have_table:
                ensure_table(cat, m, uris[0])
                have_table = True
            t1 = time.time()
            tbl = cat.load_table((ARC_DB, m))
            tbl.add_files(uris, check_duplicate_files=False)
            t2 = time.time()
        except Exception as e:  # noqa: BLE001 - logged; the files are retried next tick
            # A copied-but-unregistered file would be retried as "new": drop the copies.
            for u in uris:
                try:
                    cli.delete_object(Bucket=BUCKET, Key=u.split(BUCKET + "/", 1)[1])
                except Exception:  # noqa: BLE001
                    pass
            append_jsonl("baseline.jsonl", {"m": m, "error": str(e)[:500]})
            print(f"baseline {m}: {e}", file=sys.stderr, flush=True)
            continue
        for _, rel in new:
            seen.add(rel)
        append_jsonl("baseline.jsonl", {"m": m, "files": len(new), "copy_s": round(t1 - t0, 3), "commit_s": round(t2 - t1, 3)})
        if time.time() > next_tick:
            # This commit ran past the next tick: say so, and do not catch up in a burst.
            append_jsonl("baseline.jsonl", {"m": m, "event": "behind", "by_s": round(time.time() - next_tick, 1)})
            next_tick = time.time()


def main():
    import threading

    ts = [threading.Thread(target=run_table, args=(m,), name="table-" + m, daemon=True) for m in MEASUREMENTS]
    for i, t in enumerate(ts):
        t.start()
        time.sleep(1 + i)  # stagger table creation in the shared SQLite catalog
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
