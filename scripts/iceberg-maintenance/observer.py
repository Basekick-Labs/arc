"""Watches both tables for the whole run. Independent of Arc and of the
baseline writer: it reads only what an outside engine can read (S3 objects
and, for B, the catalog's metadata pointer).

Threads, each writing its own JSONL under OUT:

  versions.jsonl  every table version of every arm (A, B, C), as it is published: snapshot
                  count, live data files, records, manifest count and bytes,
                  metadata.json size. A and C are followed through version-hint.text and
                  every v<N> in between is read, so a version published and
                  replaced between two polls is still recorded.
  storage.jsonl   every LIST_EVERY s: objects and bytes under each table's
                  metadata and data prefixes, by kind.
  orphans.jsonl   every ORPHAN_EVERY s: metadata files no retained metadata.json
                  reaches (A), data files on storage the current snapshot does not
                  name (older than 10 min), and named files missing from storage.
  queries.jsonl   at :20 past every hour (and 3 min after start): cold query.py runs
                  on the cpu table, REPEAT per arm, arm order alternating.
  reader.jsonl    every READER_EVERY s, one thread per arm: a count and sum over the
                  last hour on cpu, recording errors (the missing-file window).
  metrics.jsonl   every 60 s: Arc's arc_iceberg_* and arc_compaction* series.
"""

import io
import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
import traceback
from collections import OrderedDict
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import fastavro

from common import (TIME_OFFSET_S, ARC_ARMS, ARC_DB, ARC_TOKEN, ARC_URL, BASE_CATALOG, BUCKET, MEASUREMENTS, OUT, append_jsonl,
                    arc_data_prefix, arc_table_prefix, base_data_prefix, base_table_prefix, duckdb_connect,
                    get_bytes, list_objects, s3, split_s3)

POLL = float(os.environ.get("POLL", "2"))
LIST_EVERY = float(os.environ.get("LIST_EVERY", "300"))
ORPHAN_EVERY = float(os.environ.get("ORPHAN_EVERY", "900"))
READER_EVERY = float(os.environ.get("READER_EVERY", "30"))
REPEAT = int(os.environ.get("REPEAT", "3"))
QUERY_EVERY = float(os.environ.get("QUERY_EVERY", "3600"))
# Arc's orphan sweep leaves an unreachable manifest alone for an hour
# (minOrphanGrace, internal/iceberg/exporter.go) and sweeps on the 300 s pass:
# only files unreachable for longer than both are ones the sweep has missed.
ORPHAN_GRACE_S = float(os.environ.get("ORPHAN_GRACE_S", str(3600 + 300 + 60)))

_cache_lock = threading.Lock()
# path -> list of manifest entries (immutable files). Bounded: B's lists grow by
# one entry per commit and are never merged, so an unbounded cache would hold
# O(commits^2) entries by the end of the run.
_manifest_list_cache = OrderedDict()
MANIFEST_LIST_CACHE_MAX = 64
_manifest_cache = {}  # path -> list of (status, file_path, records, bytes)


def log_err(where):
    append_jsonl("observer-errors.jsonl", {"where": where, "error": traceback.format_exc()[-1500:]})


def read_key(cli, uri):
    b, k = split_s3(uri)
    return cli.get_object(Bucket=b, Key=k)["Body"].read()


def manifest_list(cli, uri):
    with _cache_lock:
        if uri in _manifest_list_cache:
            _manifest_list_cache.move_to_end(uri)
            return _manifest_list_cache[uri]
    entries = []
    for r in fastavro.reader(io.BytesIO(read_key(cli, uri))):
        entries.append({"path": r["manifest_path"], "len": r["manifest_length"], "content": r.get("content", 0)})
    with _cache_lock:
        _manifest_list_cache[uri] = entries
        while len(_manifest_list_cache) > MANIFEST_LIST_CACHE_MAX:
            _manifest_list_cache.popitem(last=False)
    return entries


def manifest(cli, uri):
    with _cache_lock:
        if uri in _manifest_cache:
            return _manifest_cache[uri]
    out = []
    for r in fastavro.reader(io.BytesIO(read_key(cli, uri))):
        df = r["data_file"]
        out.append((r["status"], df["file_path"], df["record_count"], df["file_size_in_bytes"]))
    with _cache_lock:
        _manifest_cache[uri] = out
    return out


def describe(cli, arm, m, uri, raw):
    md = json.loads(raw)
    snaps = md.get("snapshots") or []
    cur = next((s for s in snaps if s["snapshot-id"] == md.get("current-snapshot-id")), None)
    rec = {
        "arm": arm, "m": m, "uri": uri, "metadata_bytes": len(raw), "snapshots": len(snaps),
        "metadata_log": len(md.get("metadata-log") or []), "last_updated_ms": md.get("last-updated-ms"),
    }
    if cur:
        s = cur.get("summary", {})
        rec.update({
            "seq": cur.get("sequence-number"), "operation": s.get("operation"),
            "data_files": int(s.get("total-data-files", 0)), "records": int(s.get("total-records", 0)),
            "files_bytes": int(s.get("total-files-size", 0)),
            "added_files": int(s.get("added-data-files", 0)), "deleted_files": int(s.get("deleted-data-files", 0)),
        })
        ml = manifest_list(cli, cur["manifest-list"])
        rec["manifests"] = len(ml)
        rec["data_manifests"] = sum(1 for e in ml if e["content"] == 0)
        rec["manifest_bytes"] = sum(e["len"] for e in ml)
        rec["manifest_list_bytes"] = None  # filled by storage listing; the list itself is small
    return rec


# ---------- versions ----------

def watch_versions():
    cli = s3()
    last_a = {(arm, m): 0 for arm in ARC_ARMS for m in MEASUREMENTS}
    last_b = {m: "" for m in MEASUREMENTS}
    # Resume after a restart: carry on from the last version already recorded,
    # so the versions published while the observer was down are back-filled.
    vp = os.path.join(OUT, "versions.jsonl")
    if os.path.exists(vp):
        with open(vp) as f:
            for ln in f:
                try:
                    v = json.loads(ln)
                except ValueError:
                    continue
                if v.get("arm") in ARC_ARMS and v.get("version"):
                    last_a[(v["arm"], v["m"])] = max(last_a[(v["arm"], v["m"])], v["version"])
                elif v.get("arm") == "B" and v.get("uri"):
                    last_b[v["m"]] = v["uri"]
    while True:
        for m in MEASUREMENTS:
            for arm in ARC_ARMS:
                try:
                    hint_key = arc_table_prefix(m, arm) + "metadata/version-hint.text"
                    try:
                        n = int(get_bytes(cli, hint_key).decode().strip())
                    except cli.exceptions.NoSuchKey:
                        n = 0
                    last = last_a[(arm, m)]
                    if n > last:
                        for v in range(last + 1 if last else n, n + 1):
                            key = f"{arc_table_prefix(m, arm)}metadata/v{v}.metadata.json"
                            try:
                                raw = get_bytes(cli, key)
                            except cli.exceptions.NoSuchKey:
                                # A commit the hint never named (a pass that commits twice
                                # publishes only the last): no v<N> copy, but iceberg-go's
                                # own NNNNN-<uuid>.metadata.json is there.
                                alt = [o["Key"] for o in list_objects(cli, f"{arc_table_prefix(m, arm)}metadata/{v:05d}-")]
                                if not alt:
                                    append_jsonl("versions.jsonl", {"arm": arm, "m": m, "version": v, "missing": True})
                                    continue
                                key = alt[0]
                                raw = get_bytes(cli, key)
                                rec = describe(cli, arm, m, f"s3://{BUCKET}/{key}", raw)
                                rec.update({"version": v, "unpublished": True})
                                append_jsonl("versions.jsonl", rec)
                                continue
                            rec = describe(cli, arm, m, f"s3://{BUCKET}/{key}", raw)
                            rec["version"] = v
                            append_jsonl("versions.jsonl", rec)
                        last_a[(arm, m)] = n
                except Exception:  # noqa: BLE001
                    log_err(f"versions {arm} {m}")
            try:
                if os.path.exists(BASE_CATALOG):
                    con = sqlite3.connect(f"file:{BASE_CATALOG}?mode=ro", uri=True, timeout=10)
                    row = con.execute(
                        "SELECT metadata_location FROM iceberg_tables WHERE table_namespace=? AND table_name=?",
                        (ARC_DB, m)).fetchone()
                    con.close()
                    if row and row[0] != last_b[m]:
                        raw = read_key(cli, row[0])
                        md = json.loads(raw)
                        # Versions committed between two polls: walk the metadata log.
                        if last_b[m]:
                            log = md.get("metadata-log") or []
                            paths = [e["metadata-file"] for e in log]
                            if last_b[m] in paths:
                                for p in paths[paths.index(last_b[m]) + 1:]:
                                    append_jsonl("versions.jsonl", describe(cli, "B", m, p, read_key(cli, p)))
                        append_jsonl("versions.jsonl", describe(cli, "B", m, row[0], raw))
                        last_b[m] = row[0]
            except Exception:  # noqa: BLE001
                log_err(f"versions B {m}")
        time.sleep(POLL)


# ---------- storage ----------

def kind(key):
    base = key.rsplit("/", 1)[-1]
    if base.endswith(".metadata.json"):
        return "metadata_json"
    if base.startswith("snap-") and base.endswith(".avro"):
        return "manifest_list"
    if base.endswith(".avro"):
        return "manifest"
    if base.endswith(".parquet"):
        return "parquet"
    return "other"


def tally(cli, prefix):
    out = {}
    for o in list_objects(cli, prefix):
        k = kind(o["Key"])
        c = out.setdefault(k, {"n": 0, "bytes": 0})
        c["n"] += 1
        c["bytes"] += o["Size"]
    return out


def watch_storage():
    cli = s3()
    while True:
        t = time.time()
        for m in MEASUREMENTS:
            try:
                rec = {"m": m, "B_meta": tally(cli, base_table_prefix(m)), "B_data": tally(cli, base_data_prefix(m))}
                for arm in ARC_ARMS:
                    rec[arm + "_meta"] = tally(cli, arc_table_prefix(m, arm))
                    rec[arm + "_data"] = tally(cli, arc_data_prefix(m, arm))
                rec["list_s"] = round(time.time() - t, 2)
                append_jsonl("storage.jsonl", rec)
            except Exception:  # noqa: BLE001
                log_err(f"storage {m}")
        time.sleep(max(1, LIST_EVERY - (time.time() - t)))


# ---------- orphans ----------

def current_metadata(cli, arm, m):
    if arm in ARC_ARMS:
        n = int(get_bytes(cli, arc_table_prefix(m, arm) + "metadata/version-hint.text").decode().strip())
        return f"s3://{BUCKET}/{arc_table_prefix(m, arm)}metadata/v{n}.metadata.json"
    con = sqlite3.connect(f"file:{BASE_CATALOG}?mode=ro", uri=True, timeout=10)
    row = con.execute("SELECT metadata_location FROM iceberg_tables WHERE table_namespace=? AND table_name=?",
                      (ARC_DB, m)).fetchone()
    con.close()
    return row[0]


def live_files(cli, md_uri, pool):
    md = json.loads(read_key(cli, md_uri))
    cur = next(s for s in md["snapshots"] if s["snapshot-id"] == md["current-snapshot-id"])
    paths = [e["path"] for e in manifest_list(cli, cur["manifest-list"]) if e["content"] == 0]
    files = set()
    for entries in pool.map(lambda p: manifest(cli, p), paths):
        for status, fp, _, _ in entries:
            if status != 2:
                files.add(split_s3(fp)[1])
    return files


def watch_orphans():
    cli = s3()
    pool = ThreadPoolExecutor(16)
    while True:
        t = time.time()
        for m in MEASUREMENTS:
            arms = [(a, arc_data_prefix(m, a), arc_table_prefix(m, a)) for a in ARC_ARMS]
            arms.append(("B", base_data_prefix(m), base_table_prefix(m)))
            for arm, data_prefix, table_prefix in arms:
                try:
                    md_uri = current_metadata(cli, arm, m)
                    # Data: list storage after reading the snapshot, so a file published in
                    # between counts as unreferenced (and young) rather than missing.
                    live = live_files(cli, md_uri, pool)
                    on_disk = {o["Key"]: o for o in list_objects(cli, data_prefix) if o["Key"].endswith(".parquet")}
                    cutoff = time.time() - 600
                    unref = [k for k, o in on_disk.items() if k not in live]
                    unref_old = [k for k in unref if on_disk[k]["LastModified"].timestamp() < cutoff]
                    missing = [k for k in live if k not in on_disk]
                    rec = {"arm": arm, "m": m, "metadata": md_uri, "live": len(live), "on_storage": len(on_disk),
                           "unreferenced": len(unref), "unreferenced_older_10m": len(unref_old),
                           "unreferenced_older_10m_sample": unref_old[:5], "missing": len(missing),
                           "missing_sample": missing[:5]}
                    if arm in ARC_ARMS:
                        # Metadata reachable from any metadata.json still on storage.
                        objs = list(list_objects(cli, table_prefix + "metadata/"))
                        reachable = set()
                        for o in objs:
                            if not o["Key"].endswith(".metadata.json"):
                                continue
                            try:
                                md = json.loads(get_bytes(cli, o["Key"]))
                            except cli.exceptions.NoSuchKey:
                                continue  # pruned by Arc between the listing and this read
                            reachable.add(o["Key"])
                            for s in md.get("snapshots") or []:
                                reachable.add(split_s3(s["manifest-list"])[1])
                                for e in manifest_list(cli, s["manifest-list"]):
                                    reachable.add(split_s3(e["path"])[1])
                        avro = [o for o in objs if o["Key"].endswith(".avro")]
                        unreach = [o["Key"] for o in avro if o["Key"] not in reachable]
                        unreach_old = [o["Key"] for o in avro if o["Key"] not in reachable
                                       and o["LastModified"].timestamp() < cutoff]
                        grace_cut = time.time() - ORPHAN_GRACE_S
                        unreach_grace = [o["Key"] for o in avro if o["Key"] not in reachable
                                         and o["LastModified"].timestamp() < grace_cut]
                        rec.update({"meta_avro": len(avro), "meta_unreachable": len(unreach),
                                    "meta_unreachable_older_10m": len(unreach_old),
                                    "meta_unreachable_past_grace": len(unreach_grace),
                                    "meta_unreachable_past_grace_sample": unreach_grace[:5],
                                    "meta_oldest_avro_age_s": round(time.time() - min(
                                        (o["LastModified"].timestamp() for o in avro), default=time.time()))})
                    rec["took_s"] = round(time.time() - t, 2)
                    append_jsonl("orphans.jsonl", rec)
                except Exception:  # noqa: BLE001
                    log_err(f"orphans {arm} {m}")
        # The baseline's manifest cache grows with the run; the A cache is small.
        time.sleep(max(1, ORPHAN_EVERY - (time.time() - t)))


# ---------- queries ----------

def run_queries(round_no):
    cli = s3()
    now_h = int((time.time() + TIME_OFFSET_S) // 3600 * 3600)
    hour = now_h - 3600  # the last complete hour: still uncompacted on A
    old_hour = now_h - 4 * 3600  # compacted on A by now (an hour compacts ~2 h after it ends)
    arms = ["A", "B"] + [a for a in ARC_ARMS if a != "A"]
    if round_no % 2:
        arms = arms[::-1]
    for i in range(REPEAT):
        for arm in (arms if i % 2 == 0 else arms[::-1]):
            for m in ("cpu",):
                for qname in ("q_hour", "q_old", "q_full"):
                    try:
                        # One process per query, so every query is cold.
                        uri = current_metadata(cli, arm, m)
                        p = subprocess.run([sys.executable, os.path.join(os.path.dirname(__file__), "query.py"),
                                            arm, m, uri, str(hour), str(old_hour), qname],
                                           capture_output=True, text=True, timeout=1800)
                        rec = json.loads(p.stdout.strip().splitlines()[-1]) if p.stdout.strip() else {
                            "arm": arm, "m": m, "query": qname, "error": p.stderr[-1000:]}
                        rec.update({"round": round_no, "rep": i, "hour": hour, "cold": True})
                        append_jsonl("queries.jsonl", rec)
                    except Exception:  # noqa: BLE001
                        log_err(f"query {arm} {m} {qname}")


def watch_queries():
    round_no = 0
    time.sleep(180)  # let every table publish its first version
    run_queries(round_no)
    while True:
        nxt = (time.time() // QUERY_EVERY + 1) * QUERY_EVERY + 1200  # :20 past, clear of compaction at :05
        time.sleep(max(1, nxt - time.time()))
        round_no += 1
        run_queries(round_no)


# ---------- reader ----------

def watch_reader(arm):
    """One thread per arm, so a slow arm never stretches another's sampling."""
    cli = s3()
    while True:
        t = time.time()
        rec = {"arm": arm}
        try:
            uri = current_metadata(cli, arm, "cpu")
        except Exception as e:  # noqa: BLE001 - no table yet: not a read error
            rec["resolve_error"] = str(e)[:200]
            append_jsonl("reader.jsonl", rec)
            time.sleep(READER_EVERY)
            continue
        try:
            con = duckdb_connect()
            s = time.time()
            rec["count"] = con.execute(
                f"SELECT count(*), sum(usage_user) FROM iceberg_scan('{uri}') WHERE time >= make_timestamp({int((time.time() + TIME_OFFSET_S - 3600) * 1e6)})").fetchone()[0]
            rec["s"] = round(time.time() - s, 3)
            con.close()
        except Exception as e:  # noqa: BLE001
            rec["error"] = str(e)[:500]
        rec["uri"] = uri
        append_jsonl("reader.jsonl", rec)
        time.sleep(max(1, READER_EVERY - (time.time() - t)))


# ---------- metrics ----------

def watch_metrics():
    while True:
        try:
            req = urllib.request.Request(ARC_URL + "/metrics", headers={"Authorization": "Bearer " + ARC_TOKEN})
            with urllib.request.urlopen(req, timeout=30) as r:
                body = r.read().decode()
            keep = [ln for ln in body.splitlines()
                    if ln.startswith(("arc_iceberg", "arc_compaction")) or ln.startswith(("process_resident", "go_memstats_heap_inuse"))]
            append_jsonl("metrics.jsonl", {"lines": keep})
        except Exception:  # noqa: BLE001
            log_err("metrics")
        time.sleep(60)


def main():
    if not OUT or not BUCKET:
        sys.exit("OUT and BUCKET are required")
    threads = [watch_versions, watch_storage, watch_orphans, watch_queries, watch_metrics]
    for fn in threads:
        threading.Thread(target=fn, name=fn.__name__, daemon=True).start()
    for arm in ["A", "B"] + [a for a in ARC_ARMS if a != "A"]:
        threading.Thread(target=watch_reader, args=(arm,), name="reader-" + arm, daemon=True).start()
    while True:
        time.sleep(3600)


if __name__ == "__main__":
    main()
