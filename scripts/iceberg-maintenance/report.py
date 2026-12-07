"""Summarise a run directory into hourly numbers per arm.

  python report.py <OUT>

Writes <OUT>/hourly.csv (one row per arm per hour, all measurements summed)
and <OUT>/hourly-<m>.csv per measurement, and prints a Markdown summary.

Per hour, from every recorded table version: commits in the hour, the
snapshot count at the end of the hour and its peak within the hour, live
data files and average file size, manifests (end and peak), metadata.json
size. From the storage listings: metadata objects and bytes on storage, data
bytes. From the queries: the median cold time per query. From the orphan
checks and the reader: the worst values seen in the hour.
"""

import csv
import json
import os
import statistics
import sys
from collections import defaultdict


def load(out, name):
    p = os.path.join(out, name)
    if not os.path.exists(p):
        return []
    with open(p) as f:
        return [json.loads(ln) for ln in f if ln.strip()]


def main():
    out = sys.argv[1]
    info = json.load(open(os.path.join(out, "run-info.json")))
    versions = [v for v in load(out, "versions.jsonl") if not v.get("missing") and "snapshots" in v]
    if not versions:
        sys.exit("no versions recorded")
    t0 = min(v["ts"] for v in versions)
    hour = lambda ts: int((ts - t0) // 3600)  # noqa: E731

    # Per arm, measurement, hour: list of versions in order.
    vh = defaultdict(list)
    for v in sorted(versions, key=lambda v: v["ts"]):
        vh[(v["arm"], v["m"], hour(v["ts"]))].append(v)
    arms = sorted({k[0] for k in vh})
    ms = sorted({k[1] for k in vh})
    hours = range(0, max(k[2] for k in vh) + 1)

    storage = defaultdict(list)
    for s in load(out, "storage.jsonl"):
        storage[(s["m"], hour(s["ts"]))].append(s)
    queries = defaultdict(list)
    for q in load(out, "queries.jsonl"):
        queries[(q["arm"], q["m"], hour(q["ts"]))].append(q)
    orphans = defaultdict(list)
    for o in load(out, "orphans.jsonl"):
        orphans[(o["arm"], o["m"], hour(o["ts"]))].append(o)
    reader = defaultdict(list)
    for r in load(out, "reader.jsonl"):
        reader[(r["arm"], hour(r["ts"]))].append(r)

    def row(arm, m, h):
        vs = vh.get((arm, m, h), [])
        last = vs[-1] if vs else None
        # Carry the last known version into an hour with no commits.
        if last is None:
            for hh in range(h - 1, -1, -1):
                if vh.get((arm, m, hh)):
                    last = vh[(arm, m, hh)][-1]
                    break
        r = {"arm": arm, "m": m, "hour": h, "commits": len(vs)}
        if last:
            r.update({
                "snapshots": last["snapshots"], "snapshots_peak": max([v["snapshots"] for v in vs] or [last["snapshots"]]),
                "data_files": last.get("data_files"),
                "avg_file_kb": round(last["files_bytes"] / last["data_files"] / 1024, 1) if last.get("data_files") else None,
                "records": last.get("records"),
                "manifests": last.get("manifests"), "manifests_peak": max([v.get("manifests", 0) for v in vs] or [last.get("manifests", 0)]),
                "metadata_json_kb": round(last["metadata_bytes"] / 1024, 1),
            })
        if len(vs) > 1:
            gaps = [(b["ts"] - a["ts"]) for a, b in zip(vs, vs[1:])]
            r["median_commit_interval_s"] = round(statistics.median(gaps), 1)
        ss = storage.get((m, h))
        if ss:
            s = ss[-1]
            meta = s.get(f"{arm}_meta", {})
            data = s.get(f"{arm}_data", {})
            r["meta_objects"] = sum(c["n"] for c in meta.values())
            r["meta_mb"] = round(sum(c["bytes"] for c in meta.values()) / 2**20, 2)
            r["metadata_json_objects"] = meta.get("metadata_json", {}).get("n", 0)
            r["manifest_objects"] = meta.get("manifest", {}).get("n", 0) + meta.get("manifest_list", {}).get("n", 0)
            r["data_objects"] = data.get("parquet", {}).get("n", 0)
            r["data_mb"] = round(data.get("parquet", {}).get("bytes", 0) / 2**20, 2)
            r["total_mb"] = round(r["meta_mb"] + r["data_mb"], 2)
        qs = queries.get((arm, m, h), [])
        for name in ("q_hour", "q_old", "q_full"):
            ts = [q[name + "_s"] for q in qs if name + "_s" in q and name + "_error" not in q]
            if ts:
                r[name + "_median_s"] = round(statistics.median(ts), 3)
            errs = sum(1 for q in qs if name + "_error" in q)
            if errs:
                r[name + "_errors"] = errs
        os_ = orphans.get((arm, m, h), [])
        if os_:
            r["unref_data_old_max"] = max(o["unreferenced_older_10m"] for o in os_)
            r["missing_data_max"] = max(o["missing"] for o in os_)
            if "meta_unreachable_older_10m" in os_[0]:
                r["unreachable_meta_old_max"] = max(o["meta_unreachable_older_10m"] for o in os_)
            if any("meta_unreachable_past_grace" in o for o in os_):
                r["unreachable_meta_past_grace_max"] = max(o.get("meta_unreachable_past_grace", 0) for o in os_)
        if m == "cpu":
            rs = reader.get((arm, h), [])
            r["reader_queries"] = len(rs)
            r["reader_errors"] = sum(1 for x in rs if "error" in x)
        return r

    rows = [row(a, m, h) for a in arms for m in ms for h in hours]
    fields = []
    for r in rows:
        for k in r:
            if k not in fields:
                fields.append(k)
    for m in ms:
        with open(os.path.join(out, f"hourly-{m}.csv"), "w", newline="") as f:
            w = csv.DictWriter(f, fieldnames=fields)
            w.writeheader()
            w.writerows([r for r in rows if r["m"] == m])

    # All measurements summed (counts and sizes); query times stay per cpu table.
    summed = []
    add = ["commits", "snapshots", "snapshots_peak", "data_files", "records", "manifests", "manifests_peak",
           "meta_objects", "meta_mb", "metadata_json_objects", "manifest_objects", "data_objects", "data_mb", "total_mb",
           "unref_data_old_max", "missing_data_max", "unreachable_meta_old_max", "unreachable_meta_past_grace_max"]
    for a in arms:
        for h in hours:
            rs = [r for r in rows if r["arm"] == a and r["hour"] == h]
            s = {"arm": a, "hour": h}
            for k in add:
                vals = [r[k] for r in rs if r.get(k) is not None]
                if vals:
                    s[k] = round(sum(vals), 2)
            cpu = next((r for r in rs if r["m"] == "cpu"), {})
            for k in ("q_hour_median_s", "q_old_median_s", "q_full_median_s", "reader_queries", "reader_errors", "median_commit_interval_s"):
                if k in cpu:
                    s["cpu_" + k] = cpu[k]
            summed.append(s)
    sf = []
    for r in summed:
        for k in r:
            if k not in sf:
                sf.append(k)
    with open(os.path.join(out, "hourly.csv"), "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=sf)
        w.writeheader()
        w.writerows(summed)

    loader = load(out, "loader.jsonl")
    last_l = next((x for x in reversed(loader) if "accepted" in x), None)
    print(f"# Run {info.get('started')}  ({len(hours)} h)\n")
    print(f"rows/s: {next((x['rows_per_s'] for x in loader if 'rows_per_s' in x), '?')}")
    if last_l:
        print(f"loader accepted: {json.dumps(last_l['accepted'])}  errors: {last_l['errors']}")
    cols = ["hour", "commits", "snapshots", "snapshots_peak", "data_files", "manifests", "manifests_peak",
            "meta_objects", "meta_mb", "data_mb", "cpu_q_hour_median_s", "cpu_q_old_median_s", "cpu_q_full_median_s", "cpu_reader_errors"]
    for a in arms:
        print(f"\n## Arm {a} (all tables)\n")
        print("| " + " | ".join(cols) + " |")
        print("|" + "---|" * len(cols))
        for r in summed:
            if r["arm"] == a:
                print("| " + " | ".join(str(r.get(c, "")) for c in cols) + " |")
    for a in arms:
        for m in ms:
            last = vh[max((k for k in vh if k[0] == a and k[1] == m), key=lambda k: k[2])][-1]
            print(f"final {a} {m}: records={last.get('records')} snapshots={last['snapshots']} files={last.get('data_files')} manifests={last.get('manifests')}")


if __name__ == "__main__":
    main()
