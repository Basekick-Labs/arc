"""Fixed-rate, Telegraf-shaped load into Arc over line protocol.

HOSTS hosts each emit, once a second: cpu (CPUS rows, one per core, 9 float
fields), mem (1 row, 7 fields) and disk (DISKS rows, 6 fields). With the
defaults (150 hosts, 4 cores, 2 disks) that is 1,050 rows/s.

Every second's rows go in one request to each Arc arm (the same body). Counts of rows sent and accepted, per
measurement, are appended to OUT/loader.jsonl once a minute: the row totals
the Iceberg tables are checked against.
"""

import os
import random
import sys
import time
import urllib.request

from common import ARC_ARMS, ARC_DB, ARC_TOKEN, TIME_OFFSET_S, append_jsonl

HOSTS = int(os.environ.get("HOSTS", "150"))
CPUS = int(os.environ.get("CPUS", "4"))
DISKS = int(os.environ.get("DISKS", "2"))
DURATION = float(os.environ.get("DURATION", "0"))  # seconds; 0 = until killed


def lines(ts_ns, rnd):
    out = []
    for h in range(HOSTS):
        host = f"host-{h:03d}"
        for c in range(CPUS):
            u, s = rnd.uniform(0, 60), rnd.uniform(0, 20)
            out.append(
                f"cpu,host={host},cpu=cpu{c} usage_user={u:.3f},usage_system={s:.3f},"
                f"usage_idle={100 - u - s:.3f},usage_iowait={rnd.uniform(0, 5):.3f},"
                f"usage_irq={rnd.uniform(0, 1):.3f},usage_softirq={rnd.uniform(0, 1):.3f},"
                f"usage_steal={rnd.uniform(0, 0.5):.3f},usage_guest=0,usage_nice={rnd.uniform(0, 2):.3f} {ts_ns}"
            )
        used = rnd.randint(2_000_000_000, 14_000_000_000)
        out.append(
            f"mem,host={host} total=17179869184i,available={17179869184 - used}i,used={used}i,"
            f"free={17179869184 - used - 500_000_000}i,cached=400000000i,buffered=100000000i,"
            f"used_percent={used / 17179869184 * 100:.3f} {ts_ns}"
        )
        for d in range(DISKS):
            dused = rnd.randint(10_000_000_000, 400_000_000_000)
            out.append(
                f"disk,host={host},path=/data{d},device=nvme{d}n1 total=500000000000i,"
                f"free={500_000_000_000 - dused}i,used={dused}i,used_percent={dused / 5e9:.3f},"
                f"inodes_free={rnd.randint(1_000_000, 30_000_000)}i,inodes_used={rnd.randint(10_000, 900_000)}i {ts_ns}"
            )
    return out


def main():
    rnd = random.Random(1)
    per_tick = {"cpu": HOSTS * CPUS, "mem": HOSTS, "disk": HOSTS * DISKS}
    sent = {m: 0 for m in per_tick}
    accepted = {arm: {m: 0 for m in per_tick} for arm in ARC_ARMS}
    errors = {arm: 0 for arm in ARC_ARMS}
    start = time.time()
    next_tick = float(int(start) + 1)
    last_report = start
    append_jsonl("loader.jsonl", {"event": "start", "rows_per_s": sum(per_tick.values()), "per_tick": per_tick})
    while True:
        now = time.time()
        if DURATION and now - start >= DURATION:
            break
        if now < next_tick:
            time.sleep(next_tick - now)
        ts_ns = int((next_tick + TIME_OFFSET_S) * 1e9)
        body = ("\n".join(lines(ts_ns, rnd)) + "\n").encode()
        for m, n in per_tick.items():
            sent[m] += n
        for arm, (url, _) in ARC_ARMS.items():
            req = urllib.request.Request(
                url + "/api/v1/write/line-protocol",
                data=body,
                method="POST",
                headers={"Authorization": "Bearer " + ARC_TOKEN, "x-arc-database": ARC_DB},
            )
            try:
                with urllib.request.urlopen(req, timeout=30) as r:
                    if r.status == 204:
                        for m, n in per_tick.items():
                            accepted[arm][m] += n
                    else:
                        errors[arm] += 1
            except Exception as e:  # noqa: BLE001 - counted and reported
                errors[arm] += 1
                print(f"write to {arm} failed: {e}", file=sys.stderr, flush=True)
        next_tick += 1.0
        # Fell behind by more than 5 s: skip ahead rather than burst.
        if time.time() - next_tick > 5:
            next_tick = float(int(time.time()) + 1)
        if time.time() - last_report >= 60:
            last_report = time.time()
            append_jsonl("loader.jsonl", {"sent": sent, "accepted": accepted, "errors": errors, "bytes_per_req": len(body)})
    append_jsonl("loader.jsonl", {"event": "stop", "sent": sent, "accepted": accepted, "errors": errors})


if __name__ == "__main__":
    main()
