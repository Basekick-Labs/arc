"""One cold query against one Iceberg table, from a fresh DuckDB process.

  python query.py <arm> <measurement> <metadata-uri> <hour-start-epoch> <old-hour-start-epoch> [query]

With [query] (q_hour, q_old or q_full) only that query runs. The observer runs
each query in its own process: a second query in the same process reads what
the first left in DuckDB's file cache, so only the first one is cold.

Prints one JSON line: extension/secret setup time, then each query's wall
time and result. Run as its own process so nothing is cached between runs.

  q_hour   the fixed 1-hour aggregate on cpu: per-host avg/max over the hour
           starting at <hour-start-epoch>
  q_old    the same aggregate over <old-hour-start-epoch>, an hour Arc has
           compacted by then (q_hour's hour is still uncompacted on A)
  q_full   count(*) and sum(usage_user) over the whole table: reads every live
           file (a bare count(*) is answered from snapshot metadata alone)
"""

import json
import sys
import time
from datetime import datetime, timezone

from common import duckdb_connect


def main():
    arm, m, uri, hour, old = sys.argv[1], sys.argv[2], sys.argv[3], int(sys.argv[4]), int(sys.argv[5])
    t0 = time.time()
    con = duckdb_connect()
    t1 = time.time()
    rec = {"arm": arm, "m": m, "uri": uri, "setup_s": round(t1 - t0, 3)}
    def agg(start):
        h0 = datetime.fromtimestamp(start, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        h1 = datetime.fromtimestamp(start + 3600, timezone.utc).strftime("%Y-%m-%d %H:%M:%S")
        return f"""SELECT host, avg(usage_user), max(usage_system), count(*)
                   FROM iceberg_scan('{uri}')
                   WHERE time >= TIMESTAMP '{h0}' AND time < TIMESTAMP '{h1}'
                   GROUP BY host"""

    queries = {
        "q_hour": agg(hour),
        "q_old": agg(old),
        "q_full": f"SELECT count(*), sum(usage_user) FROM iceberg_scan('{uri}')",
    }
    if len(sys.argv) > 6:
        queries = {sys.argv[6]: queries[sys.argv[6]]}
    rec["query"] = ",".join(queries)
    for name, sql in queries.items():
        s = time.time()
        try:
            rows = con.execute(sql).fetchall()
            rec[name + "_s"] = round(time.time() - s, 3)
            if name == "q_full":
                rec["q_full_rows"] = rows[0][0]
            else:
                rec[name + "_rows"] = len(rows)
                rec[name + "_records"] = sum(r[3] for r in rows)
        except Exception as e:  # noqa: BLE001 - recorded, not fatal
            rec[name + "_s"] = round(time.time() - s, 3)
            rec[name + "_error"] = str(e)[:500]
    print(json.dumps(rec), flush=True)


if __name__ == "__main__":
    main()
