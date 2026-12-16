#!/usr/bin/env bash
# Run a nightly image (#2087) the way the Basekick platform does: /app/arc as
# uid 1000 with HOME=/home/arc, a read-only root, no network, every data path
# on a writable mount. It must start, load a seeded DuckDB extension without
# fetching it, accept a write and answer a query over it.
#
# usage: smoke.sh REF VERSION
set -euo pipefail

ref=$1 version=$2
v=/vol
cid=$(docker run -d --network none --read-only --user 1000:1000 -e HOME=/home/arc \
  --mount type=tmpfs,destination=$v,tmpfs-mode=1777 \
  --mount type=tmpfs,destination=/tmp,tmpfs-mode=1777 \
  -e ARC_TELEMETRY_ENABLED=false -e ARC_AUTH_ENABLED=false -e ARC_LOG_FORMAT=json \
  -e ARC_DATABASE_EXTENSIONS=spatial \
  -e ARC_STORAGE_BACKEND=local -e ARC_STORAGE_LOCAL_PATH=$v/arc \
  -e ARC_AUTH_DB_PATH=$v/arc.db -e ARC_RETENTION_DB_PATH=$v/arc.db \
  -e ARC_ICEBERG_CATALOG_DB_PATH=$v/arc.db -e ARC_CONTINUOUS_QUERY_DB_PATH=$v/arc.db \
  -e ARC_DATABASE_TEMP_DIRECTORY=$v/tmp -e ARC_COMPACTION_TEMP_DIRECTORY=$v/compaction \
  -e ARC_WAL_DIRECTORY=$v/wal -e ARC_TELEMETRY_DATA_DIR=$v -e ARC_BACKUP_LOCAL_PATH=$v/backups \
  --entrypoint /app/arc "$ref")
trap 'docker rm -fv "$cid" > /dev/null 2>&1 || true' EXIT

fail() {
  echo "::error::$ref: $1"
  docker logs "$cid" 2>&1 | grep -E '"level":"(error|fatal|panic)"' | head -20 || true
  exit 1
}
inside() { docker exec "$cid" "$@"; }

up=0
for _ in $(seq 1 60); do
  if inside curl -sf http://127.0.0.1:8000/health > /dev/null 2>&1; then up=1; break; fi
  [ "$(docker container inspect --format '{{.State.Running}}' "$cid")" = true ] || break
  sleep 1
done
[ "$up" = 1 ] || fail "did not answer /health within 60 s"

logs=$(docker logs "$cid" 2>&1)
grep -F '"message":"Starting Arc..."' <<<"$logs" | grep -qF "\"version\":\"$version\"" ||
  fail "does not report version $version"
grep -F '"message":"DuckDB extension loaded"' <<<"$logs" | grep -qF '"extension":"spatial"' ||
  fail "did not load the seeded spatial extension"

now=$(( $(date +%s) * 1000000000 ))
inside curl -sf -XPOST http://127.0.0.1:8000/api/v1/write/line-protocol --data-binary "cpu,host=a v=1 $now" ||
  fail "write refused"
flushed=0
for _ in $(seq 1 60); do
  if inside sh -c "find $v/arc/default/cpu -name '*.parquet' 2>/dev/null | grep -q ."; then flushed=1; break; fi
  sleep 1
done
[ "$flushed" = 1 ] || fail "the write was not flushed to Parquet within 60 s"

if ! out=$(inside curl -sf -XPOST http://127.0.0.1:8000/api/v1/query -H 'Content-Type: application/json' \
  -d '{"sql":"SELECT count(*) AS n FROM cpu"}'); then
  fail "query refused"
fi
n=$(jq -r '.data[0][0]' <<<"$out")
[ "$n" = 1 ] || fail "query returned '$n' rows, expected 1"

echo "$ref: started read-only with no network, loaded spatial, wrote and read back a row"
