#!/usr/bin/env bash
# Iceberg maintenance run: three tables fed the same rows.
#
#   A  Arc, defaults, Iceberg export every 12 s (iceberg.ingest_export_interval=12)
#   B  naive streaming writer: PyIceberg fast-append of A's ingest files every
#      12 s, no maintenance of any kind (baseline.py)
#   C  Arc, defaults, Iceberg export every 180 s, its own storage prefix
#
#   scripts/iceberg-maintenance/run.sh start | stop | status
#
# Environment (see common.py for the harness side):
#   ARC_BIN   Arc binary built with -tags=duckdb_arrow (required)
#   PY        python with requirements.txt installed (default python3)
#   OUT       results directory (required; keep it outside any temp dir)
#   BUCKET, S3_ENDPOINT, S3_REGION, AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
#   HOSTS     loader hosts (default 150 -> 1,050 rows/s)
#   NO_C=1    skip arm C
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
: "${OUT:?OUT is required}" "${BUCKET:?BUCKET is required}"
PY="${PY:-python3}"
mkdir -p "$OUT"
pids="$OUT/pids"

stop() {
  [ -f "$pids" ] || { echo "nothing running"; return; }
  # Loader first, so the Arcs can flush what they hold; then the rest.
  for name in loader baseline observer arcA arcC; do
    pid=$(awk -v n="$name" '$1==n{print $2}' "$pids")
    [ -n "$pid" ] && kill "$pid" 2>/dev/null && echo "stopped $name ($pid)" || true
    [ "$name" = loader ] && sleep 10
  done
  rm -f "$pids"
}

status() {
  [ -f "$pids" ] || { echo "nothing running"; return; }
  while read -r name pid; do
    if kill -0 "$pid" 2>/dev/null; then echo "$name $pid up"; else echo "$name $pid DOWN"; fi
  done < "$pids"
}

start_arc() { # name port interval prefix
  local name=$1 port=$2 interval=$3 prefix=$4 dir="$OUT/$1"
  mkdir -p "$dir"
  if lsof -ti "tcp:$port" -sTCP:LISTEN >/dev/null 2>&1; then echo "port $port in use" >&2; exit 1; fi
  local ep=()
  if [ -n "${S3_ENDPOINT:-}" ]; then
    ep=(ARC_STORAGE_S3_ENDPOINT="$S3_ENDPOINT" ARC_STORAGE_S3_USE_SSL=false ARC_STORAGE_S3_PATH_STYLE=true
        ARC_STORAGE_S3_ACCESS_KEY="${AWS_ACCESS_KEY_ID:-any}" ARC_STORAGE_S3_SECRET_KEY="${AWS_SECRET_ACCESS_KEY:-any}")
  fi
  # Only these settings reach Arc: everything else is its default.
  (cd "$dir" && exec env -i PATH="$PATH" HOME="$dir" \
    ARC_TELEMETRY_ENABLED=false \
    ARC_SERVER_PORT="$port" \
    ARC_AUTH_BOOTSTRAP_TOKEN="$ARC_TOKEN" \
    ARC_STORAGE_BACKEND=s3 ARC_STORAGE_S3_BUCKET="$BUCKET" ARC_STORAGE_S3_REGION="${S3_REGION:-us-east-1}" \
    ARC_STORAGE_S3_PREFIX="$prefix" \
    ${ep[@]+"${ep[@]}"} \
    ARC_ICEBERG_ENABLED=true ARC_ICEBERG_INGEST_EXPORT_INTERVAL="$interval" \
    "$ARC_BIN" >>"$dir/arc.log" 2>&1) &
  echo "$name $!" >> "$pids"
  for _ in $(seq 1 120); do curl -s -o /dev/null "http://127.0.0.1:$port/health" && return; sleep 0.5; done
  echo "$name did not start:" >&2; tail -20 "$dir/arc.log" >&2; exit 1
}

start() {
  [ -f "$pids" ] && { echo "already running ($pids)"; exit 1; }
  : "${ARC_BIN:?ARC_BIN is required}"
  if [ -f "$OUT/token" ]; then ARC_TOKEN=$(cat "$OUT/token"); else ARC_TOKEN=$(openssl rand -hex 24); echo "$ARC_TOKEN" > "$OUT/token"; chmod 600 "$OUT/token"; fi
  export ARC_TOKEN
  # Each table under its own prefix: an Arc rooted at the bucket would also
  # export the other tables' files as databases of its own.
  start_arc arcA 18800 12 "${ARC_PREFIX_A:-a12}"
  if [ "${NO_C:-0}" != 1 ]; then start_arc arcC 18801 180 "${ARC_PREFIX_C:-c180}"; export ARC_URL_C=http://127.0.0.1:18801; else export ARC_URL_C=""; fi
  export ARC_URL=http://127.0.0.1:18800
  {
    echo "{"
    echo "  \"started\": \"$(date -u +%FT%TZ)\","
    echo "  \"arc_version\": $(curl -s -H "Authorization: Bearer $ARC_TOKEN" http://127.0.0.1:18800/health | "$PY" -c 'import json,sys;print(json.dumps(json.load(sys.stdin)))' 2>/dev/null || echo null),"
    echo "  \"python\": \"$("$PY" -c 'import sys,pyiceberg,duckdb,pyarrow;print(sys.version.split()[0],"pyiceberg",pyiceberg.__version__,"duckdb",duckdb.__version__,"pyarrow",pyarrow.__version__)')\","
    echo "  \"host\": \"$(uname -srm)\", \"cpus\": \"$(getconf _NPROCESSORS_ONLN)\","
    echo "  \"bucket\": \"$BUCKET\", \"endpoint\": \"${S3_ENDPOINT:-aws}\", \"region\": \"${S3_REGION:-us-east-1}\","
    echo "  \"hosts\": \"${HOSTS:-150}\", \"arc_sha\": \"${ARC_SHA:-unknown}\", \"time_offset_s\": \"${TIME_OFFSET_S:-0}\""
    echo "}"
  } > "$OUT/run-info.json"
  cd "$here"
  nohup "$PY" -u baseline.py >>"$OUT/baseline.log" 2>&1 & echo "baseline $!" >> "$pids"
  nohup "$PY" -u observer.py >>"$OUT/observer.log" 2>&1 & echo "observer $!" >> "$pids"
  nohup "$PY" -u loader.py   >>"$OUT/loader.log" 2>&1 & echo "loader $!" >> "$pids"
  status
}

case "${1:-}" in
  start) start ;; stop) stop ;; status) status ;;
  *) sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'; exit 2 ;;
esac
