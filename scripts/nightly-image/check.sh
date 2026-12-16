#!/usr/bin/env bash
# Check one platform of a nightly image (#2087) against the night's assets:
# /app/arc and /app/nightly.json byte for byte, the binary executable and
# owned by arc (uid 1000), the seeded DuckDB extensions for that arch, the
# user, the entrypoint and the revision label. Nothing in the image is run,
# so a foreign arch needs no emulation.
#
# usage: check.sh REF ARCH ASSETS_DIR REVISION
#   REF   a local tag, or a registry reference (pulled for ARCH first)
#   ARCH  amd64 or arm64
set -euo pipefail

ref=$1 arch=$2 assets=$3 revision=$4
fail() { echo "::error::$ref ($arch): $1"; exit 1; }

case "$ref" in
  *@sha256:*) docker pull --quiet --platform "linux/$arch" "$ref" > /dev/null ;;
esac

cid=$(docker create --platform "linux/$arch" "$ref")
work=$(mktemp -d)
trap 'docker rm -f "$cid" > /dev/null 2>&1 || true; rm -rf "$work"' EXIT

docker cp --quiet "$cid:/app/arc" "$work/arc"
cmp -s "$work/arc" "$assets/arc-linux-$arch" || fail "/app/arc differs from arc-linux-$arch"

docker cp --quiet "$cid:/app/nightly.json" "$work/nightly.json"
cmp -s "$work/nightly.json" "$assets/nightly.json" || fail "/app/nightly.json differs from the release's"

# Python's tarfile, not tar -tv: GNU tar and bsdtar print owners differently.
mode=$(docker cp --quiet "$cid:/app/arc" - | python3 -c '
import sys, tarfile
m = tarfile.open(fileobj=sys.stdin.buffer, mode="r|").next()
sys.stdin.buffer.read()  # drain, or docker cp dies of SIGPIPE under pipefail
print("%o %d:%d" % (m.mode & 0o7777, m.uid, m.gid))')
[ "$mode" = "755 1000:1000" ] || fail "/app/arc is mode/owner '$mode', expected 755 1000:1000"

n=$(docker cp --quiet "$cid:/home/arc/.duckdb" - | tar -tf - | grep -c "/linux_$arch/.*\.duckdb_extension$" || true)
[ "$n" -gt 0 ] || fail "no linux_$arch DuckDB extensions in /home/arc/.duckdb"

# From the container, not docker image inspect: with the containerd image
# store a pulled multi-platform reference resolves to the index, and image
# inspect then reports the host's platform. The arch itself is proven above:
# /app/arc is byte for byte arc-linux-$arch, and the extensions are linux_$arch.
got=$(docker container inspect --format '{{.Config.User}} {{json .Config.Entrypoint}}' "$cid")
[ "$got" = 'arc ["./arc"]' ] || fail "user/entrypoint is '$got'"
label=$(docker container inspect --format '{{index .Config.Labels "org.opencontainers.image.revision"}}' "$cid")
[ "$label" = "$revision" ] || fail "revision label '$label', expected $revision"

echo "$ref ($arch): /app/arc and /app/nightly.json match, $n extensions, user arc"
