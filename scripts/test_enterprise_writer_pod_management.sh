#!/usr/bin/env bash
# writer.podManagementPolicy in the Enterprise chart (#1995): OrderedReady by
# default and rendered as no field (earlier releases' manifests unchanged),
# Parallel when asked, and the live-state check (switching an installed
# release, scale-down under Parallel). The check reads the live StatefulSet
# through `lookup`, which is empty under `helm template`; its logic is
# exercised here through a throwaway chart that feeds it StatefulSets.
set -euo pipefail

chart="${1:-helm/arc-enterprise}"
render() {
  helm template arc "$chart" --set license.key=k \
    --set cluster.sharedSecret.value=not-a-real-secret \
    --set seaweedfs.credentials.accessKey=not-a-real-user \
    --set seaweedfs.credentials.secretKey=not-a-real-password "$@"
}
fail() { echo "FAIL: $*" >&2; exit 1; }
policy() { render -s templates/writer-statefulset.yaml "$@" | awk '/^  podManagementPolicy:/ {print $2}'; }

[ -z "$(policy)" ] || fail "default renders a podManagementPolicy"
[ -z "$(policy --set writer.podManagementPolicy=OrderedReady)" ] || fail "OrderedReady renders the field"
[ -z "$(policy --set writer.podManagementPolicy=null)" ] || fail "null renders the field"
[ "$(policy --set writer.podManagementPolicy=Parallel)" = Parallel ] || fail "Parallel not rendered"
err=$(render --set writer.podManagementPolicy=parallel 2>&1 >/dev/null) && fail "schema accepted 'parallel'"
grep -qF "values don't meet the specifications of the schema" <<<"$err" || fail "'parallel' refused for another reason: $err"
# Readers keep their own Parallel.
render -s templates/reader-statefulset.yaml | grep -q '^  podManagementPolicy: Parallel' || fail "reader policy changed"

tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/c/templates"
printf 'apiVersion: v2\nname: pm\nversion: 0.0.1\n' > "$tmp/c/Chart.yaml"
cp "$chart/templates/_validation.tpl" "$chart/templates/_helpers.tpl" "$tmp/c/templates/"
# Each case: the values (policy, replicas), the live StatefulSet and the
# writer pods found without one; the check's whole message is printed.
cat > "$tmp/c/templates/cases.yaml" <<'T'
{{- range $c := .Values.cases }}
{{- $ctx := dict "Values" (dict "writer" (dict "podManagementPolicy" $c.policy "replicas" $c.replicas)) "Release" (dict "Namespace" "arc") }}
{{ $c.name }}: {{ include "arc-enterprise.writerPodManagementCheck" (dict "ctx" $ctx "live" $c.live "orphans" $c.orphans "name" "arc-w") | quote }}
{{- end }}
T
cat > "$tmp/cases.yaml" <<'V'
cases:
  - {name: fresh-install, policy: Parallel, replicas: 3, live: null, orphans: []}
  - {name: same-ordered, policy: OrderedReady, replicas: 3, live: {spec: {replicas: 3, podManagementPolicy: OrderedReady}}}
  - {name: null-policy-is-ordered, policy: null, replicas: 3, live: {spec: {replicas: 3}}}
  - {name: null-policy-vs-parallel, policy: null, replicas: 3, live: {spec: {replicas: 3, podManagementPolicy: Parallel}}}
  - {name: switch-to-parallel, policy: Parallel, replicas: 3, live: {spec: {replicas: 3, podManagementPolicy: OrderedReady}}}
  - {name: switch-with-scale, policy: Parallel, replicas: 1, live: {spec: {replicas: 3, podManagementPolicy: OrderedReady}}}
  - {name: being-deleted, policy: Parallel, replicas: 3, live: {metadata: {deletionTimestamp: "2026-12-01T00:00:00Z"}, spec: {replicas: 3, podManagementPolicy: OrderedReady}}}
  - {name: parallel-3-to-1, policy: Parallel, replicas: 1, live: {spec: {replicas: 3, podManagementPolicy: Parallel}}}
  - {name: parallel-4-to-3, policy: Parallel, replicas: 3, live: {spec: {replicas: 4, podManagementPolicy: Parallel}}}
  - {name: parallel-5-to-4, policy: Parallel, replicas: 4, live: {spec: {replicas: 5, podManagementPolicy: Parallel}}}
  - {name: parallel-3-to-5, policy: Parallel, replicas: 5, live: {spec: {replicas: 3, podManagementPolicy: Parallel}}}
  - {name: parallel-1-to-1, policy: Parallel, replicas: 1, live: {spec: {replicas: 1, podManagementPolicy: Parallel}}}
  - {name: ordered-3-to-1, policy: OrderedReady, replicas: 1, live: {spec: {replicas: 3, podManagementPolicy: OrderedReady}}}
  - {name: orphans-same-count, policy: Parallel, replicas: 3, live: null, orphans: [0, 1, 2]}
  - {name: orphans-scale-down, policy: Parallel, replicas: 1, live: null, orphans: [0, 1, 2]}
  - {name: orphans-scale-up, policy: OrderedReady, replicas: 5, live: null, orphans: [0, 1, 2]}
V
out=$(helm template t "$tmp/c" -f "$tmp/cases.yaml" | grep -v '^---' | grep -v '^#' | sed '/^$/d')
msg() { grep "^$1: " <<<"$out" | sed "s/^$1: //"; }
empty() { for c in "$@"; do [ "$(msg "$c")" = '""' ] || fail "$c refused: $(msg "$c")"; done; }
has() { local c="$1"; shift; for frag in "$@"; do grep -qF -- "$frag" <<<"$(msg "$c")" || fail "$c: missing \"$frag\" in $(msg "$c")"; done; }

empty fresh-install same-ordered null-policy-is-ordered parallel-3-to-5 parallel-1-to-1 ordered-3-to-1 orphans-same-count
has null-policy-vs-parallel "writer.podManagementPolicy is OrderedReady, but StatefulSet arc-w was created with Parallel"
has switch-to-parallel "writer.podManagementPolicy is Parallel, but StatefulSet arc-w was created with OrderedReady" \
  "(1) upgrade to this chart version with writer.podManagementPolicy=OrderedReady;" \
  "(2) kubectl -n arc delete statefulset arc-w --cascade=orphan" \
  "writer.replicas=3 included"
has switch-with-scale "writer.replicas=3 included"
has being-deleted "StatefulSet arc-w is being deleted"
for c in parallel-3-to-1 parallel-4-to-3 parallel-5-to-4; do has "$c" "with writer.podManagementPolicy=Parallel" "Switch to OrderedReady first"; done
has parallel-4-to-3 "writer.replicas 4 -> 3"
has orphans-scale-down "does not exist, but 3 writer pods do" "writer.replicas=3"
has orphans-scale-up "does not exist, but 3 writer pods do"

echo "OK: writer podManagementPolicy"
