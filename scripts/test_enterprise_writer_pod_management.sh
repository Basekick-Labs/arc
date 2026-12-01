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
render --set writer.podManagementPolicy=parallel >/dev/null 2>&1 && fail "schema accepted 'parallel'"
# Readers keep their own Parallel.
render -s templates/reader-statefulset.yaml | grep -q '^  podManagementPolicy: Parallel' || fail "reader policy changed"

tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/c/templates"
printf 'apiVersion: v2\nname: pm\nversion: 0.0.1\n' > "$tmp/c/Chart.yaml"
cp "$chart/templates/_validation.tpl" "$tmp/c/templates/"
cat > "$tmp/c/templates/cases.yaml" <<'T'
{{- range $c := .Values.cases }}
{{ $c.name }}: {{ include "arc-enterprise.writerPodManagementCheck" (dict "live" $c.live "want" $c.want "next" $c.next "name" "arc-w" "ns" "arc") | trunc 40 | quote }}
{{- end }}
T
cat > "$tmp/cases.yaml" <<'V'
cases:
  - {name: fresh-install, live: null, want: Parallel, next: 3}
  - {name: same-ordered, live: {spec: {replicas: 3, podManagementPolicy: OrderedReady}}, want: OrderedReady, next: 3}
  - {name: field-absent-is-ordered, live: {spec: {replicas: 3}}, want: OrderedReady, next: 3}
  - {name: switch-to-parallel, live: {spec: {replicas: 3, podManagementPolicy: OrderedReady}}, want: Parallel, next: 3}
  - {name: switch-back, live: {spec: {replicas: 3, podManagementPolicy: Parallel}}, want: OrderedReady, next: 3}
  - {name: being-deleted, live: {metadata: {deletionTimestamp: "2026-12-01T00:00:00Z"}, spec: {replicas: 3, podManagementPolicy: OrderedReady}}, want: Parallel, next: 3}
  - {name: parallel-3-to-1, live: {spec: {replicas: 3, podManagementPolicy: Parallel}}, want: Parallel, next: 1}
  - {name: parallel-5-to-3, live: {spec: {replicas: 5, podManagementPolicy: Parallel}}, want: Parallel, next: 3}
  - {name: parallel-7-to-3, live: {spec: {replicas: 7, podManagementPolicy: Parallel}}, want: Parallel, next: 3}
  - {name: parallel-3-to-5, live: {spec: {replicas: 3, podManagementPolicy: Parallel}}, want: Parallel, next: 5}
  - {name: parallel-1-to-1, live: {spec: {replicas: 1, podManagementPolicy: Parallel}}, want: Parallel, next: 1}
  - {name: ordered-3-to-1, live: {spec: {replicas: 3, podManagementPolicy: OrderedReady}}, want: OrderedReady, next: 1}
V
got=$(helm template t "$tmp/c" -f "$tmp/cases.yaml" | grep -v '^---' | grep -v '^#' | sed '/^$/d')
want='fresh-install: ""
same-ordered: ""
field-absent-is-ordered: ""
switch-to-parallel: "writer.podManagementPolicy is Parallel, "
switch-back: "writer.podManagementPolicy is OrderedRea"
being-deleted: "StatefulSet arc-w is being deleted. Wait"
parallel-3-to-1: "writer.replicas 3 -> 1 removes 2 writers"
parallel-5-to-3: ""
parallel-7-to-3: "writer.replicas 7 -> 3 removes 4 writers"
parallel-3-to-5: ""
parallel-1-to-1: ""
ordered-3-to-1: ""'
[ "$got" = "$want" ] || fail "writerPodManagementCheck:
$(diff <(echo "$want") <(echo "$got"))"

echo "OK: writer podManagementPolicy"
