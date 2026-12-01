#!/usr/bin/env bash
# PodDisruptionBudgets in the Enterprise chart (#1994): one per role by
# default (maxUnavailable 1), selectors equal to the StatefulSets' own, and
# the render-time checks (both fields, writer quorum, Kubernetes version,
# schema). The overlap check (an existing PDB selecting the same pods) uses
# `lookup`, which is empty under `helm template`; it is exercised against a
# cluster, not here.
set -euo pipefail

chart="${1:-helm/arc-enterprise}"

render() {
  helm template arc "$chart" \
    --set license.key=not-a-real-key \
    --set cluster.sharedSecret.value=not-a-real-secret \
    --set seaweedfs.credentials.accessKey=not-a-real-user \
    --set seaweedfs.credentials.secretKey=not-a-real-password \
    "$@"
}

fail() { echo "FAIL: $*" >&2; exit 1; }

python3 -c 'import yaml' 2>/dev/null || python3 -m pip install --quiet --user --break-system-packages pyyaml

# The rendered PDBs and StatefulSets as JSON lines, one object per line.
objects() {
  python3 -c '
import sys, yaml, json
for d in yaml.safe_load_all(sys.stdin):
    if d and d.get("kind") in ("PodDisruptionBudget", "StatefulSet"):
        print(json.dumps(d))
'
}

pdbs() { objects <<<"$1" | python3 -c '
import sys, json
for l in sys.stdin:
    d = json.loads(l)
    if d["kind"] != "PodDisruptionBudget": continue
    s = d["spec"]
    f = "maxUnavailable" if "maxUnavailable" in s else "minAvailable"
    print(d["metadata"]["labels"]["app.kubernetes.io/component"], f, json.dumps(s[f]), s.get("unhealthyPodEvictionPolicy", "-"))
' | sort; }

refused() { # refused <expected message fragment> <render args...>
  local want="$1"; shift
  local err
  if err=$(render "$@" 2>&1 >/dev/null); then fail "rendered, expected refusal ($want): $*"; fi
  grep -qF -- "$want" <<<"$err" || fail "refused for another reason ($*): $err"
}

# Defaults: three budgets, maxUnavailable 1, and each selector equals the
# selector of the StatefulSet whose pods it guards (and has the same name).
for preset in "" "-f $chart/values-local-storage.yaml" "-f $chart/values-shared-storage.yaml"; do
  # shellcheck disable=SC2086
  out=$(render $preset)
  got=$(pdbs "$out")
  want=$'compactor maxUnavailable 1 -\nreader maxUnavailable 1 -\nwriter maxUnavailable 1 -'
  [ "$got" = "$want" ] || fail "defaults${preset:+ ($preset)}: got
$got"
  objects <<<"$out" | python3 -c '
import sys, json
pdb, sts = {}, {}
for l in sys.stdin:
    d = json.loads(l)
    (pdb if d["kind"] == "PodDisruptionBudget" else sts)[d["metadata"]["name"]] = d
assert sorted(pdb) == sorted(n for n in sts if not n.endswith("seaweedfs")), (sorted(pdb), sorted(sts))
for name, p in pdb.items():
    s = sts[name]
    assert p["spec"]["selector"] == s["spec"]["selector"], name
    labels = s["spec"]["template"]["metadata"]["labels"]
    assert all(labels.get(k) == v for k, v in p["spec"]["selector"]["matchLabels"].items()), name
' || fail "defaults${preset:+ ($preset)}: PDB names or selectors differ from the StatefulSets'"
done

# Off globally, and per role; and no compactor, no compactor budget.
[ -z "$(pdbs "$(render --set podDisruptionBudget.enabled=false)")" ] || fail "enabled=false still renders budgets"
got=$(pdbs "$(render --set podDisruptionBudget.reader.enabled=false)" | cut -d' ' -f1 | xargs)
[ "$got" = "compactor writer" ] || fail "reader.enabled=false: got $got"
got=$(pdbs "$(render --set compactor.enabled=false)" | cut -d' ' -f1 | xargs)
[ "$got" = "reader writer" ] || fail "compactor.enabled=false: got $got"

# A null block, as an upgrade with --reuse-values from a chart without it
# leaves: the defaults.
got=$(pdbs "$(render --set podDisruptionBudget=null)" | wc -l | xargs)
[ "$got" = 3 ] || fail "podDisruptionBudget=null: $got budgets"

# Explicit values survive, including 0 (no `default` swallowing it), and a
# minAvailable alone is not a conflict with a shipped maxUnavailable.
pdbs "$(render --set podDisruptionBudget.writer.maxUnavailable=0)" | grep -qx 'writer maxUnavailable 0 -' || fail "maxUnavailable=0 not kept"
pdbs "$(render --set podDisruptionBudget.writer.minAvailable=2)" | grep -qx 'writer minAvailable 2 -' || fail "minAvailable=2 alone not rendered"
pdbs "$(render --set podDisruptionBudget.reader.minAvailable=0)" | grep -qx 'reader minAvailable 0 -' || fail "minAvailable=0 not kept"
pdbs "$(render --set-string podDisruptionBudget.writer.maxUnavailable=33%)" | grep -qx 'writer maxUnavailable "33%" -' || fail "percentage not rendered as a string"
pdbs "$(render -f - <<<'podDisruptionBudget: {reader: {maxUnavailable: 2}}' --set reader.replicas=4)" | grep -qx 'reader maxUnavailable 2 -' || fail "a values-file integer not rendered"

# Both fields on one role.
refused "set minAvailable or maxUnavailable, not both" \
  --set podDisruptionBudget.reader.minAvailable=1 --set podDisruptionBudget.reader.maxUnavailable=1

# Writer budgets must keep a Raft quorum. 3 writers tolerate 1, 5 tolerate 2.
refused "a Raft quorum survives only 1" --set podDisruptionBudget.writer.maxUnavailable=2
refused "a Raft quorum survives only 1" --set podDisruptionBudget.writer.minAvailable=1
# Percentages round up, as Kubernetes rounds them: 34% of 3 is 2 evictions,
# a minAvailable of 33% of 3 is 1 pod, so 2 evictions.
refused "a Raft quorum survives only 1" --set-string podDisruptionBudget.writer.maxUnavailable=34%
refused "a Raft quorum survives only 1" --set-string podDisruptionBudget.writer.minAvailable=33%
render --set-string podDisruptionBudget.writer.minAvailable=34% >/dev/null || fail "minAvailable=34% of 3 (2 pods) refused"
render --set writer.replicas=5 --set podDisruptionBudget.writer.maxUnavailable=2 >/dev/null || fail "5 writers, maxUnavailable=2 refused"
refused "a Raft quorum survives only 2" --set writer.replicas=5 --set podDisruptionBudget.writer.maxUnavailable=3
# One writer (development) has no quorum to keep; its budget only has to let
# a drain through.
render --set writer.replicas=1 >/dev/null || fail "writer.replicas=1 refused"

# unhealthyPodEvictionPolicy: only when set, and only on Kubernetes 1.27+.
[ "$(pdbs "$(render)" | awk '{print $4}' | sort -u)" = "-" ] || fail "unhealthyPodEvictionPolicy rendered by default"
got=$(pdbs "$(render --set podDisruptionBudget.unhealthyPodEvictionPolicy=AlwaysAllow --kube-version 1.31.0)" | awk '{print $4}' | sort -u)
[ "$got" = AlwaysAllow ] || fail "unhealthyPodEvictionPolicy not rendered on every budget: $got"
refused "needs Kubernetes 1.27 or later" --set podDisruptionBudget.unhealthyPodEvictionPolicy=AlwaysAllow --kube-version 1.26.5

# The schema: unknown keys, negative numbers, malformed percentages (a
# leading zero would be read as octal by the quorum check, and Kubernetes
# rejects more than 100% only at apply time) and an unknown eviction policy
# are refused before any template runs.
schema="values don't meet the specifications of the schema"
refused "$schema" --set podDisruptionBudget.writer.maxUnavailble=1
refused "$schema" --set podDisruptionBudget.reader.maxUnavailable=-1
for bad in 1 50 099% 00% 050% 150% 100.0% 5.5% %; do
  refused "$schema" --set-string podDisruptionBudget.reader.maxUnavailable="$bad"
done
for good in 0% 9% 50% 100%; do
  render --set-string podDisruptionBudget.reader.maxUnavailable="$good" >/dev/null || fail "percentage $good refused"
done
refused "$schema" --set podDisruptionBudget.unhealthyPodEvictionPolicy=Sometimes

# A writer budget from a values file (numbers arrive as float64, not int64).
refused "a Raft quorum survives only 1" -f - <<<'podDisruptionBudget: {writer: {maxUnavailable: 2}}'

# The overlap check's selector evaluation (arc-enterprise.pdbSelects). It
# runs on `lookup` results, which are empty under `helm template`, so it is
# exercised here through a throwaway chart that carries the chart's
# validation helpers and feeds them selectors.
tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT
mkdir -p "$tmp/c/templates"
printf 'apiVersion: v2\nname: selects\nversion: 0.0.1\n' > "$tmp/c/Chart.yaml"
cp "$chart/templates/_validation.tpl" "$tmp/c/templates/"
cat > "$tmp/c/templates/cases.yaml" <<'T'
{{- $labels := dict "helm.sh/chart" "arc-enterprise-0.6.0" "app.kubernetes.io/name" "arc-enterprise" "app.kubernetes.io/instance" "arc" "app.kubernetes.io/version" "26.09.4" "app.kubernetes.io/managed-by" "Helm" "app.kubernetes.io/component" "writer" }}
{{- range $c := .Values.cases }}
{{ $c.name }}: {{ include "arc-enterprise.pdbSelects" (dict "sel" $c.sel "labels" $labels "sts" "arc-arc-enterprise-writer") }}
{{- end }}
T
cat > "$tmp/cases.yaml" <<'V'
cases:
  - {name: role-labels, sel: {matchLabels: {app.kubernetes.io/name: arc-enterprise, app.kubernetes.io/component: writer}}, want: "true"}
  - {name: other-role, sel: {matchLabels: {app.kubernetes.io/component: reader}}, want: "false"}
  - {name: other-release, sel: {matchLabels: {app.kubernetes.io/instance: other, app.kubernetes.io/component: writer}}, want: "false"}
  - {name: no-selector, sel: null, want: "false"}
  - {name: empty-selector, sel: {}, want: "true"}
  - {name: empty-valued-absent-label, sel: {matchLabels: {foo: ""}}, want: "false"}
  - {name: in, sel: {matchExpressions: [{key: app.kubernetes.io/component, operator: In, values: [writer, reader]}]}, want: "true"}
  - {name: notin, sel: {matchExpressions: [{key: app.kubernetes.io/component, operator: NotIn, values: [writer]}]}, want: "false"}
  - {name: notin-absent, sel: {matchExpressions: [{key: tier, operator: NotIn, values: [x]}]}, want: "true"}
  - {name: notin-absent-empty-value, sel: {matchExpressions: [{key: tier, operator: NotIn, values: [""]}]}, want: "true"}
  - {name: exists, sel: {matchExpressions: [{key: app.kubernetes.io/component, operator: Exists}]}, want: "true"}
  - {name: exists-absent, sel: {matchExpressions: [{key: tier, operator: Exists}]}, want: "false"}
  - {name: doesnotexist-absent, sel: {matchExpressions: [{key: tier, operator: DoesNotExist}]}, want: "true"}
  - {name: labels-and-expression, sel: {matchLabels: {app.kubernetes.io/component: writer}, matchExpressions: [{key: tier, operator: In, values: [x]}]}, want: "false"}
  - {name: labels-and-true-expression, sel: {matchLabels: {app.kubernetes.io/component: writer}, matchExpressions: [{key: tier, operator: DoesNotExist}]}, want: "true"}
  - {name: pod-name, sel: {matchLabels: {statefulset.kubernetes.io/pod-name: arc-arc-enterprise-writer-0}}, want: "true"}
  - {name: pod-name-other-sts, sel: {matchLabels: {statefulset.kubernetes.io/pod-name: arc-arc-enterprise-reader-0}}, want: "false"}
  - {name: pod-name-in, sel: {matchExpressions: [{key: statefulset.kubernetes.io/pod-name, operator: In, values: [x, arc-arc-enterprise-writer-2]}]}, want: "true"}
  - {name: pod-index, sel: {matchLabels: {apps.kubernetes.io/pod-index: "1"}}, want: "true"}
  - {name: revision-hash, sel: {matchLabels: {controller-revision-hash: abc123}}, want: "true"}
V
got=$(helm template t "$tmp/c" -f "$tmp/cases.yaml" | grep -v '^---' | grep -v '^#' | sed '/^$/d')
want=$(python3 -c 'import yaml,sys; [print(c["name"] + ": " + c["want"]) for c in yaml.safe_load(open(sys.argv[1]))["cases"]]' "$tmp/cases.yaml")
[ "$got" = "$want" ] || fail "pdbSelects:
$(diff <(echo "$want") <(echo "$got"))"

echo "OK: PodDisruptionBudgets"
