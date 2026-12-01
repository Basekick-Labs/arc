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

# The schema: unknown keys, negative numbers, malformed percentages and an
# unknown eviction policy are refused before any template runs.
refused "podDisruptionBudget" --set podDisruptionBudget.writer.maxUnavailble=1
refused "podDisruptionBudget" --set podDisruptionBudget.writer.maxUnavailable=-1
refused "podDisruptionBudget" --set-string podDisruptionBudget.writer.maxUnavailable=1
refused "podDisruptionBudget" --set-string podDisruptionBudget.writer.maxUnavailable=50
refused "podDisruptionBudget" --set podDisruptionBudget.unhealthyPodEvictionPolicy=Sometimes

echo "OK: PodDisruptionBudgets"
