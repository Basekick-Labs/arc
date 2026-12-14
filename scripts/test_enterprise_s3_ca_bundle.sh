#!/usr/bin/env bash
# S3 CA bundle in the Enterprise chart (#2050): a Secret or ConfigMap mounted
# as a single file (subPath) on writer, reader and compactor, the
# s3_ca_cert_file env vars pointing at it, and the render-time refusals.
# Rendered with license.key (no licence file, no TLS, no GCS) so the volumes
# block of writer and compactor exists only because of the bundle.
set -euo pipefail

chart="${1:-helm/arc-enterprise}"
python3 -c 'import yaml' 2>/dev/null || python3 -m pip install --quiet --user --break-system-packages pyyaml

render() {
  helm template arc "$chart" \
    --set cluster.sharedSecret.value=not-a-real-secret \
    --set seaweedfs.credentials.accessKey=not-a-real-user \
    --set seaweedfs.credentials.secretKey=not-a-real-password \
    --set license.key=ARC-ENT-TEST \
    "$@"
}
fail() { echo "FAIL: $*" >&2; exit 1; }
refused() {
  local want="$1"; shift
  local err
  if err=$(render "$@" 2>&1 >/dev/null); then fail "rendered, expected refusal ($want): $*"; fi
  grep -qF -- "$want" <<<"$err" || fail "refused for another reason ($*): $err"
}

tmp=$(mktemp -d); trap 'rm -rf "$tmp"' EXIT

external=(--set storage.shared.external=true --set storage.shared.endpoint=https://s3.example.internal
  --set storage.shared.credentials.accessKey=k --set storage.shared.credentials.secretKey=s)

# Per Arc role: the CA env vars, the mount (path, subPath, readOnly) and the volume source.
summary() {
  python3 -c '
import sys, yaml
for d in yaml.safe_load_all(sys.stdin):
    if not d or d.get("kind") != "StatefulSet" or d["metadata"]["name"].endswith("seaweedfs"):
        continue
    role = d["metadata"]["labels"]["app.kubernetes.io/component"]
    pod = d["spec"]["template"]["spec"]
    c = pod["containers"][0]
    env = sorted((e["name"], e.get("value")) for e in c.get("env", []) if e["name"].endswith("_CA_CERT_FILE"))
    mount = [(m["mountPath"], m.get("subPath"), m.get("readOnly")) for m in c.get("volumeMounts", []) if m["name"] == "s3-ca-bundle"]
    vol = []
    for v in pod.get("volumes") or []:
        if v["name"] != "s3-ca-bundle":
            continue
        src = "secret" if "secret" in v else "configMap"
        name = v[src].get("secretName") or v[src].get("name")
        vol.append((src, name, oct(v[src]["defaultMode"]), [i["key"] for i in v[src]["items"]]))
    print(role, env, mount, vol)
' | sort
}

expect() { # expect <label> <want summary> <render args...>
  local label="$1" want="$2"; shift 2
  local got; got=$(render "$@" | summary)
  [[ "$got" == "$want" ]] || fail "$label:
want:
$want
got:
$got"
  echo "ok: $label"
}

P=/etc/arc/s3-ca
roles() { # roles <env> <mount> <vol>
  printf '%s %s %s %s\n' compactor "$1" "$2" "$3" reader "$1" "$2" "$3" writer "$1" "$2" "$3"
}
none=$(roles "[]" "[]" "[]")
pri="[('ARC_STORAGE_S3_CA_CERT_FILE', '$P/ca.crt')]"
both="[('ARC_STORAGE_S3_CA_CERT_FILE', '$P/ca.crt'), ('ARC_TIERED_STORAGE_COLD_S3_CA_CERT_FILE', '$P/ca.crt')]"
coldonly="[('ARC_TIERED_STORAGE_COLD_S3_CA_CERT_FILE', '$P/ca.crt')]"
mnt="[('$P/ca.crt', 'ca.crt', True)]"

# Not set: nothing rendered, as before.
expect "unset" "$none" "${external[@]}"
expect "unset with --reuse-values-style null" "$none" "${external[@]}" --set storage.s3CaBundle=null

# Secret, external S3: every role mounts it and gets the primary key.
expect "secret" "$(roles "$pri" "$mnt" "[('secret', 'corp-ca', '0o444', ['ca.crt'])]")" \
  "${external[@]}" --set storage.s3CaBundle.existingSecret=corp-ca

# ConfigMap with another key.
expect "configmap" "$(roles "[('ARC_STORAGE_S3_CA_CERT_FILE', '$P/ca-bundle.crt')]" "[('$P/ca-bundle.crt', 'ca-bundle.crt', True)]" "[('configMap', 'trusted-ca', '0o444', ['ca-bundle.crt'])]")" \
  "${external[@]}" --set storage.s3CaBundle.existingConfigMap=trusted-ca --set storage.s3CaBundle.key=ca-bundle.crt

# coldTier with an external S3 primary: both keys, one file (Arc requires it).
cold_env=(--set 'writer.extraEnv[0].name=ARC_TIERED_STORAGE_ENABLED' --set-string 'writer.extraEnv[0].value=true'
  --set 'writer.extraEnv[1].name=ARC_TIERED_STORAGE_COLD_ENABLED' --set-string 'writer.extraEnv[1].value=true')
expect "coldTier, external primary" "$(roles "$both" "$mnt" "[('secret', 'corp-ca', '0o444', ['ca.crt'])]")" \
  "${external[@]}" --set storage.s3CaBundle.existingSecret=corp-ca --set storage.s3CaBundle.coldTier=true "${cold_env[@]}"

# coldTier with the bundled SeaweedFS: the primary is still storage.backend=s3,
# so both keys are set, or Arc would refuse to start.
expect "coldTier, bundled SeaweedFS" "$(roles "$both" "$mnt" "[('secret', 'corp-ca', '0o444', ['ca.crt'])]")" \
  --set storage.s3CaBundle.existingSecret=corp-ca --set storage.s3CaBundle.coldTier=true

# coldTier in local mode: only the cold key.
expect "coldTier, local mode" "$(roles "$coldonly" "$mnt" "[('secret', 'corp-ca', '0o444', ['ca.crt'])]")" \
  -f "$chart/values-local-storage.yaml" --set storage.s3CaBundle.existingSecret=corp-ca --set storage.s3CaBundle.coldTier=true

# Refusals.
refused "not both" "${external[@]}" --set storage.s3CaBundle.existingSecret=a --set storage.s3CaBundle.existingConfigMap=b
refused "coldTier=true needs a bundle" "${external[@]}" --set storage.s3CaBundle.coldTier=true
refused "nothing would read it" --set storage.s3CaBundle.existingSecret=corp-ca
refused "nothing would read it" -f "$chart/values-local-storage.yaml" --set storage.s3CaBundle.existingSecret=corp-ca
refused "remove it from extraEnv" "${external[@]}" --set storage.s3CaBundle.existingSecret=corp-ca \
  --set 'reader.extraEnv[0].name=ARC_STORAGE_S3_CA_CERT_FILE' --set 'reader.extraEnv[0].value=/x.pem'
refused "set storage.s3CaBundle.coldTier=true" "${external[@]}" --set storage.s3CaBundle.existingSecret=corp-ca "${cold_env[@]}"
refused "plain-HTTP endpoint" --set storage.shared.external=true --set storage.shared.endpoint=http://minio:9000 \
  --set storage.shared.credentials.accessKey=k --set storage.shared.credentials.secretKey=s --set storage.s3CaBundle.existingSecret=corp-ca
refused "plain-HTTP endpoint" --set storage.shared.external=true --set storage.shared.endpoint=minio:9000 --set storage.shared.useSSL=false \
  --set storage.shared.credentials.accessKey=k --set storage.shared.credentials.secretKey=s --set storage.s3CaBundle.existingSecret=corp-ca
refused "s3CaBundle" "${external[@]}" --set storage.s3CaBundle.existingSecret=corp-ca --set storage.s3CaBundle.key=../x
refused "s3CaBundle" "${external[@]}" --set storage.s3CaBundle.existingConfigmap=typo

# Arc's bool spellings are seen too (viper: 1, t, true).
refused "set storage.s3CaBundle.coldTier=true" "${external[@]}" --set storage.s3CaBundle.existingSecret=corp-ca \
  --set 'writer.extraEnv[0].name=ARC_TIERED_STORAGE_ENABLED' --set-string 'writer.extraEnv[0].value=1' \
  --set 'writer.extraEnv[1].name=ARC_TIERED_STORAGE_COLD_ENABLED' --set-string 'writer.extraEnv[1].value=T'

# GCS primary with an S3 cold tier: NOTES says the bundle covers gs:// too.
# helm install --dry-run needs a cluster (CI has none), and helm template
# skips NOTES.txt, so render it from a copy, through a probe ConfigMap.
cp -R "$chart" "$tmp/chart"
cp "$tmp/chart/templates/NOTES.txt" "$tmp/chart/notes-probe.txt"
cat > "$tmp/chart/templates/notes-probe.yaml" <<'T'
apiVersion: v1
kind: ConfigMap
metadata: { name: notes-probe }
data:
  notes: |
{{ tpl (.Files.Get "notes-probe.txt") . | indent 4 }}
T
notes=$(helm template arc "$tmp/chart" --show-only templates/notes-probe.yaml \
  --set cluster.sharedSecret.value=x --set license.key=x \
  --set storage.shared.backend=gcs --set storage.shared.external=true --set storage.shared.bucket=b \
  --set storage.s3CaBundle.existingSecret=corp-ca --set storage.s3CaBundle.coldTier=true 2>&1 || true)
grep -q "every gs:// query" <<<"$notes" || fail "NOTES must warn that a GCS primary's queries use the bundle: $notes"
echo "ok: GCS primary NOTES warning"

# An S3 cold tier on azure/gcs backends is not S3: no coldTier demand.
render "${external[@]}" --set storage.s3CaBundle.existingSecret=corp-ca "${cold_env[@]}" \
  --set 'writer.extraEnv[2].name=ARC_TIERED_STORAGE_COLD_BACKEND' --set 'writer.extraEnv[2].value=azure' >/dev/null \
  || fail "an azure cold tier must not demand coldTier"
echo "ok: azure cold tier does not demand coldTier"
echo "all S3 CA bundle chart checks passed"
