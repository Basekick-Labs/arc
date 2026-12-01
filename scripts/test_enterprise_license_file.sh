#!/usr/bin/env bash
# Offline licence file in the Enterprise chart (#1996): a Secret mounted
# read-only on writer, reader and compactor, ARC_LICENSE_FILE_PATH pointing at
# it, no ARC_LICENSE_KEY, and the render-time refusals. The files here are
# fakes with the real shape (JSON with a base64 license_file and a signature);
# the chart checks the shape, Arc checks the signature.
set -euo pipefail

chart="${1:-helm/arc-enterprise}"
python3 -c 'import yaml' 2>/dev/null || python3 -m pip install --quiet --user --break-system-packages pyyaml

render() {
  helm template arc "$chart" \
    --set cluster.sharedSecret.value=not-a-real-secret \
    --set seaweedfs.credentials.accessKey=not-a-real-user \
    --set seaweedfs.credentials.secretKey=not-a-real-password \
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
fake() { # fake <file> <signed-licence JSON>
  python3 - "$1" "$2" <<'P'
import sys, json, base64
open(sys.argv[1], "w").write(json.dumps({
  "license_file": base64.b64encode(sys.argv[2].encode()).decode(),
  "license_signature": base64.b64encode(b"not-a-signature").decode()}))
P
}
fake "$tmp/site.json"    '{"license_key":"ARC-ENT-TEST","tier":"enterprise","expires_at":"2099-01-01T00:00:00Z"}'
fake "$tmp/bound.json"   '{"license_key":"ARC-ENT-TEST","machine_fingerprint":"abc","expires_at":"2099-01-01T00:00:00Z"}'
fake "$tmp/expired.json" '{"license_key":"ARC-ENT-TEST","expires_at":"2020-01-01T00:00:00.5Z"}'
echo '{"hello": "world"}' > "$tmp/notalicence.json"

# Per Arc role: the licence env vars, the licence volume mount and volume.
summary() {
  python3 -c '
import sys, yaml
for d in yaml.safe_load_all(sys.stdin):
    if not d or d.get("kind") != "StatefulSet" or d["metadata"]["name"].endswith("seaweedfs"):
        continue
    role = d["metadata"]["labels"]["app.kubernetes.io/component"]
    pod = d["spec"]["template"]
    c = pod["spec"]["containers"][0]
    env = {e["name"]: e.get("value", "secret") for e in c.get("env", []) if e["name"].startswith("ARC_LICENSE")}
    mount = [m["mountPath"] for m in c.get("volumeMounts", []) if m["name"] == "license-file" and m.get("readOnly") is True]
    vol = [(v["secret"]["secretName"], v["secret"]["defaultMode"], [i["key"] for i in v["secret"]["items"]])
           for v in pod["spec"].get("volumes", []) if v["name"] == "license-file"]
    ck = "checksum" if "checksum/license-file" in (pod["metadata"].get("annotations") or {}) else "-"
    print(role, sorted(env.items()), mount, vol, ck)
' | sort
}

# A key: ARC_LICENSE_KEY from the Secret, no file, as before.
got=$(render --set license.key=k | summary)
want="compactor [('ARC_LICENSE_KEY', 'secret')] [] [] -
reader [('ARC_LICENSE_KEY', 'secret')] [] [] -
writer [('ARC_LICENSE_KEY', 'secret')] [] [] -"
[ "$got" = "$want" ] || fail "key install:
$got"

# A file from an existing Secret, default and non-default secretKey.
got=$(render --set license.file.existingSecret=arc-lic | summary)
want="compactor [('ARC_LICENSE_FILE_PATH', '/etc/arc/license/license.json')] ['/etc/arc/license'] [('arc-lic', 292, ['license.json'])] -
reader [('ARC_LICENSE_FILE_PATH', '/etc/arc/license/license.json')] ['/etc/arc/license'] [('arc-lic', 292, ['license.json'])] -
writer [('ARC_LICENSE_FILE_PATH', '/etc/arc/license/license.json')] ['/etc/arc/license'] [('arc-lic', 292, ['license.json'])] -"
[ "$got" = "$want" ] || fail "file.existingSecret:
$got"
render --set license.file.existingSecret=arc-lic --set license.file.secretKey=arc.json | summary | grep -c "'/etc/arc/license/arc.json'.*\['arc.json'\]" | grep -qx 3 || fail "secretKey not used for both the path and the projected item"
render --set license.file.existingSecret=arc-lic | python3 -c '
import sys, yaml
assert not [d for d in yaml.safe_load_all(sys.stdin) if d and d.get("kind") == "Secret" and "license" in d["metadata"]["name"]]
' || fail "a licence Secret rendered for file.existingSecret"

# The file itself (--set-file): the chart's Secret, a checksum annotation, and
# the same mount on every role. On every preset, and with TLS and GCS volumes.
out=$(render --set-file license.file.content="$tmp/site.json")
summary <<<"$out" | grep -c "arc-arc-enterprise-license-file', 292, \['license.json'\])\] checksum" | grep -qx 3 || fail "file.content: roles not wired: $(summary <<<"$out")"
python3 -c '
import sys, yaml, base64
s = [d for d in yaml.safe_load_all(sys.stdin) if d and d.get("kind") == "Secret" and d["metadata"]["name"].endswith("license-file")]
assert len(s) == 1 and "stringData" not in s[0], s
assert base64.b64decode(s[0]["data"]["license.json"]).decode() == open(sys.argv[1]).read()
' "$tmp/site.json" <<<"$out" || fail "file.content: Secret missing or not the file"
for extra in "-f $chart/values-local-storage.yaml" "-f $chart/values-shared-storage.yaml" \
             "--set cluster.tls.enabled=true --set cluster.tls.existingSecret=tls" \
             "--set storage.shared.backend=gcs --set storage.shared.external=true --set storage.shared.bucket=b --set storage.shared.gcs.credentialsSecret=gcs --set cluster.tls.enabled=true --set cluster.tls.existingSecret=tls"; do
  # shellcheck disable=SC2086
  out=$(render --set-file license.file.content="$tmp/site.json" $extra)
  [ "$(summary <<<"$out" | grep -c "/etc/arc/license/license.json")" = 3 ] || fail "file.content with [$extra]: $(summary <<<"$out")"
  python3 -c '
import sys, yaml
for d in yaml.safe_load_all(sys.stdin):
    if d and d.get("kind") == "StatefulSet":
        spec = d["spec"]["template"]["spec"]
        for names in ([v["name"] for v in spec.get("volumes", [])], [m["name"] for m in spec["containers"][0].get("volumeMounts", [])]):
            assert len(names) == len(set(names)), (d["metadata"]["name"], names)
' <<<"$out" || fail "duplicate volume or mount with [$extra]"
done
a=$(render --set-file license.file.content="$tmp/site.json" | grep -m1 'checksum/license-file')
fake "$tmp/site2.json" '{"license_key":"ARC-ENT-TEST2","expires_at":"2099-01-01T00:00:00Z"}'
c=$(render --set-file license.file.content="$tmp/site2.json" | grep -m1 'checksum/license-file')
[ -n "$a" ] && [ "$a" != "$c" ] || fail "checksum does not change with the file"
render --set-file license.file.content="$tmp/site.json" --set podAnnotations.team=data -s templates/writer-statefulset.yaml | python3 -c '
import sys, yaml
a = yaml.safe_load(sys.stdin)["spec"]["template"]["metadata"]["annotations"]
assert a.get("team") == "data" and "checksum/license-file" in a, a
' || fail "writer podAnnotations lost next to the checksum"

# Refusals.
refused "not both: Arc uses the file" --set license.key=k --set license.file.existingSecret=arc-lic
refused "not both: Arc uses the file" --set license.existingSecret=s --set-file license.file.content="$tmp/site.json"
refused "existingSecret or license.file.content, not both" --set license.file.existingSecret=arc-lic --set-file license.file.content="$tmp/site.json"
refused "a licence is required" 
refused "bound to one machine" --set-file license.file.content="$tmp/bound.json"
# Expiry is Arc's to judge (a paid licence has a grace period), and a clock
# check would stop an installed release from upgrading once the date passed.
render --set-file license.file.content="$tmp/expired.json" >/dev/null || fail "an expired file refused at render time"
printf '{"license_file": "%s", "license_signature": "c2ln"}' "$(printf 'not json' | base64)" > "$tmp/undecodable.json"
refused "does not decode to a licence" --set-file license.file.content="$tmp/undecodable.json"
refused "is not an Arc offline licence file" --set-file license.file.content="$tmp/notalicence.json"
refused "is not an Arc offline licence file" --set license.file.content=garbage
refused "not writer.extraEnv (ARC_LICENSE_FILE_PATH)" --set license.key=k --set 'writer.extraEnv[0].name=ARC_LICENSE_FILE_PATH' --set 'writer.extraEnv[0].value=/x'
refused "not reader.extraEnv (ARC_LICENSE_KEY)" --set license.key=k --set 'reader.extraEnv[0].name=ARC_LICENSE_KEY' --set 'reader.extraEnv[0].value=x'
refused "not compactor.extraEnv (ARC_LICENSE_KEY)" --set license.key=k --set 'compactor.extraEnv[0].name=ARC_LICENSE_KEY' --set 'compactor.extraEnv[0].value=x'
refused "values don't meet the specifications of the schema" --set license.fileSecret=x --set license.key=k
for bad in ../x . .. .hidden a/b; do
  refused "values don't meet the specifications of the schema" --set license.file.existingSecret=arc-lic --set license.file.secretKey="$bad"
done
refused "values don't meet the specifications of the schema" --set license.key=k --set license.file.existingSecretz=x

echo "OK: offline licence file"
