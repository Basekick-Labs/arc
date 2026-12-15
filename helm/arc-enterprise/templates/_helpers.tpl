{{/* vim: set filetype=mustache: */}}

{{/*
Expand the name of the chart.
*/}}
{{- define "arc-enterprise.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Create a default fully qualified app name.
*/}}
{{- define "arc-enterprise.fullname" -}}
{{- if .Values.fullnameOverride }}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- $name := default .Chart.Name .Values.nameOverride }}
{{- if contains $name .Release.Name }}
{{- .Release.Name | trunc 63 | trimSuffix "-" }}
{{- else }}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" }}
{{- end }}
{{- end }}
{{- end }}

{{- define "arc-enterprise.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" }}
{{- end }}

{{/*
Common labels
*/}}
{{- define "arc-enterprise.labels" -}}
helm.sh/chart: {{ include "arc-enterprise.chart" . }}
{{ include "arc-enterprise.selectorLabels" . }}
{{- if .Chart.AppVersion }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end }}

{{- define "arc-enterprise.selectorLabels" -}}
app.kubernetes.io/name: {{ include "arc-enterprise.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end }}

{{/*
Role-specific selector labels (for writer / reader / compactor).
Call as: include "arc-enterprise.roleSelectorLabels" (dict "ctx" . "role" "writer")
*/}}
{{- define "arc-enterprise.roleSelectorLabels" -}}
{{- include "arc-enterprise.selectorLabels" .ctx }}
app.kubernetes.io/component: {{ .role }}
{{- end }}

{{- define "arc-enterprise.roleLabels" -}}
{{- include "arc-enterprise.labels" .ctx }}
app.kubernetes.io/component: {{ .role }}
{{- end }}

{{/*
Image reference.
*/}}
{{- define "arc-enterprise.image" -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) -}}
{{- end }}

{{/*
Names for derived resources.
*/}}
{{- define "arc-enterprise.writerName" -}}
{{- printf "%s-writer" (include "arc-enterprise.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "arc-enterprise.readerName" -}}
{{- printf "%s-reader" (include "arc-enterprise.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "arc-enterprise.compactorName" -}}
{{- printf "%s-compactor" (include "arc-enterprise.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{/*
ServiceAccount name. When serviceAccount.create=true, use the explicit name or
derive one from the release; when create=false, use the explicit name or fall
back to "default" (the namespace default SA). Mirrors the common Helm pattern.
*/}}
{{- define "arc-enterprise.serviceAccountName" -}}
{{- $sa := .Values.serviceAccount | default dict -}}
{{- if $sa.create -}}
{{- default (include "arc-enterprise.fullname" .) $sa.name -}}
{{- else -}}
{{- default "default" $sa.name -}}
{{- end -}}
{{- end }}

{{- define "arc-enterprise.writerHeadlessName" -}}
{{- printf "%s-headless" (include "arc-enterprise.writerName" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "arc-enterprise.readerHeadlessName" -}}
{{- printf "%s-headless" (include "arc-enterprise.readerName" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "arc-enterprise.compactorHeadlessName" -}}
{{- printf "%s-headless" (include "arc-enterprise.compactorName" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "arc-enterprise.seaweedfsName" -}}
{{- printf "%s-seaweedfs" (include "arc-enterprise.fullname" .) | trunc 63 | trimSuffix "-" -}}
{{- end }}

{{- define "arc-enterprise.licenseSecretName" -}}
{{- if .Values.license.existingSecret -}}
{{ .Values.license.existingSecret }}
{{- else -}}
{{ printf "%s-license" (include "arc-enterprise.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end -}}
{{- end }}

{{- define "arc-enterprise.sharedSecretName" -}}
{{- if .Values.cluster.sharedSecret.existingSecret -}}
{{ .Values.cluster.sharedSecret.existingSecret }}
{{- else -}}
{{ printf "%s-shared-secret" (include "arc-enterprise.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end -}}
{{- end }}

{{- define "arc-enterprise.bootstrapTokenSecretName" -}}
{{- if .Values.auth.bootstrapToken.existingSecret -}}
{{ .Values.auth.bootstrapToken.existingSecret }}
{{- else -}}
{{ printf "%s-bootstrap-token" (include "arc-enterprise.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end -}}
{{- end }}

{{- define "arc-enterprise.seaweedfsSecretName" -}}
{{- if .Values.seaweedfs.credentials.existingSecret -}}
{{ .Values.seaweedfs.credentials.existingSecret }}
{{- else -}}
{{ printf "%s-seaweedfs-creds" (include "arc-enterprise.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end -}}
{{- end }}

{{- define "arc-enterprise.objectStorageSecretName" -}}
{{- $shared := .Values.storage.shared | default dict -}}
{{- $creds := $shared.credentials | default dict -}}
{{- if $creds.existingSecret -}}
{{ $creds.existingSecret }}
{{- else if and (eq .Values.storage.mode "shared") (not $shared.external) -}}
{{- include "arc-enterprise.seaweedfsSecretName" . -}}
{{- else -}}
{{ printf "%s-object-storage" (include "arc-enterprise.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end -}}
{{- end }}

{{/*
Whether to render the bundled SeaweedFS resources.
Only true when storage.mode=shared AND storage.shared.external=false AND seaweedfs.enabled=true.
Always compare with `eq (include ...) "true"` — Helm returns the string "true".
*/}}
{{- define "arc-enterprise.seaweedfsBundled" -}}
{{- and (eq .Values.storage.mode "shared") (not .Values.storage.shared.external) .Values.seaweedfs.enabled -}}
{{- end }}

{{/*
Shared-storage backend: "s3" (default) or "gcs" (#1105).
*/}}
{{- define "arc-enterprise.sharedBackend" -}}
{{- (.Values.storage.shared | default dict).backend | default "s3" -}}
{{- end }}

{{/*
Whether a GCS service-account key Secret is mounted ("true"/"false").
*/}}
{{- define "arc-enterprise.gcsKeyMounted" -}}
{{- $gcs := (.Values.storage.shared | default dict).gcs | default dict -}}
{{- and (eq .Values.storage.mode "shared") (eq (include "arc-enterprise.sharedBackend" .) "gcs") (ne ($gcs.credentialsSecret | default "") "") -}}
{{- end }}

{{/*
GCS key volume and mount, included by every role's StatefulSet.
*/}}
{{- define "arc-enterprise.gcsVolumeMount" -}}
{{- if eq (include "arc-enterprise.gcsKeyMounted" .) "true" }}
- name: gcs-credentials
  mountPath: /etc/arc/gcs
  readOnly: true
{{- end }}
{{- end }}

{{- define "arc-enterprise.gcsVolume" -}}
{{- if eq (include "arc-enterprise.gcsKeyMounted" .) "true" }}
- name: gcs-credentials
  secret:
    secretName: {{ .Values.storage.shared.gcs.credentialsSecret | quote }}
    defaultMode: 0400
    items:
      # Named so a wrong key fails the mount, not Arc's startup.
      - key: {{ .Values.storage.shared.gcs.credentialsKey | default "key.json" | quote }}
        path: {{ .Values.storage.shared.gcs.credentialsKey | default "key.json" | quote }}
{{- end }}
{{- end }}

{{/*
S3 endpoint — auto-populate when using bundled SeaweedFS, otherwise use whatever the operator configured.
The bundled Secret uses the same access-key / secret-key keys as an
operator-supplied external-S3 secret, so no per-source key mapping exists
any more (the bundled MinIO of earlier releases had its own root-user /
root-password keys).
*/}}
{{- define "arc-enterprise.s3Endpoint" -}}
{{- if eq (include "arc-enterprise.seaweedfsBundled" .) "true" -}}
{{ printf "http://%s:8333" (include "arc-enterprise.seaweedfsName" .) }}
{{- else -}}
{{ .Values.storage.shared.endpoint }}
{{- end -}}
{{- end }}

{{/*
Chart-wide validation is implemented in two layers:

  1. values.schema.json — types, enums, ranges, and shape checks. Helm
     validates this automatically before any template renders (best UX
     for typos and wrong types).

  2. _validation.tpl — cross-field rules that depend on lookup() or the
     combination of multiple values (e.g. "tls.existingSecret required
     when tls.enabled=true"). Invoked from writer-statefulset.yaml via
     {{- include "arc-enterprise.validate" . -}}.

Keep "arc-enterprise.validate" (and friends) in _validation.tpl — do not
add new fail() blocks in this file.
*/}}

{{/*
Role-specific scheduling fields with fallback to the global top-level values.
Call as: include "arc-enterprise.roleScheduling" (dict "ctx" . "role" "writer")
*/}}
{{- define "arc-enterprise.roleScheduling" -}}
{{- $role := index .ctx.Values .role -}}
{{- $ns := or $role.nodeSelector .ctx.Values.nodeSelector -}}
{{- $tol := or $role.tolerations .ctx.Values.tolerations -}}
{{- $aff := or $role.affinity .ctx.Values.affinity -}}
{{- with $ns }}
nodeSelector:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with $tol }}
tolerations:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- with $aff }}
affinity:
  {{- toYaml . | nindent 2 }}
{{- end }}
{{- end }}

{{/*
Common Arc cluster env vars — shared across writer/reader/compactor.
Writer-only vars (Raft bind, WAL) are emitted by the writer template instead.
Call as: include "arc-enterprise.commonClusterEnv" .
*/}}
{{- define "arc-enterprise.commonClusterEnv" -}}
- name: POD_NAME
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: ARC_CLUSTER_ENABLED
  value: "true"
- name: ARC_CLUSTER_NODE_ID
  valueFrom:
    fieldRef:
      fieldPath: metadata.name
- name: ARC_CLUSTER_CLUSTER_NAME
  value: {{ .Values.cluster.name | quote }}
- name: ARC_CLUSTER_COORDINATOR_ADDR
  value: ":9100"
- name: ARC_CLUSTER_SHARED_SECRET
  valueFrom:
    secretKeyRef:
      name: {{ include "arc-enterprise.sharedSecretName" . }}
      key: shared-secret
{{- include "arc-enterprise.licenseEnv" . }}
{{- if or .Values.auth.bootstrapToken.existingSecret .Values.auth.bootstrapToken.value }}
- name: ARC_AUTH_BOOTSTRAP_TOKEN
  valueFrom:
    secretKeyRef:
      name: {{ include "arc-enterprise.bootstrapTokenSecretName" . }}
      key: bootstrap-token
{{- end }}
{{- if .Values.cluster.tls.enabled }}
- name: ARC_CLUSTER_TLS_ENABLED
  value: "true"
- name: ARC_CLUSTER_TLS_CERT_FILE
  value: "/etc/arc/tls/tls.crt"
- name: ARC_CLUSTER_TLS_KEY_FILE
  value: "/etc/arc/tls/tls.key"
- name: ARC_CLUSTER_TLS_CA_FILE
  value: "/etc/arc/tls/ca.crt"
{{- end }}
{{- if .Values.cluster.failover.enabled }}
- name: ARC_CLUSTER_FAILOVER_ENABLED
  value: "true"
{{- end }}
{{- if eq (include "arc-enterprise.sharedMultiWriter" .) "true" }}
{{- /*
Pattern 2 multi-writer: all RoleWriter pods accept writes concurrently and
PUT to the shared object-storage bucket. Writer failover is suppressed (the
Kubernetes Service and /ready do failover). Singleton background tasks
(retention, CQ, delete, tiering migration) run on the cluster Raft leader.
Requires the shared_storage_multi_writer licence feature, at any writer
count. With storage.shared.multiWriter=false the flag is not set: one
elected primary writer takes writes, and no multi-writer licence is needed
(#1606). See docs/progress/2026-05-26-multi-writer-pattern2.md.
*/}}
- name: ARC_CLUSTER_SHARED_STORAGE_MODE
  value: "true"
{{- end }}
{{- if not .Values.telemetry.enabled }}
- name: ARC_TELEMETRY_ENABLED
  value: "false"
{{- end }}
{{- end }}

{{/*
Raft env vars. EVERY role runs Raft, not just writers: readers and the
compactor join as members too, and a node that cannot stand up a Raft
transport falls back to standalone mode and silently leaves the cluster.
The "only for writers" belief this comment used to state is what shipped
#870, and the reader gap before it.

Binding explicitly on every role also removes a hidden coupling: without
it the non-writer roles took cluster.raft_bind_addr from Arc's own default,
which happens to be the same ":9200" the writer sets here. The two were
equal only because the default was never changed.
*/}}
{{- define "arc-enterprise.raftEnv" -}}
- name: ARC_CLUSTER_RAFT_BIND_ADDR
  value: ":9200"
{{- end }}

{{/*
WAL env vars for writers. Enabled by default for Enterprise durability.
*/}}
{{- define "arc-enterprise.writerWalEnv" -}}
{{- if .Values.writer.wal.enabled }}
- name: ARC_WAL_ENABLED
  value: "true"
- name: ARC_WAL_DIRECTORY
  value: "/app/data/wal"
- name: ARC_WAL_SYNC_MODE
  value: {{ .Values.writer.wal.syncMode | quote }}
{{- /* WAL volume disk pressure (#676): 503 instead of losing writes to a full volume. */}}
- name: ARC_WAL_DISK_PRESSURE_ENABLED
  value: {{ ternary "true" "false" (ne .Values.writer.wal.diskPressureEnabled false) | quote }}
- name: ARC_WAL_DISK_MIN_FREE_MB
  value: {{ .Values.writer.wal.diskMinFreeMB | default 0 | int | quote }}
- name: ARC_WAL_MAX_DIRECTORY_MB
  value: {{ .Values.writer.wal.maxDirectoryMB | default 0 | int | quote }}
{{- end }}
{{- end }}

{{/*
Storage env vars — depends on storage.mode.
*/}}
{{- define "arc-enterprise.storageEnv" -}}
{{- if and (eq .Values.storage.mode "shared") (eq (include "arc-enterprise.sharedBackend" .) "gcs") }}
{{- $gcs := (.Values.storage.shared | default dict).gcs | default dict -}}
- name: ARC_STORAGE_BACKEND
  value: "gcs"
- name: ARC_STORAGE_GCS_BUCKET
  value: {{ .Values.storage.shared.bucket | quote }}
{{- if .Values.storage.shared.prefix }}
- name: ARC_STORAGE_GCS_PREFIX
  value: {{ .Values.storage.shared.prefix | quote }}
{{- end }}
{{- if $gcs.endpoint }}
- name: ARC_STORAGE_GCS_ENDPOINT
  value: {{ $gcs.endpoint | quote }}
{{- end }}
{{- if eq (include "arc-enterprise.gcsKeyMounted" .) "true" }}
- name: ARC_STORAGE_GCS_CREDENTIALS_FILE
  value: {{ printf "/etc/arc/gcs/%s" ($gcs.credentialsKey | default "key.json") | quote }}
{{- end }}
- name: ARC_CLUSTER_REPLICATION_ENABLED
  value: "false"
{{- else if eq .Values.storage.mode "shared" }}
{{- $creds := (.Values.storage.shared | default dict).credentials | default dict -}}
- name: ARC_STORAGE_BACKEND
  value: "s3"
- name: ARC_STORAGE_S3_BUCKET
  value: {{ .Values.storage.shared.bucket | quote }}
- name: ARC_STORAGE_S3_REGION
  value: {{ .Values.storage.shared.region | quote }}
- name: ARC_STORAGE_S3_ENDPOINT
  value: {{ include "arc-enterprise.s3Endpoint" . | quote }}
- name: ARC_STORAGE_S3_USE_SSL
  value: {{ .Values.storage.shared.useSSL | quote }}
- name: ARC_STORAGE_S3_PATH_STYLE
  value: {{ .Values.storage.shared.usePathStyle | quote }}
{{- if .Values.storage.shared.prefix }}
- name: ARC_STORAGE_S3_PREFIX
  value: {{ .Values.storage.shared.prefix | quote }}
{{- end }}
{{- if not $creds.useIRSA }}
- name: ARC_STORAGE_S3_ACCESS_KEY
  valueFrom:
    secretKeyRef:
      name: {{ include "arc-enterprise.objectStorageSecretName" . }}
      key: access-key
- name: ARC_STORAGE_S3_SECRET_KEY
  valueFrom:
    secretKeyRef:
      name: {{ include "arc-enterprise.objectStorageSecretName" . }}
      key: secret-key
{{- end }}
- name: ARC_CLUSTER_REPLICATION_ENABLED
  value: "false"
{{- else }}
- name: ARC_STORAGE_BACKEND
  value: "local"
- name: ARC_STORAGE_LOCAL_PATH
  value: "/app/data/storage"
- name: ARC_CLUSTER_REPLICATION_ENABLED
  value: "true"
- name: ARC_CLUSTER_REPLICATION_PULL_WORKERS
  value: {{ .Values.cluster.replication.pullWorkers | quote }}
- name: ARC_CLUSTER_REPLICATION_PULL_BYTES_PER_SECOND
  value: {{ .Values.cluster.replication.pullBytesPerSecond | default 0 | int64 | quote }}
- name: ARC_CLUSTER_REPLICATION_FETCH_TIMEOUT_MS
  value: {{ .Values.cluster.replication.fetchTimeoutMs | quote }}
- name: ARC_CLUSTER_REPLICATION_SERVE_TIMEOUT_MS
  value: {{ .Values.cluster.replication.serveTimeoutMs | quote }}
- name: ARC_CLUSTER_REPLICATION_CATCHUP_ENABLED
  value: {{ .Values.cluster.replication.catchup.enabled | quote }}
- name: ARC_CLUSTER_REPLICATION_CATCHUP_BARRIER_TIMEOUT_MS
  value: {{ .Values.cluster.replication.catchup.barrierTimeoutMs | quote }}
{{- end }}
{{- end }}

{{/*
Writer seed list — DNS names of all writer pods via headless service.
Used by reader and compactor for cluster discovery.
*/}}
{{- define "arc-enterprise.writerSeeds" -}}
{{- $fullname := include "arc-enterprise.writerName" . -}}
{{- $headless := include "arc-enterprise.writerHeadlessName" . -}}
{{- $replicas := int .Values.writer.replicas -}}
{{- $namespace := .Release.Namespace -}}
{{- $seeds := list -}}
{{- range $i, $e := until $replicas -}}
{{- $seeds = append $seeds (printf "%s-%d.%s.%s.svc.cluster.local:9100" $fullname $i $headless $namespace) -}}
{{- end -}}
{{ join "," $seeds }}
{{- end }}

{{/*
Writer entrypoint — wraps /arc in a sh script that sets
ARC_CLUSTER_RAFT_BOOTSTRAP=true only when POD_NAME ends in "-0".
Needed because StatefulSet env is rendered at chart-render time, not
per-pod, so we can't key bootstrap off the ordinal any other way.
Using `exec` preserves signal handling.
*/}}
{{- define "arc-enterprise.writerEntrypoint" -}}
command: ["/bin/sh","-c"]
args:
  - |
    case "$POD_NAME" in
      *-0) export ARC_CLUSTER_RAFT_BOOTSTRAP=true ;;
      *)   export ARC_CLUSTER_RAFT_BOOTSTRAP=false ;;
    esac
    cd /app && exec ./arc
{{- end }}

{{/*
"true" when this is a shared-storage install running Pattern 2 multi-writer
(storage.shared.multiWriter, default true), "false" otherwise. An explicit
false is tested with kindIs: `default` would turn false into the default.
An absent or null value (an upgrade with --reuse-values from a release
without it) means true.
*/}}
{{- define "arc-enterprise.sharedMultiWriter" -}}
{{- $shared := .Values.storage.shared | default dict -}}
{{- if ne .Values.storage.mode "shared" -}}
false
{{- else if and (kindIs "bool" $shared.multiWriter) (not $shared.multiWriter) -}}
false
{{- else -}}
true
{{- end -}}
{{- end -}}

{{/*
The Flight SQL container port (flight_sql.port), refused at render time when
it is not a valid port or collides with the HTTP (8000), coordinator (9100) or
Raft (9200) port, or when writer/reader extraEnv sets ARC_FLIGHT_SQL_*, which
would move the listener away from the container and Service ports.
*/}}
{{- define "arc-enterprise.flightSqlPort" -}}
{{- $p := int .Values.flightSql.port -}}
{{- if or (lt $p 1) (gt $p 65535) -}}
{{- fail (printf "flightSql.port must be between 1 and 65535 (got %d)" $p) -}}
{{- end -}}
{{- if has $p (list 8000 9100 9200) -}}
{{- fail (printf "flightSql.port %d collides with an Arc port (8000 HTTP, 9100 coordinator, 9200 Raft)" $p) -}}
{{- end -}}
{{- range $role := list "writer" "reader" -}}
{{- range (index $.Values $role).extraEnv -}}
{{- if hasPrefix "ARC_FLIGHT_SQL_" (toString .name) -}}
{{- fail (printf "set the Flight SQL listener with flightSql.*, not %s.extraEnv (%s): the container and Service ports follow flightSql.port" $role .name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $p -}}
{{- end -}}

{{/*
PodDisruptionBudget settings for one role, as JSON:
  {"enabled": bool, "field": "maxUnavailable"|"minAvailable", "value": int|string, "explicitBoth": bool}
Call as: include "arc-enterprise.pdbSpec" (dict "ctx" . "role" "writer") | fromJson

No `default` on these values: it would turn an explicit false into true and
an explicit 0 into 1 (maxUnavailable: 0 is a legitimate "freeze voluntary
evictions"). A missing or null block, as an upgrade with --reuse-values from
a chart without it leaves, means enabled with maxUnavailable 1.
*/}}
{{- define "arc-enterprise.pdbSpec" -}}
{{- $pdb := .ctx.Values.podDisruptionBudget | default dict -}}
{{- $r := index $pdb .role | default dict -}}
{{- $on := true -}}
{{- if and (kindIs "bool" $pdb.enabled) (not $pdb.enabled) -}}{{- $on = false -}}{{- end -}}
{{- if and (kindIs "bool" $r.enabled) (not $r.enabled) -}}{{- $on = false -}}{{- end -}}
{{- $hasMin := and (hasKey $r "minAvailable") (not (kindIs "invalid" $r.minAvailable)) -}}
{{- $hasMax := and (hasKey $r "maxUnavailable") (not (kindIs "invalid" $r.maxUnavailable)) -}}
{{- $field := "maxUnavailable" -}}
{{- $value := 1 -}}
{{- if $hasMin -}}
{{- $field = "minAvailable" -}}{{- $value = $r.minAvailable -}}
{{- else if $hasMax -}}
{{- $value = $r.maxUnavailable -}}
{{- end -}}
{{- if not (kindIs "string" $value) -}}{{- $value = int $value -}}{{- end -}}
{{- dict "enabled" $on "field" $field "value" $value "explicitBoth" (and $hasMin $hasMax) | toJson -}}
{{- end -}}

{{/*
The roles that get a PodDisruptionBudget: every role whose StatefulSet the
chart renders. Readers always exist (the schema requires one or more).
*/}}
{{- define "arc-enterprise.pdbRoles" -}}
{{- $roles := list "writer" "reader" -}}
{{- if .Values.compactor.enabled -}}{{- $roles = append $roles "compactor" -}}{{- end -}}
{{- $roles | toJson -}}
{{- end -}}
Offline licence file (#1996): "true" when license.file.existingSecret or
license.file.content is set. Arc then verifies the licence from the file
alone (ARC_LICENSE_FILE_PATH wins over a key), so no ARC_LICENSE_KEY is set.
*/}}
{{- define "arc-enterprise.licenseFileSet" -}}
{{- $f := (.Values.license | default dict).file | default dict -}}
{{- or (ne ($f.existingSecret | default "") "") (ne ($f.content | default "") "") -}}
{{- end }}

{{- define "arc-enterprise.licenseFileSecretName" -}}
{{- $f := (.Values.license | default dict).file | default dict -}}
{{- if $f.existingSecret -}}
{{ $f.existingSecret }}
{{- else -}}
{{ printf "%s-license-file" (include "arc-enterprise.fullname" .) | trunc 63 | trimSuffix "-" }}
{{- end -}}
{{- end }}

{{- define "arc-enterprise.licenseFileKey" -}}
{{- ((.Values.license | default dict).file | default dict).secretKey | default "license.json" -}}
{{- end }}

{{/*
The licence env var: the file path when a licence file is configured,
otherwise the key from its Secret (unchanged from earlier charts).
*/}}
{{- define "arc-enterprise.licenseEnv" -}}
{{- if eq (include "arc-enterprise.licenseFileSet" .) "true" }}
- name: ARC_LICENSE_FILE_PATH
  value: {{ printf "/etc/arc/license/%s" (include "arc-enterprise.licenseFileKey" .) | quote }}
{{- else }}
- name: ARC_LICENSE_KEY
  valueFrom:
    secretKeyRef:
      name: {{ include "arc-enterprise.licenseSecretName" . }}
      key: license-key
{{- end }}
{{- end }}

{{/*
Licence file volume and mount, included by writer, reader and compactor.
Mode 0444: Arc runs as a non-root user, and with 0440 the file would be
readable only through podSecurityContext.fsGroup; an override without one
would leave every pod unlicensed and, on local storage, silently standalone
(#2005). Only the named key is projected, so a wrong secretKey fails the
mount rather than Arc's startup.
*/}}
{{- define "arc-enterprise.licenseFileVolumeMount" -}}
{{- if eq (include "arc-enterprise.licenseFileSet" .) "true" }}
- name: license-file
  mountPath: /etc/arc/license
  readOnly: true
{{- end }}
{{- end }}

{{- define "arc-enterprise.licenseFileVolume" -}}
{{- if eq (include "arc-enterprise.licenseFileSet" .) "true" }}
- name: license-file
  secret:
    secretName: {{ include "arc-enterprise.licenseFileSecretName" . | quote }}
    defaultMode: 0444
    items:
      - key: {{ include "arc-enterprise.licenseFileKey" . | quote }}
        path: {{ include "arc-enterprise.licenseFileKey" . | quote }}
{{- end }}
{{- end }}

{{/*
Pod annotations for Arc's roles: podAnnotations, plus a checksum of a
chart-managed licence file, so renewing it with --set-file rolls the pods
(Arc reads the file once, at start).
*/}}
{{- define "arc-enterprise.podAnnotations" -}}
{{- $a := deepCopy (.Values.podAnnotations | default dict) -}}
{{- $f := (.Values.license | default dict).file | default dict -}}
{{- if and (not $f.existingSecret) $f.content -}}
{{- $_ := set $a "checksum/license-file" ($f.content | sha256sum) -}}
{{- end -}}
{{- toYaml $a -}}
{{- end }}

{{/*
Writer podManagementPolicy (#1995): OrderedReady (the default, rendered as
no field, so earlier releases' manifests are unchanged) or Parallel.
*/}}
{{- define "arc-enterprise.writerPodManagementPolicy" -}}
{{- .Values.writer.podManagementPolicy | default "OrderedReady" -}}
{{- end -}}

{{/*
S3 CA bundle (#2050): a PEM bundle from an existing Secret or ConfigMap,
mounted for Arc's storage.s3_ca_cert_file / tiered_storage.cold.s3_ca_cert_file
(Arc 27.01.1+, #2045). Every access guards a nil storage.s3CaBundle: a
--reuse-values upgrade from an older chart does not carry the new default.
*/}}
{{- define "arc-enterprise.s3CaBundleSet" -}}
{{- $b := (.Values.storage | default dict).s3CaBundle | default dict -}}
{{- or (ne ($b.existingSecret | default "") "") (ne ($b.existingConfigMap | default "") "") -}}
{{- end }}

{{- define "arc-enterprise.s3CaBundleKey" -}}
{{- ((.Values.storage | default dict).s3CaBundle | default dict).key | default "ca.crt" -}}
{{- end }}

{{- define "arc-enterprise.s3CaBundlePath" -}}
{{- printf "/etc/arc/s3-ca/%s" (include "arc-enterprise.s3CaBundleKey" .) -}}
{{- end }}

{{- define "arc-enterprise.s3CaBundleColdTier" -}}
{{- and (eq (include "arc-enterprise.s3CaBundleSet" .) "true") (((.Values.storage | default dict).s3CaBundle | default dict).coldTier | default false) -}}
{{- end }}

{{/*
Whether ARC_STORAGE_S3_CA_CERT_FILE is set: an S3 primary (shared mode, s3
backend) that is external, or any S3 primary when the cold tier takes the
bundle too. Arc requires the primary and cold keys to name the same file when
both tiers are S3 (internal/config/s3_ca.go), and the chart always runs the
bundled SeaweedFS as storage.backend=s3, so with coldTier the primary key is
set even there (harmless on its plain-HTTP endpoint).
*/}}
{{- define "arc-enterprise.s3CaBundlePrimary" -}}
{{- $primaryS3 := and (eq .Values.storage.mode "shared") (eq (include "arc-enterprise.sharedBackend" .) "s3") -}}
{{- $external := (.Values.storage.shared | default dict).external | default false -}}
{{- and (eq (include "arc-enterprise.s3CaBundleSet" .) "true") $primaryS3 (or $external (eq (include "arc-enterprise.s3CaBundleColdTier" .) "true")) -}}
{{- end }}

{{- define "arc-enterprise.s3CaBundleEnv" -}}
{{- if eq (include "arc-enterprise.s3CaBundlePrimary" .) "true" }}
- name: ARC_STORAGE_S3_CA_CERT_FILE
  value: {{ include "arc-enterprise.s3CaBundlePath" . | quote }}
{{- end }}
{{- if eq (include "arc-enterprise.s3CaBundleColdTier" .) "true" }}
- name: ARC_TIERED_STORAGE_COLD_S3_CA_CERT_FILE
  value: {{ include "arc-enterprise.s3CaBundlePath" . | quote }}
{{- end }}
{{- end }}

{{/*
Mounted as a single file (subPath), not a directory. DuckDB stores
ca_cert_file with symlinks resolved, and a Secret/ConfigMap directory mount
updates by repointing its ..data symlink and deleting the old target: every
S3 query would then fail until the pod restarts. A subPath file never
updates; a CA change takes a pod restart, which Arc needs anyway (its S3
client loads the bundle once).
*/}}
{{- define "arc-enterprise.s3CaBundleVolumeMount" -}}
{{- if eq (include "arc-enterprise.s3CaBundleSet" .) "true" }}
- name: s3-ca-bundle
  mountPath: {{ include "arc-enterprise.s3CaBundlePath" . | quote }}
  subPath: {{ include "arc-enterprise.s3CaBundleKey" . | quote }}
  readOnly: true
{{- end }}
{{- end }}

{{- define "arc-enterprise.s3CaBundleVolume" -}}
{{- if eq (include "arc-enterprise.s3CaBundleSet" .) "true" }}
{{- $b := .Values.storage.s3CaBundle -}}
{{- $key := include "arc-enterprise.s3CaBundleKey" . }}
- name: s3-ca-bundle
  {{- if $b.existingSecret }}
  secret:
    secretName: {{ $b.existingSecret | quote }}
  {{- else }}
  configMap:
    name: {{ $b.existingConfigMap | quote }}
  {{- end }}
    defaultMode: 0444
    items:
      # Named so a wrong key fails the mount, not Arc's startup.
      - key: {{ $key | quote }}
        path: {{ $key | quote }}
{{- end }}
{{- end }}
