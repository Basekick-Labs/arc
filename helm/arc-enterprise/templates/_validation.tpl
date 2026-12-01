{{/* vim: set filetype=mustache: */}}

{{/*
Cross-field validation — rules that can't be expressed in values.schema.json
because they depend on the combination of multiple values, or on the
presence of an existing Kubernetes Secret.

Type / enum / range validation lives in values.schema.json and runs before
any template is rendered.

Called once at the top of writer-statefulset.yaml (every install renders
that template, so validation fires exactly once).
*/}}

{{- define "arc-enterprise.validate" -}}
{{- include "arc-enterprise.validate.writerReplicas" . -}}
{{- include "arc-enterprise.validate.license" . -}}
{{- include "arc-enterprise.validate.sharedSecret" . -}}
{{- include "arc-enterprise.validate.tls" . -}}
{{- include "arc-enterprise.validate.bootstrapToken" . -}}
{{- /* Mode/shape checks (IRSA-with-bundled and external creds) run before
     the bundled-credentials check, so an operator who misconfigured the
     mode gets the pointed message, not a generic missing-creds one. */ -}}
{{- include "arc-enterprise.validate.externalStorageCredentials" . -}}
{{- include "arc-enterprise.validate.seaweedfsCredentials" . -}}
{{- include "arc-enterprise.validate.podDisruptionBudget" . -}}
{{- end }}

{{/*
Forbid writer.replicas=2 with an explanatory message. JSON Schema can't
carry custom error strings, so this one stays in a fail() for UX —
anything else (type, minimum) is caught by values.schema.json first.
*/}}
{{- define "arc-enterprise.validate.writerReplicas" -}}
{{- if eq (int .Values.writer.replicas) 2 -}}
{{- fail "writer.replicas=2 offers no failure tolerance: writers are the Raft voters, so losing one leaves no quorum and no leader, and it also consumes the only ingest spare. Use 1 (dev) or 3+ (HA)." -}}
{{- end -}}
{{- end }}

{{/*
License key is required unless an existing Secret (chart-managed from a
prior install, or operator-supplied) already contains it.
*/}}
{{- define "arc-enterprise.validate.license" -}}
{{- if and (not .Values.license.existingSecret) (not .Values.license.key) -}}
{{- $existing := lookup "v1" "Secret" .Release.Namespace (include "arc-enterprise.licenseSecretName" .) -}}
{{- if not $existing -}}
{{- fail "license.key is required (or set license.existingSecret)" -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
Cluster shared secret is required on every install. Skip on upgrade when
the Secret already exists and neither new value nor existingSecret were
provided (i.e. `helm upgrade --reuse-values` without touching it).
*/}}
{{- define "arc-enterprise.validate.sharedSecret" -}}
{{- if and (not .Values.cluster.sharedSecret.existingSecret) (not .Values.cluster.sharedSecret.value) -}}
{{- $existing := lookup "v1" "Secret" .Release.Namespace (include "arc-enterprise.sharedSecretName" .) -}}
{{- if not $existing -}}
{{- fail "cluster.sharedSecret.value is required (or set cluster.sharedSecret.existingSecret)" -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
TLS requires the operator to have created the cert Secret themselves —
the chart does not generate certificates. Enforced only when TLS is on.
*/}}
{{- define "arc-enterprise.validate.tls" -}}
{{- if and .Values.cluster.tls.enabled (not .Values.cluster.tls.existingSecret) -}}
{{- fail "cluster.tls.existingSecret is required when cluster.tls.enabled=true" -}}
{{- end -}}
{{- end }}

{{/*
Arc refuses to start with a bootstrap token shorter than 32 characters
(#1915); failing at render time says so before any pod crash-loops. Checked
only when the chart creates the Secret from the value: a short value in an
existingSecret stops Arc at startup instead.
*/}}
{{- define "arc-enterprise.validate.bootstrapToken" -}}
{{- if and (not .Values.auth.bootstrapToken.existingSecret) .Values.auth.bootstrapToken.value -}}
{{- if lt (len (trim .Values.auth.bootstrapToken.value)) 32 -}}
{{- fail "auth.bootstrapToken.value must be at least 32 characters long" -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
Bundled SeaweedFS must have credentials — no weak defaults, and the 4.x S3
gateway denies anonymous writes anyway. Only enforced when SeaweedFS is
actually rendered (shared mode + not external).
*/}}
{{- define "arc-enterprise.validate.seaweedfsCredentials" -}}
{{- if eq (include "arc-enterprise.seaweedfsBundled" .) "true" -}}
{{- if and (not .Values.seaweedfs.credentials.existingSecret) (or (not .Values.seaweedfs.credentials.accessKey) (not .Values.seaweedfs.credentials.secretKey)) -}}
{{- $existing := lookup "v1" "Secret" .Release.Namespace (include "arc-enterprise.seaweedfsSecretName" .) -}}
{{- if not $existing -}}
{{- fail "seaweedfs.credentials.accessKey and secretKey are required (or set seaweedfs.credentials.existingSecret)" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
External S3 / Azure requires the operator to provide credentials.
Only enforced when shared storage is explicitly external.
*/}}
{{- define "arc-enterprise.validate.externalStorageCredentials" -}}
{{/*
  Default the nested maps to empty dicts: in local mode an operator's values
  file may omit storage.shared entirely, and Go templates evaluate every `and`
  argument (no short-circuit), so a bare .Values.storage.shared.credentials.X
  would nil-panic. Wrap all credential checks in the mode=="shared" gate.
*/}}
{{- $shared := .Values.storage.shared | default dict -}}
{{- $creds := $shared.credentials | default dict -}}
{{- $backend := include "arc-enterprise.sharedBackend" . -}}
{{- $gcsCfg := $shared.gcs | default dict -}}
{{- if and (ne .Values.storage.mode "shared") $gcsCfg.credentialsSecret -}}
{{- fail "storage.shared.gcs.credentialsSecret applies to storage.mode=shared only; for a GCS cold tier in local mode use Workload Identity (serviceAccount annotations) or writer/reader/compactor extraEnv" -}}
{{- end -}}
{{- if and (eq .Values.storage.mode "shared") (not (has $backend (list "s3" "gcs"))) -}}
{{- fail (printf "storage.shared.backend %q is invalid; must be \"s3\" or \"gcs\"" $backend) -}}
{{- end -}}
{{- if and (eq .Values.storage.mode "shared") (eq $backend "gcs") -}}
{{/*
  GCS (#1105): there is no bundled GCS, and the S3 credential settings do not
  apply. Credentials come from Workload Identity (serviceAccount annotations)
  or the key Secret in storage.shared.gcs.credentialsSecret.
*/}}
{{- if not $shared.external -}}
{{- fail "storage.shared.backend=gcs requires storage.shared.external=true (there is no bundled GCS)" -}}
{{- end -}}
{{- if not $shared.bucket -}}
{{- fail "storage.shared.backend=gcs requires storage.shared.bucket" -}}
{{- end -}}
{{- if or $creds.useIRSA $creds.existingSecret $creds.accessKey $creds.secretKey -}}
{{- fail "storage.shared.credentials apply to backend=s3 only; for gcs use storage.shared.gcs.credentialsSecret or Workload Identity" -}}
{{- end -}}
{{- if $shared.endpoint -}}
{{- fail "storage.shared.endpoint is the S3 endpoint; for gcs set storage.shared.gcs.endpoint" -}}
{{- end -}}
{{- else if eq .Values.storage.mode "shared" -}}
{{/*
  IRSA makes sense only for external S3. With bundled SeaweedFS (external=false)
  the chart would omit the S3 cred env vars and Arc would fall back to the AWS
  credential chain, which can't authenticate to the local SeaweedFS — a broken
  deployment. Fail fast.
*/}}
{{- if and $creds.useIRSA (not $shared.external) -}}
{{- fail "storage.shared.credentials.useIRSA=true requires storage.shared.external=true (IRSA is for external S3; bundled SeaweedFS needs static credentials)" -}}
{{- end -}}
{{- if $shared.external -}}
{{- if $creds.useIRSA -}}
{{/*
  IRSA needs no static creds. Only enforce the role-arn annotation when the
  chart CREATES the ServiceAccount — that's the only case where the annotation
  in values is how the role gets attached. With serviceAccount.create=false the
  SA is managed externally (Terraform/eksctl) and already annotated, and
  useIRSA also covers EC2 instance profiles / env credentials which need no
  annotation at all — so don't block those valid patterns.
*/}}
{{- $sa := .Values.serviceAccount | default dict -}}
{{- if $sa.create -}}
{{- $ann := $sa.annotations | default dict -}}
{{- if not (index $ann "eks.amazonaws.com/role-arn") -}}
{{- fail "storage.shared.credentials.useIRSA=true with serviceAccount.create=true requires serviceAccount.annotations.\"eks.amazonaws.com/role-arn\" (the IAM role Arc assumes for S3)" -}}
{{- end -}}
{{- end -}}
{{- else -}}
{{- if and (not $creds.existingSecret) (or (not $creds.accessKey) (not $creds.secretKey)) -}}
{{- $existing := lookup "v1" "Secret" .Release.Namespace (include "arc-enterprise.objectStorageSecretName" .) -}}
{{- if not $existing -}}
{{- fail "storage.shared.credentials.accessKey/secretKey are required when storage.shared.external=true (or set storage.shared.credentials.existingSecret, or storage.shared.credentials.useIRSA=true)" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
PodDisruptionBudgets (#1994).
- minAvailable and maxUnavailable on the same role is an error, not a silent
  choice.
- A writer budget must keep a Raft quorum: with n >= 3 writers, at most
  (n-1)/2 may be evicted at once. Kubernetes rounds percentages up, for both
  fields, so they are rounded up here too.
- unhealthyPodEvictionPolicy needs Kubernetes 1.27 or later; older API
  servers reject or drop the field.
- A pod selected by two PDBs cannot be evicted at all (the eviction API
  refuses it). An existing PDB in the namespace, not owned by this release,
  that selects a role's pods fails the install with the way out. `lookup` is
  empty under `helm template` and client-side dry runs, so this part runs
  only against a cluster.
*/}}
{{- define "arc-enterprise.validate.podDisruptionBudget" -}}
{{- $pdb := .Values.podDisruptionBudget | default dict -}}
{{- with $pdb.unhealthyPodEvictionPolicy -}}
{{- if semverCompare "<1.27.0-0" $.Capabilities.KubeVersion.Version -}}
{{- fail (printf "podDisruptionBudget.unhealthyPodEvictionPolicy needs Kubernetes 1.27 or later; this cluster is %s. Remove the value." $.Capabilities.KubeVersion.Version) -}}
{{- end -}}
{{- end -}}
{{- range $role := include "arc-enterprise.pdbRoles" . | fromJsonArray -}}
{{- $s := include "arc-enterprise.pdbSpec" (dict "ctx" $ "role" $role) | fromJson -}}
{{- if $s.enabled -}}
{{- if $s.explicitBoth -}}
{{- fail (printf "podDisruptionBudget.%s: set minAvailable or maxUnavailable, not both." $role) -}}
{{- end -}}
{{- if eq $role "writer" -}}
{{- $n := int $.Values.writer.replicas -}}
{{- if ge $n 3 -}}
{{- $allowed := 0 -}}
{{- if kindIs "string" $s.value -}}
{{- $scaled := div (add (mul $n (int (trimSuffix "%" $s.value))) 99) 100 -}}
{{- $allowed = ternary $scaled (sub $n $scaled) (eq $s.field "maxUnavailable") -}}
{{- else -}}
{{- $allowed = ternary (int $s.value) (sub $n (int $s.value)) (eq $s.field "maxUnavailable") -}}
{{- end -}}
{{- $tolerated := div (sub $n 1) 2 -}}
{{- if gt (int $allowed) (int $tolerated) -}}
{{- fail (printf "podDisruptionBudget.writer: %s=%v lets %d of %d writers be evicted at once, and a Raft quorum survives only %d. Writers are the Raft voters." $s.field $s.value (int $allowed) $n $tolerated) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $podLabels := include "arc-enterprise.roleLabels" (dict "ctx" $ "role" $role) | fromYaml -}}
{{- $existing := lookup "policy/v1" "PodDisruptionBudget" $.Release.Namespace "" | default dict -}}
{{- range $other := $existing.items | default list -}}
{{- $ann := $other.metadata.annotations | default dict -}}
{{- if ne (index $ann "meta.helm.sh/release-name" | default "") $.Release.Name -}}
{{- $sel := $other.spec.selector | default dict -}}
{{- if not $sel.matchExpressions -}}
{{- $matches := true -}}
{{- range $k, $v := $sel.matchLabels | default dict -}}
{{- if ne (toString (index $podLabels $k | default "")) (toString $v) -}}{{- $matches = false -}}{{- end -}}
{{- end -}}
{{- if $matches -}}
{{- fail (printf "PodDisruptionBudget %q in namespace %s already selects the %s pods. A pod selected by two budgets cannot be evicted, so node drains would stall. Delete %q (this chart now creates %q), or set podDisruptionBudget.%s.enabled=false to keep yours." $other.metadata.name $.Release.Namespace $role $other.metadata.name (include (printf "arc-enterprise.%sName" $role) $) $role) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end }}
