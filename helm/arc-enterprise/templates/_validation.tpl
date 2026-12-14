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
{{- include "arc-enterprise.validate.s3CaBundle" . -}}
{{- include "arc-enterprise.validate.writerPodManagement" . -}}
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
A licence is required: a key (license.key or license.existingSecret) or an
offline licence file (license.file.*, #1996), not both, and not through a
role's extraEnv.
*/}}
{{- define "arc-enterprise.validate.license" -}}
{{- $lic := .Values.license | default dict -}}
{{- $f := $lic.file | default dict -}}
{{- $file := eq (include "arc-enterprise.licenseFileSet" .) "true" -}}
{{- $keySource := or $lic.existingSecret $lic.key -}}
{{- range $role := list "writer" "reader" "compactor" -}}
{{- range (index $.Values $role).extraEnv -}}
{{- if hasPrefix "ARC_LICENSE_" (toString .name) -}}
{{- fail (printf "set the licence with license.key, license.existingSecret or license.file.*, not %s.extraEnv (%s)" $role .name) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- if and $file $keySource -}}
{{- fail "set a licence key (license.key / license.existingSecret) or a licence file (license.file.*), not both: Arc uses the file and ignores the key. On an upgrade with --reuse-values, clear the one you are leaving with --set license.key= --set license.existingSecret= (or --set license.file.existingSecret= --set license.file.content=)." -}}
{{- end -}}
{{- if and $f.existingSecret $f.content -}}
{{- fail "set license.file.existingSecret or license.file.content, not both" -}}
{{- end -}}
{{- /* No lookup fallback for a Secret left by an earlier install: the
     chart-managed one is rendered only while license.key is set, so an
     upgrade that clears the key deletes it. (A second copy of this check in
     secret-shared-secret.yaml refused every key-less install whatever the
     lookup returned, so the fallback never took effect.) */ -}}
{{- if and (not $file) (not $keySource) -}}
{{- fail "a licence is required: set license.key, license.existingSecret, or an offline licence file with license.file.existingSecret or --set-file license.file.content=<file>" -}}
{{- end -}}
{{- if and (not $f.existingSecret) $f.content -}}
{{- include "arc-enterprise.validate.licenseFileContent" $f.content -}}
{{- end -}}
{{- end }}

{{/*
An offline licence file passed as license.file.content: JSON with
license_file (base64 of the signed licence) and license_signature. The
signature is Arc's to check; the chart refuses what cannot work on
Kubernetes:
a file bound to one machine (machine_fingerprint), whose fingerprint (MAC
addresses, CPU count) differs on every pod, so it would leave Arc
unlicensed. Expiry is Arc's to judge, not the chart's: a paid licence keeps
working through a grace period after expires_at, and a render-time clock
check would stop an installed release from upgrading at all once the date
passed. On a multi-writer cluster that stops it;
on local storage or a single-writer shared cluster it runs as standalone
nodes, with only a warning.
*/}}
{{- define "arc-enterprise.validate.licenseFileContent" -}}
{{- $doc := fromJson . -}}
{{- if or (not (kindIs "string" $doc.license_file)) (not (kindIs "string" $doc.license_signature)) (not $doc.license_file) (not $doc.license_signature) -}}
{{- fail "license.file.content is not an Arc offline licence file (JSON with license_file and license_signature)" -}}
{{- end -}}
{{- $signed := $doc.license_file | b64dec | fromJson -}}
{{- if hasKey $signed "Error" -}}
{{- fail "license.file.content: license_file does not decode to a licence" -}}
{{- end -}}
{{- if $signed.machine_fingerprint -}}
{{- fail "license.file.content is bound to one machine (machine_fingerprint). On Kubernetes every pod has its own fingerprint, so it cannot verify: use an unbound (site) licence file." -}}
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
{{- fail (printf "podDisruptionBudget.%s: set minAvailable or maxUnavailable, not both. To switch fields on an upgrade with --reuse-values, clear the other one, e.g. --set podDisruptionBudget.%s.maxUnavailable=null." $role $role) -}}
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
{{- $sts := include (printf "arc-enterprise.%sName" $role) $ -}}
{{- $ours := list (include "arc-enterprise.writerName" $) (include "arc-enterprise.readerName" $) (include "arc-enterprise.compactorName" $) -}}
{{- $existing := lookup "policy/v1" "PodDisruptionBudget" $.Release.Namespace "" | default dict -}}
{{- range $other := $existing.items | default list -}}
{{- $ann := $other.metadata.annotations | default dict -}}
{{- $mine := and (has $other.metadata.name $ours) (eq (index $ann "meta.helm.sh/release-name" | default "") $.Release.Name) -}}
{{- if and (not $mine) (eq (include "arc-enterprise.pdbSelects" (dict "sel" $other.spec.selector "labels" $podLabels "sts" $sts)) "true") -}}
{{- fail (printf "PodDisruptionBudget %q in namespace %s already selects the %s pods. A pod selected by two budgets cannot be evicted, so node drains would stall. Delete %q (this chart now creates %q), or set podDisruptionBudget.%s.enabled=false to keep yours." $other.metadata.name $.Release.Namespace $role $other.metadata.name $sts $role) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
"true" when a PodDisruptionBudget selector selects at least one pod of a
StatefulSet whose pods carry $labels, as policy/v1 evaluates it: a missing
selector selects nothing, an empty one selects everything. Labels the
StatefulSet controller adds to each pod (pod-name, pod-index,
controller-revision-hash) are matched against what they can be.
Call as: include "arc-enterprise.pdbSelects" (dict "sel" $selector "labels" $podLabels "sts" $statefulSetName)
*/}}
{{- define "arc-enterprise.pdbSelects" -}}
{{- $sel := .sel -}}
{{- $labels := .labels -}}
{{- $podName := printf "^%s-[0-9]+$" (regexQuoteMeta .sts) -}}
{{- $dynamic := list "statefulset.kubernetes.io/pod-name" "apps.kubernetes.io/pod-index" "controller-revision-hash" -}}
{{- $ok := true -}}
{{- if kindIs "invalid" $sel -}}
{{- $ok = false -}}
{{- else -}}
{{- range $k, $v := $sel.matchLabels | default dict -}}
{{- $v = toString $v -}}
{{- if eq $k "statefulset.kubernetes.io/pod-name" -}}
{{- if not (regexMatch $podName $v) -}}{{- $ok = false -}}{{- end -}}
{{- else if eq $k "apps.kubernetes.io/pod-index" -}}
{{- if not (regexMatch "^[0-9]+$" $v) -}}{{- $ok = false -}}{{- end -}}
{{- else if eq $k "controller-revision-hash" -}}
{{- else if not (and (hasKey $labels $k) (eq (toString (index $labels $k)) $v)) -}}
{{- $ok = false -}}
{{- end -}}
{{- end -}}
{{- range $e := $sel.matchExpressions | default list -}}
{{- $k := $e.key -}}
{{- $vals := list -}}
{{- range $x := $e.values | default list -}}{{- $vals = append $vals (toString $x) -}}{{- end -}}
{{- if has $k $dynamic -}}
{{- if eq $e.operator "DoesNotExist" -}}{{- $ok = false -}}{{- end -}}
{{- if eq $e.operator "In" -}}
{{- $any := false -}}
{{- range $x := $vals -}}
{{- if or (eq $k "controller-revision-hash") (and (eq $k "statefulset.kubernetes.io/pod-name") (regexMatch $podName $x)) (and (eq $k "apps.kubernetes.io/pod-index") (regexMatch "^[0-9]+$" $x)) -}}{{- $any = true -}}{{- end -}}
{{- end -}}
{{- if not $any -}}{{- $ok = false -}}{{- end -}}
{{- end -}}
{{- else -}}
{{- $present := hasKey $labels $k -}}
{{- $val := toString (index $labels $k | default "") -}}
{{- if eq $e.operator "In" -}}
{{- if not (and $present (has $val $vals)) -}}{{- $ok = false -}}{{- end -}}
{{- else if eq $e.operator "NotIn" -}}
{{- if and $present (has $val $vals) -}}{{- $ok = false -}}{{- end -}}
{{- else if eq $e.operator "Exists" -}}
{{- if not $present -}}{{- $ok = false -}}{{- end -}}
{{- else if eq $e.operator "DoesNotExist" -}}
{{- if $present -}}{{- $ok = false -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $ok -}}
{{- end -}}

{{/*
Writer podManagementPolicy (#1995), checked against the live StatefulSet.
`lookup` is empty under `helm template`, client-side dry runs and Argo CD,
so this runs only against a cluster.
- Kubernetes refuses to change podManagementPolicy on an existing
  StatefulSet; say how to migrate instead of letting the upgrade fail
  half-way with "updates to statefulset spec ... are forbidden".
- writer.replicas is also in every writer's seed list, so changing it
  restarts a remaining writer. Under Parallel that restart and the removal
  of the dropped writers happen at once, and the stopping voters can take
  the Raft quorum with them (a 3 -> 1 drop lost it for good in testing). So
  under Parallel writers are never scaled down; switch to OrderedReady,
  which removes one at a time, first.
- While the writer StatefulSet is missing (the orphan step of that switch),
  writer.replicas must not change: nothing else would check the drop.
*/}}
{{- define "arc-enterprise.validate.writerPodManagement" -}}
{{- $name := include "arc-enterprise.writerName" . -}}
{{- $live := lookup "apps/v1" "StatefulSet" .Release.Namespace $name | default dict -}}
{{- $orphans := list -}}
{{- if not $live.spec -}}
{{- /* Ordinals are contiguous from 0: stop at the first missing pod, so a
     fresh install costs one GET. */ -}}
{{- $more := true -}}
{{- range $i := until 16 -}}
{{- if $more -}}
{{- $p := lookup "v1" "Pod" $.Release.Namespace (printf "%s-%d" $name $i) | default dict -}}
{{- if $p.metadata -}}{{- $orphans = append $orphans $i -}}{{- else -}}{{- $more = false -}}{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $msg := include "arc-enterprise.writerPodManagementCheck" (dict "ctx" . "live" $live "orphans" $orphans "name" $name) -}}
{{- if $msg -}}{{- fail $msg -}}{{- end -}}
{{- end }}

{{/*
The check itself, without the lookups, so it can be tested: returns the
refusal, or nothing. "orphans" lists the ordinals of writer pods that exist
while the StatefulSet does not (checked up to ordinal 15).
Call as: include "arc-enterprise.writerPodManagementCheck" (dict "ctx" . "live" $statefulSet "orphans" (list 0 1 2) "name" $name)
*/}}
{{- define "arc-enterprise.writerPodManagementCheck" -}}
{{- $ctx := .ctx -}}
{{- $ns := $ctx.Release.Namespace -}}
{{- $want := include "arc-enterprise.writerPodManagementPolicy" $ctx -}}
{{- $next := int $ctx.Values.writer.replicas -}}
{{- $live := .live | default dict -}}
{{- $orphans := .orphans | default list -}}
{{- if $live.spec -}}
{{- $has := $live.spec.podManagementPolicy | default "OrderedReady" -}}
{{- $n := int ($live.spec.replicas | default 1) -}}
{{- if ne $has $want -}}
{{- if ($live.metadata | default dict).deletionTimestamp -}}
{{- printf "StatefulSet %s is being deleted. Wait until it is gone (kubectl -n %s get statefulset %s), then run this upgrade again." .name $ns .name -}}
{{- else -}}
{{- printf "writer.podManagementPolicy is %s, but StatefulSet %s was created with %s, and Kubernetes cannot change it in place. To switch: (1) upgrade to this chart version with writer.podManagementPolicy=%s; (2) kubectl -n %s delete statefulset %s --cascade=orphan (the writer pods and volumes stay); (3) run this upgrade again, with the same chart version and every other value unchanged, writer.replicas=%d included: the new StatefulSet adopts the running pods without restarting them. Do not drain nodes between (2) and (3), and keep that window short: a writer that stops in it is not replaced." $want .name $has $has $ns .name $n -}}
{{- end -}}
{{- else if and (eq $want "Parallel") (lt $next $n) -}}
{{- printf "writer.replicas %d -> %d with writer.podManagementPolicy=Parallel: the removed writers would stop together, and the changed seed list restarts a remaining writer at the same moment, which can lose the Raft quorum. Switch to OrderedReady first (it removes writers one at a time), then scale down." $n $next -}}
{{- end -}}
{{- else if $orphans -}}
{{- $have := len $orphans -}}
{{- if ne $next $have -}}
{{- printf "StatefulSet %s does not exist, but %d writer pods do (the --cascade=orphan step of a podManagementPolicy switch). Re-create it with writer.replicas=%d, the number of writers running; change the count in a later upgrade." .name $have $have -}}
{{- end -}}
{{- end -}}
{{- end }}

{{/*
storage.s3CaBundle (#2050). Refuses a bundle nothing would read, a cold-tier
setup Arc itself would refuse at startup (it requires the primary and cold
keys to name the same file when both tiers are S3), the same variables in a
role's extraEnv, and a primary-only bundle on a plain-HTTP endpoint.
*/}}
{{- define "arc-enterprise.validate.s3CaBundle" -}}
{{- $b := (.Values.storage | default dict).s3CaBundle | default dict -}}
{{- $set := eq (include "arc-enterprise.s3CaBundleSet" .) "true" -}}
{{- $primary := eq (include "arc-enterprise.s3CaBundlePrimary" .) "true" -}}
{{- $cold := eq (include "arc-enterprise.s3CaBundleColdTier" .) "true" -}}
{{- if and $b.existingSecret $b.existingConfigMap -}}
{{- fail "set storage.s3CaBundle.existingSecret or storage.s3CaBundle.existingConfigMap, not both" -}}
{{- end -}}
{{- if and ($b.coldTier | default false) (not $set) -}}
{{- fail "storage.s3CaBundle.coldTier=true needs a bundle: set storage.s3CaBundle.existingSecret or storage.s3CaBundle.existingConfigMap" -}}
{{- end -}}
{{- if and $set (not $primary) (not $cold) -}}
{{- fail "storage.s3CaBundle is set but nothing would read it: it applies to an external S3 store (storage.mode=shared, storage.shared.backend=s3, storage.shared.external=true; the bundled SeaweedFS serves plain HTTP), or, with storage.s3CaBundle.coldTier=true, to an S3 cold tier enabled through the roles' extraEnv" -}}
{{- end -}}
{{- /* An S3 cold tier enabled through extraEnv (the backend defaults to s3). */ -}}
{{- $coldS3 := false -}}
{{- range $role := list "writer" "reader" "compactor" -}}
{{- $env := dict -}}
{{- range (index $.Values $role).extraEnv -}}
{{- $_ := set $env (toString .name) (lower (toString (.value | default ""))) -}}
{{- if and $set (has (toString .name) (list "ARC_STORAGE_S3_CA_CERT_FILE" "ARC_TIERED_STORAGE_COLD_S3_CA_CERT_FILE")) -}}
{{- fail (printf "%s.extraEnv sets %s, which storage.s3CaBundle sets: remove it from extraEnv" $role .name) -}}
{{- end -}}
{{- end -}}
{{- /* Arc reads these with viper's bool parsing: 1, t and true (any case). An
     entry set through valueFrom cannot be seen here (README says so). */ -}}
{{- $on := list "1" "t" "true" -}}
{{- if and (has (get $env "ARC_TIERED_STORAGE_ENABLED") $on) (has (get $env "ARC_TIERED_STORAGE_COLD_ENABLED") $on) (has (get $env "ARC_TIERED_STORAGE_COLD_BACKEND") (list "" "s3")) -}}
{{- $coldS3 = true -}}
{{- end -}}
{{- end -}}
{{- if and $primary (not $cold) $coldS3 -}}
{{- fail "the roles' extraEnv enables an S3 cold tier, and storage.s3CaBundle applies to primary storage: set storage.s3CaBundle.coldTier=true. Arc requires both tiers' s3_ca_cert_file to name the same file and refuses to start otherwise" -}}
{{- end -}}
{{- if and $primary (not $cold) -}}
{{- $ep := lower (include "arc-enterprise.s3Endpoint" .) -}}
{{- $useSSL := (.Values.storage.shared | default dict).useSSL | default false -}}
{{- if or (hasPrefix "http://" $ep) (and $ep (not (contains "://" $ep)) (not $useSSL)) -}}
{{- fail (printf "storage.s3CaBundle has no effect on a plain-HTTP endpoint (storage.shared.endpoint=%s, useSSL=%t): write https:// in storage.shared.endpoint" (include "arc-enterprise.s3Endpoint" .) $useSSL) -}}
{{- end -}}
{{- end -}}
{{- end -}}
