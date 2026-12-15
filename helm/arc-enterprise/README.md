# Arc Enterprise Helm Chart

Multi-node Arc Enterprise deployment for Kubernetes with role separation (writer / reader / compactor), high availability, and a choice of storage pattern (shared object storage, multi-writer or single-writer, or per-node local storage with Pattern 1 single-writer + writer-failover).

## Prerequisites

- Kubernetes 1.24+
- Helm 3.10+
- An Arc Enterprise license key (request at enterprise@basekick.net)
- A cluster shared secret (any strong random string)

## Quick Start

### Pattern A — Shared Object Storage (bundled SeaweedFS)

```bash
helm install arc-ent helm/arc-enterprise \
  -f helm/arc-enterprise/values-shared-storage.yaml \
  --set license.key=ARC-ENT-XXXX-XXXX-XXXX-XXXX \
  --set cluster.sharedSecret.value=$(openssl rand -hex 32) \
  --set seaweedfs.credentials.accessKey=arcstore \
  --set seaweedfs.credentials.secretKey=$(openssl rand -hex 32) \
  --namespace arc --create-namespace
```

This deploys:
- 1 SeaweedFS pod (bundled S3-compatible storage)
- 3 writers, 2 readers, 1 compactor
- Each Arc pod points at the SeaweedFS bucket as shared storage (created on the first write; reads before that return 500 until [#945](https://github.com/Basekick-Labs/arc/issues/945))

The chart refuses to install if any of the required credentials are missing
— there are no weak defaults.

### Pattern B — Local Storage with Peer Replication

```bash
helm install arc-ent helm/arc-enterprise \
  -f helm/arc-enterprise/values-local-storage.yaml \
  --set license.key=ARC-ENT-XXXX-XXXX-XXXX-XXXX \
  --set cluster.sharedSecret.value=$(openssl rand -hex 32) \
  --namespace arc --create-namespace
```

This deploys:
- No SeaweedFS
- 3 writers, 2 readers, 1 compactor, each with its own PersistentVolume
- Peer-to-peer file replication keeps nodes in sync

## Choosing a Pattern

| Use case | Recommended pattern |
|----------|--------------------|
| Cloud-native deployment on managed Kubernetes (EKS/GKE/AKS) | Shared |
| Already running S3, SeaweedFS, MinIO, or Azure Blob in production | Shared |
| Bare metal or on-prem Kubernetes | Local |
| Air-gapped / edge / defense deployments | Local |
| Need lowest possible query latency (local NVMe) | Local |

See [Deployment Patterns](https://docs.basekick.net/arc-enterprise/deployment-patterns) for the full comparison.

## Common Configuration

### External S3 (AWS / Azure / Tigris / R2)

```yaml
# values-override.yaml
storage:
  mode: shared
  shared:
    external: true
    bucket: my-arc-bucket
    region: us-east-1
    endpoint: https://s3.us-east-1.amazonaws.com
    useSSL: true                           # ignored: the endpoint's https:// decides
    usePathStyle: false
    credentials:
      existingSecret: arc-s3-credentials   # must contain access-key, secret-key

seaweedfs:
  enabled: false                           # don't deploy bundled SeaweedFS
```

### External S3 with IRSA (EKS — no static keys)

On EKS, authenticate to S3 through the pod's IAM role (IRSA) instead of static
keys. Set `credentials.useIRSA=true` (the chart omits the S3 key env vars so
Arc falls back to the AWS credential chain) and attach the role via a
ServiceAccount annotation.

> **Requires Arc 26.06.2+** for primary-S3 query reads via the credential chain.
> The chart's default `appVersion` is 26.06.2, so no `image.tag` override is
> needed unless you pin an older image.

```yaml
# values-override.yaml
storage:
  mode: shared
  shared:
    external: true
    bucket: my-arc-bucket
    region: us-east-1
    endpoint: https://s3.us-east-1.amazonaws.com
    useSSL: true                           # ignored: the endpoint's https:// decides
    usePathStyle: false
    credentials:
      useIRSA: true                        # no static keys; use the pod IAM role

serviceAccount:
  create: true
  annotations:
    eks.amazonaws.com/role-arn: arn:aws:iam::123456789012:role/arc-s3

seaweedfs:
  enabled: false
```

The IAM role's trust policy must permit the cluster's OIDC provider + this
ServiceAccount, and the role must grant `s3:GetObject`/`PutObject`/`ListBucket`
on the bucket. When the chart creates the ServiceAccount (`serviceAccount.create=true`),
the install fails if the `eks.amazonaws.com/role-arn` annotation is missing. If
you manage the ServiceAccount externally (`serviceAccount.create=false`, set
`serviceAccount.name`) — or authenticate via an EC2 instance profile — the chart
does not require the annotation in values; attach the role to the SA out-of-band.

### Google Cloud Storage (27.01.1+)

Shared storage on GCS uses GCS's own API, so no HMAC keys. On GKE, Workload
Identity needs no Secret:

```yaml
storage:
  mode: shared
  shared:
    backend: gcs
    external: true
    bucket: my-arc-data
    prefix: prod/               # optional
serviceAccount:
  create: true                  # the annotation only lands on a chart-created ServiceAccount
  annotations:
    iam.gke.io/gcp-service-account: arc@my-project.iam.gserviceaccount.com
```

Bind it on the Google side: grant the Kubernetes ServiceAccount
`roles/iam.workloadIdentityUser` on that Google service account.

Elsewhere, put a service-account key in a Secret and name it; it is mounted
read-only on every role:

```bash
kubectl create secret generic arc-gcs-key --from-file=key.json=./key.json
```

```yaml
storage:
  shared:
    backend: gcs
    external: true
    bucket: my-arc-data
    gcs:
      credentialsSecret: arc-gcs-key   # key inside it: gcs.credentialsKey (default key.json)
```

A GCS **cold tier** with local storage (Pattern 1) is configured through the
Arc settings (`tiered_storage.cold.*` via `extraEnv`); the key Secret above is
for shared storage only, so use Workload Identity there.

The identity needs `roles/storage.objectAdmin` on the bucket, plus
`storage.buckets.get` for Arc's startup checks of the bucket's settings. Use a
bucket without hierarchical namespace or requester pays, and turn soft delete
off: compaction deletes continuously.

### Private CA for S3 (27.01.1+)

When an external S3 store's certificate comes from a private CA (an on-prem
MinIO or SeaweedFS, a TLS-intercepting proxy), hand Arc the CA bundle from an
existing Secret or ConfigMap. The chart mounts it read-only on every Arc role
and sets `storage.s3_ca_cert_file`, which both Arc's S3 writes and its DuckDB
queries trust.

```bash
kubectl create configmap s3-ca --from-file=ca.crt=./ca.crt
```

```yaml
storage:
  mode: shared
  shared:
    external: true
    endpoint: https://minio.corp.internal:9000
  s3CaBundle:
    existingConfigMap: s3-ca        # or existingSecret
    key: ca.crt                     # OpenShift's injected bundle: ca-bundle.crt
```

- **The bundle replaces the system trust store.** For a store with a public
  certificate, a private primary next to an AWS cold tier, or a GCS primary
  with an S3 cold tier (Arc's query engine keeps one bundle, used for `gs://`
  reads too), put the public roots in the same bundle
  (`cat /etc/ssl/certs/ca-certificates.crt ca.crt`).
- **An S3 cold tier** (enabled through the roles' `extraEnv`): set
  `s3CaBundle.coldTier: true`. The chart then sets
  `tiered_storage.cold.s3_ca_cert_file` to the same file, and, when primary
  storage is S3 too, the primary key as well: Arc requires both to name the
  same file. The chart refuses an S3 cold tier in `extraEnv` without it; it
  sees literal values only (`true`, `1`, `t`), not `valueFrom`. A role whose
  `extraEnv` does not enable the cold tier logs Arc's "has no effect"
  warning for the cold key; that is expected.
- **Roll every pod after changing the bundle.** It is mounted as a single file
  (`subPath`), which updates only when a container restarts, so pods would
  otherwise disagree after any one of them restarts. A directory mount would
  swap the file under DuckDB, which keeps the resolved path, and break every
  S3 query until the pod restarted. Arc loads the bundle once anyway, so
  `kubectl rollout restart statefulset ...` after a change.
- **Troubleshooting.** Pods stuck in `ContainerCreating`: `kubectl describe
  pod` shows the mount event (a missing Secret, ConfigMap or key). Pods in
  `CrashLoopBackOff`: the Arc log names the CA file problem.
- The chart refuses a bundle on the bundled SeaweedFS (plain HTTP) or on an
  `http://` endpoint, where nothing would read it, and the same variables in
  `extraEnv`.

### Offline licence file (air-gapped clusters)

Arc can verify an offline licence file from disk, with no activation calls to the licence server. Use it **instead of** `license.key`: Arc uses the file and ignores any key, so the chart refuses both.

```bash
# Recommended: keep the file in a Secret you manage.
kubectl -n arc create secret generic arc-license-file --from-file=license.json=./arc-license.json
helm install arc-ent helm/arc-enterprise -n arc \
  --set license.file.existingSecret=arc-license-file \
  --set cluster.sharedSecret.value=$(openssl rand -hex 32)

# Or let the chart create the Secret. The file is then also stored in the Helm release.
helm install arc-ent helm/arc-enterprise -n arc --set-file license.file.content=./arc-license.json ...
```

- **It must be an unbound (site) licence file.** A file bound to one machine checks a fingerprint (MAC addresses, CPU count) that differs on every pod, so it cannot verify on Kubernetes. With `license.file.content`, the chart refuses a bound file at render time. With `existingSecret` it cannot see the file. Expiry is Arc's to judge: a paid licence keeps working through its grace period.
- The file is mounted read-only at `/etc/arc/license/<secretKey>` (default `license.json`) on writers, readers and the compactor, with mode `0444`.
- **Arc reads it once, at start.** Renewing `license.file.content` rolls the pods. After updating an `existingSecret`, run `kubectl -n arc rollout restart statefulset -l app.kubernetes.io/instance=arc-ent`.
- **Check it took.** `GET /health` shows `"license": {"status": "active", "source": "file", ...}`; in a paid licence's grace period after expiry, the status is `grace_period` or `writes_stopped`. A licence that fails leaves `"status": "unlicensed"`.
  - On a multi-writer shared cluster, Arc then stops.
  - On local storage or a single-writer shared cluster, the pod still goes Ready and runs standalone, outside the cluster.
- **Switching from a key to a file** with `--reuse-values`: clear the key in the same upgrade, with `--set license.key= --set license.existingSecret= --set license.file.existingSecret=arc-license-file`.
  - That upgrade deletes the chart's key Secret while the old pods are still being replaced.
  - A pod of the old revision that has to restart in that window fails with `CreateContainerConfigError: secret "<release>-arc-enterprise-license" not found`, and the rollout waits on it.
  - Delete that pod (`kubectl delete pod <name>`); it comes back with the file.

### Authentication (admin token + cluster replication)

```yaml
# values-override.yaml
auth:
  bootstrapToken:
    existingSecret: arc-admin-token          # must contain key "bootstrap-token", 32+ chars
```

Or let Arc generate the admin token at first boot and read it from logs:

```bash
# Exactly one pod (the Raft leader) prints the banner. Search all writers:
kubectl -n arc logs -l app.kubernetes.io/component=writer --prefix=true --tail=-1 | \
  grep -B1 -A2 'Admin API token:'
```

Since Arc Enterprise v26.06.1, tokens (creation, update, revocation, deletion,
rotation) replicate cluster-wide automatically via Raft — a token created on
any node is valid on every node, and revoking on any node invalidates it
cluster-wide within ~50 ms. RBAC tables (organisations, teams, roles,
measurement permissions, token memberships) follow the same pattern in
v26.07.1. See the [Authentication docs](https://docs.basekick.net/docs/configuration/authentication#cluster-auth-replication-enterprise)
for the full semantics, including:

- The leader-only bootstrap banner behaviour (relevant for first install + log scraping).
- Pre-26.06.1 tokens do **not** auto-migrate — re-issue them via the API after upgrade.
- Divergence-detection error log and remediation if a pre-existing local
  AUTOINCREMENT row collides with a new cluster-stamped ID.

### Cluster TLS

```yaml
cluster:
  tls:
    enabled: true
    existingSecret: arc-cluster-tls        # must contain tls.crt, tls.key
```

Create the TLS secret first:

```bash
kubectl create secret tls arc-cluster-tls --cert=server.crt --key=server.key -n arc
```

### High Availability

Arc Enterprise offers two HA models depending on which storage pattern you chose.

#### Shared storage, multi-writer (Pattern 2) — `storage.mode: shared` (default `storage.shared.multiWriter: true`)

All writer pods accept writes concurrently behind a Kubernetes Service load
balancer. There is no "primary writer" to fail over to — every writer is a
peer. A writer crash is recovered by the Service stopping routing to the
unready pod (via the `/ready` probe) within one poll cycle.

```yaml
writer:
  replicas: 3                              # see "Why 3?" below
  # cluster.failover.enabled is NOT required in shared-storage mode;
  # failover is delegated to the Kubernetes Service + /ready probe.
```

With `storage.shared.multiWriter: true` (the default), the chart sets
`cluster.shared_storage_mode=true` (see `templates/_helpers.tpl`). This:

- Suppresses Arc's in-cluster writer-failover health-check loop (the
  Kubernetes Service does the work).
- Switches singleton background tasks (retention, continuous queries,
  deletes) to gate on the cluster Raft leader instead of on a singleton
  "primary writer." Leader change is sub-second on healthy clusters.
- Requires the Enterprise license to include the
  `shared_storage_multi_writer` feature, at any writer count; startup
  refuses otherwise.

#### Shared storage, single writer — `storage.shared.multiWriter: false`

Without the multi-writer licence feature, run shared storage as a single
writer:

```yaml
storage:
  mode: shared
  shared:
    multiWriter: false
writer:
  replicas: 3                              # one primary, two standbys
cluster:
  failover:
    enabled: true                          # replaces a lost primary (writer_failover feature)
```

Arc elects one primary writer, which takes every write; the other writer
pods are standbys that forward writes reaching them to the primary. The
singleton tasks (retention, continuous queries, deletes, tiering migration)
run on the primary. With `cluster.failover.enabled` (and the
`writer_failover` licence feature) a lost primary is replaced; without it,
ingest stops until an operator restores it. This needs the `clustering`
licence feature, not `shared_storage_multi_writer`.

Switching a running cluster between `multiWriter: true` and `false` is not
a rolling change. While pods of both modes run, more than one node can
accept writes and run the singleton tasks. Restart all writer pods together
(scale the writer StatefulSet to 0, upgrade, scale back), and expect writes
to pause until a primary is elected.

#### Local storage (Pattern 1) — `storage.mode: local`

Each writer pod owns its own PersistentVolume. One writer takes ingest at a
time, because the data is not shared and a second active writer would hold rows
no other node can see. Arc's writer-failover controller elects that primary
among the nodes whose role is `writer`; readers are **not** promotion
candidates today, so give the cluster three writer replicas if you want
it to survive losing one. (Pattern 1 multi-writer — per-shard writer ownership
— is a future initiative; see the multi-writer plan doc.)

```yaml
writer:
  replicas: 3                              # see "Why 3?" below — same answer in both patterns
reader:
  replicas: 3                              # readers serve queries from pulled Parquet
cluster:
  failover:
    enabled: true                          # automatic writer + compactor failover
```

#### Why 3 writers? (both patterns)

Three writers buy you **two** HA properties at once:

1. **Ingest HA**: a writer crash is routed around by the Service. In
   multi-writer shared storage the surviving writers keep taking traffic; in
   single-writer shared storage and in local storage the surviving writers
   are the failover pool, and one of them is promoted. Readers are **not** promotion candidates in either mode, so
   the pool is made of writer-role pods or it does not exist.
2. **A spare that survives the first failure**: two writers absorb exactly
   one loss and leave you with a single writer, no promotion candidate, and
   no pod you can drain for a rolling upgrade. Three keeps a spare after the
   first failure.

This is why the default is 3 rather than 1. One writer is a development
shape: it cannot fail over, and it leaves the cluster with a single point of
failure for ingest.

| writer.replicas | Ingest HA | Spare after one loss | Raft quorum survives one loss |
|-----------------|-----------|----------------------|-------------------------------|
| 1 | none | none | no (sole voter) |
| 2 | yes (LB / promotion) | **none — chart rejects this** | **no** |
| **3** | **yes** | **yes** | **yes** |
| 5 | yes | yes (survives two losses) | yes (survives two) |

The chart rejects `writer.replicas=2` (see `templates/_validation.tpl`) for
the reason in the table: the second writer is the only spare, so the first
failure consumes it.

**Raft quorum follows `writer.replicas` in this chart.** Only nodes that accept
writes vote, so in a deployment of writers, readers and a compactor the voters
are the writer pods; the others replicate the log and see all cluster state but
never campaign. Three writers therefore tolerate one loss on both counts at
once, ingest and Raft, which is why three is the number in both patterns. Two
writers means two voters, so losing one leaves no leader and cluster-wide state
changes stop until it returns. Scaling readers does not help, and before this
release it silently did: readers were voters, so a two-writer cluster kept its
leader through a writer loss while its ingest redundancy was already gone.

Two caveats. Nodes left at the default role (`standalone`) also accept writes
and so also vote, though this chart never deploys one. And a cluster upgraded
in place keeps any node that did not shut down gracefully as a voter until it
is removed and re-joined, so the voter set converges over a rolling restart
rather than at the moment of upgrade.

Arc itself checks this at runtime. A cluster running below three writer-role
nodes logs a rate-limited warning naming the count and the remediation, in
every cluster mode. The deficit has to hold for two minutes first, so a
rolling upgrade does not trip it.

Only the pod with ordinal `-0` bootstraps Raft on first install; the other
writers join via the seed list.

#### Starting writers in parallel

By default writers start one at a time (`OrderedReady`): writer-1 waits until writer-0 is Ready. `writer.podManagementPolicy: Parallel` starts them together, which shortens a fresh install or a scale-up. It is safe for Raft: only writer-0 bootstraps, and the others keep retrying their join until it is up. Restarts from a change to the pod template stay one pod at a time either way.

What changes with `Parallel`:

- **Writers are never scaled down under `Parallel`; the chart refuses it.**
  - `writer.replicas` is also in every writer's seed list, so changing it restarts a remaining writer.
  - Under `Parallel`, that restart and the removal of the dropped writers happen at the same moment, and the stopping voters can take the Raft quorum with them.
  - To scale down, switch to `OrderedReady` first (below), then scale down.
- **Kubernetes cannot change the policy on an existing StatefulSet.** The chart refuses the upgrade and prints the migration:
  1. Upgrade to this chart version, keeping the current policy. Pod labels carry the chart version, so this rolls the writers anyway.
  2. Run `kubectl delete statefulset <release>-arc-enterprise-writer --cascade=orphan`. The pods and volumes stay.
  3. Upgrade again with the same chart version, the new policy, and **every other value unchanged, `writer.replicas` included**. The new StatefulSet adopts the running pods without restarting them. While the StatefulSet is missing, the chart refuses any other writer count.

  Between steps 2 and 3, nothing replaces a writer that stops, and the writer PodDisruptionBudget blocks drains. Do not drain nodes, and keep the window short.

`helm rollback` across a switch fails half-way: Kubernetes refuses the policy change, and the chart's checks do not run on a rollback. Switch back with the same three steps instead.

All of these checks read the cluster, so they do not run under `helm template` or Argo CD. There, Kubernetes rejects a policy change with `updates to statefulset spec for fields other than ... are forbidden`, and a scale-down under `Parallel` is not refused.

## Operations

### Check cluster status

```bash
kubectl -n arc port-forward svc/arc-ent-arc-enterprise-reader 8000:8000
curl http://localhost:8000/api/v1/cluster | jq
```

### Scale readers

```bash
helm upgrade arc-ent helm/arc-enterprise --reuse-values --set reader.replicas=4
```

### Node drains and PodDisruptionBudgets

The chart creates one PodDisruptionBudget per role (`<release>-arc-enterprise-writer`, `-reader`, `-compactor`), each allowing one pod of that role to be evicted at a time. `kubectl drain`, managed node-group upgrades and the cluster autoscaler respect them. Writers are the Raft voters: with three, two evicted at once would stop ingest and every cluster-wide change.

```yaml
podDisruptionBudget:
  enabled: true                 # all three; or per role: writer.enabled: false
  writer:
    maxUnavailable: 1           # or minAvailable; an integer or a percentage, not both
  unhealthyPodEvictionPolicy: "" # Kubernetes 1.27+; AlwaysAllow is not recommended for writers
```

A writer budget must keep a quorum: with `n` writers (3 or more), at most `(n-1)/2` evictions at once. The chart refuses anything looser, rounding percentages up as Kubernetes does. Two settings block every voluntary eviction of a role, so a drain of a node running one of its pods never finishes:
- `maxUnavailable: 0`;
- a `minAvailable` at or above the role's replica count, including `minAvailable: 1` with one replica.

**A budget is necessary, not sufficient.** Kubernetes counts Ready pods. A writer that restarts reports Ready before it is a Raft voter again ([#2000](https://github.com/Basekick-Labs/arc/issues/2000)), so the budget can allow the next eviction too early. Drain one node at a time, and between drains check that every writer votes.

Only the Raft leader's view of the membership is authoritative. A reader's or follower's view can lag, and only the leader accepts the hand-over below. Node ids are pod names, so find the leader and talk to it:

```bash
kubectl -n arc port-forward svc/arc-ent-arc-enterprise-reader 8000:8000 &
LEADER=$(curl -s -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:8000/api/v1/cluster | jq -r .raft.leader_id)
kubectl -n arc port-forward "pod/$LEADER" 8001:8000 &

curl -s -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:8001/api/v1/cluster \
  | jq '.raft.membership.voting_servers'    # equals writer.replicas
```

**Draining the primary writer's node costs an ingest gap** with local storage, or with shared storage and `storage.shared.multiWriter=false`. These figures are worked out from the defaults, not measured:
- a few seconds when the primary is a Raft follower;
- about 30 s when it is also the Raft leader. Followers ignore a leave sent by the leader, so the cluster detects the primary as lost the slow way: missed heartbeats, then failed health checks, then the failover manager's own confirmation (the "about 30 s at defaults" in `internal/cluster/ingest_fence.go`);
- up to a minute longer within a minute of a previous failover;
- without the `writer_failover` licence feature, no automatic replacement at all: ingest stops until the pod returns or someone demotes it.

Hand the role over first, then drain. The primary's id is `primary_writer_id` on `GET /api/v1/cluster`; send the demote to the leader:

```bash
PRIMARY=$(curl -s -H "Authorization: Bearer $ADMIN_TOKEN" http://localhost:8001/api/v1/cluster | jq -r .primary_writer_id)
curl -X POST -H "Authorization: Bearer $ADMIN_TOKEN" \
  "http://localhost:8001/api/v1/cluster/writers/$PRIMARY/demote"
``` [#2001](https://github.com/Basekick-Labs/arc/issues/2001) tracks doing this automatically at shutdown. Multi-writer shared storage (the default) has no primary and no gap.

**A drain now waits** while a pod of the role is not Ready, for example a writer stuck Pending because its EBS volume is in a zone with no node. A managed node-group upgrade can then time out (`PodEvictionFailure` on EKS). Fix the unready pod; do not force the drain.

**Your own PDB for Arc's pods.** Earlier documentation advised one. A pod selected by two budgets cannot be evicted at all. So on `helm install`, `helm upgrade`, and `--dry-run=server`, the chart refuses to proceed while another PodDisruptionBudget in the namespace selects a role's pods, through `matchLabels` or `matchExpressions`. Delete yours, or set `podDisruptionBudget.<role>.enabled=false` to keep it.

The check reads the cluster, so it does not run under `helm template`, a client-side `--dry-run`, or GitOps tools that render with `helm template` (Argo CD). There, check for a second budget yourself (`kubectl get pdb -n <namespace>`).

It also means the identity running Helm needs `list` on `poddisruptionbudgets` in the namespace. With `podDisruptionBudget.enabled=false` it does not.

The bundled SeaweedFS has no budget, because it runs one replica. Draining its node stops shared-storage reads and writes for every role until it is back.

### Upgrade Arc version

```bash
helm upgrade arc-ent helm/arc-enterprise --reuse-values --set image.tag=26.05.1
```

## Uninstall

```bash
helm uninstall arc-ent -n arc
kubectl delete pvc -l app.kubernetes.io/instance=arc-ent -n arc   # removes data
```

## Full Values Reference

See [values.yaml](./values.yaml) for every configurable option with inline documentation.
