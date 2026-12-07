# Upgrading pre-26.06.1 API tokens

Applies to Arc Enterprise clusters with API-created tokens from before 26.06.1.
Plan a maintenance window and preserve administrative access. Bootstrap tokens
configured identically on every node are unaffected.

## Why legacy tokens need local cleanup

Legacy tokens exist only in individual nodes' SQLite auth databases. They were
not migrated into the replicated FSM.

**Before 27.01.1:** the cluster revoke endpoint looks up the ID in the FSM: an
unknown ID is an idempotent no-op even if the API returns success. If a legacy
AUTOINCREMENT ID collides with a replicated token ID, the same request can
revoke the replacement token instead. On those versions, never use the
replicated revoke endpoint to remove a legacy token; use the offline procedure
below.

**From 27.01.1** ([#1630](https://github.com/Basekick-Labs/arc/issues/1630)):
the token endpoints recognise a token the cluster does not manage and change
it on the node that received the request, and only there. They require that
node to be named:

```bash
# On the node that holds it (address the node directly, not a load balancer):
curl -X POST -H "Authorization: Bearer $ADMIN" \
  "http://<node>:8000/api/v1/auth/tokens/<id>/revoke?node=<node_id>"
```

- Without `?node`, the answer is `409` (`node_local_token`) with the node's
  ID, and nothing changes. `GET /api/v1/auth/tokens` on that node shows the
  token with `"node_local": true`; check its name there first. A row
  that came from another cluster history (`history_mismatch`) can only be
  deleted, not revoked.
- A request that reaches a different node than `?node` names answers `409`
  (`wrong_node`): an ID names a different token on each node.
- A revoke cannot be undone. Repeat it on every node that holds the token.
- `DELETE /api/v1/auth/tokens/<id>?node=<node_id>` removes the row from that
  node; `POST …/rotate?node=<node_id>` gives a value valid on that node only.

## Which rows the cluster owns (27.01.1 and later)

Since 27.01.1 ([#1336](https://github.com/Basekick-Labs/arc/issues/1336)) each
node marks the token and RBAC rows it wrote from the replicated state
(`raft_materialised = 1`). On every restart, once the node has caught up with
the leader, and after every Raft snapshot install, the node rewrites its marked
rows from the replicated state: revokes, rotations, renames, deletes and
narrowed grants land. That is the rebuild from replicated FSM state this page
refers to; it needs no maintenance window.

Rows **without** the marker are never changed or removed by it. They are:

- legacy tokens from before 26.06.1;
- tokens created on a node that ran standalone because its cluster coordinator
  failed to start;
- tokens of a standalone node later restarted as a cluster member (its
  bootstrap `admin` among them).

Each restart logs them at `Warn` ("local row the cluster does not know") and
counts them in `arc_cluster_auth_reconcile_local_rows`. A replicated entry that
cannot be written because a local row holds its ID or name is logged at
`Error` and counted in `arc_cluster_auth_reconcile_collisions`: it does not
work on that node until the local row is removed. From 27.01.1 a
`DELETE /api/v1/auth/tokens/<id>?node=<node_id>` (or a rename with `?node=`)
of the local row writes the waiting cluster token on that node at once
([#1987](https://github.com/Basekick-Labs/arc/issues/1987)); before that it
waited for the next restart. It runs the node's full reconcile, as a restart
does (organizations realigned, marked rows the cluster no longer holds
removed). A revoke does not free the name: the revoked row still holds it. A
cluster token whose team membership is held by a local membership row is
written without it, and so falls back to its own coarse permissions on that
node until that row is removed; the reconcile logs the collision.

**Creating or renaming a token to a name a local row holds** (27.01.1,
[#1987](https://github.com/Basekick-Labs/arc/issues/1987)): the node that
takes the request answers `409` with code `name_held_by_node_local`, naming
the local token's ID and the node; nothing is created. A create that commits
at an ID a local row holds on that node is withdrawn and answered `503`
(`not_materialised_here`, `Retry-After`); a retry gets another ID. A local row
on a *different* node than the one that took the request is refused the
same way once every node runs a release with
[#1992](https://github.com/Basekick-Labs/arc/issues/1992): each node
publishes its local token names to the cluster, and the `409` names the node
that holds the name. Until then, that node logs the collision above, and the
token works there once its row is removed.

On upgrade to 27.01.1 a token row is marked when its `created_at` carries a
UTC offset. Among Arc's Go releases only the replication path writes one; the
local paths store SQLite's `CURRENT_TIMESTAMP`, which never has one. An auth
database first created by the Python version of Arc with timezone-aware
timestamps would have its rows read as replicated: check
`SELECT name, created_at FROM api_tokens` before upgrading such a node. RBAC
rows are marked when the node first reconciles them against the replicated
state, by ID and either the same identity or the same creation instant.

**A rebuilt Raft.** If the Raft data is wiped and the cluster bootstrapped
again while `auth.db_path` is kept, the node sees a Raft history older than
the one its auth database last reconciled with. It then treats every marked
row as local, deletes nothing, and logs at `Error`. The tokens keep working
on that node only; re-issue them through the API and remove the old rows with
the procedure below. The new cluster's bootstrap `admin` token collides by
name with the old one on that node until the old row is removed.

## Maintenance procedure

1. Inventory active tokens on **every node** before upgrade: record node, local
   token identity, name, permissions, owner and consumers. Preserve enough
   non-secret identity to distinguish legacy rows from replacements; a numeric
   ID alone is insufficient. Do not export hashes or plaintext into the inventory.
2. Stop each node before backing up the file configured by `auth.db_path`,
   including SQLite `-wal` and `-shm` sidecars when present. Preserve the backup
   with restricted access. Never copy or delete the live database during writes.
3. Upgrade all nodes to 26.06.1 or later. Restore stable leadership and full
   membership before issuing replicated tokens.
4. Create a short-lived validation token through `POST /api/v1/auth/tokens`.
   Confirm authentication on every node and matching increments of
   `arc_cluster_auth_apply_create_total` on every node. Revoke **this new token**
   through `POST /api/v1/auth/tokens/:id/revoke`; verify rejection on every node.
5. Re-issue each inventoried token through `POST /api/v1/auth/tokens` on any node,
   preserving its scope and permissions, under a **new name**: from 27.01.1 a
   create under the old token's name answers `409` (`name_held_by_node_local`)
   on a node that holds the old token, and on any other node it would not be
   usable where the old token remains. Capture the returned plaintext once
   into the approved secret store. Verify it on every node before rotating any
   consumer. If an ID collision prevents materialisation, stop and resolve the
   divergence as described below before proceeding.
6. Rotate downstream CI secrets, SDKs, dashboards and other consumers to the
   replacement. Verify each consumer against multiple nodes.
7. Remove the old token **locally on every node that holds it**. From 27.01.1,
   revoke or delete it through the API with `?node=<node_id>` on each node, as
   above, after checking its name in that node's `GET /api/v1/auth/tokens`.
   Prefer the delete: a revoked row still holds its name.
   On earlier versions, or where identity cannot be established that way: stop the node,
   take a fresh backup, and remove only the positively identified legacy rows
   from its local auth database. (Marked, replicated rows need no manual
   step: the node rebuilds them from replicated FSM state on every restart.)
   Do not select rows by ID alone or remove a replicated replacement.
   If identity cannot be established, stop and seek operator support rather than
   guessing. Restart and verify that replacement tokens still authenticate and
   legacy tokens do not. Keep quorum available during node maintenance, or use
   a planned full-cluster outage. Repeat steps 5–7 one token at a time.
8. Verify completion: every active consumer uses a replacement, all apply
   counters converge, `arc_cluster_auth_rejected_total` is stable, and every
   legacy token is rejected on every node.

## Divergence and rollback

On a collision or growing rejected counter, stop the affected node and preserve
its backup. Reconcile only the conflicting legacy rows; the replicated rows are
rebuilt from authoritative FSM state when the node rejoins. Never remove the
Raft state to repair the SQLite cache. Do not invent SQL cleanup by token ID.

Restoring a pre-upgrade database can re-enable legacy credentials and diverge
from replicated state. Treat rollback as a coordinated maintenance operation:
keep the affected node out of client traffic until its state and credentials
have been reconciled and verified. Retain backups until the operator accepts
the completed migration.

See [26.06.1 release notes](../RELEASE_NOTES_2026.06.1.md) for replication,
collision handling and metrics. The source issue is
[#457](https://github.com/Basekick-Labs/arc/issues/457); its original suggestion
to revoke legacy tokens through the API does not apply to unmigrated rows
before 27.01.1; from 27.01.1 it does, with `?node=<node_id>` on each node ([#1630](https://github.com/Basekick-Labs/arc/issues/1630)).
