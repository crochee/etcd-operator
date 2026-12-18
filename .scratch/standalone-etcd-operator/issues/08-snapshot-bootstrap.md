# 08: S3 snapshot bootstrap restore

**What to build:** `etcd-operator snapshot-restore` and `copy-self`
subcommands (stdlib S3 SigV4 GET, optional endpoint/region, credentials and CA
from mounted Secrets, idempotent member-dir guard, wipe partial data dir,
`etcdutl snapshot restore` from the etcd image), the reconcile wiring that
renders the restore init containers only for the seed of a cluster whose
`status.clusterID` is empty, the cluster ID latch from live etcd, and the
`SnapshotRestorePending` / `SnapshotRestoreFailed` conditions.

**Blocked by:** 03 (Manifest rendering), 05 (Single reconciler core).

**Status:** resolved

- [ ] Unit tests against an httptest S3-compatible server verify SigV4 headers, path-style endpoint and virtual-hosted AWS form, error mapping, and the member-dir no-op.
- [ ] Envtest shows init containers only before the cluster ID is latched and never on replacement after latch; a failed restore surfaces a stable condition.
- [ ] A restored seed boots as a single-member cluster and growth proceeds via learners.
