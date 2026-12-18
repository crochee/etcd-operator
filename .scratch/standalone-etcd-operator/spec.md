# Standalone etcd operator

Status: ready-for-agent

## Design revisions accepted during implementation

- **No `EtcdClient` in this module.** A specialist etcd operator serves
  Kubernetes apiservers, SDK services and anything else. The module publishes
  the admin credential (`<cluster>-admin`, `etcd-admin`, root role) and
  `status.endpoints`; consumers create their own users/roles. Extra client CAs
  are declared by Secrets labelled `etcd.crochee.io/client-ca=true` (key
  `ca.crt`). `kcm` keeps its own `kcm.io/v1alpha1 EtcdClient` CRD and a new
  `EtcdClient` controller that syncs users/roles through the admin credential.
- **Deletion protection is a finalizer hold.** While an `EtcdCluster` carries
  any finalizer besides `etcd.crochee.io/etcd-cluster`, the operator keeps
  serving it; `kcm` holds referenced clusters with
  `kcm.io/etcd-cluster-in-use-<Cluster>` and releases it on Cluster deletion.
  The `InUse` condition and `status.inUseBy` are gone.
- **User-facing columns.** `kubectl get etcdcluster` prints Ready, Phase,
  Version, Endpoint, Admin Secret and Age (`status.version` from the live
  leader, `status.adminSecret` = `<cluster>-admin`); `EtcdMember` carries the
  technician columns (Cluster, Phase, State, Ready, Leader, Member ID, Age).
- **Production defaults.** Preferred host anti-affinity across member Pods,
  PDB over voter Pods, followers-first/leader-last rolling with best-effort
  `MoveLeader` and quorum prechecks, live-refresh-first decisions, one change
  per pass per cluster, settled zero-write passes, and cluster-parallel
  reconciliation (`max-concurrent-reconciles`).

## Problem Statement

Today the etcd operator lives inside `kcm` as `api/v1alpha1` etcd types plus
`internal/etcd`. It can only run inside `kcm-operator`, it shares `kcm`'s API
group and CRD directory, and it is missing several properties a production etcd
operator needs:

- promotion of a learner only checks that it answers, not that etcd considers it
  caught up; there is no leader transfer before removing or restarting a leader;
- no handling of etcd alarms (CORRUPT, NOSPACE), no PodDisruptionBudget, no
  Paused switch, no member repair ladder, no member Phase or RecreateCount
  persistence, no stable member identity across replacement;
- no way to bootstrap a cluster from a backup snapshot;
- two reconcilers (EtcdCluster, EtcdMember) cannot guarantee that at most one
  change is in flight per cluster;
- an operator that only wants etcd has to deploy kcm's whole operator and
  control plane stack.

## Solution

Move the etcd operator into its own Go module, `github.com/crochee/etcd-operator`,
with its own API group `etcd.crochee.io/v1alpha1`, its own CRDs, RBAC,
deployment, binary, tests and CI, and expose it as both:

- a standalone operator (`cmd/etcd-operator`) with its own image and manifests;
- a library (`api/v1alpha1` + `controller`) that `kcm-operator` imports and runs
  in-process by default, with a flag to switch to external mode where the
  standalone operator owns the etcd controllers.

The redesign follows the etcd operator design document with these accepted
changes:

- **Single reconciler** owns `EtcdCluster` and its `EtcdMember` objects in one
  pass; per-cluster serialization comes from the workqueue key.
- **Stable ordinal member names** `<cluster>-<0..n-1>`; replacement deletes the
  old `EtcdMember` (its finalizer removes it from etcd), waits for its Pod and
  PVC to go, then creates the same ordinal with a new identity.
- **Identity of new members:** PVC `<member>-data`, Pod `<member>`, etcd
  bootstrap token derived from the `EtcdCluster` UID, ordinal creation only
  after the previous identity of that ordinal is fully gone.
- **S3 snapshot restore is bootstrap-only**, not per-member seeding. An etcd
  snapshot contains no cluster ID or member ID; `etcdutl snapshot restore`
  produces a new cluster ID, so a restored data directory can never join a
  running cluster as a learner (etcd refuses with cluster ID mismatch). The
  feature therefore restores a new `EtcdCluster` from one exact S3 object at
  first bootstrap (seed member ordinal 0), then grows the cluster with learners
  as usual. Freshness prechecks are unnecessary for a point-in-time restore.
- **CORRUPT alarm** preempts **NOSPACE**; CORRUPT removes the corrupt member
  and disarms; NOSPACE compacts, defragments each member (leader last, never
  twice), then disarms, with progress persisted in status.
- **Quorum-safe scale-down** removes the highest ordinal whose removal keeps
  quorum; if the highest ordinal cannot be removed without breaking quorum it
  is skipped (so an unhealthy high ordinal does not deadlock a scale-down).
- **Promotion** relies on etcd's own learner catch-up check (`MemberPromote`
  returning learner-not-ready means wait); no local Raft metric threshold.
- **RecreateCount** is persisted before the Pod delete (write-before-mutate),
  not after; crash safety outweighs the document's counter exception.

## User Stories

1. As a platform operator, I want to install and run the etcd operator by
   itself with its own CRDs, RBAC, image and binary, so that I do not need
   kcm to run production etcd clusters.
2. As a `kcm` operator, I want `kcm-operator` to embed the etcd controllers in
   the same process by default, so that one process and one Deployment serve
   Clusters and their etcd.
3. As a `kcm` operator, I want a flag to run the etcd controllers externally,
   so that the standalone etcd operator can own them without a code change.
4. As an etcd cluster user, I want member names to be stable ordinals
   `<cluster>-0..n-1`, so that DNS names, PVCs and status members stay readable
   across restarts, scale-ins and replacements.
5. As an etcd cluster user, I want the cluster to grow one member at a time as
   a learner and be promoted only when etcd says it is caught up, so that
   adding a member never changes quorum prematurely.
6. As an etcd cluster user, I want a scale-down to remove the highest ordinal
   that keeps quorum, after a best-effort leader transfer, so that no removal
   breaks quorum or forces an election.
7. As an etcd cluster user, I want a version or certificate change to roll
   members one at a time, followers first and the leader last after a
   best-effort leader transfer, with a quorum precheck before each restart.
8. As an etcd cluster user, I want a failing member to be recreated up to three
   times and then replaced with a fresh identity at the same ordinal, with the
   count persisted in status, so that crash loops converge without unbounded
   churn.
9. As an etcd cluster user, I want a member whose PVC is lost never to start
   again with its old identity, so that an empty data directory cannot corrupt
   the cluster.
10. As an etcd cluster user, I want a CORRUPT alarm to replace the corrupt
    member and disarm the alarm, and a NOSPACE alarm to compact, defragment
    each member once (leader last) and disarm, so that the cluster heals
    without manual etcdctl.
11. As an etcd cluster user, I want a PodDisruptionBudget over voter Pods with
    `minAvailable` equal to the quorum of the larger of live voters and desired
    replicas, so that node drains cannot break quorum.
12. As an etcd cluster user, I want `spec.paused` to stop all mutating actions
    while status keeps refreshing, so that I can freeze the operator safely.
13. As an etcd cluster user, I want to create a new cluster from a snapshot in
    S3-compatible storage, restored once at bootstrap and then grown as usual,
    so that disaster recovery and seeding large datasets are possible.
14. As an etcd cluster user, I want the operator to latch the etcd cluster ID in
    status once it is known, so that bootstrap restore is never re-applied
    after the cluster exists.
15. As an etcd cluster user, I want to trigger a CA rotation with an annotation
    or before expiry and watch it through `Overlap -> Waiting -> Complete`
    without a restart loop, so that long-lived clusters rotate roots.
16. As a `kcm` Cluster user, I want my Cluster's `spec.etcd` references,
    `EtcdClient` registration, CA bundle and etcd prefix to keep working after
    the move, so that a Cluster reaches its apiserver on the same etcd.
17. As an operator maintainer, I want every protocol call to be idempotent and
    every decision to refresh live etcd state first, so that a crash at any
    point converges on the next pass and status is never trusted as input.
18. As an operator maintainer, I want one status write per object per pass and
    a zero-write settled pass, so that the controllers do not hot-loop.
19. As an operator maintainer, I want the etcd module to carry its own envtest
    suite, fake protocol, fuzz-free unit tests and a kind e2e, so that both
    standalone and embedded deployments are proven at the right layers.
20. As an operator maintainer, I want `kcm` to depend on the etcd module with a
    development `replace` and a published version later, without changing the
    API path, so that the extraction is a normal module dependency.

## Implementation Decisions

### Module and layout

- Module path `github.com/crochee/etcd-operator`, Go directive matching `kcm`
  (`1.27.5`), dependency pins mirroring `kcm` (k8s v0.37.0,
  controller-runtime v0.25.3, cert-manager v1.21.3, etcd client v3.7.5).
- Public packages: `api/v1alpha1` (types and constants),
  `controller` (`Options` and `SetupWithManager` for embedding),
  `certificate` (cert-manager state helpers shared with `kcm`).
  Everything else is `internal/`.
- Binaries: `cmd/etcd-operator` (controller manager plus subcommands
  `snapshot-restore` and `copy-self`). Same binary and image are the operator
  and the snapshot restore agent.
- `kcm` keeps the Cluster controller and its `internal/render`, `internal/tenantclient`,
  etc.; it deletes `internal/etcd`, the etcd API types and `internal/certificate`,
  imports the new module, and registers the embedded controllers by default.
  `kcm-operator` gets `--etcd-operator=embedded|external` (default `embedded`)
  and `--etcd-snapshot-agent-image` (used only when a Cluster uses
  `spec.snapshot`).
- `kcm` `go.mod` uses `require github.com/crochee/etcd-operator v0.0.0-...` plus
  `replace github.com/crochee/etcd-operator => ../etcd-operator` during
  development; removal of `replace` is a one-line change after a release.

### API (`etcd.crochee.io/v1alpha1`)

- Kinds: `EtcdCluster`, `EtcdMember`, `EtcdClient`, namespaced.
- Labels, annotations and finalizers move to the `etcd.crochee.io` domain:
  `etcd.crochee.io/cluster`, `etcd.crochee.io/member`, `etcd.crochee.io/role`
  (Pod value `voter` or `learner` for the PDB), `etcd.crochee.io/pod-template-hash`,
  `etcd.crochee.io/rotate-ca`, finalizers `etcd.crochee.io/etcd-cluster` and
  `etcd.crochee.io/etcd-member`.
- etcd identities: admin user `etcd-admin` (was `kcm-etcd-admin`), client role
  `etcd-<cn>`, default `EtcdClient.spec.prefix` `/etcd/<cn>` (was `/kcm/<cn>`),
  CA certificate CN `etcd:<cluster>:ca`, bootstrap token `<namespace>-<cluster>-<uid>`.
- `EtcdClusterSpec` adds:
  - `paused bool`;
  - `snapshot *EtcdSnapshotSpec` (immutable after creation, bootstrap only):
    `s3: { bucket, key, endpoint?, region?, credentialsSecret: {name},
    caCertSecret?: {name} }`; credentials Secret keys `accessKeyID`,
    `secretAccessKey`, optional `sessionToken`; CA Secret key `ca.crt`.
- `EtcdClusterStatus` adds:
  - `clusterID string` (decimal uint64, latched once observed, never cleared);
  - `maintenance *EtcdMaintenanceStatus`: `{ alarm, compactedRevision,
    defragmented []string }` for NOSPACE progress (empty when no alarm).
- `EtcdMemberStatus` adds:
  - `phase EtcdMemberPhase` enum `Pending;Provisioning;Ready;Recreating;Replacing;Terminating`,
    written before the action it announces;
  - `recreateCount int32` (incremented before deleting a Pod, reset when Ready).
- `EtcdMember` Ready condition means "voter and answers the etcd protocol";
  a learner is never Ready. `EtcdCluster` keeps conditions `Ready`,
  `QuorumAtRisk`, `InUse`, `CARotated` with stable reasons plus new reasons
  `Alarm`, `ReplacingMember`, `SnapshotRestorePending`, `SnapshotRestoreFailed`.
- CA rotation types (`CARotationStatus`, `CARotationPhase`, condition and
  reasons, `RotateCAAnnotation`) move to this module; `kcm` keeps only its
  Cluster CA types and imports nothing from the etcd CA types.
- CEL: read-only `spec.snapshot` immutability; existing rules (odd replicas,
  immutable storage and ca.issuerRef, positive rotateBefore, name length ≤ 53)
  are kept, with the `ca` rule corrected using `!has(oldSelf) || ...` so a
  first create with `ca.issuerRef` is accepted in every admission path.

### Reconciler

- One `EtcdClusterReconciler`; no `EtcdMember` controller. Watches: `EtcdCluster`,
  `Owns(EtcdMember)`, labelled Pods and PVCs mapped by cluster label,
  `EtcdClient` mapped by `spec.cluster`; orphan `EtcdMember` objects of a
  missing `EtcdCluster` are found by the request key and have their finalizer
  released.
- Every pass starts with a live refresh (`MemberList`, per-member `Status`,
  `AlarmList`, `AuthEnabled`, cluster ID) whenever the cluster has certificates
  and at least one member; observation fields in status are overwritten from
  live data and never read as decision input.
- Pass order: refresh → Paused (status only) → cluster deletion/finalization →
  terminating member finalization (leader move best-effort, quorum precheck,
  `MemberRemove`, release finalizer; skip etcd calls while the cluster itself
  is terminating) → CORRUPT alarm remediation → NOSPACE alarm remediation →
  promote a caught-up learner → repair unready members (recreate ladder then
  replace, data-loss replacement) → readiness gate (any member not Ready voter
  stops strategic changes) → scale-up (next missing ordinal, claim before
  `MemberAddAsLearner`, idempotent by peer URL) / scale-down (highest ordinal
  removable with quorum; leader move; `MemberRemove`; delete `EtcdMember`
  foreground) / roll (stale template hash; followers first, leader last; leader
  move; quorum precheck; Pod delete) → PDB and role labels → EtcdClient
  sync/auth → CA rotation and object convergence → single status write if
  different.
- Repair ladder: a member whose etcd `Status` does not answer for
  `MemberReadyTimeout` (default 5m) has `recreateCount` incremented and its Pod
  deleted; at 3, or immediately on data loss or CORRUPT, its `EtcdMember` is
  deleted (finalizer removes it) and the same ordinal is recreated only after
  its Pod and PVC are gone.
- Persisted idempotent protocol calls: add by peer URL lookup first, promote
  treats already-voter as success, remove treats not-found as success, finalizer
  checks deletion timestamp and membership before acting.
- Status composition: `Ready`, `QuorumAtRisk` (True when fewer healthy voters
  than quorum, or a mutation was refused with `QuorumWouldBreak`),
  `InUse` (any `EtcdClient` names it), `CARotated`; events on transitions:
  MemberCreated, MemberAdded, MemberPromoted, MemberRemoved, MemberRestarted,
  MemberReplaced, AuthEnabled, MembersReady, AlarmDetected, AlarmRemediated,
  SnapshotRestored.

### Snapshot bootstrap restore

- Only the seed (ordinal 0) of a cluster whose `status.clusterID` is empty and
  whose `spec.snapshot` is set gets two init containers:
  1. `install-tools` from the snapshot agent image, running `copy-self
     /tools/etcd-operator` into a shared emptyDir;
  2. `restore` from the etcd image of `spec.version`, running
     `/tools/etcd-operator snapshot-restore`: skips if `<data-dir>/member`
     exists, otherwise downloads the object with S3 SigV4 (stdlib, no SDK) to an
     emptyDir, wipes a partial data dir, and runs `etcdutl snapshot restore`
     with the seed's name, peer URL, initial cluster and token.
- The main etcd container then starts in `new` state as a single-member cluster;
  the remaining members join as learners.
- The etcd image provides `etcdutl`, keeping the restore tool in lockstep with
  `spec.version`. The operator image provides the agent binary; the agent image
  reference is a controller option/flag (`SnapshotAgentImage`).
- Restored snapshots with etcd auth enabled are documented as unsupported
  unless they already contain the operator's `etcd-admin` identity.

### kcm integration

- `kcm` imports `etcd.crochee.io/v1alpha1` types and constants, creates
  `EtcdClient` objects owned by the Cluster, reads `EtcdCluster` status and the
  trusted CA ConfigMap (`<cluster>-trusted-ca`, keys `ca.crt`, `own.crt`)
  exactly as before, and sets the `/kcm/<Cluster>` prefix explicitly.
- `kcm`'s ClusterRole gains the verbs the embedded etcd controllers need on the
  new group (markers in `internal/controller`, verified by `rbac_test.go`).
- `kcm`'s `config/crd` drops etcd CRDs; deploy targets apply the etcd CRDs from
  the dependency's module directory (`go list -m -f '{{.Dir}}'`), and kcm's
  samples drop etcd objects (they move to the new repo's samples).
- `kcm`'s e2e updates its etcd manifests to `etcd.crochee.io/v1alpha1` and
  ordinal member names; behavior otherwise unchanged.

## Testing Decisions

- Test external behavior: CRDs via envtest (schema, defaults, CEL, status
  subresource, printer columns), reconcile decisions via envtest with the fake
  protocol, protocol mapping via a real gRPC fake etcd over TLS, pure
  lifecycle arithmetic via table tests, rendering via object equality tests,
  S3 client against an `httptest` server.
- Highest seams: envtest for the reconciler; kind e2e for the real etcd image,
  learner scale-up/down, roll, PDB, deletion cascade and (optionally) snapshot
  restore.
- Prior art from `kcm/internal/etcd`: `suite_test.go` envtest harness with
  write-counting client, `fake_test.go` scripted protocol, `client_test.go`
  fake etcd server, `lifecycle_test.go`, `objects_test.go`, `schema_test.go`.
- Every controller test asserts a settled second pass performs zero writes.
- Crash-safety cases are covered by driving the fake protocol into each
  idempotent path (add/promote/remove already done) and reconciling again.

## Out of Scope

- Per-member snapshot seeding (impossible by etcd protocol; see Solution).
- Manual quorum-loss recovery annotation (`--force-new-cluster` workflow).
- Scale-to-zero (`spec.replicas: 0`).
- Snapshot backup scheduling / `EtcdSnapshot` object (only bootstrap restore).
- Helm charts (kustomize manifests only).
- Migration of existing `kcm.io` etcd objects (the project is unreleased; old
  local objects are recreated).

## Further Notes

- `kcm` keeps its Cluster CA rotation; etcd CA rotation is owned by this module.
- Design document invariants adopted: one change in flight per cluster, one
  learner per cluster, claim before `MemberAddAsLearner`, promotion by etcd's
  readiness, never start old member identity on empty data, quorum precheck
  before removal, live query before decisions, manual quorum-loss recovery
  only, `Paused` suppresses changes not refresh, finalizer does etcd cleanup
  and leaves Pod/PVC to OwnerReference GC (except where ordinal replacement
  must wait for them to be gone).
