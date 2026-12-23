# etcd-operator

Kubernetes operator for etcd clusters driven by the `etcd.crochee.io/v1alpha1` API:
one member per `EtcdMember`, learner-first scaling, quorum-safe scale-down,
ordinal-preserving replacement, alarm remediation, PodDisruptionBudgets,
`Paused`, CA rotation and S3 snapshot bootstrap restore.

It runs standalone (`cmd/etcd-operator`) or is embedded in `kcm-operator` as a
library (`api/v1alpha1` + `controller`) in the same process.

New to the operator? See [`docs/quickstart.md`](docs/quickstart.md).

## CRDs

- **EtcdCluster** — the desired cluster (`repository`, `version`, `replicas`
  0 or odd 0–7, `volumeClaimTemplates`, user-owned `podTemplate`, `ca`,
  `paused`, immutable bootstrap `snapshot`, optional `backup` schedule;
  `replicas: 0` stops the cluster and keeps the last member's data claim,
  named by `status.retainedDataClaim`).
- **EtcdMember** — persisted member state (`phase`, `recreateCount`,
  `memberID`, `state`, `ready`, `peerURL`, conditions); named
  `<cluster>-<ordinal>`; owns its Pod, claims, and its peer/server
  Certificates and Secrets (the retained data claim of a cluster scaled to
  zero belongs to the `EtcdCluster` instead).
- **EtcdSnapshot** — one member's snapshot to S3 or a fresh PVC, taken by a
  Job running the operator image's `snapshot-save` agent (`phase`, `location`,
  `sizeBytes`, `revision`).
Consumers are not a CRD here. The operator publishes `<cluster>-admin` (the
`etcd-admin` client certificate, root role) and `status.endpoints` (the client
URL of each member, under the headless Service named after the cluster);
clients create their own users and roles with that credential, and declare
extra client CAs with a Secret labelled `etcd.crochee.io/client-ca=true`. A
consumer that needs a cluster kept alive holds a finalizer on the
`EtcdCluster`; the operator keeps serving while another finalizer is present.
`kubectl get etcdclusters` (or `kubectl get etcd`) shows Ready, Phase, Version,
Endpoints and Admin Secret; `kubectl get etcdmembers` is the technician view.

## Design rules

- Three controllers: `EtcdClusterReconciler` owns the cluster, its members and
  etcd membership (one change in flight per cluster; different clusters run in
  parallel); `EtcdMemberReconciler` owns each member's Pod, claims and
  certificates; `EtcdSnapshotReconciler` owns each snapshot's Job and claim.
- The manager cache scopes the high-cardinality kinds (Pods, claims,
  ConfigMaps, Services, PodDisruptionBudgets and Jobs) to the labels the
  operator puts on its own objects and strips managed fields; `--namespace`
  limits the whole watch to one namespace (default: every namespace).
  `--namespace` and `--max-concurrent-reconciles` are the scale knobs; the
  readiness probe waits for the cache to sync, and the Deployment runs two
  replicas behind a PodDisruptionBudget with graceful shutdown.
- Reconcile event filters drop status-only updates of the operator's own
  objects and kubelet Pod status churn the controller cannot act on; a settled
  pass performs zero writes.
- Every pass refreshes live etcd state first; status observation fields are
  never decision inputs, except a member's own `status.readyTemplateHash`: the
  operator's memory of the template the member last answered under, not an
  observation field.
- Promotion relies on etcd's own learner catch-up check.
- Scale-down removes the highest ordinal whose removal keeps quorum; the leader
  is moved first. Scaling to zero (`spec.replicas: 0`) stops the last
  operator-managed member without a protocol `MemberRemove` and keeps its
  `data` claim: the claim is re-parented to the `EtcdCluster`, marked
  `etcd.crochee.io/retained-data=true` and named by `status.retainedDataClaim`
  (`Ready=False`, reason `ScaledToZero`); the member controller skips it while
  deleting the member's Pod and other claims. Scaling back up recreates the
  original member name on that claim so etcd restores from the WAL with the
  same cluster ID and data, then adds the remaining ordinals as learners. If
  the retained claim is gone or deleting, or the resumed cluster ID differs
  from the latched one, the cluster refuses with `RetainedDataUnavailable`
  until the user sets `etcd.crochee.io/accept-empty-cluster=true`, which
  discards the retained data and forms a new empty cluster. Deleting the
  `EtcdCluster` deletes the retained claim with it (see
  `docs/adr/0014-scale-to-zero-retains-the-last-data-claim.md`).
- Rolling changes restart followers first, leader last, one at a time.
- CORRUPT and NOSPACE alarms are remediated ahead of everything else with
  progress in `status.maintenance`.
- `spec.paused` stops all mutations; the status still refreshes.
- Snapshot restore happens once at bootstrap before `status.clusterID` is
  latched (see `docs/adr/0003-snapshot-restore-is-bootstrap-only.md`);
  `EtcdSnapshot` is unrelated to it. Both agent subcommands are bounded by a
  timeout and cancel on SIGTERM; a snapshot Job also carries an active
  deadline, a non-root RuntimeDefault security context and an explicit agent
  timeout.
- Members prefer different nodes (preferred host anti-affinity), run under a
  PDB sized to the quorum of the larger of live voters and desired replicas,
  and roll without interruption: followers first, best-effort leader move,
  quorum precheck before every restart or removal, one change per pass per
  cluster. Clusters reconcile in parallel (`--max-concurrent-reconciles`).
- Access: every member is reached under the headless Service named after the
  cluster (`https://<member>.<cluster>.<ns>.svc:2379`); `status.endpoints`
  lists the client URL of every member, sorted by member name, and a client
  takes the list as its endpoints (etcd clients balance across members;
  a single DNS name would be one endpoint). `status.adminSecret` is the Secret
  carrying the `etcd-admin` client certificate and CA bundle; extra client CAs
  are trusted via Secrets labelled `etcd.crochee.io/client-ca=true`. Consumers
  hold a finalizer on an `EtcdCluster` to keep it serving while a consumer
  still uses it.
- Pod template: `EtcdCluster.spec.podTemplate` is the user's input; the
  operator overlays only what the protocol requires (image, the etcd command,
  certificate and data mounts, labels), and merges the `etcd` container's
  `args` over the operator's flags: the operator's flags are the base, a
  same-named user flag wins, other user flags follow, and `EtcdProtectedArgs`
  are refused with `ProtectedFlag` instead of overridden. A member never Ready
  on its current template is reported as `MemberNeverReady` and is neither
  recreated nor replaced (see
  `docs/adr/0008-user-pod-template-and-claim-templates.md` and
  `docs/adr/0013-etcd-args-from-pod-template.md`). Each `EtcdMember` carries
  the effective template of its Pod in `spec.podTemplate` and starts its Pod
  from that template and no other.
- Snapshots: `EtcdSnapshot` snapshots one member through a Job running the
  operator image's `snapshot-save` agent against that member's client URL;
  one snapshot runs at a time per cluster; `EtcdCluster.spec.backup` schedules
  one per member with per-member retention; deleting a snapshot by hand keeps
  its data (see `docs/adr/0011-etcdsnapshot-per-member-snapshots.md`).
- Version gate: rolling to the desired template is refused (no member spec or
  Pod changes, scale-up waits) when its etcd version is a downgrade or more
  than one minor above a member's; the cluster reports `UpgradeBlocked=True` and
  stays Ready serving the old members (see
  `docs/adr/0006-manual-members-and-version-gated-rollout.md`).
- Manual member: a user-created `EtcdMember` (no controller ownerRef to the
  cluster) joins like any member, keeps the `spec.podTemplate` its user gave it,
  is not counted against `spec.replicas`, and is never removed to scale down.

## Build and test

```sh
make test          # envtest + unit + protocol tests
make lint vet fmt
make manifests     # regenerate deepcopy, CRDs, RBAC
make images        # operator image
make e2e           # kind e2e
```

## Embedding in kcm

An embedding host should apply `controller.CacheOptions()` to its manager
cache (or scope the same objects itself) so Secrets never enter the cache and
the high-cardinality kinds are bounded by the operator's labels.

`kcm` imports `github.com/crochee/etcd-operator/api/v1alpha1` and
`github.com/crochee/etcd-operator/controller`, registers the scheme and calls
`controller.SetupWithManager(mgr, controller.Options{...})`. During development
its `go.mod` carries `replace github.com/crochee/etcd-operator => ../etcd-operator`;
after a release the `replace` goes away.

See `GLOSSARY.md` for the vocabulary and `docs/adr/` for decisions.
