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
  etcd membership (one change in flight per cluster); `EtcdMemberReconciler`
  owns each member's Pod, claims and certificates; `EtcdSnapshotReconciler`
  owns each snapshot's Job and claim. The three reconcile the same number of
  objects in parallel (`--max-concurrent-reconciles`); one object always
  serializes its own passes.
- The manager cache scopes what the operator reads to the labels it puts on
  its own objects (Pods, claims, ConfigMaps, Services, PodDisruptionBudgets,
  Jobs, and the PKI it owns: Secrets, cert-manager Certificates and Issuers
  by the cluster label) and strips managed fields; `--namespace` limits the
  whole watch to one namespace (default: every namespace). PKI the operator
  owns is read from that cache and written straight to the API server;
  user-owned PKI (the Issuer named by `spec.ca.issuerRef` and its CA Secret,
  and Client CA Secrets, listed at most once per settled period) is read
  straight from the API server, and so is every read before an irreversible
  decision (see
  `docs/adr/0018-pki-reads-come-from-the-label-scoped-cache.md`). The
  readiness probe waits for the cache to sync, and the Deployment runs two
  replicas behind a PodDisruptionBudget with graceful shutdown.
- Reconcile event filters drop status-only updates of the operator's own
  objects and kubelet Pod status churn the controller cannot act on; a settled
  pass performs zero writes and makes no request to the API server.
- Every pass refreshes live etcd state first (`MemberList`, `Status` per
  member, `AlarmList` on the main connection and then once per member in
  parallel under 3s each, `AuthEnabled`, cluster ID) over connections the
  protocol client pool keeps between passes; status observation fields are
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
  cluster. Objects reconcile in parallel, up to `--max-concurrent-reconciles`
  per controller.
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
  `spec.cluster` is a selectable field: `kubectl get etcdsnapshots
  --field-selector spec.cluster=<name>` lists a cluster's snapshots, and the
  operator lists them the same way (see
  `docs/adr/0017-etcdsnapshot-listed-by-its-selectable-cluster-field.md`).
- Version gate: rolling to the desired template is refused (no member spec or
  Pod changes, scale-up waits) when its etcd version is a downgrade or more
  than one minor above a member's; the cluster reports `UpgradeBlocked=True` and
  stays Ready serving the old members (see
  `docs/adr/0006-manual-members-and-version-gated-rollout.md`).
- Manual member: a user-created `EtcdMember` (no controller ownerRef to the
  cluster) joins like any member, keeps the `spec.podTemplate` its user gave it,
  is not counted against `spec.replicas`, and is never removed to scale down.

## Scale and cost

- **Cost model.** A settled cluster (Ready, nothing left to change) costs no
  request to the API server per pass: the PKI the operator owns is read from
  the label-scoped cache and nothing is written; the steady-state budget test
  asserts it. Per pass it makes 3 + 2m etcd RPCs over pooled connections (m
  members: `MemberList`, one `Status` per member, `AlarmList` on the main
  connection and once per member, `AuthEnabled`) and no TLS handshake. Before,
  the same pass made 13 + 2m direct requests and 1 + m handshakes every 30s.
  Its EtcdMembers and Pods are listed through the index on the cluster label
  that the cluster reconciler registers on the cache, so a pass costs the
  same whatever shares its namespace (see
  `docs/adr/0020-etcdmembers-and-pods-listed-through-the-cluster-label-index.md`):
  `make scale` measures a mean pass of 2.6 ms at 300 clusters and 2.5 ms at
  1000, where the label scan measured 3.7 ms and 6.0 ms.
- **Knobs.**
  - `--max-concurrent-reconciles`: how many objects each of the three
    controllers reconciles at once (default 4). One object always serializes
    its own passes.
  - `--settled-requeue`: how long a settled cluster waits for its next pass
    (default 30s, at least 1s). The default stays 30s because the pass is the
    NOSPACE / CORRUPT alarm probe (etcd has no alarm push) and the bound on
    seeing a renewed certificate or a changed Client CA Secret; raising it
    trades slower alarm remediation for fewer etcd RPCs. Above 90s the pool
    sweeps the clients between two passes, so the handshake comes back.
  - `--reconciliation-timeout`: the deadline of one pass (default 5m, above
    the 2m bound of one S3 delete). A pass still running when it is over
    returns an error and is retried by the workqueue from what it kept;
    remediation progress is in `status.maintenance`.
  - `--namespace`: limits the whole watch, cache included, to one namespace.
- **Fixed bounds.** The protocol client pool keeps one etcd client per
  endpoints + identity (a renewed certificate or a rotated CA is another
  client), closes a client after 90s idle and holds at most 4096, evicting
  the least recently released. Alarm probes run per member in parallel under
  3s each. A cluster whose live `MemberList` fails backs off 5s → 10s → … →
  2m and is reset by its next live pass; a cluster with a dead member but a
  live `MemberList` keeps the 5s requeue.
- **Capacity.** One process targets 1000 clusters × 3 members (about 4000
  pooled clients, under the cap); `config/manager/deployment.yaml` is sized
  from `make scale` at that size. Beyond that, split the fleet by
  `--namespace` (one operator per namespace or group of namespaces); there is
  no label sharding. `-warm-standby` (off by default) lets the standby replica
  warm its cache so a leader switch does not start cold.
- **What to watch.** `etcd_operator_client_pool_entries` near 4096 or a rising
  `etcd_operator_client_pool_evictions_total`: the cap is reached, split by
  `--namespace`. `etcd_operator_client_pool_misses_total`: flat once the
  fleet is settled (a miss follows a certificate renewal or a CA rotation).
  `controller_runtime_reconcile_time_seconds` near the reconciliation
  timeout: passes are being cut off. A workqueue depth that stays above zero:
  workers are held by slow passes and healthy objects queue behind them.
- **Snapshots by cluster.** `kubectl get etcdsnapshots --field-selector
  spec.cluster=<name>` lists a cluster's snapshots; the operator lists them
  the same way (see
  `docs/adr/0017-etcdsnapshot-listed-by-its-selectable-cluster-field.md`).

## Build and test

```sh
make test          # envtest + unit + protocol tests
make scale         # capacity of a settled fleet (-tags scale, not in make test)
make lint vet fmt
make manifests     # regenerate deepcopy, CRDs, RBAC
make images        # operator image
make e2e           # kind e2e
```

## Embedding in kcm

An embedding host should merge `controller.CacheOptions()` into its manager
cache (or scope the same objects itself): the high-cardinality kinds are
bounded by the operator's labels, and the PKI the operator owns (Secrets,
cert-manager Certificates and Issuers carrying the cluster label) is read
from that cache (see
`docs/adr/0018-pki-reads-come-from-the-label-scoped-cache.md`). PKI reads
take one of two ways:

- Cached — a settled pass makes no request to the API server: merge
  `controller.CacheOptions()` and pass the manager's client as
  `Options.Client`, leaving `Options.PKI` nil. This is what the standalone
  binary does.
- Direct — the behaviour before ADR 0018: keep passing a direct client as
  `Options.PKI`. Nothing is forced into the cache; the operator's own PKI
  objects are read from the API server on every pass, as before.

Either way `SetupWithManager` registers the `EtcdSnapshot.spec.cluster` index
on the manager cache (ADR 0017) and the cluster label index of the EtcdMembers
and Pods (ADR 0020), the protocol client pool behind the dialer unless
`Options.Dial` is set, and the process-wide Client CA list with the settled
period as its freshness bound. The cluster label index is served by that
cache alone: `Options.Client` is the manager's client, never one talking
straight to the API server. The knobs of the
[Scale and cost](#scale-and-cost) section are `controller.Options` fields with
the same defaults as the flags: `MaxConcurrentReconciles`,
`ReconciliationTimeout`, `SettledRequeue`.

`kcm` imports `github.com/crochee/etcd-operator/api/v1alpha1` and
`github.com/crochee/etcd-operator/controller`, registers the scheme and calls
`controller.SetupWithManager(mgr, controller.Options{...})`. During development
its `go.mod` carries `replace github.com/crochee/etcd-operator => ../etcd-operator`;
after a release the `replace` goes away.

See `GLOSSARY.md` for the vocabulary and `docs/adr/` for decisions.
