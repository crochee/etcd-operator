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
  owns is read from that cache and written straight to the API server (the
  issued Secrets are in it because cert-manager copies
  `spec.secretTemplate.labels`, and nothing else of the Certificate, onto the
  Secret it issues, and the operator sets the cluster label there); user-owned
  PKI (the Issuer named by `spec.ca.issuerRef` and its CA Secret, and Client CA
  Secrets, listed at most once per namespace per settled period) is read
  straight from the API server, and so is every read before an irreversible
  decision (see
  `docs/adr/0018-pki-reads-come-from-the-label-scoped-cache.md`). The
  readiness probe waits for the cache to sync, and the Deployment runs two
  replicas behind a PodDisruptionBudget with graceful shutdown.
- Reconcile event filters drop status-only updates of the operator's own
  objects and kubelet Pod status churn the controller cannot act on; a
  settled pass performs zero writes and makes no request to the API server
  for a cluster that builds its own CA.
- Every pass refreshes live etcd state first (`MemberList`, `AuthEnabled` and
  the cluster ID over the cluster's own client; per member, over a client
  dialed to that member alone, `Status` then `AlarmList`, the members in
  parallel under 3s each) over connections the protocol client pool keeps
  between passes, so a settled pass makes no TLS handshake. Status
  observation fields are never decision inputs, except a member's own
  `status.readyTemplateHash`: the operator's memory of the template the
  member last answered under, not an observation field.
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

- **Cost model.** A settled cluster (Ready, nothing left to change) that
  builds its own CA costs no request to the API server per pass: the PKI the
  operator owns is read from the label-scoped cache and nothing is written.
  The steady-state budget test (`internal/etcd/steady_state_test.go`: 5
  clusters in one namespace over 5 periods of 1s) asserts it: no GET, no
  write, and at most one LIST per period for the whole process. A Ready
  cluster with `spec.ca.issuerRef` is the exception: it reads the user's
  Issuer and its CA Secret straight from the API server every pass, 3 GET
  (the Issuer twice, the Secret once), about 100 requests/s at 1000 such
  clusters. Per pass a cluster makes 2 + 2m etcd RPCs (m members:
  `MemberList` and `AuthEnabled` on the client of the cluster, `Status` then
  `AlarmList` on each member's own client) and no TLS handshake: every RPC
  rides a connection the pool keeps between passes. clientv3's own `Status`
  opens a connection per call (2-3ms of CPU each, 100 a second at 1000
  clusters); the operator asks it on the connection dialed to the member,
  which the probe of the member also asks for its alarms. The LIST is the
  Client CA Secrets of a namespace, one per namespace per settled period for
  the whole process (`Options.ClientCAs`, a `NewClientCAStore` whose TTL is
  the settled requeue); an operator with `--namespace` lists only its own, so
  a namespaced Role is enough. The list lives one settled period and a
  cluster's pass comes once per settled period, so a Client CA Secret added
  or deleted reaches a cluster's trust bundle up to two settled periods
  later (60s at the default), where a pass listing them every time took at
  most one. Before this work the
  pass of a three-member cluster made 32 GET + 1 LIST (19 Secrets, 10
  Certificates, 2 Issuers, the Client CA list and the legacy pod-template
  ConfigMap) and 9 handshakes every 30s: about 1100 requests and 300
  handshakes a second at 1000 clusters. Its EtcdMembers and Pods are listed
  through the index on the cluster label that the cluster reconciler
  registers on the cache, so a pass costs the same whatever shares its
  namespace (see
  `docs/adr/0020-etcdmembers-and-pods-listed-through-the-cluster-label-index.md`):
  `make scale` measures a mean pass of 2.53 ms at 300 clusters and 2.56 ms
  at 1000, where the label scan measured 3.7 ms and 6.0 ms.
- **Measured.** `make scale` runs `internal/etcd/scale_test.go` (built with
  `-tags scale`, kept out of `make test`) over the fleet `fleet_test.go`
  builds with the real renderers, a real manager, the three controllers and a
  fake etcd protocol per cluster, in one namespace at the settled requeue of
  30s; `SCALE_CLUSTERS` (default 300) and `SCALE_WINDOW` (default 40s) size
  it. Its log carries the table: per controller the pass rate and the mean
  and slowest duration, the API requests by verb, the pool, the resident
  memory and the depth of each workqueue (`workqueue_depth{controller}`,
  sampled every 100ms). Two runs:

  | | 300 clusters × 3 | 1000 clusters × 3 |
  |---|---|---|
  | cluster passes | 10.0/s, mean 2.53ms | 33.3/s, mean 2.56ms |
  | API requests | 0 GET, 0 writes, 1 LIST | 0 GET, 0 writes, 1 LIST |
  | pool | 1200 entries, 0 misses | 4000 entries (cap 4096), 0 misses |
  | workqueue depth, errors | 0, 0 | 0, 0 |
  | resident memory | 169MiB | 396MiB, about 0.16 core |

  The resident memory is that of the test process with fake protocols in the
  pool: what real etcd clients cost comes on top (under Fixed bounds). The
  core figure is the CPU time of the test process over the window, sampled
  every 2s.
- **Knobs.**
  - `--max-concurrent-reconciles`: how many objects each of the three
    controllers reconciles at once (default 4). One object always serializes
    its own passes.
  - `--settled-requeue`: how long a settled cluster waits for its next pass
    (default 30s, at least 1s). The default stays 30s because the pass is the
    NOSPACE / CORRUPT alarm probe (etcd has no alarm push) and the bound on
    seeing a renewed certificate (one settled period) or a changed Client CA
    Secret (two); raising it trades slower alarm remediation and later
    certificate and Client CA changes for fewer etcd RPCs. The pool keeps a
    client for `max(90s, 2 × settled requeue)`, so raising it does not bring
    the handshakes back.
  - `--max-etcd-clients`: how many etcd clients the protocol client pool
    holds open at once (default 4096). A cluster of m members holds m + 1:
    its own client and one per member, which carries that member's `Status`
    and `AlarmList`. Past the cap the client released longest ago is closed
    and dialed again on its next pass, a handshake; raise it with the memory
    limit, since every real client costs about 100KiB.
  - `--reconciliation-timeout`: the deadline of one pass (default 5m, above
    the 2m bound of one S3 delete). A pass still running when it is over
    returns an error and is retried by the workqueue from what it kept;
    remediation progress is in `status.maintenance`.
  - `--namespace`: limits the whole watch, cache included, to one namespace.
  - `-warm-standby`: off by default. On, the standby replica starts the
    controller sources and fills its queues before it is leader
    (controller-runtime's `EnableWarmup`, beta), so a leader switch does not
    begin with a cold cache. The standby holds no etcd client: the pool runs
    on the leader only. The Deployment turns it on.
- **Fixed bounds.** The protocol client pool keeps one etcd client per
  endpoints + identity (a renewed certificate or a rotated CA is another
  client), closes a client idle for `max(90s, 2 × settled requeue)` (90s at
  the default) and holds at most `--max-etcd-clients` (4096), evicting the
  least recently released. A lease whose call hit its deadline is not
  returned to the pool, so the next pass dials fresh: that removes the
  15-minute black hole a long-lived client had after its node vanished. A
  three-member cluster holds four: the client its pass is dialed with and
  one per member, which carries that member's `Status` and `AlarmList`, so
  the default cap stands for 1024 three-member clusters, or 682 of five
  members (six each); past it, an evicted client is dialed again on its
  next pass. Measured on a real client against a fake etcd, with the fake in
  another process: an entry of one endpoint costs about 100KiB of resident
  memory (one connection, 5 goroutines), the client of a three-member
  cluster about 281KiB (one connection per endpoint under clientv3's round
  robin, 9 goroutines); the 4000 of 1000 clusters come to about 567MiB. The
  probes of the members run in parallel, 3s for the status of each and 3s
  for its alarms. A pass whose live `MemberList`
  did not come back backs off 5s → 10s → … → 2m, a paused pass or a cluster
  still forming included, and the next pass `MemberList` answers resets it;
  a cluster with a member that does not answer but a live `MemberList`
  keeps the 5s requeue, and each of its passes holds a worker for the 3s
  that member's status is waited for (its alarms, when it answered, have 3s
  more): with 4 workers about seven such clusters occupy the cluster
  controller, so raise `--max-concurrent-reconciles` when a node loss can
  leave more members than that unanswered.
- **What still grows with the fleet.** A pass costs the same whatever shares
  its namespace: its EtcdMembers and Pods come through the cluster label
  index (ADR 0020; mean 2.53ms at 300 clusters, 2.56ms at 1000). What grows
  is per cluster, about 330KiB of resident memory (the difference between
  the two runs over 700 clusters) and four pool entries (a main client and
  one per member), so one process is bounded by its memory and by the pool
  cap. One process targets 1000 clusters in one namespace; a fleet beyond
  that is split with `--namespace` (one operator per namespace or group of
  namespaces); there is no label sharding.
- **Capacity.** `config/manager/deployment.yaml` is sized from the
  1000-cluster run and the client costs above, with the arithmetic in its
  comments: 396MiB of operator plus 567MiB of etcd clients comes to 963MiB,
  which gives a limit of 1536Mi (59% more) with `GOMEMLIMIT=1280MiB` (a
  third above 963MiB, 256MiB under the limit); the 0.16 core of the run
  plus the etcd RPCs it faked (about 0.25ms each over the warm connections,
  eight in a pass of three members) comes to about 0.23 core and gives a
  limit of 2. The requests reserve what about 400 clusters need (512Mi,
  250m CPU) so a small cluster can schedule both replicas; a fleet near the
  target raises them to its expected usage (1Gi, 1 CPU). It passes
  `-max-concurrent-reconciles=4` and `-warm-standby`, and leaves the pool at
  its default cap (`--max-etcd-clients`). A smaller fleet can lower the
  requests and the limits.
- **What to watch.** `etcd_operator_client_pool_entries` near
  `--max-etcd-clients` (4096) or a rising
  `etcd_operator_client_pool_evictions_total`: the cap is reached, split by
  `--namespace` or raise the cap together with the memory limit.
  `etcd_operator_client_pool_misses_total`: flat once the fleet is settled
  (a miss follows a certificate renewal, a CA rotation, or a lease dropped
  at release because its call hit a deadline).
  `controller_runtime_reconcile_time_seconds` near the reconciliation
  timeout: passes are being cut off. `workqueue_depth{controller}` that
  stays above zero: workers are held by slow passes and healthy objects
  queue behind them.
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
take one of three ways:

- Cached — the settled pass of a cluster that builds its own CA makes no
  request to the API server: merge `controller.CacheOptions()` and pass the
  manager's client as `Options.Client`, leaving `Options.PKI` nil. This is
  what the standalone binary does. It holds only because the issued Secrets
  carry the cluster label: cert-manager copies `spec.secretTemplate.labels`,
  and no other label of the Certificate, onto the Secret it issues, and the
  operator sets the cluster label there (`newCertificate` and
  `newMemberCertificate` in `internal/etcd/objects.go`). The manager's
  client then answers only what carries the operator's labels: the host's
  own Secrets, Certificates and Issuers carry none and are no longer
  readable through it, so the host reads them through the manager's API
  reader, or stays on the Direct way (a direct `Options.PKI` client, the
  cache left unscoped).
- Direct — the behaviour before ADR 0018: keep passing a direct client as
  `Options.PKI`. Nothing is forced into the cache; the operator's own PKI
  objects are read from the API server on every pass, as before.
- Neither — the manager's client as `Options.Client` with `Options.PKI` nil
  and no `controller.CacheOptions()` merged (nor the same three kinds scoped
  by the host): the operator's own PKI reads still go to the manager's cache.
  controller-runtime's client reads a kind with no informer by starting one,
  scoped by nothing unless the host scoped it, and waiting for it to list
  every object of the kind in the watched namespaces; the first read of a
  Secret, a Certificate and an Issuer each pays that list, and from then on
  every Secret of those namespaces sits in the host's memory, not only the
  operator's. It converges and the settled pass of a cluster that builds
  its own CA makes no request, but it is the caching the Direct way avoids.
  The user-owned PKI is not affected: it is read through the manager's API
  reader (`directReader()`) either way.

Either way `SetupWithManager` — `etcd.SetupWithManager` behind
`controller.SetupWithManager` — registers the `EtcdSnapshot.spec.cluster`
index on the manager cache (ADR 0017) and the cluster label index of the
EtcdMembers and Pods (ADR 0020), the protocol client pool behind the dialer
unless `Options.Dial` is set, and `Options.ClientCAs`, always: it is a
`NewClientCAStore` whose TTL is the settled requeue, which
`etcd.SetupWithManager` sets (`controller.Options` has no field of its own).
The cluster label index is served by that cache alone: `Options.Client` is
the manager's client, never one talking straight to the API server. The
warm standby is the host's to choose: controller-runtime's manager option
`EnableWarmup`, which the standalone binary passes for `-warm-standby`. The
knobs of the [Scale and cost](#scale-and-cost) section are
`controller.Options` fields with the same defaults as the flags:
`MaxConcurrentReconciles`, `ReconciliationTimeout`, `SettledRequeue`,
`MaxEtcdClients`.

`kcm` imports `github.com/crochee/etcd-operator/api/v1alpha1` and
`github.com/crochee/etcd-operator/controller`, registers the scheme and calls
`controller.SetupWithManager(mgr, controller.Options{...})`. During development
its `go.mod` carries `replace github.com/crochee/etcd-operator => ../etcd-operator`;
after a release the `replace` goes away.

See `GLOSSARY.md` for the vocabulary and `docs/adr/` for decisions.
