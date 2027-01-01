# etcd-operator

Kubernetes operator for etcd clusters driven by the `etcd.crochee.io/v1alpha1` API:
one member per `EtcdMember`, learner-first scaling, quorum-safe scale-down,
ordinal-preserving replacement, alarm remediation, PodDisruptionBudgets,
`Paused`, CA rotation and S3 snapshot bootstrap restore. Deployed standalone,
every replica is active: the replica count of its Deployment is the capacity.

It runs standalone (`cmd/etcd-operator`) or is embedded in `kcm-operator` as a
library (`api/v1alpha1` + `controller`) in the same process; embedded, it is
sharded only when the host asks for it.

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
  serializes its own passes. The cluster and member controllers watch the
  Secrets and Certificates of their clusters: a pass waiting for cert-manager
  to issue them is woken by the object, not by its next requeue.
- The manager cache scopes what the operator reads to the labels it puts on
  its own objects (Pods, claims, ConfigMaps, Services, PodDisruptionBudgets,
  Jobs, and the PKI it owns: Secrets, cert-manager Certificates and Issuers
  by the cluster label) and strips managed fields; `--namespace` limits the
  whole watch to one namespace (default: every namespace). PKI the operator
  owns is read from that cache, watched through it and written straight to
  the API server (the
  issued Secrets are in it because cert-manager copies
  `spec.secretTemplate.labels`, and nothing else of the Certificate, onto the
  Secret it issues, and the operator sets the cluster label there); user-owned
  PKI (the Issuer named by `spec.ca.issuerRef` and its CA Secret, and Client CA
  Secrets, listed at most once per namespace per settled period) is read
  straight from the API server, and so is every read before an irreversible
  decision (see
  `docs/adr/0018-pki-reads-come-from-the-label-scoped-cache.md`). A miss of
  the label-scoped cache is not a fallback to the API server: the one a pass
  confirms is an issued Secret its Certificate says is issued, and a Secret
  that exists without the cluster label is reported as `ObjectConflict`
  instead of waited for (see
  `docs/adr/0024-a-miss-of-the-label-scoped-cache-is-confirmed-not-fallen-back-on.md`).
  The
  readiness probe waits for the cache to sync, and the Deployment runs two
  active replicas behind a PodDisruptionBudget with graceful shutdown.
- **Every replica is active** (ADR 0025). The standalone operator runs
  without leader election. Each replica keeps a Lease of its own in the
  operator's namespace — `etcd-operator-shard-<pod name>`, labelled
  `etcd.crochee.io/shard-member`, renewed every 10s to last 30s — and a
  consistent-hash ring over the replicas whose Leases are alive says which
  replica owns each shard key: `namespace/<cluster>` for a cluster and for
  everything of it that carries its cluster label, `namespace/<owner>` for
  what a controller owns, `namespace/<name>` for anything else; an
  `EtcdSnapshot` and the Job named after it share one key. Every event
  source of the three controllers is filtered by ownership, ownership is
  checked again at the entry of every pass (a `RequeueAfter` skips the
  event filters), and whenever the ring changes each replica lists what it
  now owns from the cache and enqueues it — the shard takeover — so a
  cluster that moved is picked up without any Kubernetes event. Nothing is
  reconciled before a replica has computed its first ring. A replica that
  crashes stays in the ring until its Lease runs out, about 35s after its
  last renewal (30s and 5s of grace); a replica that stops gracefully
  deletes its Lease and its clusters move at once. The RBAC for it is in
  `config/rbac/cluster_role.yaml`: `list`, `watch`, `patch` and `delete`
  on Leases, next to the `get`, `create`, `update` that the leader election
  of `--sharding=false` takes — the heartbeat applies its Lease, the
  ring's informer lists and watches them, a stopping replica deletes its
  own.
- **Scaling the Deployment moves more clusters than the new replica's
  share.** The ring has a load bound, so when a replica joins it spreads
  the partitions again, and the replicas that stayed swap clusters between
  them. Measured on 1000 shard keys over 300 sets of pod names: adding one
  replica to two moved 16–64% of the keys (39% on average), to three
  11–60%, to four 6–55%; the shares are uneven too, 35–65% with two
  replicas and 5–35% with four. Every cluster that moves crosses the
  handoff window, so scale up at a quiet moment; a rollout of two replicas
  moves every cluster at least once (ADR 0025). Where to see a takeover: the
  replica that computed a new ring logs `the shard ring changed`, and
  `the shard takeover` with the `members` of the ring and how many
  `etcdclusters`, `etcdmembers` and `etcdsnapshots` it handed to its
  controllers; its metrics carry `etcd_operator_shard_ring_members` (the
  replicas of the ring), `etcd_operator_shard_takeover_objects_total` (what
  its takeovers handed over, by `kind`) and
  `etcd_operator_shard_owned_objects` (what it owns, by `kind`, as its last
  takeover found it), `etcd_operator_shard_takeover_duration_seconds`
  (how long a takeover took). A beat the API server refused, a ring
  recomputation whose list failed and a Lease a stopping replica could not
  delete are counted as well (`etcd_operator_shard_heartbeat_failures_total`,
  `etcd_operator_shard_ring_recompute_failures_total`,
  `etcd_operator_shard_lease_release_failures_total`).
- **The handoff window has no fence.** While a shard moves — from the
  start of a replica to its first ring, from a ring change to each replica
  recomputing the ring, and for as long as a pass the previous owner
  already started keeps running — two replicas may pass over the same
  cluster at once. Nothing fences them off. A pass is level-triggered and
  writes idempotently (create-then-`AlreadyExists`, patch by diff), and
  every irreversible step takes a live-state precheck against etcd's own
  member list or a quorum precheck; beyond that, two passes at once cost
  conflicts the workqueue retries and `AlreadyExists`.
  `internal/etcd/sharding_test.go` runs two and three sharded managers with
  their own Leases and rings over one control plane: one owner per cluster;
  a deleted Lease hands the clusters over and the new owner remediates an
  alarm no Kubernetes event announced; a third replica takes its share and
  no cluster is left unmanaged; a replica that stops gracefully releases
  its Lease at once.
  `internal/etcd/handoff_window_test.go` makes the window itself permanent:
  two managers pass over one cluster at once for the whole test, their live
  refreshes meeting before either acts, through a scale up and down, a
  roll and a CA rotation, and what is left once both settle is asserted
  against the same scenarios under one manager — the members the spec asks
  for, by name, and no other, none a learner or a ghost, every claim in
  place, authentication on, the status agreeing with etcd. It found one
  harm, since fixed and covered by `ghost_test.go`: two passes could add
  one member as a learner twice, and the second entry etcd then lists at
  the member's peer URL kept the cluster from converging. A pass now
  removes such a ghost before it promotes or adds, and names each member
  once in its status.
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
  it. The fleet is built and started at once and not staggered by the test:
  each cluster's settled passes land at the slot of its name in the period,
  so the fleet spreads itself over one period, and the test asserts the
  passes cover the period's seconds instead of returning together on the
  same second. Its log carries the table: per controller the pass rate and
  the mean and slowest duration, how the passes spread over the seconds of
  one period, the API requests by verb, the pool, the resident memory and
  the depth of each workqueue (`workqueue_depth{controller}`, sampled every
  100ms). Two runs:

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
- **Creating a fleet.** `make create` runs `internal/etcd/create_test.go`
  (same tag, kept out of `make test`): it creates `CREATE_CLUSTERS` clusters
  of `CREATE_REPLICAS` members at once and measures the time to every one
  Ready, with a stand-in for cert-manager that issues a Secret for every
  Certificate at once and a stand-in for kubelet and etcd under which a
  member answers `CREATE_POD_DELAY` after its Pod exists (reported Running).
  `CREATE_CONCURRENCY` and `CREATE_FORMING_TIMEOUT` override the two knobs.
  A cluster costs about 65 writes and 13 to 27 passes of the cluster
  controller.

  Before certificates woke passes (ADR 0021), Pods answering 10s after they
  exist:

  | clusters × 3 | workers | forming wait | all Ready | median cluster | mean pass |
  |---|---|---|---|---|---|
  | 300 | 4 | 10s | 1m32s | 1m28s | 53ms |
  | 300 | 4 | 2s | 1m33s | 1m27s | 52ms |
  | 300 | 16 | 10s | 1m26s | 1m21s | 158ms |
  | 300 | 16 | 2s | 1m19s | 1m15s | 131ms |
  | 300 | 64 | 2s | 1m11s | 1m03s | 248ms |
  | 1000 | 4 | 2s | 2m01s | 1m49s | 35ms |
  | 1000 | 8 | 2s | 1m40s | 1m34s | 49ms |
  | 1000 | 16 | 2s | 1m37s | 1m28s | 81ms |
  | 1000 | 32 | 2s | 1m35s | 1m25s | 123ms |
  | 1000 | 64 | 2s | 1m31s | 1m23s | 206ms |

  With Pods answering after 30s, 1000 clusters take 2m58s at 16 workers and
  2m36s at 64; at 300 clusters and 4 workers the forming wait alone tells:
  3m13s at 10s against 2m57s at 2s. With Pods answering at once, 300 clusters
  are Ready in 38s.

  With the Secret and Certificate watches (ADR 0022), which wake a pass as
  cert-manager issues instead of at its next requeue:

  | clusters × 3 | Pods answer after | workers | all Ready | median cluster | mean pass | passes that errored |
  |---|---|---|---|---|---|---|
  | 300 | at once | 16 | **23s** (was 38s) | 20s | 75ms | 0 |
  | 300 | 10s | 16 | **1m03s** (was 1m19s) | 1m01s | 130ms | 0 |
  | 1000 | 10s | 4 | 1m46s (was 2m01s) | 1m37s | 33ms | 0 |
  | 1000 | 10s | 8 | 1m34s (was 1m40s) | 1m25s | 53ms | 0 |
  | 1000 | 10s | 16 | **1m26s** (was 1m37s) | 1m19s | 75ms | 0 |
  | 1000 | 10s | 64 | 2m15s (was 1m31s) | 2m08s | 325ms | 46 |
  | 1000 | 30s | 16 | 2m48s (was 2m58s) | 2m40s | 82ms | 0 |

  Sixteen stays the default. The watches make the load come in bursts — as
  many passes wake as Secrets are issued — and worker count is what turns a
  burst into concurrent writes: at 32 and 64 workers the envtest control
  plane of the run saturates first (passes time out, watches drop), and 64
  is slower than 16. The stand-in issues everything at once, in burstier
  fashion than cert-manager (5 workers by default), and etcd answers in
  process: a real storm adds cert-manager's own issuance and the start of
  etcd itself.

  Pacing the starts of passes (`--max-reconciles-per-second`, ADR 0023)
  takes the failures at 32 workers away but buys no speed, and 64 workers
  stay unreliable; 1000 clusters, Pods answering after 10s:

  | workers | starts a second | all Ready | cluster passes | mean pass | in flight | outcome |
  |---|---|---|---|---|---|---|
  | 16 | unpaced | 1m26s | 186/s | 75ms | 14 | clean |
  | 16 | 300 | 1m34s | 165/s | 72ms | 12 | clean, 10% slower |
  | 32 | 190 | 1m55s | 147/s | 102ms | 15 | clean |
  | 32 | 300 | 1m32s, 1m33s | 180/s | 119ms | 21 | clean, twice |
  | 32 | 400 | 1m43s | 167/s | 156ms | 26 | clean |
  | 64 | 400 | 3m53s | 86/s | 668ms | 58 | a pass errored |
  | 64 | 400 | 1m28s | 216/s | 214ms | 46 | clean |
  | 64 | 800 | 1m23s | 228/s | 216ms | 49 | clean |
  | 64 | 800 | 459 of 1000 | — | — | — | API server timed out |

  Throughput follows the passes in flight, not the workers: 14 in flight
  make 186 passes a second, 21 make 180, 46 to 49 make 216 to 228 with a
  pass three times as long, and two of the four runs at 64 workers failed.
- **Knobs.**
  - `--max-concurrent-reconciles`: how many objects each of the three
    controllers reconciles at once (default 16). One object always serializes
    its own passes.
  - `--forming-protocol-timeout`: how long a pass over a cluster etcd has
    never answered waits for its member list (default 2s); every other pass
    gets 10s. The seed Pod of such a cluster is still starting, so the wait
    is spent on a member that is not there and holds a worker of the cluster
    controller; the Pod turning Running wakes the next pass.
  - `--max-reconciles-per-second`: how many passes a second each of the
    three controllers may start, however many of its objects are waiting
    (default 0, no limit). The queue of a controller spaces the starts of
    its passes instead of letting every worker take an item at once, which
    bounds what a burst of events asks of the API server; a backlog of N
    objects is first looked at N / rate seconds after it was queued. It is
    not a throughput knob: measured, it does not make more than 16 workers
    useful (ADR 0023).
  - `--settled-requeue`: the period a settled cluster's passes come back in
    (default 30s, at least 1s), each cluster at the slot of its
    `namespace/name` in that period (FNV-1a 64 modulo the period), so a fleet
    spreads over one period even when created or restarted together, and an
    object keeps its slot across restarts. The default stays 30s because the
    pass is the NOSPACE / CORRUPT alarm probe (etcd has no alarm push) and
    the bound on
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
  - `--sharding`: on by default. Every replica keeps a Lease and reconciles
    the shards a ring over the Leases of the replicas gives it, and the
    operator holds no leader election. A replica is known to the ring by
    `POD_NAME`, its Pod name, which the Deployment injects from the downward
    API. `--sharding=false` is the single-leader operator it used to be:
    the manager elects one replica by a Lease in `--leader-election-namespace`,
    released when the operator stops, and that replica alone reconciles.
  - `--shard-lease-namespace`: where the replicas keep their Leases, the
    operator's own namespace whatever the namespaces of its clusters are.
    Empty takes the `POD_NAMESPACE` environment variable, which the
    Deployment injects the same way.
  - `--shard-lease-prefix`: what the names of the Leases of this Deployment
    start with, telling them from the other Leases of the namespace; the
    Lease of a replica is the prefix and its Pod name,
    `etcd-operator-shard-<pod name>` by default.
  - `--pprof-address`: where the manager serves the Go profiler (pprof)
    over HTTP, e.g. `127.0.0.1:6060`; empty (the default) serves none.
    Reach it through `kubectl port-forward` rather than binding it to a
    network.
  - `-warm-standby`: for `--sharding=false` alone, off by default. On, the
    standby replica starts the controller sources and fills its queues
    before it is leader (controller-runtime's `EnableWarmup`, beta), so a
    leader switch does not begin with a cold cache. The standby holds no
    etcd client: the pool runs on the leader only. With `--sharding` the
    binary refuses it: there is no standby.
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
  for its alarms. A cluster etcd has never answered waits 2s for its
  `MemberList` instead of 10s (`--forming-protocol-timeout`): its seed Pod is
  still starting. A pass whose live `MemberList`
  did not come back backs off 5s → 10s → … → 2m, a paused pass or a cluster
  still forming included, and the next pass `MemberList` answers resets it;
  a cluster with a member that does not answer but a live `MemberList`
  keeps the 5s requeue, and each of its passes holds a worker for the 3s
  that member's status is waited for (its alarms, when it answered, have 3s
  more): with 16 workers about 28 such clusters occupy the cluster
  controller, so raise `--max-concurrent-reconciles` when a node loss can
  leave more members than that unanswered.
- **What still grows with the fleet.** A pass costs the same whatever shares
  its namespace: its EtcdMembers and Pods come through the cluster label
  index (ADR 0020; mean 2.53ms at 300 clusters, 2.56ms at 1000). What grows
  is per cluster, about 330KiB of resident memory (the difference between
  the two runs over 700 clusters) and four pool entries (a main client and
  one per member), so one replica is bounded by its memory and by the pool
  cap. With every replica active the two parts no longer grow the same
  way: the pool entries are those of its shard alone, while the cache, the
  queues and the wake-ups are those of the whole fleet, since every replica
  watches and caches every object. The Deployment is sized for one replica
  holding all 1000 clusters of the run; a larger fleet gets more replicas
  (`kubectl scale deployment/etcd-operator -n etcd-operator-system
  --replicas=<n>`), and the ring moves clusters to them with nothing done
  by hand. `--namespace` still splits a fleet over several Deployments when
  that is wanted.
- **Capacity.** `config/manager/deployment.yaml` is sized from the
  1000-cluster run and the client costs above, with the arithmetic in its
  comments: 396MiB of operator plus 567MiB of etcd clients comes to 963MiB,
  which gives a limit of 1536Mi (59% more) with `GOMEMLIMIT=1280MiB` (a
  third above 963MiB, 256MiB under the limit); the 0.16 core of the run
  plus the etcd RPCs it faked (about 0.25ms each over the warm connections,
  eight in a pass of three members) comes to about 0.23 core and gives a
  limit of 2. That was measured on one process holding every cluster. With
  every replica active the 396MiB stays whole on each replica, since the
  cache is not shared, and the 567MiB is the etcd connections of its shard
  alone; nothing was measured again for a sharded fleet, so a replica keeps
  the size of one holding all 1000 clusters and a larger fleet is carried
  by more of them. The requests reserve what about 400 clusters need (512Mi,
  250m CPU) so a small cluster can schedule both replicas; a fleet near the
  target raises them to its expected usage (1Gi, 1 CPU). It runs two
  replicas with no leader election, injects `POD_NAME` and `POD_NAMESPACE`
  from the downward API, passes `-max-concurrent-reconciles=16`, and leaves
  the pool at its default cap (`--max-etcd-clients`). The ring's parameters
  (509 partitions, 20 virtual nodes per replica, a load bound of 1.25) are
  compiled in, not flags, and have to be the same on every replica: a
  release that changes them is deployed with the Deployment scaled to 0
  first, because in a rolling update the old and the new replica would
  compute different rings. A smaller fleet can lower the requests and the
  limits.
- **What to watch.** `etcd_operator_client_pool_entries` near
  `--max-etcd-clients` (4096) or a rising
  `etcd_operator_client_pool_evictions_total`: the cap is reached; scale
  the Deployment, or raise the cap together with the memory limit. The
  ring: `kubectl get leases -l etcd.crochee.io/shard-member -n
  etcd-operator-system -o custom-columns=NAME:.metadata.name,RENEWED:.spec.renewTime`
  lists one Lease per replica and when it was last renewed; one not renewed
  for 35s is a replica the others have dropped from the ring and taken over
  from.
  `etcd_operator_client_pool_misses_total`: flat once the fleet is settled
  (a miss follows a certificate renewal, a CA rotation, or a lease dropped
  at release because its call hit a deadline).
  `controller_runtime_reconcile_time_seconds` near the reconciliation
  timeout: passes are being cut off. `workqueue_depth{controller}` that
  stays above zero: workers are held by slow passes and healthy objects
  queue behind them.
  `etcd_operator_shard_heartbeat_failures_total` rising: the API server is
  refusing the Lease renewals of a replica, whose Lease runs out 35s after
  its last successful beat and hands its shards to the others.
  `etcd_operator_shard_ring_recompute_failures_total` rising: the shard
  cache cannot list the Leases and the ring stays as it was.
  `etcd_operator_shard_lease_release_failures_total` on a stopping replica:
  its Lease is left to run out. `etcd_operator_confirmed_misses_total`:
  Secrets read straight from the API server because the label-scoped cache
  did not hold them although their Certificate is issued — each one is a
  direct read; a steady handful after handoffs is cache lag.
- **Snapshots by cluster.** `kubectl get etcdsnapshots --field-selector
  spec.cluster=<name>` lists a cluster's snapshots; the operator lists them
  the same way (see
  `docs/adr/0017-etcdsnapshot-listed-by-its-selectable-cluster-field.md`).

## Build and test

```sh
make test          # envtest + unit + protocol tests
make scale         # capacity of a settled fleet (-tags scale, not in make test)
make create        # creating CREATE_CLUSTERS clusters at once (same tag)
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
  operator's — and the controllers watch the Secrets and Certificates
  through those informers. It converges and the settled pass of a cluster
  that builds its own CA makes no request, but it is the caching the Direct
  way avoids.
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
the manager's client, never one talking straight to the API server.
Sharding is the host's to choose, through `controller.Options.Sharding`.
Nil, the default, is not sharded: every replica of the host would pass over
every cluster, so the host's own leader election decides which one is
active. A `controller.Sharding` (`PodName`, `LeaseNamespace`, `LeasePrefix`;
a zero field takes `POD_NAME`, `POD_NAMESPACE` and the operator's own
prefix) registers the Lease heartbeat of the replica and the ring, and a
host that shards needs no leader election for the operator. Its
ServiceAccount needs `list`, `watch`, `patch` and `delete` on Leases besides
the `get`, `create`, `update` of leader election, the rules
`config/rbac/cluster_role.yaml` holds. The standalone binary passes it for
`--sharding` and nil for `--sharding=false`. The knobs of the [Scale and
cost](#scale-and-cost) section are `controller.Options` fields with the
same defaults as the flags: `MaxConcurrentReconciles`,
`ReconciliationTimeout`, `SettledRequeue`, `FormingProtocolTimeout`,
`MaxEtcdClients`.

`kcm` imports `github.com/crochee/etcd-operator/api/v1alpha1` and
`github.com/crochee/etcd-operator/controller`, registers the scheme and calls
`controller.SetupWithManager(mgr, controller.Options{...})`. During development
its `go.mod` carries `replace github.com/crochee/etcd-operator => ../etcd-operator`;
after a release the `replace` goes away.

See `GLOSSARY.md` for the vocabulary and `docs/adr/` for decisions.

## Contributing, security and license

- Changes: `CONTRIBUTING.md` — the checks a change runs and where issues
  go. `AGENTS.md` is the full map of the repository.
- A vulnerability: `SECURITY.md` — report it privately, not as an issue.
- Conduct: `CODE_OF_CONDUCT.md`.
- License: MIT (`LICENSE`).
