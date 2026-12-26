# Repository Guidelines

## Project Overview

`etcd-operator` turns the `etcd.crochee.io/v1alpha1` custom resources into
etcd clusters that behave the way etcd's protocol requires:

- **`EtcdCluster`** (`api/v1alpha1`): a cluster of `spec.replicas` (0 or odd:
  0, 1, 3, 5 or 7) members: etcd image `repository` and `version` (the image
  is `<repository>:<version>`), `volumeClaimTemplates` (immutable; one claim
  per template per member, named `<template>-<member>`; the template named
  `data` is mounted at the etcd data directory), `podTemplate` (the user's Pod
  template; it must hold a container named `etcd`, and the operator overlays
  what the etcd protocol requires: image, the etcd command, certificate
  volumes and mounts, labels, no service account token; the `etcd` container's
  `args` are merged over the operator's flags — same-named user flags win,
  other user flags follow, and `EtcdProtectedArgs` are refused), CA
  (self-signed or a cert-manager Issuer), `paused`, an optional S3 snapshot
  for bootstrap
  restore, and an optional backup schedule (`spec.backup`: `every`, `retention`,
  `destination`) that takes per-member snapshots. The operator creates one **`EtcdMember`** per ordinal, named
  `<cluster>-<ordinal>`, owned by the cluster; each member's Pod (same name),
  PVCs (`<template>-<member>`) and peer/server Certificates and Secrets
  (`<member>-peer`, `<member>-server`) are owned by the `EtcdMember`; the CA,
  the admin certificate and the trust bundle stay cluster-level.
- **`EtcdMember`** carries the member's persisted lifecycle state: `phase`,
  `recreateCount`, `memberID`, `state` (learner/voter), `ready`,
  `readyTemplateHash` (the template hash it last answered the etcd protocol
  under), `peerURL` and conditions, and, in `spec.podTemplate`, the current template
  of its Pod (what the member distributes to its Pod). The operator creates
  `EtcdMember`s and is their only writer: users do not edit them. A user may create an `EtcdMember` by hand (no controller ownerRef to the cluster, carrying the `etcd.crochee.io/cluster` label) to join its cluster: it keeps its own `spec.podTemplate` (never rewritten or
  rolled to the cluster's), is not counted against `spec.replicas` and is
  never removed to scale down (see ADR 0006). The `etcd.crochee.io/cluster`
  label names the cluster a member belongs to, the way every pass lists it
  and its Pod: through the index on the label that the cluster reconciler
  registers on the cache of the manager (see ADR 0020);
  the controller ownerRef of a member the operator created is the stronger
  statement of the same, and the member controller puts a label that is gone
  or names another cluster back (see ADR 0016). A deleted member is removed
  from etcd by its finalizer, then replaced at the same ordinal with a new
  identity. Scaling the last operator-managed member to zero is the one
  exception: its `data` claim is re-parented to the `EtcdCluster` and marked
  `etcd.crochee.io/retained-data=true`, the member is stopped without a
  protocol `MemberRemove` (etcd refuses to remove its last voter), and the
  member controller skips the retained claim when it cleans up; scaling back
  up recreates the member under its original name on that claim (see ADR 0014).
- **`EtcdSnapshot`** (`api/v1alpha1`): one runtime snapshot of one member of
  an `EtcdCluster` (`spec.cluster`, `spec.member`, immutable
  `spec.destination`: exactly one of `s3` or `pvc`). The operator runs one
  Job (named after the snapshot, owned by it) with the `snapshot-save`
  subcommand of the operator image, pointed at the member's own client URL,
  writing the snapshot to S3 (streaming SigV4 PUT, `UNSIGNED-PAYLOAD`) or to
  a per-snapshot claim `<snapshot>-data` it creates (`snapshot.db`, labelled
  `etcd.crochee.io/snapshot`, no ownerRef so the data outlives the CR); the
  cluster controller creates scheduled snapshots with label
  `etcd.crochee.io/scheduled=true` from `EtcdCluster.spec.backup` and prunes
  per member; both list a cluster's snapshots by the selectable field
  `spec.cluster`, which `kubectl` accepts too (`kubectl get etcdsnapshots
  --field-selector spec.cluster=<name>`, see ADR 0017). `status` carries `phase` (`Pending`/`Running`/`Succeeded`/`Failed`),
  `reason`, `location`, `sizeBytes`, `revision`. Deleting an `EtcdSnapshot`
  keeps the data unless it carries `etcd.crochee.io/prune=true`; the finalizer
  `etcd.crochee.io/snapshot-data` enforces that order. Restore stays
  bootstrap-only (`spec.snapshot.s3`, ADR 0003); an `EtcdSnapshot` is never a
  restore source.
Consumers are not a CRD of this module: a specialist etcd operator serves
Kubernetes apiservers, services with the etcd client SDK and anything else.
The operator enables authentication with the passwordless `root` and
`etcd-admin` users and publishes the admin client certificate in
`<cluster>-admin`; consumers create their own users and roles with that
credential. A consumer that needs the members to trust a CA of its own drops
a Secret labelled `etcd.crochee.io/client-ca=true` (key `ca.crt`) in the
namespace of the cluster. A consumer that needs a cluster kept alive while the
`EtcdCluster` is being deleted holds a finalizer on it; the operator keeps
serving while any other finalizer is present and tears down only when its own
finalizer is the last one left. `kcm` keeps its own `EtcdClient` CRD and
controller in `kcm`.

There are **three controllers, one per CR**. `EtcdClusterReconciler` (one
workqueue key per cluster) owns the etcd protocol and the cluster: PKI,
Services, PDB, trust bundle, the desired member set (creating and deleting
`EtcdMember`s), every etcd mutation (`MemberAddAsLearner`, `MemberPromote`,
`MemberRemove`, `MoveLeader`, alarms, auth), the cluster and member status,
and the order of a roll. `EtcdMemberReconciler` (one key per member) owns the
member's local objects: its peer and server Certificates and Secrets, its
claims and its Pod from the template its spec carries, restarts and recreates,
and the cleanup of a deleted member (Certificate, Secret, Pod, claims except
a retained data claim, finalizer). Both watch the Secrets and
cert-manager Certificates of their object — the cluster its own (cluster
label, no member label), the member those that carry the member label — so
that a pass waiting for cert-manager is woken by the issued object and not
by its next requeue; an update wakes only when it changed what a pass reads
(ADR 0022). `EtcdSnapshotReconciler` (one key per snapshot) owns the
snapshot's Job and claim: it checks the member is Ready and that no earlier
snapshot of the same cluster is in flight (cluster-level serialization by
creation time then name), creates the Job and PVC without waiting for the
claim to be Bound (a `WaitForFirstConsumer` class binds when the Job's Pod
schedules), maps Job/Pod state to `Running`/`Succeeded`/`Failed` (size and
revision from the Pod termination message), and orders prune cleanup before
releasing the snapshot finalizer; it is the only writer of `EtcdSnapshot`
status. The cluster controller's
backup branch (`internal/etcd/backup.go`) creates one scheduled `EtcdSnapshot`
per member when `spec.backup.every` is due (`newest scheduled creation +
every`, immediately when none exists; the tick name is
`<cluster>-<member>-<unix seconds>`) and enforces per-member `retention`:
excess scheduled snapshots are annotated `etcd.crochee.io/prune=true` before
deletion; manual snapshots are never pruned. `Paused` and deletion skip the
backup branch. Cluster and member controllers coordinate through one token on
the member and its Pod, `etcd.crochee.io/restart`: the cluster controller
writes it on one member at a time (the Pod hash it wants that member's Pod
built from, or `recreate-<n>` to recreate the Pod), the member controller
stamps it on the Pod it starts and deletes a Pod that does not carry it;
`etcd.crochee.io/pod-template-hash` on the Pod says what the Pod was built
from, and `etcd.crochee.io/removed-from-etcd` says the member is out of etcd
and its data may go. Every pass of the cluster controller
refreshes live state from etcd first (`MemberList`, `AuthEnabled` and the
cluster ID over the cluster's own client; per member, over a client dialed
to that member alone, `Status` then `AlarmList`, the members in parallel
under 3s each) over clients of the protocol client pool, so a settled pass
makes no TLS handshake; status observation fields are never
decision inputs, except a member's own `status.readyTemplateHash`: the
operator's memory of the template the member last answered under, not an
observation field. Scaling adds one learner at a time and promotes it only when
etcd's own `MemberPromote` accepts it; scale-down removes the highest ordinal
whose removal keeps quorum, moving the leader first; scaling to zero retains
the last operator-managed member's `data` claim (owned by the `EtcdCluster`,
named by `status.retainedDataClaim`, reason `ScaledToZero`), stops that
member without `MemberRemove`, and scaling up from zero resumes the original
member on its retained data (etcd restores from the WAL: same cluster ID,
same data) before adding the other ordinals as learners; if the retained
claim is gone or deleting, or the resumed cluster ID differs from the latched
one, the cluster refuses with `RetainedDataUnavailable` until the user sets
`etcd.crochee.io/accept-empty-cluster=true` (see ADR 0014); rolling changes
restart followers first and the leader last; CORRUPT and NOSPACE alarms are
remediated ahead of everything else; `Paused` stops mutations but not
observation.

The three controllers share one concurrency (`MaxConcurrentReconciles`, zero
takes 16): as many EtcdClusters, as many EtcdMembers and as many EtcdSnapshots
reconcile at once; one object always serializes its own passes. Every pass
carries a deadline (`ReconciliationTimeout`, zero takes 5m, above the 2m bound
of one S3 delete): a pass still running when it is over returns an error and
the workqueue tries it again from what the pass kept. A pass over a cluster
etcd has never answered waits `FormingProtocolTimeout` (2s, the forming wait)
for its `MemberList` instead of the 10s every other pass gets: its seed Pod
is still starting, and the wait holds a worker. A pass whose live
`MemberList` did not come back backs off 5s → 10s → … → 2m, a paused pass or
a cluster still forming included, and is reset by the next pass `MemberList`
answers; a cluster with a member that does not answer but a live
`MemberList` keeps its 5s (ADR 0019), and each of its passes holds a worker
for the 3s that member's status is waited for (its alarms, when it answered,
have 3s more): with 16 workers about 28 such clusters occupy the cluster
controller, so raise `--max-concurrent-reconciles` when a node loss can
leave more members than that unanswered. A settled cluster is looked at
once per settled period (`SettledRequeue`, 30s, also the NOSPACE / CORRUPT
alarm probe cadence and the TTL of the Client CA list), at the slot of its
`namespace/name` in that period (FNV-1a 64 modulo the period): an object
keeps its slot across restarts, and a fleet created or restarted together
spreads over one period instead of coming back in the same second. The
standalone flags
are `--max-concurrent-reconciles`, `--reconciliation-timeout`,
`--settled-requeue`, `--max-etcd-clients` (how many etcd clients the
protocol client pool holds, 4096 by default), `--forming-protocol-timeout`
(the forming wait, 2s by default), `--max-reconciles-per-second` (how many
passes a second each controller may start, 0 = no limit by default, see
ADR 0023), and the three of sharding: `--sharding` (on by default: every
replica keeps a Lease and reconciles the shards a ring over the Leases of
the replicas gives it, and the manager holds no leader election; `false` is
the single-leader operator, which elects a replica by a Lease in
`--leader-election-namespace` and may take `-warm-standby`, refused under
sharding), `--shard-lease-namespace` (where the replicas keep their Leases,
the operator's own namespace; empty takes `POD_NAMESPACE`) and
`--shard-lease-prefix` (`etcd-operator-shard-`; the Lease of a replica is
the prefix and its Pod name; empty takes the operator's own), and
`--pprof-address` (where the manager serves the Go profiler, off by
default). `kcm` passes the first five through `controller.Options`, and
sharding through `controller.Options.Sharding`.

**Sharding** (ADR 0025, `internal/sharding`). The standalone operator is
multi-active: no leader election, every replica active. A replica is known
to the others by the Lease it keeps, applied every 10s to last 30s and
deleted when it stops. Each replica watches, in a cache of its own apart
from the one of the manager, the Leases of the lease namespace that carry
`etcd.crochee.io/shard-member`; a ring over the replicas whose Leases have
not run out (5s of grace included: a replica that died leaves the ring
about 35s after its last heartbeat, one that stops gracefully at once) says
which replica owns each shard key. The ring is
`buraksezer/consistent` with the standard library's FNV-1a, 509 partitions,
20 virtual nodes per replica and a load bound of 1.25: compiled in
(`internal/sharding/config.go`), not flags, because they have to be the
same on every replica — a release that changes them ships with the
Deployment scaled to 0 first. The shard key of an object (`sharding.Key`)
is `namespace/<cluster label>`, else `namespace/<controller owner>`, else
`namespace/<name>` — except that an `EtcdCluster` and an `EtcdSnapshot`
are placed under their own name whatever they carry (an `EtcdCluster` is
never labelled for itself), and a Job under the name of its controller
owner: a cluster and everything of it that carries its label fall on one
replica, and so do an `EtcdSnapshot` and its Job, whatever the Job is
named. Every event source of the three controllers stands behind
`Sharding.Predicate`, nothing passes before the first ring (it would hold
this replica alone), and a pass over a request that is not this replica's
ends at its entry (`admits`, `internal/etcd/sharding.go`): nothing written,
no requeue. The check is repeated there because a `RequeueAfter` skips the
event filters. When the ring changes — the first ring included — the
takeover runnable (`internal/etcd/sharding.go`) lists from the cache the
`EtcdCluster`s, `EtcdMember`s and `EtcdSnapshot`s the replica owns and hands
each to its controller: a change in etcd is no Kubernetes event, and the
events of an object that moved still reach the replica that lost it. There
is no handoff fence. In the handoff window — a replica between its start
and its first ring, a ring change until each replica computed it, a pass
the previous owner still has in flight — two replicas may pass over one
cluster. A pass is level-triggered with idempotent writes and every
irreversible step takes a live-state precheck or a quorum precheck, so two
passes at once cost conflicts the workqueue retries and `AlreadyExists` —
with one exception, found by the test of the window and fixed: two passes
adding one member as a learner at once left a second entry at the member's
peer URL, a ghost, that kept the cluster from converging, so the pass now
removes a ghost before it promotes or adds and names each member once in
status. Two seams show it. `internal/etcd/sharding_test.go` runs two and
three sharded managers over one control plane, each with its own Pod name,
Lease and ring. `internal/etcd/handoff_window_test.go` makes the window
permanent: two unsharded managers over one cluster for the whole test,
their live refreshes meeting at a rendezvous before either acts, through a
scale up and down, a roll and a CA rotation, asserting what is left once
both settle against the same scenarios under one manager. `ghost_test.go`
holds the regression tests of the harm.

**Steady-state cost and capacity.** A settled pass of a cluster that builds
its own CA makes no request to the API server (ADR 0018) and writes nothing:
`internal/etcd/steady_state_test.go` asserts it (5 clusters in one
namespace, settled requeue 1s: no GET, no write, at most one LIST per period
for the whole process, no pool miss). A Ready cluster with
`spec.ca.issuerRef` reads the user's Issuer and its CA Secret straight from
the API server every pass: 3 GET (the Issuer twice, the Secret once), about
100 requests/s at 1000 such clusters. The LIST is the Client CA Secrets, one
per namespace per settled period for the whole process; a change to one
reaches a cluster's trust bundle up to two settled periods later (60s at the
default). A pass costs 2 + 2m etcd RPCs (m members: `MemberList` and
`AuthEnabled` on the client of the cluster, `Status` then `AlarmList` on each
member's own client) and no TLS handshake: every RPC rides a connection the
pool keeps. clientv3's own `Status` opens a connection per call (2-3ms of
CPU, 100 a second at 1000 clusters); the operator asks it on the connection
dialed to the member, which the probe of the member also asks for its alarms
(ADR 0019). `make scale` (`internal/etcd/scale_test.go`, built with
`-tags scale`, on the fleet `internal/etcd/fleet_test.go` builds;
`SCALE_CLUSTERS`, `SCALE_WINDOW`) measures a settled fleet in one namespace at
the 30s requeue and prints the table the Deployment is sized from: pass rate
and mean duration per controller, how the passes spread over the seconds of
one period, API requests by verb, the pool, RSS and
`workqueue_depth{controller}`. The fleet is built and started at once and
the test does not stagger it: each cluster comes back at the slot of its name
in the period, and the test asserts the passes land across the period's
seconds rather than all returning on the same second. Measured: 300
clusters × 3 members → 10.0 passes/s, mean pass 2.53ms, 1 LIST per 40s,
pool 1200 entries and 0 misses,
169MiB; 1000 clusters → 33.3 passes/s, mean 2.56ms, 1 LIST, pool 4000 entries
(cap 4096) and 0 misses, queue depth 0, 396MiB, about 0.16 core (the CPU
time of the test process over the window). That RSS is the test process
with fake protocols in the pool: a real pooled etcd client, measured against
a fake etcd in another process, costs about 100KiB of RSS for one connection
(5 goroutines) and the main client of a three-member cluster about 281KiB
(a connection per endpoint under clientv3's round robin, 9 goroutines), so
the 4000 clients of 1000 clusters add about 567MiB. The default cap of 4096
entries stands for 1024 three-member clusters (four
each: the main client and one client per member, which carries its `Status`
and alarms) or 682 five-member clusters (six each); `--max-etcd-clients`
raises it, together with the memory limit, since every client costs memory.
Past the cap the evictions bring the handshakes back, and the fleet is
scaled over the replicas of its Deployment or split with `--namespace`. A
pass lists the EtcdMembers and Pods of its cluster through the cluster label
index (ADR 0020), so it costs the same whatever shares its namespace; what
grows is per cluster, its memory and its pool entries. The Deployment ships
requests of 250m CPU / 512Mi for about 400 clusters, so a small cluster can
schedule both replicas, and limits of 2 CPU / 1536Mi with `GOMEMLIMIT=1280MiB`
for 1000. `config/manager/deployment.yaml` carries the arithmetic of its
resources in its comments. That arithmetic is the one process of the run
holding every cluster: with every replica active each replica still caches
every object of the fleet (the 396MiB is per replica) and dials only the
clusters of its shard (the 567MiB is divided over the replicas, each under
the same pool cap); nothing was measured again for a sharded fleet, so the
Deployment keeps the size of one replica holding all 1000 clusters.

**Creating a fleet.** `make create` (`internal/etcd/create_test.go`, built
with `-tags scale`) creates `CREATE_CLUSTERS` (default 100) EtcdClusters of
`CREATE_REPLICAS` (3) members at once on envtest, with the real manager, the
three controllers and a fake etcd protocol per cluster, and with stand-ins
for cert-manager (a Secret for every Certificate, at once) and for kubelet
(a member answers `CREATE_POD_DELAY` after its Pod exists, which it reports
Running); `CREATE_CONCURRENCY` and `CREATE_FORMING_TIMEOUT` override the two
knobs. It prints the time to every cluster Ready, the passes and their
durations per controller, the API requests, the pool, RSS and the workqueue
depth, and fails on a pass that errors or a cluster that never comes Ready.
A cluster costs about 65 writes and 13 to 27 passes of the cluster
controller. Measured with the Secret and Certificate watches, Pods answering
10s after they exist: 1000 clusters × 3 members → all Ready in 1m46s with 4
workers (mean pass 33ms), 1m26s with 16 (75ms), and 2m15s with 64, where the
envtest control plane saturates and 46 passes error; 300 clusters are Ready
in 1m03s with 16 workers, and in 23s with Pods answering at once. Before the
wakes (ADR 0021) the same storms took 2m01s, 1m37s and 1m31s at 4, 16 and 64
workers, 38s for 300 clusters with Pods answering at once, and a forming wait
of 10s instead of 2s cost 300 clusters 7 seconds at 16 workers and, at 4
workers with Pods taking 30s, 16 seconds. The watches make the load bursty —
as many passes wake as Secrets are issued — and the worker count is what
turns a burst into concurrent writes. Pacing the starts of passes
(`--max-reconciles-per-second`, `CREATE_RATE`, ADR 0023) takes the failures
at 32 workers away (132 erroring passes → 0 over four runs) and buys no
speed — 1m32s at best against 1m26s unpaced at 16 — and 64 workers stay
unreliable (two of four runs failed): throughput follows the passes in
flight (14 in flight: 186 passes a second; 21: 180; 46 to 49: 216 to 228
with a pass three times as long), so 16 stays. The stand-ins issue at once
and etcd answers in process: a real storm adds cert-manager's own issuance
(5 workers by default) and the start of etcd itself.

The module is both a standalone operator (`cmd/etcd-operator`) and a library
(`api/v1alpha1` + `controller`) that `kcm-operator` embeds in its own process
by default (one process for Clusters and etcd), or leaves to the standalone
operator with `--etcd-operator=external`. Embedded, the operator is sharded
only when the host passes `controller.Options.Sharding`: left nil, every
replica of the host would pass over every cluster, and the host's own
leader election decides which one is active.

## Architecture & Data Flow

1. A pass over an `EtcdCluster` reads the object and its `EtcdMember`s and
   overlays what the etcd protocol requires on the user's
   `cluster.spec.podTemplate` (image, the etcd command, certificate volumes
   and mounts, labels, no service account token) and merges the `etcd`
   container's `args` over the operator's flags (same-named user flags win,
   other user flags follow; `EtcdProtectedArgs` are refused with
   `ProtectedFlag`); the overlay is refused when the
   template has no container named `etcd`. The effective template is what a
   member's `spec.podTemplate` carries and what `MemberPod` builds the Pod
   from: the template plus the member's identity, its claims and its restore
   init containers. If the cluster is not paused and not being deleted, the
   pass prepares the PKI and objects (cert-manager Issuers/Certificates, the
   headless Service named after the cluster, the trust bundle ConfigMap,
   labelled client CAs, PDB) and then runs the live refresh against etcd with the
   admin certificate and trust bundle (see
   `docs/adr/0008-user-pod-template-and-claim-templates.md`). The PKI objects
   the operator owns carry the cluster label — its Issuers and Certificates,
   the Secrets cert-manager issues for them (`<cluster>-ca`, `<cluster>-admin`,
   `<member>-peer`, `<member>-server`) and the signer Secret it writes — and
   are read through the label-scoped manager cache (`Options.PKI`); writes go
   straight to the API server. The issued Secrets carry that label because
   cert-manager copies only `spec.secretTemplate.labels`, and no other label
   of the Certificate, onto the Secret it issues (v1.21.3,
   `pkg/controller/certificates/issuing/internal/secret.go`), and the operator
   sets the cluster label there (`newCertificate` and `newMemberCertificate`
   in `internal/etcd/objects.go`): that is what keeps the issued Secrets in
   the label-scoped cache. So is the legacy `<cluster>-pod-template`
   ConfigMap, which an earlier version wrote with the cluster label and
   `deletePodTemplateConfigMap` now reads through the cache: a leftover whose
   label was taken off is not seen, and stays. User-owned PKI objects are
   never in that cache and are read straight from the API server
   (`directReader()`): the Issuer named by `spec.ca.issuerRef`, its CA Secret,
   Client CA Secrets, the credentials and CA Secret of a snapshot. So is every
   read before an irreversible decision (deleting a cluster's or a member's
   Secrets and Certificates, the ownership check after a create collision,
   asking cert-manager to reissue). A miss of that cache is not a fallback to
   the API server: an object it does not hold is not the cluster's for that
   reason, and a pass that confirmed every miss would ask the API server for
   each Secret that is not issued yet. The two misses a pass confirms
   straight from the API server are both an issued Secret its Certificate
   says is issued and the cache does not hold: a cluster's own (`issued` in
   `internal/etcd/pki.go`), and a member's peer or server Secret while the
   member has no Pod to run (`confirmMemberSecrets`, same file; at once
   when the member never answered on its template, past the ready timeout
   otherwise). A Secret that exists without the cluster label is reported
   as `ObjectConflict`, not waited for (see
   `docs/adr/0024-a-miss-of-the-label-scoped-cache-is-confirmed-not-fallen-back-on.md`).
   The Client CA Secrets are listed through
   one list per namespace (`Options.ClientCAs`, always a
   `NewClientCAStore(ttl, now)` with the settled period as its TTL), each
   refreshed at most once per settled period; a `--namespace` operator lists
   only its own namespace. A settled pass of a cluster that builds its own CA
   therefore makes no request to the API server (see
   `docs/adr/0018-pki-reads-come-from-the-label-scoped-cache.md`); one with
   `spec.ca.issuerRef` makes 3 GET per pass, the user's Issuer twice and its
   CA Secret once.
2. Priority of actions, first match wins: `Paused` (status only) → unusable
   retained data refusal (with `replicas > 0` and a retained claim gone or
   deleting, or a live cluster ID that differs from the latch: stop, report
   `RetainedDataUnavailable` unless the accept-empty annotation discards the
   data and clears the latch) → cluster
   deletion (while another finalizer holds the cluster it keeps serving;
   once the operator's finalizer is the only one, clear member finalizers,
   release; a retained data claim is owned by the cluster and goes with it) →
   terminating members (best-effort `MoveLeader`, quorum precheck,
   `MemberRemove`, delete Pod and claim, release finalizer; skipped while
   the cluster is going) → CORRUPT alarm → NOSPACE alarm → remove ghosts (one
   per pass: an entry no `EtcdMember` stands for, and a second entry at a
   member's peer URL that two passes adding it as a learner at once left
   behind, which would otherwise hold the pass on a learner that never
   catches up while the status names the member twice) → promote a caught-up
   learner → add an unlisted member as a learner (all listed voters answering,
   claim first, one learner) → repair unready members (recreate ladder with
   `recreateCount`, replace on data loss or at 3; a member never Ready on its
   current template is neither recreated nor replaced and reports
   `MemberNeverReady`) → readiness
   gate → resume retained data (from zero: recreate the member named by
   `status.retainedDataClaim`, start its Pod on the retained claim without
   `MemberAddAsLearner`, then return the claim to the member once it is a
   healthy voter) → scale down (highest ordinal that keeps
   quorum, leader moved first, `MemberRemove`, delete `EtcdMember`
   foreground; scaling to zero retains the last member's `data` claim to the
   cluster and stops it without `MemberRemove`) → scale up (next missing
   ordinal: PVC before `MemberAddAsLearner`, Pod after it is listed; seed
   bootstrap uses `--initial-cluster-state=new`) → roll (a member whose spec template differs from the
   cluster's desired one or whose Pod hash is stale: the member's spec takes
   the desired template first, then its Pod restarts, followers first,
   leader last; a member with an empty template is backfilled without a
   restart when its Pod hash is already current) → PDB/Pod role labels →
   auth (root and `etcd-admin`) → CA rotation → one status write per object
   when it differs. Rolling to a desired template is version-gated: when the etcd
   version of the template is a downgrade of the member's or more than one
   minor above it, the member's spec and Pod stay as they are and the
   cluster reports `UpgradeBlocked` (scale-up waits too); a manual member is
   never rolled to the cluster's template. See
   `docs/adr/0006-manual-members-and-version-gated-rollout.md`.
3. Member Pods run `registry.k8s.io/etcd:<spec.version>` on TLS only:
   peer and client certificates from `<cluster>-peer` and `<cluster>-server`
   Secrets, the admin certificate in `<cluster>-admin`, the trust bundle in
   `<cluster>-trusted-ca`. Authentication is enabled on the first member that
   answers, after the `root` and `etcd-admin` users exist. The admin
   certificate is the cluster credential: `status.adminSecret` names it and
   `status.endpoints` lists the client URL of each member
   (`https://<member>.<cluster>.<ns>.svc:2379`, under the headless Service
   named after the cluster), sorted by member name. Consumers create their
   own users and roles with it; CAs of other client certificates are trusted
   through Secrets labelled `etcd.crochee.io/client-ca`.
4. A `Member` becomes `Ready` as an `EtcdMember` condition only when it
   answers the etcd protocol **and** is a voter; a learner is never Ready.
   `EtcdCluster` reports `Ready`, `QuorumAtRisk`, `CARotated` and
   `UpgradeBlocked` (the etcd version of the desired template cannot be
   rolled out to the members), and its printer columns show the user-facing
   facts: Ready, Phase, Version, Endpoints (the member client URLs) and Admin
   Secret. `kubectl get etcd` is the short name of `etcdclusters`.
   `kubectl get etcdmembers` is for technicians: Cluster, Phase, State,
   Ready, Member ID, Age. Alarms are remediated with progress
   persisted in `status.maintenance` (`alarm`, `compactedRevision`,
   `defragmented`).
5. Snapshot bootstrap: if `spec.snapshot.s3` is set and `status.clusterID` is
   still empty, the seed Pod (ordinal 0) gets two init containers:
   `install-tools` copies the operator binary (`copy-self`) into a shared
   emptyDir, and `restore` runs `snapshot-restore` inside the etcd image so
   `etcdutl snapshot restore` matches `spec.version`. The agent downloads the
   exact S3 object with a stdlib SigV4 GET, skips when `<data-dir>/member`
   exists, wipes a partial data dir, and restores. Once the cluster ID is
   latched, the init containers are never rendered again.
6. Runtime snapshots: an `EtcdSnapshot` is reconciled by
   `EtcdSnapshotReconciler`, which creates its `<snapshot>-data` claim (PVC
   destination) and one Job named after the snapshot. The Job mounts the
   cluster admin Secret, its trusted CA ConfigMap and the destination (S3
   credentials/CA Secret, or the claim at `/backup`), then runs
   `/etcd-operator snapshot-save` against
   `https://<member>.<cluster>.<ns>.svc:2379` (the member's client URL under
   the headless Service named after the cluster, covered by the member
   hostname/subdomain and server cert SAN): the agent records the
   member's revision via `Status`, streams `Maintenance.Snapshot` directly to
   S3 with SigV4 PUT (`x-amz-content-sha256: UNSIGNED-PAYLOAD`) or to
   `/backup/snapshot.db` via a temp file, and writes
   `{"sizeBytes":…,"revision":…}` to the Pod termination message. The Job has
   `backoffLimit: 0`; a failed snapshot is terminal (`Failed`), never retried.
   The Job runs with labels `etcd.crochee.io/member` and
   `etcd.crochee.io/snapshot=<name>` but no `etcd.crochee.io/cluster`: the
   member Services select on that cluster label and must not pick the Job Pod.
   Snapshots of one cluster serialize: a snapshot waits as `Pending` with
   `AnotherSnapshotRunning` while an earlier one is not terminal. Both this
   check and the backup schedule list a cluster's snapshots with
   `MatchingFields{spec.cluster}`: the field index on the manager cache, or
   the CRD's selectable field sent to the API server by a direct client or
   `kubectl` (ADR 0017). On deletion,
   the finalizer `etcd.crochee.io/snapshot-data` releases only after pruning
   S3 objects or the claim when `etcd.crochee.io/prune=true`; without the
   annotation the data is kept and `status.location` remains the pointer.
7. Backup schedule: when an unpaused `EtcdCluster` has `spec.backup`, its pass
   takes one `scheduled=true` `EtcdSnapshot` per member at each due tick
   (newest scheduled creation + `every`, or immediately when none) and prunes
   each member's scheduled snapshots beyond `retention` by patching
   `etcd.crochee.io/prune=true` and deleting them; it returns `RequeueAfter`
   for the next due tick. Deleting the `EtcdCluster` cascades its scheduled
   `EtcdSnapshot`s and Jobs (ownerRefs), while S3 objects and labelled PVCs
   stay unless pruned.
8. `kcm` consumes the library: `internal/controller/cluster_etcd.go` creates
   its own `kcm.io/v1alpha1 EtcdClient` objects, reads `EtcdCluster` status
   and the trusted CA ConfigMap (`ca.crt`, `own.crt`), sets the
   `/kcm/<Cluster>` prefix explicitly, declares the Cluster CA as a labelled
   client CA Secret, holds the referenced `EtcdCluster`s with a
   `kcm.io/etcd-cluster-in-use-<Cluster>` finalizer, and registers the
   embedded etcd controllers through
   `github.com/crochee/etcd-operator/controller` unless
   `--etcd-operator=external` is passed. A kcm `EtcdClient` controller syncs
   each consumer's etcd user and role using the admin credential.

The packages, with the direction imports go:

```
cmd/etcd-operator          flags, manager wiring, subcommands snapshot-restore, snapshot-save and copy-self
  ├─ controller            the public embedding entry: Options, CacheOptions, SetupWithManager (what kcm imports), a thin mapping onto internal/etcd.SetupWithManager
  │    └─ internal/etcd    the EtcdCluster, EtcdMember and EtcdSnapshot reconcilers, backup schedule, live protocol client and its pool, renderers, CA rotation
  │         ├─ api/v1alpha1    EtcdCluster, EtcdMember, EtcdSnapshot types and constants
  │         ├─ certificate     cert-manager Certificate state and rotation helpers (public, shared with kcm)
  │         └─ internal/sharding   the shard ring over the Leases of the replicas, the shard key, the event predicate
  └─ internal/snapshot     S3 SigV4 GET/PUT/DELETE client, snapshot-save agent and etcdutl snapshot restore agent
deploy/build/Dockerfile    the operator + agent image
config/                    CRDs, RBAC, manager, default kustomization, samples
test/e2e/                  kind e2e (built with -tags e2e)
```

Everything that touches an API server is `cmd/`, `controller/`, `internal/etcd`,
`internal/sharding` and `internal/snapshot`; the renderers and lifecycle
decisions are pure, and so are the ring, the shard key and the Lease expiry.

## Key Directories

| Path | Purpose |
|---|---|
| `api/v1alpha1/` | the `EtcdCluster`, `EtcdMember`, `EtcdSnapshot` APIs: spec, status, phases, CEL rules and printer columns as markers |
| `controller/` | the public `Options`, `CacheOptions` and `SetupWithManager` `kcm` embeds |
| `internal/etcd/` | the EtcdCluster, EtcdMember and EtcdSnapshot reconcilers, backup schedule and retention, protocol client and its pool, renderers, lifecycle decisions, CA rotation, their tests, the fleet and scale tests |
| `internal/sharding/` | the shard ring over the Leases of the replicas: the Lease heartbeat of a replica, the ring and its fixed parameters, the shard key of an object, the event predicate; the ring, the key and the Lease expiry are pure and unit-tested |
| `internal/snapshot/` | S3 SigV4 GET/PUT/DELETE, `snapshot-save`, `copy-self`, `snapshot-restore` |
| `certificate/` | cert-manager `Certificate` state (`StateOf`) and rotation helpers shared with `kcm` |
| `cmd/etcd-operator/` | the `main` package and subcommand dispatch |
| `config/` | `crd/bases` and `rbac` are generated; `manager`, `default` and `samples` are kustomize sources |
| `deploy/build/` | the Dockerfile |
| `test/e2e/` | the kind e2e (built with `-tags e2e`); `sharding_test.go` is its case of the operator with two active replicas |
| `test/ci/` | the workflows' self-check |
| `docs/adr/`, `docs/agents/` | decision records; how the agent skills use this repo |
| `.scratch/` | the spec and tickets, tracked locally |

## Important Files

| Path | Purpose |
|---|---|
| `go.mod` | module `github.com/crochee/etcd-operator`; the `go` floor; every tool pinned by a `tool` directive |
| `Makefile` | `fmt vet test test-envtest lint manifests envtest-assets vuln images load-images deploy e2e e2e-cleanup scale create` |
| `api/v1alpha1/etcdcluster_types.go`, `etcdsnapshot_types.go`, `etcdclient_types.go`, `carotation.go` | edit these, never the generated files |
| `api/v1alpha1/zz_generated.deepcopy.go`, `config/crd/bases/*.yaml`, `config/rbac/cluster_role.yaml` | generated by `make manifests`; commit the result unchanged |
| `internal/etcd/etcdcluster_controller.go`, `member_controller.go` | the cluster and member reconcilers: where a pass of each starts, the conditions, the RBAC markers |
| `internal/etcd/snapshot_controller.go`, `backup.go` | the EtcdSnapshot reconciler, its Job/PVC renderers and prune ordering; the cluster backup schedule and per-member retention |
| `internal/snapshot/save.go`, `s3.go` | the `snapshot-save` agent and the streaming SigV4 PUT/DELETE client |
| `internal/etcd/lifecycle.go` | pure quorum arithmetic, victim and roll selection, phase decisions |
| `internal/etcd/client.go`, `membership.go` | the etcd protocol interface and its `client/v3` implementation: `Status` rides the connection the client holds |
| `internal/etcd/probe.go` | the probe of the members: `Status` then `Alarms` per member over one pooled single-endpoint connection each, in parallel under 3s a call; `member_views.go` runs it from the live refresh |
| `internal/etcd/pool.go` | the protocol client pool behind the operator's dialer: key, lease and release, idle sweep, cap (`MaxEtcdClients`, 4096) with LRU eviction, metrics |
| `controller/cache.go` | `CacheOptions`: the manager cache scoped to the operator's labels, the PKI the operator owns included |
| `internal/etcd/fleet_test.go` | the fleet N settled clusters are built with (real renderers, a real manager with the three controllers, a per-cluster fake etcd protocol); what the steady-state budget test and the scale test run on |
| `internal/etcd/scale_test.go`|`TestScaleSteadyState` (`-tags scale`, `make scale`): the capacity table of a settled fleet, asserted against budgets, including that the fleet's passes spread over the seconds of one settled period |
| `internal/etcd/create_test.go`|`TestCreateStorm` (`-tags scale`, `make create`): what it costs to create `CREATE_CLUSTERS` clusters at once, to every one Ready, with stand-ins for cert-manager and kubelet |
| `internal/etcd/steady_state_test.go` | the steady-state budget on the fleet: 5 settled clusters over 5 periods, no GET, no write, at most one LIST per period, no pool miss |
| `internal/etcd/client_ca_store.go` | the Client CA Secret lists, one per namespace, each listed again at most once per settled period (`Options.ClientCAs`) |
| `internal/etcd/objects.go`, `pod.go`, `names.go`, `pdb.go` | pure manifest renderers |
| `internal/etcd/ca_rotation.go` | self-signed CA rotation |
| `internal/etcd/suite_test.go` | the envtest harness the tests share: one control plane per package |
| `internal/testguard/` | the guard of a test binary's envtest control plane, shared by the packages that start one |
| `internal/sharding/sharding.go`, `config.go`, `key.go`, `ring.go`, `lease.go` | the shard ring over the Leases of the replicas: the runnable that heartbeats the Lease of a replica and recomputes the ring, the fixed ring parameters, the shard key of an object, the event predicate |
| `internal/etcd/sharding.go`, `internal/etcd/sharding_test.go` | what a sharded replica does with a request (nothing, before its first ring or on another replica's shard) and when the ring changes (the takeover); the two- and three-manager tests over one control plane |
| `internal/etcd/handoff_window_test.go`, `ghost_test.go` | the handoff window made permanent — two managers passing over one cluster at once, their live refreshes meeting, through a scale up and down, a roll and a CA rotation, compared with one manager — and the regression tests of the ghost it found |
| `config/manager/deployment.yaml` | the manager Deployment (hand-written kustomize source): two active replicas behind the PDB with no leader election, `POD_NAME` and `POD_NAMESPACE` from the downward API, `-max-concurrent-reconciles=16`, limits and `GOMEMLIMIT` sized from `make scale` at 1000 clusters on one process and requests for about 400 clusters, with the arithmetic in comments and the rule that the ring parameters change only with the Deployment scaled to 0 |
| `GLOSSARY.md`, `docs/adr/` | the vocabulary and the decisions |

## Runtime/Tooling Preferences

- **Runtime: Go**, at the version of the `go` directive of `go.mod` (1.27.5) or
  newer; a stdlib symbol newer than that directive fails the build.
- **Module path** `github.com/crochee/etcd-operator`.
- **Dependencies**: `k8s.io/*` v0.37.0, `sigs.k8s.io/controller-runtime` v0.25.3,
  cert-manager v1.21.3, `go.etcd.io/etcd/client/v3` v3.7.5 (membership, auth,
  alarms, maintenance and status are first-class API; no etcdctl is exec'd by
  the operator; the restore agent execs `etcdutl` from the etcd image).
  S3 access is stdlib SigV4: no AWS SDK. A new dependency needs a named reason
  and a pinned version; `go mod tidy -diff` stays empty.
- **Tools** are pinned in `go.mod` and run as `go tool <name>`: `controller-gen`,
  `setup-envtest`, `golangci-lint`, `shellcheck`, `govulncheck`.
-   The image is `ghcr.io/crochee/etcd-operator`, tagged `IMG_TAG` (`dev` by
  default). It holds the controller binary, which also serves as the snapshot
  agent (`snapshot-save` in snapshot Jobs and restore init containers) and
  `copy-self`; `make e2e` and the manager Deployment pass it as
  `-snapshot-agent-image`.

## Testing & QA

| Seam | What it proves | Command |
|---|---|---|
| envtest | CRDs, defaults, CEL, status subresource, printer columns; the three reconcilers against a real API server and a scripted etcd protocol: scale up learner-first, promote, quorum-refused scale-down, scale to zero and retained data, resume on WAL, refusal and accept-empty, leader move, roll, data-loss replacement, alarms (each member probed in parallel over its own pooled connection for its status and its alarms; a probe that never answers is skipped at its timeout), unreachable backoff sequence, PDB, Paused, recreate ladder, snapshot gating, deletion and finalizers, EtcdSnapshot S3/PVC success, prune ordering, cluster serialization by `spec.cluster` (another cluster's snapshots are not listed), backup schedule and retention, Client CA freshness, zero-write settled pass; a real manager with the three controllers: their shared concurrency, the deadline on a pass | `make test` (or `make test-envtest`) |
| steady-state budget | envtest, a real manager with the three controllers and a per-cluster fake etcd protocol: 5 settled clusters in one namespace, settled requeue 1s; once settled, the pass of a cluster that builds its own CA makes no request to the API server — GET and write deltas 0, LIST delta at most one per period (the Client CA list), the member and snapshot controllers reconcile nothing, the pool misses nothing | `make test` |
| sharding | envtest, two and three real managers with their own Pod name, Lease and ring over one control plane (`internal/etcd/sharding_test.go`): nothing passes before the first ring; a replica is asked for nothing it does not own, on any source, and writes nothing; one owner per cluster; a deleted Lease hands the clusters over and the new owner remediates an alarm no Kubernetes event announced; a third replica takes its share, no cluster is left unmanaged, and one that stops gracefully releases its Lease at once; a manual member and a snapshot with its Job follow their shard through a move; a replica that starts passes over what was there before its ring. The window itself (`internal/etcd/handoff_window_test.go`): two unsharded managers over one cluster, their live refreshes meeting at a rendezvous, through a scale up and down, a roll and a CA rotation, under a protocol that accepts a second learner at a listed peer URL and under one that refuses it as real etcd may — what is left once both settle is what one manager leaves; the one harm it found, a member added as a learner twice, is fixed and covered (`ghost_test.go`). The ring itself, tested in `internal/sharding`: the same key belongs to the same replica on every replica, only the removed replica's keys move when one is removed, more than the new replica's share move when one is added (ADR 0025), a replica whose Lease ran out leaves the ring | `make test` |
| protocol | the real `clientv3` path against a fake etcd gRPC server over TLS that counts its connections: `MemberList` opens none after the first pass, a member's `Status` rides the connection dialed to it (two connections per member over two passes: the cluster's client and the member's probe, where clientv3's own `Status` opened one per call), cluster ID, alarms, compaction, defragmentation, disarm, leader move, users/roles | `make test` |
| unit | pure lifecycle arithmetic, renderers, CA rotation helpers, S3 signing (GET/PUT/DELETE) and snapshot-save/restore agents, cert-manager state, the protocol client pool (same key dials once, another identity dials again, `Close` returns without closing, idle sweep, LRU eviction at the cap, concurrent dials of a key share one, everything closed when the manager stops), the unreachable backoff table | `make test` |
| scale | capacity, not correctness: `SCALE_CLUSTERS` (default 300) settled clusters on envtest with a real manager and a per-cluster fake protocol, built and started at once and watched for `SCALE_WINDOW` once settled; the log carries per-controller reconcile rate and mean/max duration, how cluster passes spread over the seconds of one settled period, API requests by verb, pool hits/misses, allocation per pass (the test's own sampler taken off), RSS and workqueue depth, asserted against budgets (API request rate near zero, reconcile rate ≈ N / settled requeue, passes spread over one period instead of bursting in one second, RSS per cluster under a ceiling, allocation per pass under a ceiling, no errors), and the heap profile is written to `.metrics/scale-heap.pprof` (`SCALE_PROFILE` names another file) | `make scale` (`-tags scale`; not in `make test`) |
| creation storm | capacity while forming, not correctness: `CREATE_CLUSTERS` (default 100) clusters created at once on envtest, a real manager and a per-cluster fake protocol, with stand-ins for cert-manager and kubelet; the log carries time to every cluster Ready, per-controller passes and durations, API requests by verb, the pool, allocation per pass, RSS and workqueue depth, and the heap profile is written to `.metrics/create-heap.pprof` (`CREATE_PROFILE` names another file); every cluster must come Ready and no pass may error | `make create` (`-tags scale`; not in `make test`) |
| kind e2e | real etcd image, cert-manager, StorageClass; 3-member bootstrap, scale to 5 and back, version roll, PDB, Paused, deletion cascade, scale to zero and resume on the retained claim (same cluster ID, key still readable), refusal and accept-empty, hand-made member join, PVC EtcdSnapshot to `Succeeded` and data kept after CR deletion; the operator as shipped, two active replicas, through `kubectl scale` 2 → 3 → 2 and a rolling restart — the cluster stays Ready with the same members and Pods, and its scheduled backups keep their cadence | `make e2e` (needs docker and network) |

- The envtest control plane of a test binary has a guard
  (`internal/testguard`, armed from the `TestMain` of every package that
  starts one): a copy of the binary that kills the API
  server and etcd when the test process dies without stopping them — a panic,
  a timeout of `go test`, a kill — after checking each still runs the command
  line it was told of. A test binary that starts processes of its own is not
  affected; one that must leave a process behind cannot, under this harness.
- `make test` runs `go test -race -shuffle=on ./...` with `KUBEBUILDER_ASSETS`
  set, so the suites must not depend on their order: every object is named
  after its test (`objectName(t)`), and nothing is shared between tests except
  what a test cleans up itself.
- `make scale` and `make create` are the tests `make test` leaves out: both
  are built with `-tags scale`, so the regular suite never pays for a fleet.
  `make scale` runs `internal/etcd/scale_test.go` over `SCALE_CLUSTERS`
  (default 300) settled clusters for `SCALE_WINDOW` (default 40s); `make
  create` runs `internal/etcd/create_test.go` over `CREATE_CLUSTERS` (default
  100) clusters created at once.
- Per change: `make fmt`, `make vet`, `make lint`, `make manifests` (no diff)
  and `go mod tidy -diff` (empty), then `crapper .` and `dryer .` from the
  repository root, which must both pass; they report under `.metrics/`, which
  is ignored and never committed.

## Working in this repo

- Change `api/v1alpha1` or a marker, then run `make manifests`; never edit a
  generated file by hand.
- The RBAC of the operator is its markers in `internal/etcd` plus the table
  test in `internal/etcd/rbac_test.go`: a new verb goes into both. A kind the
  operator reads through the manager cache needs `list;watch` (Secrets,
  Certificates and Issuers are read from the cache by the cluster label); a
  field the operator lists by goes into the CRD as a selectable field and
  gets its index in `SetupWithManager`. The cluster label of the EtcdMembers
  and Pods is the exception: its index is registered on the cache alone, and
  the cache client is the only one that answers it (ADR 0020). The sharding
  adds `list;watch;patch;delete` on Leases next to the `get;create;update` of
  leader election: the heartbeat applies its Lease, the informer of the ring
  lists and watches them, and a replica that stops deletes its own.
- Spec, tickets, code and docs use the words of `GLOSSARY.md`; a term that
  settles is added there in the same change. A decision is an ADR in
  `docs/adr/`, one file per decision: `status`, the decision, the options
  considered, the consequences.
- Releases are cut as the preamble of `CHANGELOG.md` says: a `v*` tag runs
  the end-to-end on the tagged commit, and publishes only when it passes.
- A member is removed from etcd before its Pod and PVC go; a new member of an
  ordinal is created only after the old `EtcdMember`, Pod and PVC are gone.
  The exception is scaling the last operator-managed member to 0: its `data`
  claim is re-parented to the `EtcdCluster` and marked retained before the
  member is stopped without `MemberRemove` (etcd refuses to remove its last
  voter), the member controller skips that claim, and scaling back up recreates
  the original member name on it (see ADR 0014).
- An empty data directory never starts with a member's old identity: data loss
  means replace, never recreate in place. Resuming a retained data claim after
  scaling to 0 is not an empty directory (etcd restores from the WAL); if the
  claim is gone or the live cluster ID differs from the latch, the operator
  refuses until the accept-empty annotation.
- The snapshot restore path exists only at bootstrap (`status.clusterID`
  empty); a restored data dir has a new cluster ID and cannot join a live
  cluster. Runtime snapshots (`EtcdSnapshot`) never feed restore.
- Deleting an `EtcdSnapshot` keeps its S3 object or PVC unless it carries
  `etcd.crochee.io/prune=true`; retention pruning sets that annotation
  before deletion.
- A change that moves what a pass reads, dials or holds is measured again:
  `make scale` at `SCALE_CLUSTERS=1000`, then `config/manager/deployment.yaml`
  resized by the arithmetic in its comments. A change to how a forming
  cluster is waited for, or to the concurrency, is measured again with
  `make create` at `CREATE_CLUSTERS=1000`.

- A test that starts a manager starts it through `startManagerWithCache`
  (`internal/etcd/fleet_test.go`) and registers the controllers through
  `etcd.SetupWithManager`: every watched kind's informer is synced and every
  cache index is registered before it returns. A manager stopped while one of
  its sources still waits for its informer fails at random: the source's
  `WaitForSync` races the test's cancellation against the failure to get it.
  Controller names are process-global, so such a manager is created with
  `SkipNameValidation`. A number about what a pass costs comes from a counter
  (the steady-state budget test, `make scale`), never from reading the code.
- A test of a sharded operator starts its replicas through `startReplica`
  (`internal/etcd/sharding_test.go`): a real manager per replica with its own
  Pod name and Lease. What a replica did — the protocols it dialed, the
  objects it wrote, the events it recorded — is read back per replica, since
  the reconcile counters of controller-runtime are one for the whole process.
  Assert which replica reconciled what, never in what order.
- The ring parameters are compiled in (`internal/sharding/config.go`) and
  have to be the same on every replica: a change to them is a release the
  Deployment is scaled to 0 for, not a rolling update.

## Agent skills

### Issue tracker

Issues 以 markdown 文件存在 `.scratch/<feature-slug>/`（本地跟踪，不用 `gh`）。见 `docs/agents/issue-tracker.md`。

### Triage labels

五个标准 triage 角色，标签字符串与角色名相同（`needs-triage` / `needs-info` / `ready-for-agent` / `ready-for-human` / `wontfix`）。见 `docs/agents/triage-labels.md`。

### Domain docs

single-context：根 `GLOSSARY.md` + `docs/adr/`。见 `docs/agents/domain.md`。

### Operator rules

Any CRD, controller, webhook, or conversion work in this repo follows `skill://k8s-operator`
(read it before designing or reviewing an operator). Its binding rules:

- **Level-triggered, not edge-triggered.** Re-read the CR inside reconcile, recompute the whole
  desired state, converge. A deleted object is a successful reconcile.
- **The API is the product.** Schema, defaults, validation, versioning and status are contracts
  enforced by the API server. Write the CRD before the controller.
- **Idempotent writes only.** A second reconcile from a settled state performs zero writes:
  create-then-`AlreadyExists`, patch-by-diff or SSA, delete-then-`NotFound`.
- **Never mutate an object from the cache** — `DeepCopy` before any change.
- **No `time.Sleep`, no goroutine without a stop** — return `RequeueAfter`; background work gets a
  context and a deadline.
- **One status write per pass, only when it differs** — no changing timestamps in status, no
  per-item writes.
- **Permanent failure is a condition, not an error** — `Ready=False` with a stable `reason`;
  errors are for transients only.
- **Finalizers are added before external state exists, removed only after cleanup is confirmed**;
  cleanup must be idempotent and bounded.
- **Ownership is explicit** — owner refs on every child, deterministic names, never adopt a child
  without checking labels + owner refs, never fight another controller over one field.
- **`spec` is user-owned; the controller writes `status` only**, plus the `metadata` fields it
  documents (finalizers, labels).
- **RBAC is generated from markers and reviewed as a diff** — no `*` verbs, no cluster-wide write
  unless the design says so.
- **Webhooks must have a chosen `failurePolicy`** and a TLS certificate that rotates without a
  restart loop.
- **CRDs are applied before the controller that uses them**; a stored version is never dropped
  until `status.storedVersions` is clean.

Test layers: unit + fake client for branching and requeue decisions; envtest for schema, defaults,
CEL, immutability, status subresource; kind for workloads and owner-ref GC; `operator-chaos` for
drift repair. Never assert API semantics on the fake client.

#### Verification per change

- [ ] `controller-gen` regenerates and `make manifests` produces no diff.
- [ ] The CRD applies to envtest and the sample CR is accepted.
- [ ] `go test -race -shuffle=on ./...` passes; envtest suites pass with `KUBEBUILDER_ASSETS`
      set.
- [ ] A second reconcile performs zero writes (asserted, not assumed).
- [ ] A settled pass makes no request to the API server for a cluster that
      builds its own CA (asserted by the steady-state budget test, not
      assumed), and exactly its 3 GET for one with `spec.ca.issuerRef`.
- [ ] The scale numbers and the Deployment's resources still hold: `make scale`
      is rerun when a change moves the steady-state cost.
- [ ] Every `MatchingFields` has its index on the manager cache, and its
      selectable field in the CRD wherever a client talking straight to the
      API server must answer it too (the cluster label of EtcdMembers and
      Pods is served by the cache alone, ADR 0020).
- [ ] Every `return` in the diff is classified: done, requeue duration, transient error, or
      condition.
- [ ] RBAC diff reviewed: no new `*`, no new cluster-scoped write without a reason.

### Go rules

All Go work in this repo follows `skill://golang-dev` (read it before writing or reviewing Go).
Its binding rules:

- **No discarded error** — `_ = f()` only with a comment saying why the failure is safe.
- **No `context.Context` in a struct field, no `nil` context** — first parameter, named `ctx`.
- **No goroutine without an owner and a stop condition** — `ctx.Done()`, a closed channel, or a
  bounded `WaitGroup`.
- **No blocking call while holding a lock** — copy out, unlock, work.
- **No `panic` in library code** — one `recover` at the process boundary.
- **Errors are matched by type or sentinel, never by message text**, and wrapped once, at the
  layer that adds meaning.
- **Interfaces belong to the consumer, 1–3 methods** — accept an interface, return a concrete
  type.
- **`http.Server` sets all four timeouts** — a zero is an intentional decision, not a default.
- **Every input has a size limit** — body, JSON depth, decompressed bytes, query count, uploads.
- **Secrets and tokens come from `crypto/rand` and the environment** — never `math/rand`, never a
  literal, never a log line.
- **`go.mod`'s `go` directive gates every stdlib symbol** — `stdversion` fails the build on a
  newer one.
- **`unsafe` lives behind one safe wrapper** — every conversion states its invariant; no
  `//go:linkname`.
- **No new dependency without a named reason and a pinned version** — standard library first.

#### Verification per change

- [ ] `gofmt -l .` is empty; `go vet ./...` passes.
- [ ] `golangci-lint run` reports nothing new; every new disable carries a reason.
- [ ] `go test -race -shuffle=on ./...` passes, and the new test fails when the change is
      reverted.
- [ ] Parser or decoder boundaries have a fuzz target with a committed seed corpus.
- [ ] `go mod tidy -diff` is empty.
- [ ] `govulncheck ./...` reports no reachable vulnerability.
- [ ] Every new `unsafe` conversion states its invariant and passes `-race` (checkptr).

### Requirement pipeline

任何改动都走这条链，深度按改动大小裁剪：小改动（单文件修 bug、改文案、补测试、纯重构）只走第 0
步和门禁——`ponytail` 砍到最小完整改动，`tdd` 写完，`ub-mode` 过门禁；其余改动走全链。不用等用户
手动 `/skill:` 调用。

| 阶段 | skill | 产出 | 何时停 |
|---|---|---|---|
| 0 收敛 | `ponytail` | 最小完整改动：先砍需求，再动手 | 决策梯第一级就成立 |
| 1 澄清 | `grilling`（需要同时落 `GLOSSARY.md`／ADR 时用 `grill-with-docs`） | 共享理解：设计树每个分支都定了 | 用户确认已达成共识 |
| 2 规格 | `to-spec` | `.scratch/<feature-slug>/spec.md`，`Status: ready-for-agent` | 测试缝经用户确认后发布 |
| 3 拆票 | `to-tickets` | `.scratch/<feature-slug>/issues/<NN>-<slug>.md`，含 `Blocked by:` | 粒度与阻塞边经用户确认 |
| 4 实现 | `implement-spec` | 集成分支，每票一个 subagent（各自 worktree，内部走 `tdd`），merger 合并，最后 `code-review` | 全部票合入集成分支并通过 `code-review`；票在收尾时 resolve（收尾要用户的话） |
| 5 收尾 | `code-review` / `ponytail-review` / `retro` | 评审结论、流程改进 | — |
| 门禁 | `ub-mode` | `.metrics/` 报告 | `crapper` 与 `dryer` 通过 |

规则：

- 这些 skill 上游标了 `disable-model-invocation: true`，默认只能用户点名调用；本节在本仓库覆盖
  这一默认——遇到改动就按阶段顺序自己读 `skill://<name>` 并执行，不要求用户先开口。
- 不跳阶段：需求没问清不进 `to-spec`（它只综合已有对话，不访谈）；spec 和票据没发布不写代码。
- 每阶段只停在该停的地方（见「何时停」），其余自动推进。
- 产物落 `.scratch/`，遵循 `docs/agents/issue-tracker.md`；状态用 `docs/agents/triage-labels.md`
  的五个角色。
- spec、票据、代码都用 `GLOSSARY.md` 的词；术语定下来时当场用 `domain-modeling` 更新
  `GLOSSARY.md`，够 ADR 三条件的决策写进 `docs/adr/`。
- spec 有一节「术语表改动」，列出它新增或改写的 `GLOSSARY.md` 词条；其中一张票带
  「`GLOSSARY.md` 已按 spec 更新」的验收项。评审在收尾之前跑，此时票仍是 `ready-for-agent`。
- 任何改动都先写失败测试，`crapper` 与 `dryer` 通过才算完成；冗余和腐化由 `ponytail` 决策梯和
  `ponytail-review` 拦，需要全仓体检时按需跑 `ponytail-audit` 与 `ponytail-debt`（不进自动链）。
