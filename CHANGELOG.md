# Changelog

The changes of every release of `etcd-operator`. Each version has a section
under the heading `## <tag>`; the GitHub Release of a tag carries the body of
its section as its notes.

## How to release

1. Add a section for the version under the heading `## <tag>` (for example
   `## v0.1.0`) with what `## Unreleased` holds, and merge it to `master`.
2. Push the tag `vX.Y.Z`. A tag of the form `vX.Y.Z-<suffix>` is a GitHub
   Pre-release under the same image tag.
3. The tag starts the release pipeline, in this order:
   - The end-to-end tests run on the commit the tag points to.
   - When they pass, the image `ghcr.io/crochee/etcd-operator:<tag>` is built
     for `linux/amd64` with SLSA provenance and pushed under that one tag (no
     `latest`, no moving tag such as `v0.1`); it is signed with a cosign
     keyless signature (identity
     `https://github.com/crochee/etcd-operator/.github/workflows/release.yml@refs/tags/<tag>`,
     issuer `https://token.actions.githubusercontent.com`), and an SBOM
     (`sbom.spdx.json`, by syft) is attached to it.
   - The GitHub Release is created with the rendered install manifest
     `etcd-operator.yaml` and `sbom.spdx.json` as attachments, and the
     section of this file as its notes, followed by the image digest and the
     command that verifies the signature.

   When the end-to-end tests fail, nothing is published. A tag without a
   section fails the pipeline before anything is built.
4. Rehearse the pipeline with a pre-release tag before the final one: the
   end-to-end run of `master` is green, `vX.Y.Z-rc.N` runs the whole pipeline
   (for the first release `v0.1.0-rc.1`, with a section of its own), then the
   final tag follows. A tag that was fetched with `go get` cannot be taken
   back.
5. Nothing to do after the first publish: the image is anonymously pullable
   at once (`v0.1.0-rc.1` was, right after its first push). Should an
   anonymous pull ever be refused, the package's visibility is what to check,
   under its package settings, where a repository administrator changes it.

## Unreleased

Nothing yet.

## v0.1.0-rc.1

The rehearsal of the `v0.1.0` release, with the content of the
[`v0.1.0`](https://github.com/crochee/etcd-operator/blob/master/CHANGELOG.md#v010)
section of the changelog. To try it, follow `docs/quickstart.md` with
`v0.1.0-rc.1` wherever it names `v0.1.0`: the tag of the image, the
`refs/tags/` of the certificate identity and the rendered manifest.

## v0.1.0

The first release. The operator runs standalone (`cmd/etcd-operator`) or is
embedded in `kcm-operator` as a library (`api/v1alpha1` + `controller`);
embedded, it is sharded only when the host asks for it.

### Added

- The `etcd.crochee.io/v1alpha1` API: `EtcdCluster`, the desired cluster;
  `EtcdMember`, one member with its Pod, claims and certificates;
  `EtcdSnapshot`, one member's snapshot.
- One `EtcdMember` per ordinal of `spec.replicas` (0, or odd: 1, 3, 5, 7),
  each with its own identity and claims, under a headless Service named after
  the cluster.
- Scale-up learner-first: a new member joins as a learner and is promoted only
  when etcd's own `MemberPromote` accepts it.
- Scale-down that keeps quorum: the highest ordinal whose removal keeps quorum
  goes, the leader moved first, behind a quorum precheck.
- Scale to zero: `spec.replicas: 0` stops the cluster and keeps the last
  operator-managed member's `data` claim (the retained data claim, named by
  `status.retainedDataClaim`); scaling back up resumes the original member on
  it, with the same cluster ID and data, then adds the other ordinals as
  learners.
- Replacement at the same ordinal with a new identity when a member lost its
  data, raised a CORRUPT alarm or failed to come Ready after three Pod
  recreates.
- The roll: followers first, leader last, one at a time. The version gate
  refuses a downgrade or a jump of more than one minor with `UpgradeBlocked`.
- Alarm remediation: CORRUPT and NOSPACE alarms are remediated ahead of
  everything else, with the progress in `status.maintenance`.
- `Paused`: `spec.paused` stops every mutation; the status still refreshes.
- `EtcdCluster.spec.podTemplate`, the user's Pod template, on which the
  operator overlays only what the protocol requires; the `etcd` container's
  `args` merge over the operator's flags, and `EtcdProtectedArgs` are refused
  with `ProtectedFlag`.
- A `PodDisruptionBudget` the size of the quorum per cluster, and the rotation
  of a self-signed CA.
- Backup schedule and retention: `EtcdCluster.spec.backup` (`every`,
  `retention`, `destination`) takes one scheduled `EtcdSnapshot` per member at
  each interval and keeps, per member, the newest `retention`; a snapshot
  taken by hand is never pruned.
- Snapshots to S3 or a claim: an `EtcdSnapshot` snapshots one member through a
  Job that runs the operator image's `snapshot-save` agent, to S3 or to a
  claim the operator creates; one snapshot runs at a time per cluster;
  deleting an `EtcdSnapshot` keeps its data unless it carries
  `etcd.crochee.io/prune=true`.
- Snapshot restore at bootstrap: `spec.snapshot.s3` on a new `EtcdCluster`
  restores the snapshot once, before the cluster forms.
- Client CA Secrets: a Secret labelled `etcd.crochee.io/client-ca=true` (key
  `ca.crt`) in the namespace of the cluster joins the trusted CA bundle of
  its members.
- Manual members: an `EtcdMember` created by hand joins the cluster with its
  own `spec.podTemplate`, is not counted against `spec.replicas` and is never
  removed to scale down.
- Authentication: the operator enables authentication with the `root` and
  `etcd-admin` users and publishes the admin credential in `<cluster>-admin`,
  named by `status.adminSecret`; consumers create their own users and roles
  with it. `status.endpoints` lists the client URL of every member.
- Multi-active sharding by default: standalone, every replica is active and
  reconciles the shards a ring over the Leases of the replicas gives it, with
  no leader election. `--sharding=false` is the single-leader operator.

### Operating

- Install as `docs/quickstart.md` says: pull
  `ghcr.io/crochee/etcd-operator:v0.1.0` (`linux/amd64`), verify its cosign
  signature against the identity
  `https://github.com/crochee/etcd-operator/.github/workflows/release.yml@refs/tags/v0.1.0`
  and the issuer `https://token.actions.githubusercontent.com`, render the
  install manifest with that image and apply it server-side. The Kubernetes
  cluster needs cert-manager and a default StorageClass.
- The Deployment ships two active replicas behind a PodDisruptionBudget; the
  replica count is the capacity.
- The standalone operator (`cmd/etcd-operator`) registers sixteen flags:
  `--leader-election-namespace`, `--namespace`, `--member-ready-timeout`,
  `--max-recreates`, `--max-concurrent-reconciles`,
  `--reconciliation-timeout`, `--settled-requeue`,
  `--forming-protocol-timeout`, `--max-reconciles-per-second`,
  `--max-etcd-clients`, `--snapshot-agent-image`, `-warm-standby`,
  `--sharding`, `--shard-lease-namespace`, `--shard-lease-prefix` and
  `--pprof-address`. The README's "Scale and cost" describes the knobs,
  and "Design rules" names `--max-concurrent-reconciles` and
  `--namespace`. `--sharding` is on by default: every replica is active
  and reconciles the shards a ring over the replicas' Leases gives it,
  with no leader election. `--sharding=false` is the single-leader
  operator, whose manager elects one replica by a Lease in
  `--leader-election-namespace`. `-warm-standby` is for
  `--sharding=false` alone; the binary refuses it under `--sharding`.
- `/healthz` and `/readyz` on 8081 (`/readyz` answers once the caches are
  synced); Prometheus metrics on 8080 at `/metrics` (`docs/quickstart.md`,
  "The Deployment as shipped", and the ports and probes of
  `config/manager/deployment.yaml`). The README's "Design rules" name the
  metrics of a sharded replica: `etcd_operator_shard_ring_members`,
  `etcd_operator_shard_owned_objects` and the takeover and failure
  counters.
- The capacity numbers live in the README under "Scale and cost" (the
  `make scale` table, and what still grows with a fleet) and in the comments
  of `config/manager/deployment.yaml` (the arithmetic of the resources).
- To upgrade, change the image to the tag of the version you move to and
  apply again; the Deployment rolls one replica at a time and each cluster
  crosses the handoff window.
- `kubectl get etcd` shows Ready, Phase, Version, Endpoints and Admin Secret;
  `kubectl get etcdmembers` is the technician view; `kubectl get
  etcdsnapshots --field-selector spec.cluster=<name>` lists the snapshots of
  a cluster.

### Known limitations

- The module is `v0` and the API is `etcd.crochee.io/v1alpha1`: the public
  packages are `api/v1alpha1` and `controller`, and changes to them follow
  ADR 0001 (public package compatibility is a contract; changes to
  `api/v1alpha1` and `controller.Options` are handled as API evolution).
- There is no handoff fence: while a shard moves between two replicas, both
  may pass over one cluster at once (ADR 0025). Every pass is level-triggered,
  writes idempotently and takes a precheck before each irreversible step, so
  the window costs conflicts and retries.
- The resources of the Deployment are sized from one `make scale` run of one
  process holding every cluster; nothing was measured again for a sharded
  fleet.
- The health and metrics endpoints listen on every interface of the Pod
  without authentication; on a shared cluster, keep them inside the cluster
  network with a `NetworkPolicy` of your own.
- Snapshot restore is bootstrap-only: `spec.snapshot.s3` restores once, before
  `status.clusterID` is latched, and an `EtcdSnapshot` is never a restore
  source (ADR 0003).
- Built and tested against Kubernetes 1.37 and etcd 3.7.
