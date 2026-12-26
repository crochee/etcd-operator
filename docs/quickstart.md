# Quick start

From an empty cluster to a running three-member etcd cluster, a client talking
to it with the admin certificate, a snapshot, an upgrade and cleanup. Every
step is a command you run yourself: this page is the install guide for a
cluster of your own, and ends with the short cut for trying the operator on a
local kind cluster.

## Before you begin

**What the operator needs at run time**

- **cert-manager.** Every certificate the operator issues goes through it, the
  self-signed CA of a cluster and its member certificates alike, and it renews
  them. Tested with v1.21.3. A pass that waits for a certificate is woken by
  the object cert-manager issues, so nothing forms while its webhook is down.
- **A default StorageClass** that provisions dynamically, with the durability
  your data needs. Each member's `data` claim and every snapshot claim is
  provisioned by it; a cluster without one leaves the claims `Pending`. The
  local-path provisioner used on kind below keeps data in a folder of one
  node: it is for trying the operator, not for production.
- **An image the cluster can pull.** The release image is
  `ghcr.io/crochee/etcd-operator:<release tag>`, for example `v0.1.0`. The
  Releases page of the repository
  (`https://github.com/crochee/etcd-operator/releases`) lists each release
  with its image digest, the install manifest and the SBOM. You pick one and
  verify its signature in step 2.

**What you need on your machine**: `kubectl` and `cosign`, to verify the
signature of the image; `etcdctl` in step 7, to talk to the cluster. `helm`
as well while cert-manager is not installed. `docker` and `go` are needed
only under Building from source (step 2), for a commit that is not released;
`make` is not needed.

The operator is built and tested against Kubernetes 1.37 (the client
libraries and the envtest control plane of `go.mod`) and etcd 3.7.

## 1. cert-manager

Skip this step on a cluster that has it (`kubectl get crd | grep
cert-manager.io` lists its CRDs). The command this repository tests:

```sh
helm repo add jetstack https://charts.jetstack.io --force-update
helm repo update jetstack
helm install cert-manager jetstack/cert-manager \
  --version v1.21.3 --namespace cert-manager --create-namespace \
  --set crds.enabled=true
kubectl -n cert-manager rollout status \
  deployment/cert-manager deployment/cert-manager-webhook deployment/cert-manager-cainjector \
  --timeout=180s
```

These are the tested flags, not a high-availability setup: install
cert-manager the way your platform requires, since its availability is the
operator's.

## 2. Pull the release image

Every release is on `ghcr.io` as
`ghcr.io/crochee/etcd-operator:<release tag>`, signed by the release
workflow of this repository. Take the tag of the release you are
installing, `v0.1.0` here, and verify the signature before you run it:

```sh
export IMAGE=ghcr.io/crochee/etcd-operator:v0.1.0
cosign verify "$IMAGE" \
  --certificate-identity "https://github.com/crochee/etcd-operator/.github/workflows/release.yml@refs/tags/v0.1.0" \
  --certificate-oidc-issuer https://token.actions.githubusercontent.com
```

`--certificate-identity` names the workflow that signed the image: its file
in this repository, `release.yml`, and the tag that built it,
`refs/tags/v0.1.0`. `--certificate-oidc-issuer` names who issued the
short-lived certificate the workflow signed with: GitHub's OIDC issuer. The
identity carries the tag, so another release changes the tag in `$IMAGE` and
the one after `refs/tags/`.

On success the command prints, as JSON, the digest it verified and the
issuer and identity of the signing certificate, and exits 0. A non-zero exit
means the image is not verified: do not apply it. The release page also
gives the digest of the image: `ghcr.io/crochee/etcd-operator@sha256:…` can
take the place of the tag in `$IMAGE`; the same command verifies it.

The same image runs in three places: the operator, the snapshot Jobs, and
the init container that copies the operator binary into the first member of
a cluster. Step 3 therefore sets it twice in the manifests.

### Building from source

For a commit that is not released, build it yourself and push it to a
registry the cluster can pull from. Tag it with the commit, never `latest`
and not the `dev` of the Makefile: the tag never moves, so what you
installed stays known.

```sh
export IMAGE=<registry>/<path>/etcd-operator:$(git rev-parse --short HEAD)
docker build -f deploy/build/Dockerfile -t "$IMAGE" .
docker push "$IMAGE"
```

The build downloads Go modules; behind a module proxy pass it with
`--build-arg GOPROXY=$(go env GOPROXY)`.

## 3. Apply the manifests

Render everything the operator needs into one file, with `$IMAGE` in place
of the committed `dev` tag:

```sh
kubectl kustomize config/default \
  | sed "s|ghcr.io/crochee/etcd-operator:[A-Za-z0-9._-]*|$IMAGE|g" > etcd-operator.yaml
```

Read `etcd-operator.yaml` before applying it, the `ClusterRole` first: the RBAC
is cluster-wide, since the operator reconciles `EtcdCluster`s in every
namespace (`-namespace` in the Deployment's args narrows it to one). Then:

```sh
kubectl apply --server-side --force-conflicts -f etcd-operator.yaml
```

Server-side, because the CRDs embed the Pod template schema and are larger
than the annotation client-side apply keeps; `--force-conflicts`, so applying
over an older install takes the fields back. This is what `make deploy
IMG_REGISTRY=<registry>/<path> IMG_TAG=<tag>` does.

**What the file holds**, all of it in `etcd-operator-system`:

| Object | What it is |
|---|---|
| `Namespace`, `ServiceAccount` | where the operator runs, and as what |
| `CustomResourceDefinition` ×3 | `etcdclusters`, `etcdmembers`, `etcdsnapshots` of `etcd.crochee.io/v1alpha1` |
| `ClusterRole`, `ClusterRoleBinding` | generated from the code's markers: what the operator reads and writes, nothing more |
| `Deployment` `etcd-operator` | two replicas, both active |
| `PodDisruptionBudget` | one replica unavailable at a time |

**The Deployment as shipped**

- **Two replicas, no leader election.** Every replica reconciles a share of
  the clusters, assigned by a ring over the Leases of the replicas. A replica
  that stops hands its share over at once; one that dies, about 35 s after its
  last heartbeat. The replica count is the capacity: scale the Deployment for
  more.
- **Resources.** Requests of 250m CPU and 512Mi, limits of 2 CPU and 1536Mi,
  `GOMEMLIMIT=1280MiB`. They are sized from `make scale` at 1000 clusters of
  three members on one replica; the arithmetic and the flags that move it are
  in the README, under "Scale and cost".
- **Spread and disruption.** A soft anti-affinity on the node and a spread over
  zones where the nodes carry the zone label, a `PodDisruptionBudget` of one,
  and 30 s to finish the work in flight and release its Lease.
- **Pod security.** A distroless image, non-root (65532), a read-only root
  filesystem, every capability dropped, `seccomp` `RuntimeDefault`, no
  privilege escalation.
- **Endpoints.** `/healthz` and `/readyz` on 8081 (`/readyz` answers once the
  caches are synced); Prometheus metrics on 8080 at `/metrics`. Both listen on
  every interface of the Pod without authentication: on a shared cluster, keep
  them inside the cluster network with a `NetworkPolicy` of your own.

To run in another namespace, replace `etcd-operator-system` under `config/`
before rendering.

## 4. Verify the installation

```sh
kubectl -n etcd-operator-system rollout status deployment/etcd-operator --timeout=180s
kubectl -n etcd-operator-system get pods
kubectl get crd | grep etcd.crochee.io
```

Two Pods, each `1/1 Running`, and three CRDs. The health and metrics
endpoints of one replica:

```sh
kubectl -n etcd-operator-system port-forward deployment/etcd-operator 8081:8081 8080:8080 &
curl -sf localhost:8081/readyz        # exits 0 once the caches are synced
curl -s localhost:8080/metrics | grep etcd_operator_shard_ring_members
```

## 5. Create an etcd cluster

```sh
kubectl apply -f config/samples/etcd.crochee.io_v1alpha1_etcdcluster.yaml
```

The sample is a three-member cluster of etcd `3.7.0-0` in
`etcd-operator-system`. A cluster of your own:

```yaml
apiVersion: etcd.crochee.io/v1alpha1
kind: EtcdCluster
metadata:
  name: demo
  namespace: default
spec:
  repository: registry.k8s.io/etcd
  version: 3.7.0-0
  replicas: 3
  volumeClaimTemplates:
    - name: data
      spec:
        accessModes: [ReadWriteOnce]
        resources:
          requests:
            storage: 1Gi
  podTemplate:
    spec:
      affinity:
        podAntiAffinity:
          preferredDuringSchedulingIgnoredDuringExecution:
            - weight: 100
              podAffinityTerm:
                topologyKey: kubernetes.io/hostname
                labelSelector:
                  matchLabels:
                    etcd.crochee.io/cluster: demo
      containers:
        - name: etcd
          resources:
            requests: {cpu: 100m, memory: 256Mi}
            limits: {cpu: "1", memory: 1Gi}
```

`spec.repository` + `spec.version` name the etcd image; `spec.podTemplate` is
yours to shape (the operator overlays only what the protocol needs: the image,
the etcd command, certificate and data mounts, and the cluster labels). The
template must have a container named `etcd`. Extra etcd flags go in that
container's `args`, for example `--feature-gates=...` or
`--quota-backend-bytes=...`: the operator's flags are the base, a flag named
like one of the operator's takes the value you write, and your other flags
follow. `EtcdProtectedArgs` (member identity, data directory, listen/advertise
addresses, initial cluster, TLS) are refused with `ProtectedFlag` rather than
overridden. `volumeClaimTemplates` must contain one named `data`.

For production:

- Create the cluster in the namespace of its consumers, and give the `etcd`
  container its limits.
- Spread the members. The operator adds a `PodDisruptionBudget` the size of
  the quorum but no anti-affinity of its own: the `podAntiAffinity` above puts
  one member per node where the cluster has the nodes, so one node going takes
  one member, not the quorum. Make it
  `requiredDuringSchedulingIgnoredDuringExecution` on a cluster that always
  has a node per member.
- Pick the class per claim with `storageClassName` in the claim template when
  the default one is not what this data needs.

## 6. Watch it form

```sh
kubectl -n default get etcdclusters,etcdmembers,pods -w
kubectl -n default get etcd
```

`kubectl get etcd` (the short name of `etcdclusters`) shows `Ready`, `Phase`,
`Version`, `Endpoints` and `Admin Secret`. Members appear one at a time: each new
`EtcdMember` joins as a learner and is promoted only when etcd accepts the
promotion (a learner is never `Ready`). `kubectl get etcdmembers` is the
technician view (`Cluster`, `Phase`, `State`, `Ready`, `Member ID`, `Age`).

Every member answers under the headless Service named after the cluster, and
`status.endpoints` lists the client URL of each one:

```sh
kubectl -n default get etcdcluster demo -o jsonpath='{range .status.endpoints[*]}{@}{"\n"}{end}'
# https://demo-0.demo.default.svc:2379
# https://demo-1.demo.default.svc:2379
# https://demo-2.demo.default.svc:2379
```

## 7. Connect with the admin certificate

The operator publishes the root client certificate in `<cluster>-admin`
(keys `ca.crt`, `tls.crt`, `tls.key`) and names it in
`status.adminSecret`. The operator does not create etcd users for you: create
your own users and roles with this certificate. Its CommonName is `etcd-admin`,
which etcd's JSON gateway (the `/v3/...` endpoints over HTTP) refuses: use it
from a gRPC client, `etcdctl` or a client library.

```sh
kubectl -n default get secret demo-admin -o jsonpath='{.data.ca\.crt}' | base64 -d > ca.crt
kubectl -n default get secret demo-admin -o jsonpath='{.data.tls\.crt}' | base64 -d > client.crt
kubectl -n default get secret demo-admin -o jsonpath='{.data.tls\.key}' | base64 -d > client.key

kubectl -n default port-forward svc/demo 2379:2379 &
etcdctl --endpoints=https://127.0.0.1:2379 \
  --cacert=ca.crt --cert=client.crt --key=client.key \
  endpoint status -w table
```

Inside the cluster the same certificate works against every per-member URL in
`status.endpoints`; give the etcd client all of them so it balances across
members and fails over when one is unreachable. A consumer that needs extra
client CAs drops a Secret labelled `etcd.crochee.io/client-ca=true` (key
`ca.crt`) in the cluster's namespace.

## 8. Change, pause, expand

- **Scale**: set `spec.replicas` to another odd number (1, 3, 5, 7) or to `0`.
  Scale-up adds one learner at a time; scale-down removes the highest ordinal
  whose removal keeps quorum, moving the leader first.
- **Scale to zero**: `spec.replicas: 0` stops the cluster: its members and
  Pods go away, but the last operator-managed member's `data` claim is kept,
  owned by the `EtcdCluster`, marked `etcd.crochee.io/retained-data=true` and
  named in `status.retainedDataClaim`; the cluster reports `Ready=False` with
  reason `ScaledToZero`. Scaling back up to 1 recreates the original member on
  that claim: etcd restores from the WAL, so the cluster ID and its data come
  back. If the retained claim is gone or no longer holds the latched cluster
  ID, scaling up is refused with `RetainedDataUnavailable` and no empty
  cluster is created; set the annotation
  `etcd.crochee.io/accept-empty-cluster: "true"` on the `EtcdCluster` to
  discard the retained data and form a new empty cluster.
- **Roll the version**: change `spec.version` (for example `3.7.1-0`). Members
  roll one at a time, followers first, leader last. A downgrade or more than
  one minor jump leaves members untouched and reports `UpgradeBlocked=True`.
- **etcd args**: put extra flags in the `etcd` container's `args` of
  `spec.podTemplate`; they merge over the operator's flags and roll the
  members one at a time. A misspelled flag keeps a member from starting; a
  member never Ready on its current template is not recreated or replaced
  (the cluster reports `MemberNeverReady` and its data claim stays), and
  fixing the flag brings it back to Ready.
- **Pause**: `spec.paused: true` stops all mutations; the status still
  refreshes.
- **Manual member**: a user-created `EtcdMember` with the label
  `etcd.crochee.io/cluster=<cluster>` and no ownerRef joins the cluster with
  its own `spec.podTemplate`; it is not counted against `spec.replicas` and
  is never removed to scale down.

## 9. Take a snapshot

An `EtcdSnapshot` is one member's snapshot. A manual one, written to a claim
the operator creates for it:

```yaml
apiVersion: etcd.crochee.io/v1alpha1
kind: EtcdSnapshot
metadata:
  name: demo-0-manual
  namespace: default
spec:
  cluster: demo
  member: demo-0
  destination:
    pvc:
      size: 2Gi
```

```sh
kubectl -n default get etcdsnapshots -w
kubectl -n default get etcdsnapshot demo-0-manual -o yaml
```

One snapshot Job runs at a time per cluster; the Job runs the operator image's
`snapshot-save` agent against the member's own client URL. `status` reports
`phase` (`Pending`, `Running`, `Succeeded`, `Failed`), `location`
(`pvc://demo-0-manual-data/snapshot.db` or `s3://<bucket>/<key>`),
`sizeBytes` and `revision`.

To write to S3 instead:

```yaml
  destination:
    s3:
      bucket: backups
      key: etcd/demo-0.db
      region: us-east-1
      credentialsSecret:
        name: s3-creds      # in this namespace: accessKeyID, secretAccessKey, optional sessionToken
```

**Deleting the `EtcdSnapshot` keeps the data** (`status.location` tells you
where it is); delete the claim or the S3 object yourself when you no longer
need it.

### Scheduled backups

```yaml
spec:
  backup:
    every: 6h
    retention: 5
    destination:
      pvc:
        size: 2Gi
```

`every`, `retention` and `destination` are set together. Every interval the
operator creates one scheduled `EtcdSnapshot` per member; per member it keeps
the newest `retention` scheduled snapshots and deletes the older ones **with
their data**. Snapshots created by hand are never pruned. A paused cluster
takes no new snapshots and prunes none.

Snapshot restore is separate: `spec.snapshot.s3` on a new `EtcdCluster`
restores a snapshot once at bootstrap, before the cluster forms (see
`docs/adr/0003-snapshot-restore-is-bootstrap-only.md`).

## 10. Upgrade the operator

Set `$IMAGE` to the image of the release you are moving to and verify it as
in step 2, then render and apply again (step 3). The CRDs and the RBAC are
re-applied; the Deployment rolls one replica at a time, and each cluster
moves from the replica that goes to the one that stays through the handoff
window, which the operator is built to make harmless (every pass re-reads
the live state before it acts; see
`docs/adr/0025-all-replicas-are-active-and-a-cluster-is-one-shard.md`).
Members restart only where the new operator renders their Pod differently,
and then one at a time, as any roll.

One release is not a rolling update: a change to the shard ring's compiled-in
parameters is deployed with the Deployment scaled to 0 first (the Deployment
carries the reason in a comment).

## 11. Uninstall

Delete every `EtcdCluster` first, and wait until its members, Pods and claims
are gone: the operator removes each member from etcd, then deletes the member,
its Pod, claims and certificates.

```sh
kubectl delete etcdcluster demo -n default
kubectl get etcdmembers,pods,pvc -n default
```

Then the operator. Deleting the CRDs deletes every custom resource at once
without that cleanup, which is why the clusters go first:

```sh
kubectl delete -f etcd-operator.yaml      # or: kubectl kustomize config/default | kubectl delete -f -
```

Snapshot data (S3 objects and snapshot claims) is kept, and so is
cert-manager. If another finalizer holds a cluster (for example a consumer
still using it), the operator keeps serving until that finalizer is gone.

## Trying it on kind

The same steps, with what a local cluster lacks. You need `kind`, `make`, `go`
(for `make images`), `docker` and `helm`.

```sh
kind create cluster --name etcd-quickstart
make images
make load-images KIND_CLUSTER=etcd-quickstart
docker pull registry.k8s.io/etcd:3.7.0-0
deploy/kind/load-image.sh registry.k8s.io/etcd:3.7.0-0 etcd-quickstart
```

`make images` builds `ghcr.io/crochee/etcd-operator:dev` and pulls the images
cert-manager runs, the storage provisioner and the etcd of a version roll
(`3.7.1-0`); `make load-images` loads them into the cluster. Member Pods run
the etcd image their cluster names, `registry.k8s.io/etcd:3.7.0-0` for the
sample and for the cluster below, so that image goes in the same way.

`make images` builds with the `GOPROXY` of your host, which the build container
has to reach. Where it cannot (a proxy reachable from your machine only),
build with the `docker build` of step 2, tagged `ghcr.io/crochee/etcd-operator:dev`,
and run `make load-images`.

Then cert-manager (step 1), a default StorageClass (kind's own `standard` is
not marked default):

```sh
kubectl apply -f deploy/kind/local-path-storage.yaml
kubectl -n local-path-storage rollout status deployment/local-path-provisioner --timeout=180s
```

and the operator, which is step 3 with the `dev` tag:

```sh
make deploy
```

Continue at step 4. When done, `kind delete cluster --name etcd-quickstart`
removes everything.

See `GLOSSARY.md` for the vocabulary and `docs/adr/` for the decisions.
