# Quick start

From an empty cluster to a running three-member etcd cluster, a client talking
to it with the admin certificate, a snapshot, and cleanup.

**Everything the operator issues goes through cert-manager** (the self-signed
CA and the member certificates alike), so cert-manager must be running in the
cluster first. You also need a default StorageClass for the members' data
claims. Snapshots need the operator image to carry `-snapshot-agent-image`
(the manifests in `config/` already set it to the operator image).

## 1. cert-manager

```sh
helm repo add jetstack https://charts.jetstack.io --force-update
helm repo update jetstack
helm install cert-manager jetstack/cert-manager \
  --version v1.21.3 --namespace cert-manager --create-namespace \
  --set crds.enabled=true
```

## 2. Install the operator

On a local kind cluster, build the image, load it and apply the manifests:

```sh
kind create cluster --name etcd-operator-e2e
make images
make load-images
kubectl apply -f deploy/kind/local-path-storage.yaml
kubectl -n local-path-storage rollout status deployment/local-path-provisioner --timeout=180s
make deploy
```

`deploy/kind/local-path-storage.yaml` is the default StorageClass a kind
cluster does not ship with; `make load-images` has already loaded its
provisioner image. `make deploy` applies the CRDs, the RBAC and the Deployment into
`etcd-operator-system` (server-side apply; the CRDs embed the Pod template
schema and exceed the client-side apply annotation limit).

On a cluster of your own, push the image and pass the same registry and tag to
`make deploy`:

```sh
make images IMG_REGISTRY=<registry> IMG_TAG=<tag>
docker push <registry>:<tag>
make deploy IMG_REGISTRY=<registry> IMG_TAG=<tag>
```

## 3. Create an etcd cluster

```sh
kubectl apply -f config/samples/etcd.crochee.io_v1alpha1_etcdcluster.yaml
```

The sample is a three-member cluster of etcd `3.7.0-0` in
`etcd-operator-system`. A minimal cluster of your own:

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
      containers:
        - name: etcd
          resources:
            requests: {cpu: 100m, memory: 256Mi}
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

## 4. Watch it form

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

## 5. Connect with the admin certificate

The operator publishes the root client certificate in `<cluster>-admin`
(keys `ca.crt`, `tls.crt`, `tls.key`) and names it in
`status.adminSecret`. The operator does not create etcd users for you: create
your own users and roles with this certificate.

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

## 6. Change, pause, expand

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

## 7. Take a snapshot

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
        name: s3-creds      # accessKeyID, secretAccessKey, optional sessionToken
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

## 8. Clean up

```sh
kubectl delete etcdcluster demo -n default
kind delete cluster --name etcd-operator-e2e    # local kind only
```

Deleting the cluster makes the operator remove each member from etcd, then
delete the member, its Pod, claims and certificates; a retained data claim of
a cluster scaled to zero is owned by the `EtcdCluster` and goes with it.
Snapshot data (S3 objects and snapshot claims) is kept. If another finalizer
holds the cluster (for example a consumer still using it), the operator keeps
serving until that finalizer is gone.

See `GLOSSARY.md` for the vocabulary and `docs/adr/` for the decisions.
