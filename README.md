# etcd-operator

Kubernetes operator for etcd clusters driven by the `etcd.crochee.io/v1alpha1` API:
one member per `EtcdMember`, learner-first scaling, quorum-safe scale-down,
ordinal-preserving replacement, alarm remediation, PodDisruptionBudgets,
`Paused`, CA rotation and S3 snapshot bootstrap restore.

It runs standalone (`cmd/etcd-operator`) or is embedded in `kcm-operator` as a
library (`api/v1alpha1` + `controller`) in the same process.

## CRDs

- **EtcdCluster** — the desired cluster (`version`, odd `replicas` 1–7,
  immutable `storage`, `resources`, `ca`, `paused`, immutable `snapshot`).
- **EtcdMember** — persisted member state (`phase`, `recreateCount`,
  `memberID`, `state`, `ready`, `leader`, conditions); named
  `<cluster>-<ordinal>`; owns its Pod and PVC.
Consumers are not a CRD here. The operator publishes `<cluster>-admin` (the
`etcd-admin` client certificate, root role) and `status.endpoints`; clients
create their own users and roles with that credential, and declare extra
client CAs with a Secret labelled `etcd.crochee.io/client-ca=true`. A
consumer that needs a cluster kept alive holds a finalizer on the
`EtcdCluster`; the operator keeps serving while another finalizer is present.
`kubectl get etcdclusters` shows Ready, Phase, Version, Endpoint, Admin Secret
and Age; `kubectl get etcdmembers` is the technician view.

## Design rules

- Single reconciler per cluster: at most one change in flight; different
  clusters run in parallel.
- Every pass refreshes live etcd state first; status observation fields are
  never decision inputs.
- Promotion relies on etcd's own learner catch-up check.
- Scale-down removes the highest ordinal whose removal keeps quorum; the leader
  is moved first.
- Rolling changes restart followers first, leader last, one at a time.
- CORRUPT and NOSPACE alarms are remediated ahead of everything else with
  progress in `status.maintenance`.
- `spec.paused` stops all mutations; the status still refreshes.
- Snapshot restore happens once at bootstrap before `status.clusterID` is
  latched (see `docs/adr/0003-snapshot-restore-is-bootstrap-only.md`).
- Members prefer different nodes (preferred host anti-affinity), run under a
  PDB sized to the quorum of the larger of live voters and desired replicas,
  and roll without interruption: followers first, best-effort leader move,
  quorum precheck before every restart or removal, one change per pass per
  cluster. Clusters reconcile in parallel (`--max-concurrent-reconciles`).
- Access: `status.endpoints` is the client Service, `status.adminSecret` is the
  Secret carrying the `etcd-admin` client certificate and CA bundle; extra
  client CAs are trusted via Secrets labelled `etcd.crochee.io/client-ca=true`.
  Consumers hold a finalizer on an `EtcdCluster` to keep it serving while a
  consumer still uses it.

## Build and test

```sh
make test          # envtest + unit + protocol tests
make lint vet fmt
make manifests     # regenerate deepcopy, CRDs, RBAC
make images        # operator image
make e2e           # kind e2e
```

## Embedding in kcm

`kcm` imports `github.com/crochee/etcd-operator/api/v1alpha1` and
`github.com/crochee/etcd-operator/controller`, registers the scheme and calls
`controller.SetupWithManager(mgr, controller.Options{...})`. During development
its `go.mod` carries `replace github.com/crochee/etcd-operator => ../etcd-operator`;
after a release the `replace` goes away.

See `GLOSSARY.md` for the vocabulary and `docs/adr/` for decisions.
