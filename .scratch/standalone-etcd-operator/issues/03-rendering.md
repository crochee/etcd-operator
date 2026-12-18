# 03: Manifest rendering

**What to build:** Pure builders for everything an `EtcdCluster` owns:
Services, Pod template ConfigMap, trust bundle ConfigMap (`ca.crt`, `own.crt`),
Issuers/Certificates, member PVC and Pod (identity env, ordinal names, bootstrap
token, pod-template hash annotation, Pod role label), PodDisruptionBudget over
voter Pods, and the snapshot bootstrap init containers on the seed Pod.

**Blocked by:** 01 (Module scaffold and etcd.crochee.io API).

**Status:** resolved

- [ ] Names/ports/DNS/URLs, labels on the `etcd.crochee.io` domain, and owner references (UID required) covered by unit tests.
- [ ] Member Pod uses `<cluster>-<ordinal>` name/subdomain; PVC `<member>-data`; template hash covers template, Secret bytes and trust bundle.
- [ ] PDB selects `etcd.crochee.io/cluster` + `etcd.crochee.io/role=voter`, `minAvailable = quorum(max(liveVoters, desiredReplicas))`.
- [ ] Seed Pod with `spec.snapshot` renders the two init containers (`copy-self`, `snapshot-restore`) with credential/CA secret volumes and the etcd image of `spec.version`.
