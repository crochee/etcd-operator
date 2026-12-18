# 09: Public embedding API, standalone binary and deployment

**What to build:** The public `controller` package (`Options`,
`SetupWithManager`) registering the single reconciler on any manager with the
same cache assumptions `kcm` uses (uncached PKI client), the
`cmd/etcd-operator` manager with flags (metrics, probes, leader election,
max concurrent clusters, read/reconcile timeouts, snapshot agent image), RBAC
markers and generated ClusterRole, kustomize manifests for standalone
deployment, and the multi-stage Dockerfile.

**Blocked by:** 05 (Single reconciler core), 06 (Alarms, PDB, Paused and repair ladder), 07 (Etcd CA rotation), 08 (S3 snapshot bootstrap restore).

**Status:** resolved

- [ ] Embedding setup registers reconciler, watches and scheme-independent options; standalone binary runs with leader election and all four timeouts set.
- [ ] `make manifests` generates CRD and RBAC with no `*` verbs; RBAC table test holds the verbs to the code.
- [ ] Dockerfile builds the operator + agent binary on `distroless`/static; standalone deployment applies CRDs before the manager.
