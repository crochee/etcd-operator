# 01: Module scaffold and etcd.crochee.io API

**What to build:** The new module `github.com/crochee/etcd-operator` exists with
its build/lint/test tooling, docs (`AGENTS.md`, `GLOSSARY.md`, `docs/agents/`,
ADRs), and the `etcd.crochee.io/v1alpha1` API: `EtcdCluster`, `EtcdMember`,
`EtcdClient` with the redesigned spec/status (Paused, Snapshot S3 spec,
ClusterID, Maintenance, member Phase, RecreateCount), CEL rules, printer
columns, generated deepcopy and CRDs, samples, and the public `certificate`
package moved from `kcm`.

**Blocked by:** None (can start immediately).

**Status:** resolved

- [ ] `go.mod` pins match `kcm`; tools pinned via `tool` directives; Makefile targets `fmt vet test test-envtest lint manifests envtest-assets`.
- [ ] `make manifests` regenerates deepcopy/CRDs with no diff; samples accepted by envtest, invalid specs rejected (odd replicas, immutable storage/ca/snapshot, first-create ca.issuerRef accepted).
- [ ] `schema_test.go` pins scope, printer columns, status subresource, served/storage version.
- [ ] `certificate` package carries the cert-manager state and rotation helpers with its tests.
