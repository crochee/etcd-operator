# 11: kcm adopts the module

**What to build:** `kcm` requires `github.com/crochee/etcd-operator` with a
development `replace`, deletes `internal/etcd`, the etcd API types and
`internal/certificate`, switches every controller reference to the new API
group and constants, imports the `certificate` package from the module,
registers the embedded etcd controllers by default with the
`--etcd-operator=embedded|external` flag, adds the embedded RBAC markers and
updates `rbac_test.go`, removes etcd CRDs/samples from `config/`, applies the
etcd CRDs from the module directory in deploy targets, and updates docs/ADR.

**Blocked by:** 09 (Public embedding API, standalone binary and deployment).

**Status:** ready-for-agent

- [ ] `kcm` builds and `make test` passes with the etcd module embedded; zero-write and schema tests hold for the Cluster controller.
- [ ] `--etcd-operator=external` registers no etcd controller; embedded registers all watches through the public setup.
- [ ] `make manifests` no longer produces etcd CRDs in `kcm`; deploy targets still install them.
- [ ] `kcm` docs (AGENTS.md, GLOSSARY.md, ADR-0007, README) describe the module boundary and both deployment modes.
