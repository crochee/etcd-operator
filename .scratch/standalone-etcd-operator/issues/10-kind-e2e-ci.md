# 10: Kind e2e, CI workflows and project docs

**What to build:** A kind e2e that deploys cert-manager, the etcd CRDs,
operator image and storage, then drives a real `EtcdCluster` through 3-member
bootstrap, scale to 5 (learner), scale to 3, a version patch roll, PDB check,
Paused check, deletion cascade, and (when snapshot assets are available) a
bootstrap restore from a real backup — plus CI workflows (PR: fmt/vet/lint,
manifests diff, envtest, govulncheck; e2e), a workflow self-check test, and
final README, GLOSSARY and ADRs.

**Blocked by:** 09 (Public embedding API, standalone binary and deployment).

**Status:** ready-for-agent

- [ ] `make e2e` passes on kind with real etcd and cert-manager; failure keeps diagnostics.
- [ ] CI workflows reference only existing targets, and the self-check test passes in `make test`.
- [ ] README covers standalone install, embedding in kcm, Paused, alarms, snapshot restore and the etcd protocol constraints.
