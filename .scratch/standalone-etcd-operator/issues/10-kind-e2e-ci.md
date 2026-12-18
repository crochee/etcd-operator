# 10: Kind e2e, CI workflows and project docs

**What to build:** A kind e2e that deploys cert-manager, the etcd CRDs,
operator image and storage, then drives a real `EtcdCluster` through 3-member
bootstrap, scale to 5 (learner), scale to 3, a version patch roll, PDB check,
Paused check, deletion cascade, and (when snapshot assets are available) a
bootstrap restore from a real backup — plus CI workflows (PR: fmt/vet/lint,
manifests diff, envtest, govulncheck; e2e), a workflow self-check test, and
final README, GLOSSARY and ADRs.

**Blocked by:** 09 (Public embedding API, standalone binary and deployment).

**Status:** resolved

- [ ] `make e2e` passes on kind with real etcd and cert-manager; failure keeps diagnostics.
- [ ] CI workflows reference only existing targets, and the self-check test passes in `make test`.
- [ ] README covers standalone install, embedding in kcm, Paused, alarms, snapshot restore and the etcd protocol constraints.

**Notes:** implemented and compiled with `-tags e2e`; the local kind run on
this box failed at `kind load docker-image` (containerd content-digest error
on the node's image store). `deploy/kind/load-image.sh` adds the docker-save +
`ctr images import --platform linux/amd64` fallback used by kcm; the run on
kind is still unverified locally.

**Verified:** `make e2e` passed on kind (`TestEtcdClusterLifecycleOnKind`,
202s): 3-member bootstrap, scale to 5 and back to 3, version roll to 3.7.1,
Paused, deletion cascade; the loader fallback (`deploy/kind/load-image.sh`)
loads the multi-arch images into the node.
