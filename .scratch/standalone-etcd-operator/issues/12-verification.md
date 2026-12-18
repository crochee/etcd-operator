# 12: Cross-repo verification and release readiness

**What to build:** Run and fix everything the gates demand in both
repositories: in `etcd-operator` `make fmt vet lint manifests test`, `go mod
tidy -diff`, `crapper .` and `dryer .`; in `kcm` the same plus its kind e2e
compile/update and (environment permitting) run; verify a settled pass writes
nothing; record results.

**Blocked by:** 10 (Kind e2e, CI workflows and project docs), 11 (kcm adopts the module).

**Status:** ready-for-agent

- [ ] All gates green in both repos; manifests regenerate with no diff; `go mod tidy -diff` empty.
- [ ] `crapper` and `dryer` pass from each repository root.
- [ ] kcm e2e test package builds with `-tags e2e` and its etcd steps target the new group and ordinal names.
