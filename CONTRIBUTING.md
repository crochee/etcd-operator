# Contributing

Thanks for helping. This page is the short route to a change that passes
review. `AGENTS.md` is the full map of the repository (its commands, seams,
patterns and rules), `GLOSSARY.md` the vocabulary and `docs/adr/` the
decisions; a change that contradicts one of them says so.

## Where things go

- Bugs and feature requests: GitHub Issues. The specs and tickets under
  `.scratch/` are the maintainers' own planning, kept in the repository for
  context; they are not the place to file an issue.
- A question about behaviour: an issue, with the manifest of the
  `EtcdCluster` (or `EtcdMember`, `EtcdSnapshot`), the image tag of the
  operator and what you expected.
- A vulnerability: `SECURITY.md`, not an issue.

## Before you change code

- Read `AGENTS.md`, "Working in this repo", first: its rules are binding,
  the operator rules and the Go rules included. The public packages,
  `api/v1alpha1` and `controller`, are what `kcm` embeds, and their
  compatibility is a contract (ADR 0001).
- Reproduce a bug as a failing test before fixing it, and name the test of a
  behaviour change in the PR. Tests are named after the test (`objectName(t)`)
  and share nothing else: `make test` runs them shuffled.
- A decision with a real trade-off is an ADR under `docs/adr/`, one file per
  decision (`status`, the decision, the options considered, the consequences).
  A term that settles goes into `GLOSSARY.md` in the same change, and
  `README.md` and `docs/` stay true to behaviour in it too.
- Every `return` of a reconcile is one of: done, a requeue duration, a
  transient error, a condition.

## Build and test

Go at the version of the `go` directive of `go.mod` or newer, `make`, and
`docker` with network access for the end-to-end. The tools are pinned in
`go.mod` and run through `go tool` (`controller-gen`, `golangci-lint`,
`govulncheck`, `shellcheck`, `setup-envtest`); nothing is installed globally.

```sh
go mod download
make envtest-assets   # the envtest control plane; prints where it went
```

The checks of a change, all from the repository root:

```sh
make fmt vet lint      # gofmt, go vet (the e2e package included), golangci-lint on three build configurations
make manifests         # regenerates deepcopy, the CRDs and the RBAC; git diff must stay empty
make test              # unit, protocol and envtest suites, race detector on, shuffled; about ten minutes
make vuln              # govulncheck over the module
go mod tidy -diff      # must print nothing
```

and, when the tools are installed, `crapper .` and `dryer .`, which must both
pass and report under `.metrics/`. `make e2e` runs the kind end-to-end with a
real etcd image and cert-manager; CI runs it on every pull request that
touches code, so run it before a change to a controller, a renderer or a
manifest. `make scale` and `make create` measure a change to what a pass
reads, dials or holds.

Generated files are regenerated, never edited by hand:
`api/v1alpha1/zz_generated.deepcopy.go`, `config/crd/bases/*.yaml` and
`config/rbac/cluster_role.yaml`. A new verb on a kind goes into the RBAC
markers in `internal/etcd` and the table test in `internal/etcd/rbac_test.go`.
A release is cut as the preamble of `CHANGELOG.md` says: a `v*` tag runs the
end-to-end, and publishes only when it passes.

## Pull requests

- One change per PR, with a subject that says what changed in the form the
  log uses: `fix(e2e): ...`, `docs: ...`, `test: ...`.
- The body says what changed, why, and which checks ran. A change to what a
  pass reads, dials or holds names its `make scale` numbers.
- CI must be green: `pr` runs fmt/vet/lint, manifests, the suites and
  govulncheck on every PR; `e2e` runs on a PR that touches code.
- No secret in code, logs, commits, tests or fixtures: S3 credentials and
  keys in tests come from generated material, never from a real account.

## License

MIT, see `LICENSE`. By contributing you agree that your contributions are
licensed under the same terms; there is no CLA.
