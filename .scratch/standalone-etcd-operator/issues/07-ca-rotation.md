# 07: Etcd CA rotation

**What to build:** The self-signed CA rotation ported to the new API and
reconciler: annotation or `rotateBefore` trigger, Overlap -> Waiting -> Complete
phase machine, `-ca-rotating` freeze, old+new trust bundle, leaf re-issuance,
`CARotated` condition, and the trusted CA ConfigMap contract (`ca.crt`,
`own.crt`) that `kcm` consumes.

**Blocked by:** 05 (Single reconciler core).

**Status:** resolved

- [ ] Rotation completes across overlapping leaves and trust points without restarting the operator, with status persisted each step.
- [ ] External `spec.ca.issuerRef` clusters never self-rotate; IssuerMissing and CertificatesFailed are stable conditions.
- [ ] Chain of trust: members and clients trust old+new during overlap and new only after Complete.
