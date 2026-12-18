# 05: Single reconciler core

**What to build:** One `EtcdCluster` reconciler that converges an etcd cluster
end to end on envtest with the fake protocol: live refresh first, Paused,
cluster deletion/finalization, terminating member finalization (leader move,
quorum precheck, idempotent remove), learner-first scale-up with claim before
add, promotion gated by etcd's readiness, readiness gate, scale-down with
quorum precheck and leader move, rolling updates one member at a time,
ordinal replacement after data loss, member observation status, orphan member
finalizer release, and one status write per pass with a zero-write settled
pass.

**Blocked by:** 02 (Live etcd protocol client), 03 (Manifest rendering), 04 (Pure lifecycle decisions).

**Status:** resolved

- [ ] Bootstrap of a 1-member seed, growth to 3 with a learner, promotion only when the protocol accepts it, and scale-down back to 1 with quorum refusal on unsafe removals.
- [ ] Data-loss replacement deletes the old member, waits for Pod/PVC to go, recreates the same ordinal with a new identity; old identity never starts on an empty PVC.
- [ ] Version/certificate template change rolls followers first then leader, one per pass, with leader move and quorum precheck.
- [ ] Deletion waits for `EtcdClient` references, clears member finalizers, releases cluster finalizer; a second settled pass performs zero writes.
