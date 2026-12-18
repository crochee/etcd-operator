# 02: Live etcd protocol client

**What to build:** The protocol surface the reconciler needs over
`go.etcd.io/etcd/client/v3`: member list with per-member status (ready, leader,
learner, Raft applied index, DB size/quota, client URL) and cluster ID;
idempotent `AddLearner`, `Promote`, `Remove`; auth enable and client
users/roles with the new `etcd-` naming; maintenance operations (alarms,
compact, defragment, disarm, move leader); and the in-package recording fake.

**Blocked by:** 01 (Module scaffold and etcd.crochee.io API).

**Status:** resolved

- [ ] Protocol interface and clientv3 implementation cover members, auth/users, maintenance; TLS identity uses the trust bundle and admin cert only.
- [ ] `Promote` maps learner-not-ready to a sentinel; `Remove` tolerates not-found; add is skippable by peer URL lookup.
- [ ] Real gRPC fake etcd over TLS tests exercise the real client path, including alarms and move leader.
- [ ] Fake protocol supports scripted failures and per-method call recording for reconciler tests.
