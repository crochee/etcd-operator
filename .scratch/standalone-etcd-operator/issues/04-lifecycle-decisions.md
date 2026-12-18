# 04: Pure lifecycle decisions

**What to build:** Pure functions for the protocol arithmetic: quorum of
voters, healthy voters, removal-keeps-quorum, restart-keeps-quorum, scale-down
victim (highest ordinal whose removal keeps quorum; leader moved first),
roll candidate (stale followers ascending, leader last), member state
classification (bootstrap seed, learner, voter answering or not), member phase
transitions, and replica/ordinal accounting.

**Blocked by:** 01 (Module scaffold and etcd.crochee.io API).

**Status:** resolved

- [ ] Table tests cover 1/3/5/7 voters, unhealthy voters, learners, ghosts, leader-as-victim, and the highest-ordinal-unremovable fallback.
- [ ] Every decision function is pure and reads only live member data and spec, never stored status observations.
