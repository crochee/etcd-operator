# 06: Alarms, PDB, Paused and repair ladder

**What to build:** Preemptive alarm remediation (CORRUPT removes the corrupt
member and disarms; NOSPACE compacts, defragments each member once leader
last, then disarms, with progress in `status.maintenance` and no step redone
across reconciles), the PodDisruptionBudget and Pod role label convergence,
`spec.paused`, and the repair ladder: unready member Pod recreated after the
readiness timeout with `status.recreateCount` persisted before the delete,
replaced at 3, reset when Ready, with member `status.phase` persisted on each
transition.

**Blocked by:** 05 (Single reconciler core).

**Status:** resolved

- [ ] CORRUPT skips the recreate ladder, removes the member, disarms on all endpoints, and the ordinal is recreated after cleanup.
- [ ] NOSPACE interruption after compact or after some defragments resumes without repeating completed steps.
- [ ] PDB tracks quorum of max(live voters, replicas); Pods labelled voter/learner from live state.
- [ ] Paused stops mutations while status still refreshes; recreate/replace paths covered with a moved clock on envtest.
