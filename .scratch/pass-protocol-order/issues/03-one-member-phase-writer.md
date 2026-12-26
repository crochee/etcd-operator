# 03: Member Phase 一处写；被移除成员不再被写

**What to build:** 成员 **Member Phase** 与条件的写入收成一个模块：每个意图一个方法，每轮 pass 对每个对象至多一次 patch，相同不写。被移除的成员在移除它的那一轮不再被写一次 `Provisioning / MembershipPending / "etcd does not list … yet"`。先写会失败的测试：移除路径写下的 status 记录里没有已移除成员的那一次写。

**Blocked by:** 02

**Status:** ready-for-agent

- [ ] 所有写成员 status 的地方走同一模块，一轮每对象至多一次 patch，相同不写
- [ ] 移除成员的 pass 不再写该成员的 status
- [ ] 步骤测试断言写记录与最终 status
- [ ] 既有场景测试断言不变并通过
- [ ] `make test`、`crapper .`、`dryer .`、`make fmt vet lint` 通过
