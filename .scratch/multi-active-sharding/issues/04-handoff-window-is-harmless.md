# 04: 并发窗口无害

**What to build:** 换片时两个副本可能短暂同时调谐同一个集群；这张票用测试决定这是否无害。在双 manager 的缝上强制两个 manager 同时对同一个集群跑 pass，覆盖扩缩容、滚动、CA 轮换，断言收敛后的不变量。查出的危害当场修掉并留下回归测试；修不动的把证据写进 ADR 0025 的复审触发，停下来告诉用户。

**Blocked by:** 02

**Status:** ready-for-agent

- [x] 测试里能让两个 manager 同时对同一个集群跑 pass（绕过归属），且能证明两者确实同时在跑
- [x] 扩缩容、滚动、CA 轮换三组并发场景下，收敛后 etcd 成员等于 spec、每个成员的 claim 都在、认证开着、集群与成员的状态一致
- [x] 过程中允许短暂偏离（同时加了两个 learner），但收敛后不留下多余的 learner 或幽灵成员
- [x] 查出的危害要么修掉并有回归测试，要么记进 ADR 0025 的复审触发并把结论告诉用户
- [ ] 先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 全绿
