# 03: 当前模板下从未 Ready 的成员不被替换

**What to build:** 运维在模板里写了一个当前 etcd 版本不认识的 flag，成员 Pod 起不来；算子只报条件，不重建、不替换、不删这个成员的数据。模板改回可用值后集群照常恢复。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 自上次模板变更以来从未 Ready 过的成员，超过就绪超时也不进 recreate 阶梯，`recreateCount` 不增长
- [ ] 达到 `MaxRecreates` 也不替换该成员：它留在 etcd 里，data claim 不被删除
- [ ] 集群报稳定 reason 的条件，说明该成员在当前模板下从未就绪
- [ ] 模板改回可用值后，成员照常就绪，`recreateCount` 归零
- [ ] 数据丢失、CORRUPT 告警等其他替换路径不受影响
- [ ] 曾经 Ready 过、之后不再应答的成员仍按现有阶梯重建与替换
