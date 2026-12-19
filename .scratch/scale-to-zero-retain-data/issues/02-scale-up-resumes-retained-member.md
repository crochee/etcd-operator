# 02: 从 0 扩容在保留数据上恢复原成员

**What to build:** 运维把 `spec.replicas` 从 0 改回 1 或更大，算子先按**原成员名**重建那个成员并让它在保留的 data claim 上起 Pod，etcd 带着原来的 cluster ID 和数据回来；它应答之后，其余 ordinal 走现有的 learner 先行扩容。

**Blocked by:** 01 缩容到 0 保留最后一个成员的 data claim

**Status:** ready-for-agent

- [ ] 没有成员且 `replicas > 0`、且 `status` 记录了保留 claim 时，重建的是**原成员名**，不是无条件建 ordinal 0 的 seed
- [ ] 该成员的 data claim 不被新建，直接复用；其余模板的 claim 照常补建
- [ ] 算子不对这个成员调用 `MemberAddAsLearner`，也不把它当作 seed bootstrap（cluster ID 已锁存）
- [ ] 成员控制器允许它在已有 data claim 上起 Pod
- [ ] 它成为健康 voter 之后，其余 ordinal 按现有逻辑逐个作为 learner 加入并提升
- [ ] 恢复成功后 data claim 的 ownerRef 回到该成员、保留标记清除，之后回到正常所有权规则
- [ ] 版本闸门照旧生效：不兼容时既不恢复也不扩容
