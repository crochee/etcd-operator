# 05: 集群备份调度与保留

**What to build:** `EtcdCluster.spec.backup` 声明 `every`、`retention` 与 `destination` 后，operator 到期为每个成员建 scheduled 快照，并按成员保留最近 N 个，超出的打 prune annotation 后删除；集群 paused 时不建不剪。

**Blocked by:** 03, 04

**Status:** resolved

- [ ] 到期为每个成员建一个带 `scheduled=true` 标签的 `EtcdSnapshot`，destination 拷贝自 `spec.backup`，名字按 tick 幂等（重复 pass 不重建）
- [ ] 到期判定不依赖时钟状态（最近的 scheduled 快照 + every；一个都没有则立即到期）
- [ ] retention：每成员保留最近 N 个 scheduled 快照；超出的先 patch prune annotation 再删除；手工 CR 不被剪
- [ ] 集群 paused 或删除中时不建新快照、不剪
- [ ] pass 的 `RequeueAfter` 收敛到下一个 due
- [ ] `spec.backup` 三字段 all-or-nothing 的 CEL 生效；RBAC 表覆盖新增动词
