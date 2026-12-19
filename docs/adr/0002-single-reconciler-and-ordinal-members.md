---
status: accepted
note: 被 ADR 0009 替换：单 Reconciler 拆成 EtcdClusterReconciler 与 EtcdMemberReconciler
---

# 单 Reconciler，成员用稳定 ordinal 命名

一个 `EtcdClusterReconciler` 在同一轮 reconcile 里处理 `EtcdCluster` 与其所有
`EtcdMember`（不再有第二个 `EtcdMember` controller）。`EtcdMember` 仍是持久状态载体
（`phase`、`recreateCount`、`memberID`），但只由这个 reconciler 写入。成员名为
`<cluster>-<ordinal>`，ordinal 从 0 到 `spec.replicas-1`；替换时先删除旧 `EtcdMember`
（finalizer 完成 `MemberRemove`），等它的 Pod 与 PVC（`<member>-data`）都消失后再创建同名的
新成员，以新身份 learner 加入。`status.clusterID` 首次观测后锁存，代表集群已形成。

## Considered Options

- **双 Reconciler（`kcm` 现状）**：两个 workqueue key 并发处理同一集群，成员级操作与集群级变更可能同时发生；跨对象的不变量只能靠约定。
- **单 Reconciler + 稳定 ordinal（选定）**：同一集群同一时刻至多一个变更动作（per-key 串行），`kcm` 之外的东西（DNS、PVC、状态列）名字可读稳定；代价是替换必须等待旧身份完全清理，且同一 ordinal 的 PVC 必须随旧成员删除，否则新 member ID 会撞上旧数据目录。
- **单 Reconciler + 随机后缀（Cozystack 的做法）**：替换无需删 PVC 即可避开旧数据，但名字不可预测、kcm 的状态列与 e2e 不可读；而且同一 name 的集群重建时旧 PVC 的隔离靠 ownerRef GC，两种做法都依赖它。

## Consequences

- `kcm.io/etcd-*` 的随机后缀成员名改为 ordinal；e2e 与状态列跟着改。
- 成员控制器消失后，孤儿 `EtcdMember`（所属 `EtcdCluster` 已不存在）由 `EtcdClusterReconciler`
  在对应 request key 上发现并释放 finalizer。
- 替换路径必须在状态里持久化 `phase: Replacing` 并把 `RecreateCount` 置位，崩溃后从持久状态继续等旧对象消失，绝不提前用旧 identity 启动。
