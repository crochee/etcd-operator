---
status: accepted
note: 协调协议被 ADR 0015 修订：restart-hash 与 restart-token 合并为成员与 Pod 共用的 etcd.crochee.io/restart；其余决定不变
---

# 一个 CR 一个 controller：EtcdCluster 管集群与 etcd，EtcdMember 管成员本地对象

替换 ADR 0002 的「单 Reconciler」决定。两个 controller，各自一个 workqueue key：

- `EtcdClusterReconciler`（key = EtcdCluster）：PKI（Issuer/Certificate/Secret/信任包）、
  peer/client headless Service、PDB、cluster finalizer 与删除；按 `spec.replicas` 创建/删除
  `EtcdMember`；所有 etcd 变更（`MemberAddAsLearner`、`MemberPromote`、`MemberRemove`、
  `MoveLeader`、CORRUPT/NOSPACE 修复、auth）与 quorum 预检；cluster status 与 member status；
  滚动顺序（一次一个、leader 最后）。
- `EtcdMemberReconciler`（key = EtcdMember）：该成员的 claim（来自 `spec.volumeClaimTemplates`）、
  Pod（来自 `member.spec.podTemplate`）、Pod 的 role 标签、Pod 的重建与清理，以及成员
  finalizer 的释放。

两个 controller 通过 member 上的 annotation 协调，没有共享内存或锁：

- `etcd.crochee.io/restart-hash`：cluster controller 在 quorum 预检后给**一个**成员设成目标
  生效模板 hash；member controller 只在 annotation 等于自己算出的 hash 时才删旧 Pod（该键已被
  ADR 0015 替换为成员与 Pod 共用的 `etcd.crochee.io/restart`）。
- `etcd.crochee.io/restart-token`：cluster controller 为 recreate 阶梯递增该 token；Pod 携带创建
  时的 token，不匹配即删（该键已被 ADR 0015 替换为成员与 Pod 共用的 `etcd.crochee.io/restart`）。
- `etcd.crochee.io/removed-from-etcd`：cluster controller 做完 `MemberRemove`（或删集群时）置
  `true`；member controller 在此之前不删 Pod/claim（仍在 etcd 的成员的数据不删），之后删
  Pod/claim 并放行 finalizer。
- Pod 的创建等 `member.status.memberID` 非空（etcd 已列出）或它是 bootstrap seed：成员先以
  learner 加入，Pod 随后启动。

## Considered Options

- **单 Reconciler（ADR 0002，被替换）**：一个 pass 串行所有事、无需协调；但一个 controller 同时写
  EtcdCluster、EtcdMember、Pod、PVC，边界不清，成员级收敛无法独立触发/测试。
- **双 Reconciler + member controller 自己改 etcd（否决）**：两个队列并发改同一集群，quorum 预检与
  「一次一个 learner」需要 per-cluster Lease 协调。
- **双 Reconciler + etcd 变更只在 cluster controller（选定）**：quorum 敏感动作保持 per-cluster
  串行；member controller 纯成员本地对象，通过 annotation 接受许可。

## Consequences

- `controller.SetupWithManager` 注册两个 controller；`EtcdMemberReconciler` 以 Owns 看自己的 Pod
  与 PVC；cluster controller 保留 Pod/PVC 的按 label watch 以便成员进度唤醒 cluster pass。
- 成员级操作（claim/Pod/重启/清理）可独立收敛；cluster pass 不再写 Pod/PVC。
- envtest harness 的 `reconcile(cluster)` 先跑 cluster pass，再对每个成员跑 member pass 直到
  没有新写入。
- 三个 annotation 成为两个 controller 之间的契约（见上）。
