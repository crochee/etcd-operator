---
status: accepted
---

# 缩容到 0 保留最后一个成员的数据 claim

`EtcdCluster.spec.replicas: 0` 成为合法值：没有成员运行、etcd 不启动，但集群对象还在，
最后一个 operator 管理成员的 `data` claim 留着，后续可以基于这份数据把集群原样拉回来。

这条改动**推翻仓库既有不变量「成员先出 etcd 再删 PVC」**（见 AGENTS.md 与 ADR 0002、
ADR 0009）：缩容到 0 时，最后那个受管成员的 `data` claim 在成员停止**之前**就从 `EtcdMember`
改挂到 `EtcdCluster` 并打上保留标记，随后成员不经协议 `MemberRemove` 直接停止；成员清理流程
跳过带保留标记的 claim。除此之外的所有路径（替换、误删、数据丢失、告警修复）仍遵守原有顺序
与「空数据目录绝不以旧身份启动」的规则。

## Decision

- **`spec.replicas` 允许 0**：CEL 规则由「必须奇数」放宽为「0 或奇数」（0、1、3、5、7），
  下界由 1 改为 0，2/4/6 仍被 API server 拒绝；默认值（3）与上限（7）不变。
- **缩容到 0 的触发条件**：目标是 0，且这次移除的是最后一个 operator 管理的成员；3→1 这类
  缩容不保留数据。手工创建的 `EtcdMember` 从不被缩容删除，`replicas: 0` 时它们照旧留在
  etcd 与集群里，状态如实反映，也不触发保留。
- **一步一个动作，崩溃安全**：
  1. 把该成员的 `data` claim（`data-<member>`）的 controller ownerRef 从 `EtcdMember` 改挂到
     `EtcdCluster`，打上 `etcd.crochee.io/retained-data=true`（其余标签不变），并把 claim 名
     （`data-<member>`）记入 `status.retainedDataClaim`。本轮到此为止。
  2. 下一轮停掉该成员：**不调用协议 `MemberRemove`**，给 `EtcdMember` 打
     `etcd.crochee.io/removed-from-etcd=true` 并前景删除它。
  3. 成员控制器删除它的 Pod 和其余 claim（带保留标记的 claim 跳过），释放 finalizer；成员名
     从 claim 名去掉 `data-` 前缀得到（模板名恒为 `data`，由既有 CEL 保证）。
- **为什么最后一个成员不能走协议 `MemberRemove`**：etcd 自己拒绝移除最后一个 voter。
  `IsReadyToRemoveVotingMember`（`server/etcdserver/api/membership/cluster.go`）在只剩被删成员时
  `nmembers=0 → nquorum=1, nstarted=0` 返回 false；`mayRemoveMember`
  （`server/etcdserver/server.go`）随后还会因 `active-1 < 1+((len(m)-1)/2)` 报 `ErrUnhealthy`。
  算子自己的 `removalKeepsQuorum` 也写明最后一个 voter 不能走。跳过它没有副作用：前面的成员都
  已 `MemberRemove`，它 WAL 里的成员表只剩自己。
- **缩容到 0 的 quorum 预检**：目标为 0 且被移除者是最后一个受管 voter 时，不再用「移除后仍有
  多数应答」拒绝；但必须满足实时 etcd 有应答，且被保留的成员是健康 voter（它承载全部数据）。
  不满足则拒绝并报条件，不动数据。
- **计数状态**：`status.retainedDataClaim` 记录保留的 claim 名；0 成员时集群报
  `Ready=False`、reason `ScaledToZero`。不新增 condition 类型，不改 printer columns。
- **从 0 扩容**：
  - `status.retainedDataClaim` 存在时，按**原成员名**重建该 `EtcdMember`。它不是 seed
    bootstrap（cluster ID 已锁存），**不**对它做 `MemberAddAsLearner`（etcd 里它本来就在）。
  - 成员控制器允许这个成员在已有 data claim 上起 Pod：data claim 存在即直接用，其余模板的
    claim 照常补建。Pod 起来后 etcd 从 WAL 原样恢复（旧 cluster ID、旧数据）：WAL 存在时
    etcd 走 `bootstrapClusterWithWAL`（`server/etcdserver/bootstrap.go`），只用 WAL 里的
    nodeID/clusterID，`--initial-cluster`、`--initial-cluster-state` 与 token 全部被忽略；
    前提是成员名与 peer URL 与原来一致，按原成员名重建即满足。
  - 它应答为健康 voter 之后，其余 ordinal 走现有的 learner 先行扩容。
  - 恢复成功后，data claim 的 ownerRef 改回该成员、保留标记清除、`status.retainedDataClaim`
    清空，回到正常所有权规则。
- **保留数据不可用时拒绝**：两种情形都拒绝扩容并报 `Ready=False`、reason
  `RetainedDataUnavailable`，不删任何东西，也不建空集群：
  - 保留的 claim 不存在或正在删除；
  - 成员起来后实时 cluster ID 与 `status.clusterID` 锁存值不一致（数据目录是空的或不是原来
    那份）。
- **接受空集群的显式确认**：在 `EtcdCluster` 上设注解
  `etcd.crochee.io/accept-empty-cluster=true` 后，算子丢弃不可用的保留数据（清标记、删
  claim），清空 `status.retainedDataClaim` 与 `status.clusterID`，再按 seed bootstrap 建新的
  空集群并重新锁存它的 cluster ID。
- **删除集群**：保留的 claim 归 `EtcdCluster` 所有，随集群删除被 GC；不做额外清理逻辑，也不在
  集群删除后保留数据。

## Considered Options

- **保持「成员先出 etcd 再删 PVC」不变，缩容到 0 也删 claim（否决）**：成员退出再删数据意味着
  停机即丢数据；用户想要的正是停掉计算、留着数据。缩容到 0 的最后一步只能是「先保数据、再停
  成员」。
- **禁止 `replicas: 0`，要停机就删 `EtcdCluster`（否决）**：删集群会级联删除成员与 claim，
  且失去集群对象、status 与后续无痛恢复的锚点；用户要「集群对象还在、成员数为 0」。
- **保留最后一个成员的所有 claim（否决）**：只保留 `data` 模板的 claim；其余模板的 claim 照旧
  删除，scope 更小且符合数据只在 data claim 上的模型。
- **最后一个成员仍走协议 `MemberRemove`（否决）**：etcd 按协议拒绝移除最后一个 voter
  （`IsReadyToRemoveVotingMember` / `mayRemoveMember`），算子的 quorum 预检也拒绝；强行调用只会
  失败。成员已停止、WAL 只含自己，跳过协议移除没有副作用。
- **从 0 扩容按新成员/新集群 bootstrap（否决）**：新建 claim 会得到空数据目录与新 cluster ID，
  原数据丢失或需要快照恢复；按原成员名在保留 claim 上起 Pod 才能以 WAL 原样恢复旧 cluster ID
  与旧数据。
- **用 `etcdutl snapshot restore` 从保留卷重建（否决）**：快照恢复只适合新集群 bootstrap，
  得到新 cluster ID，无法按原身份恢复；WAL 原样重启是唯一保留原 cluster ID 的路径。
- **保留数据缺失或 cluster ID 不一致时自动建空集群（否决）**：会静默覆盖用户以为还保住的
  数据；必须先报 `RetainedDataUnavailable`，只有用户显式写
  `etcd.crochee.io/accept-empty-cluster=true` 才允许建空集群。
- **删除 `EtcdCluster` 后保留 claim（否决）**：删集群是彻底清理；保留 claim 归 `EtcdCluster`
  所有，由 Kubernetes GC 随集群回收。

## Consequences

- 用户可以把 `spec.replicas` 设为 0 停掉集群而保留数据：成员与 Pod 全部消失，最后一个受管
  成员的 `data` claim 仍在，归 `EtcdCluster` 所有并带保留标记，`status.retainedDataClaim` 与
  reason `ScaledToZero` 指明数据在哪。
- 扩容回 1 时原成员名在保留 claim 上恢复，etcd 从 WAL 原样重启，cluster ID 与数据都在；恢复
  后其余 ordinal 照常 learner 先行补齐到 3/5/7。
- 保留数据不可用（claim 不存在/删除中，或恢复后的 cluster ID 与锁存值不符）时，扩容被拒绝并
  报 `RetainedDataUnavailable`，没有成员或 Pod 被创建；用户需修复数据或显式接受空集群（注解
  `etcd.crochee.io/accept-empty-cluster=true`），接受后原数据被丢弃、新集群以新 cluster ID
  形成。
- 数据丢失替换规则保持不变：除保留数据恢复外，空数据目录仍绝不以旧身份启动。手工成员在
  `replicas: 0` 时不被删除，也不触发保留；3→1 等普通缩容不保留数据。
- 环境限制：算子读不到卷内数据目录，起 Pod 之前只能靠 claim 是否存在判断，数据是否还在要等
  成员起来后用实时 cluster ID 与锁存值比对；envtest 没有垃圾回收器，只能断言 ownerRef，级联
  回收由 kind e2e 证明。
- 覆盖：envtest + 脚本化 etcd 协议覆盖缩容到 0 的所有权/标记/状态、成员控制器跳过保留 claim、
  0→1 恢复原成员名与不调 `MemberAddAsLearner`、0→3 learner 先行、claim 缺失与 cluster ID
  不一致的拒绝、接受空集群、手工成员与普通缩容不保留；schema 测试覆盖 `replicas: 0` 被接受、
  2/4/6 被拒；纯函数单测覆盖目标为 0 的 victim/quorum 判定与 claim 改挂幂等；kind e2e 用真实
  etcd 证明 3→0→1 后 cluster ID 不变、缩容前写入的 key 仍可读、claim 在成员删除后存活，以及
  删除保留 claim 后的拒绝与接受空集群后重新形成。
