# 缩容到 0 保留最后一个成员的数据 claim

Status: ready-for-agent

## Problem Statement

运维想把一个 etcd 集群停掉但**留着数据**，现在做不到：

- `spec.replicas` 必须是 1/3/5/7（CEL 要求奇数、`Minimum=1`），0 被 API server 拒绝。
- 想「停掉」只能删 `EtcdCluster`，而删除会级联成员，成员的 claim 随 ownerRef 一起被回收。
- 运行中的成员一旦被误删（Pod、EtcdMember、claim 任一），数据就没了：仓库的既定规则是
  「空数据目录绝不以旧身份启动，数据丢失即替换」，所以没有「从留下的那份数据重建」这条路。

用户要的是：集群对象还在、成员数为 0 时，**缩容最后那个 leader 的 data claim 留着**，
后续不管 Pod 或成员被误删成什么样，数据都在，并且可以直接基于这份 PVC 重建集群。

## Solution

- `spec.replicas: 0` 成为合法值：没有成员、etcd 不运行、数据保留。
- 缩容到 0 的最后一步，先把那个成员的 **data claim** 的 ownerRef 改挂到 `EtcdCluster`
  并打上保留标记，再停掉这个成员；`EtcdMember` 删除时**不删**这份 PVC。
- 集群 `status` 记下保留的 claim；0 成员时集群报一个专门的 reason。
- 再扩容时，先按**原成员名**重建这个成员并让它在保留的数据上起 Pod，etcd 从 WAL 原样恢复
  （旧 cluster ID、旧数据）；其余 ordinal 走现有的 learner 先行逻辑。
- 保留的 claim 不在、或恢复起来的 cluster ID 与锁存的不一致（说明数据没保住）：
  拒绝扩容并报条件，用户显式确认后才允许建空集群。
- 集群删除时保留的 claim 随 `EtcdCluster` 一起回收。

## User Stories

1. 作为运维，我想把 `spec.replicas` 改成 0，让集群停掉但对象还在，以便我不必为了停机而删集群。
2. 作为运维，我想让缩容到最后剩下的那个成员（当时的 leader）的 data claim 留着，以便集群停下后数据仍然在。
3. 作为运维，我想让这份 claim 归 `EtcdCluster` 所有，以便成员被删光也不会被 GC 带走。
4. 作为运维，我不想让这份 claim 被成员清理流程删掉，以便误删成员不等于丢数据。
5. 作为运维，我想在 `status` 里看到保留的是哪份 claim，以便我知道数据在哪、扩容时会用哪一份。
6. 作为运维，我想在 0 成员时从集群状态看到一个明确的 reason，以便我知道「这是有意停机」而不是「集群坏了」。
7. 作为运维，我想在扩容时让原来的那个成员在保留的数据上起来，以便集群带着原来的数据和 cluster ID 回来。
8. 作为运维，我想让恢复后的集群照常扩容到 3/5/7，以便我一次就能把集群拉回原来的规模。
9. 作为运维，保留的 claim 不见了时我不要看到算子悄悄建一个空集群，以便我不会在不知情的情况下丢数据。
10. 作为运维，数据没保住（恢复起来的 cluster ID 与锁存的不同）时我要看到条件，以便我决定是否接受一个空集群。
11. 作为运维，我确认接受空集群后只要打一个注解就能继续，以便我不会被永久卡住。
12. 作为运维，etcd 不应答或最后那个成员不是健康的 voter 时，算子不要停掉它，以便我不会留下一个不完整的数据集。
13. 作为运维，我手工创建的 `EtcdMember` 不应该被缩容到 0 删掉，也不应该因为它而触发保留，以便手工成员语义不变。
14. 作为运维，删除 `EtcdCluster` 时保留的 claim 应该跟着回收，以便我删集群就是彻底清理。
15. 作为平台开发者，我想让保留这件事是幂等的、一步一个动作，以便任何一步崩溃后重跑都不会丢数据。
16. 作为平台开发者，我想让恢复后的成员重新拥有自己的 claim，以便集群活过来之后回到正常的所有权规则。

## Implementation Decisions

**API**

- `spec.replicas` 允许 0：CEL 由「必须奇数」放宽为「0 或奇数」，下界由 1 改为 0；
  2/4/6 仍然被拒。默认值与上限不变。
- `EtcdCluster.status` 增加一个字段记录保留的 data claim 名（`data-<member>`）；
  成员名由 claim 名去掉 `data-` 前缀得到（模板名恒为 `data`，由既有 CEL 保证）。
  不新增 condition 类型，不改 printer columns。
- 新增一个保留标记（`etcd.crochee.io` 域，值 `true`），打在保留的 claim 上。
- 新增一个集群级 reason，表达「0 成员、数据保留」；新增一个 reason 表达「保留的数据不可用」。
- 新增一个 `EtcdCluster` 注解，作为「接受空集群」的显式确认。

**缩容到最后一步**

- 触发条件：缩容的目标是 0，且这次移除的是最后一个 operator 管理的成员。
- 顺序（一步一个动作，崩溃安全）：
  1. 把该成员的 **data claim** 的 ownerRef 从 `EtcdMember` 改挂到 `EtcdCluster`，打保留标记；
     保留 claim 的其余标签不变。本轮到此为止。
  2. 下一轮停掉这个成员：**不调用协议 `MemberRemove`**（etcd 会拒，见 Further Notes），
     标记成员已移除并前景删除 `EtcdMember`。
  3. 成员控制器删除它的 Pod 和**其余** claim（带保留标记的 claim 跳过），释放 finalizer。
- quorum 预检：目标为 0 且被移除者是最后一个受管 voter 时，不再用「移除后仍有多数应答」拒绝；
  但**必须**满足：实时 etcd 有应答，且被保留的成员是健康 voter（它承载全部数据）。
  不满足则拒绝并报条件，不动数据。
- 保留只发生在「缩容到 0 移除最后一个受管成员」这一刻；3→1 这类缩容不保留。
- 手工成员不参与：它们从不被缩容删除；`replicas: 0` 时它们照旧留在 etcd 里，状态如实反映。

**从 0 扩容**

- 没有成员且 `replicas > 0` 时，不再无条件建 ordinal 0 的 seed：
  - `status` 记录了保留 claim → 按**原成员名**重建该成员；它不是 seed bootstrap
    （cluster ID 已锁存），**不**对它做 `MemberAddAsLearner`（etcd 里它本来就在）。
  - 成员控制器允许这个成员在已有 data claim 上起 Pod：data claim 存在即直接用，
    其余模板的 claim 照常补建。Pod 起来后 etcd 从 WAL 恢复，`--initial-cluster*` 被忽略。
  - 它应答之后，其余 ordinal 走现有的 learner 先行扩容。
  - 恢复成功（成员重新成为健康 voter）后，data claim 的 ownerRef 改回该成员、保留标记清除，
    回到正常所有权规则。
- 数据不可用的两种情形，都拒绝继续并报条件：
  - 保留的 claim 不存在或正在删除；
  - 成员起来后，实时 cluster ID 与 `status.clusterID` 不一致（数据目录是空的或不是原来那份）。
  拒绝时不删任何东西。用户在 `EtcdCluster` 上打确认注解后，才允许按 seed bootstrap 建空集群
  （此时 `status.clusterID` 需按新集群重新锁存）。
- 版本闸门照旧：恢复与扩容都受现有的 `UpgradeBlocked` 约束。

**删除集群**

- 保留的 claim 归 `EtcdCluster` 所有，随集群删除被 GC；不做额外的清理逻辑。

## Testing Decisions

- **envtest + 脚本化 etcd 协议**（`internal/etcd` 现有 harness，与 `controller_test.go` 同款，
  最高缝）：3→0 后只剩最后那个成员的 data claim、owner 是 `EtcdCluster`、带保留标记，
  其余 claim 与全部成员消失，`status` 字段与 reason 正确；0→1 重建的是**原成员名**、
  data claim 未被新建、恢复成员没有被 `MemberAddAsLearner`；0→3 在它应答后按 learner 先行补齐；
  保留 claim 缺失 → 拒绝 + 条件；实时 cluster ID 不一致 → 拒绝 + 条件；打了确认注解 → 继续；
  etcd 不应答或幸存者不健康 → 拒绝；手工成员在 `replicas: 0` 时不被删、不触发保留；
  成员清理跳过带保留标记的 claim。
- **CRD schema 测试**（`schema_test.go`）：`replicas: 0` 被接受；2/4/6 仍被拒；其余规则不变。
- **纯函数单测**（`lifecycle_test.go` 同款）：目标为 0 时的 victim 与 quorum 判定、
  claim 改挂与标记的幂等性。
- **kind e2e**（`test/e2e`）：真实 etcd 3→0→1，cluster ID 不变、缩容前写入的 key 仍可读、
  claim 在成员删除后存活。这是「基于保留 PVC 重建」唯一的真实证据。
- envtest **没有** garbage collector：级联回收只能断言 ownerRef，真删由 e2e 证明。
- 测试只断言外部行为（对象、状态、协议调用序列），不断言实现细节。

## Out of Scope

- 保留 `data` 以外的 claim（其余模板的 claim 照旧删除）。
- 从保留的 PVC 做 `etcdutl snapshot restore` 式的重建；恢复只有「原样起 WAL」这一条路。
- 集群删除后保留数据（保留 claim 随集群 GC）。
- 在起 Pod 之前判断数据目录是否为空（算子读不到卷）；只能靠 claim 是否存在 + 起来后的 cluster ID 比对。
- 手工成员的数据保留。
- 把数据恢复到另一个名字的 `EtcdCluster`、跨命名空间迁移。
- `replicas` 出现 0 与奇数以外的值。

## Further Notes

- **为什么最后一个成员不能走协议 Remove**：etcd 自己拒绝。
  `IsReadyToRemoveVotingMember` 在只剩被删成员时 `nmembers=0 → nquorum=1, nstarted=0` 返回 false
  （`server/etcdserver/api/membership/cluster.go`），`mayRemoveMember` 随后还会因
  `active-1 < 1+((len(m)-1)/2)` 报 `ErrUnhealthy`（`server/etcdserver/server.go`）。
  算子自己的 `removalKeepsQuorum` 也写明「最后一个 voter 不能走」。
  跳过它没有副作用：前面那些成员都已 `MemberRemove`，它 WAL 里的成员表只剩自己。
- **为什么原样起 Pod 就能恢复**：WAL 存在时 etcd 走 `bootstrapClusterWithWAL`，
  只用 WAL 里的 nodeID/clusterID，`--initial-cluster`、`--initial-cluster-state`、token 全部被忽略
  （`server/etcdserver/bootstrap.go`）。前提是成员名与 peer URL 与原来一致——按原成员名重建即满足。
- 这条改动了仓库既有不变量「成员先出 etcd 再删 PVC」，需要一条 ADR；
  `GLOSSARY.md` 需补「保留数据 claim」「缩容到 0」两个词。
