# 成员移除只有一个家（Member removal）

Status: ready-for-agent

## Problem Statement

维护者在读、改或测试「把一个成员移出集群」时，要在 8 个调用点之间来回对照：终止中的成员、
替换、缩容、ghost、缩容到 0 的停止、接受空集群、删除 `EtcdCluster`，以及 roll 的重启前
leader 移动。它们各自复制了同一段顺序（**Quorum precheck** → best-effort `MoveLeader` →
协议 `MemberRemove` → 打 `removed-from-etcd` 标记 → 前景删除 `EtcdMember`），而
「成员离开 etcd 之前不删数据」这条规则只靠每个调用点的调用顺序维持。

这种没有单一归属的现状已经产生分叉：

- roll 在 quorum 预检之前就移动 leader，被拒绝的重启也会先把 leader 移走。
- 各调用点对当轮成员视图的更新方式不同（按名字、按 member ID、按名字或 member ID）；替换与
  缩容只删 `status` 里的条目，不删当轮观测到的 etcd 成员列表，同一轮写出的 PDB 仍把已移除
  成员算作应答 voter。
- 不走协议 `MemberRemove` 的路径（缩容到 0 的停止、接受空集群、删除集群）各自复制了「打标记
  + 前景删除」。

## Solution

新增一个 **Member removal** 模块，用两个操作拥有成员移出：remove（有 etcd 成员条目时做
**Quorum precheck**、best-effort `MoveLeader`、协议 `MemberRemove`，再打标记、前景删除）与
stop（永不调用 etcd，只打标记、前景删除）。目标是一个值：可选的 `EtcdMember` 加上可选的
etcd 成员条目；条目为空表示 etcd 未列出，跳过协议；CR 已在删除中时不再前景删除。

模块同时拥有把目标从两个当轮视图（etcd 成员列表与 `status.members`）中移除。每个调用方只命名
原因（终止、替换、缩容、ghost、缩容到 0、接受空集群、删除集群），不再自己排步骤、写视图或
复制拒绝文本；拒绝的类型化结果返回 voter 数与应答数，stage 文本、事件和成员状态（`Replacing`、
`QuorumAtRisk`、`Terminating`）仍归调用方。

roll 不并入模块，只把 leader 移动移到 quorum 预检之后，让被拒绝的重启零副作用。术语表新增
**Member removal**。

## User Stories

1. 作为维护者，我想让成员移出的完整顺序只在一个模块里实现，以便改变顺序时只需改一处。
2. 作为维护者，我想让「成员离开 etcd 之前不删数据」由模块强制，以便任何调用点都不能漏掉步骤。
3. 作为维护者，我想让 quorum 预检被拒绝时不产生任何副作用（不 `MoveLeader`、不 `Remove`、不改标记、不删对象、不改视图），以便重试是安全的。
4. 作为运维，我想让被 quorum 预检拒绝的重启不移动 leader，以便集群仍由原来的 leader 服务。
5. 作为运维，我想让缩容与替换在同一轮就从两张成员视图里去掉被移除成员，以便同一轮写出的 PDB 不把已移除成员算作应答 voter。
6. 作为维护者，我想让 ghost（etcd 列出但没有 `EtcdMember` 的成员）与普通成员走同一条移除路径，以便不存在第二套移除逻辑。
7. 作为维护者，我想让不走协议 `MemberRemove` 的停止路径（缩容到 0、接受空集群、删除集群）共享同一个「打标记 + 前景删除」操作，以便它们不会各自漂移。
8. 作为维护者，我想让缩容到 0 保留 data claim 的逻辑留在 **Retained data claim** 领域内，以便 **Member removal** 模块不感知保留数据，且 ADR 0014 的一轮一动作保持不变。
9. 作为维护者，我想让每个调用方保留自己的原因、事件和成员状态写法，以便拒绝消息与条件保持现状。
10. 作为维护者，我想让终止中成员在 etcd 不可达且旧状态仍列有该成员时继续等待、不标记移出，以便现有的 quorum-at-risk 行为不变。
11. 作为维护者，我想能在不启动 envtest 的情况下直接测试移除模块的顺序、拒绝与视图更新，以便单元测试快而稳定。
12. 作为维护者，我想让现有的 envtest 行为测试原样通过，以便重构不改变已承诺的行为。
13. 作为维护者，我想让术语表收录 **Member removal**，以便 spec、代码与文档使用同一个词。
14. 作为维护者，我想让 roll 的排序有回归断言覆盖，以便 leader 移动先于预检的问题不再出现。

## Implementation Decisions

- 新增 **Member removal** 模块，与 etcd 控制器同包，独立类型；依赖从外部传入（dial、identity、
  etcd endpoints、client、recorder、时钟、成员视图值），不在内部创建依赖。
- 每次操作接收一个目标：可选 `EtcdMember`、可选 etcd 成员条目、名字/member ID。
- 两个操作：remove 与 stop。
  - remove：条目存在时做 quorum 预检 → best-effort `MoveLeader` → 协议 `MemberRemove`；条目为空
    跳过协议；随后打 `etcd.crochee.io/removed-from-etcd=true`；仅当 `EtcdMember` 没有
    `DeletionTimestamp` 时前景删除。
  - stop：永不调用 etcd；打同一标记，按同一规则前景删除。
- 结果类型化：已移除/已停止、被拒绝（携带 voter 数与应答数）、错误。stage 文案、事件、成员状态
  （`Phase: Replacing`、`QuorumAtRisk`、`Terminating`）留在调用方；`reconcileTerminating` 的
  「etcd 不可达且旧状态仍列有该成员 → 等待」策略留在该调用方。
- 模块拥有两个当轮视图的移除：etcd 成员列表按 member ID 删；`status.members` 按名字或 member ID
  删。视图通过一个小值交给模块，测试可直接构造。由此替换与缩容也会在同一轮从 etcd 成员列表删掉
  被移除成员，同一轮 PDB 的应答 voter 数不再含已移除成员。
- 七个调用方迁移到模块：终止中成员（remove，不前景删除因为已在删除）、替换（remove，先写
  `Replacing` 阶段与条件）、缩容（remove，victim 仍由 **Scale-down victim** 规则选）、ghost
  （remove，仅条目无 CR）、缩容到 0 的停止（stop，claim 改挂仍在 retained data 一侧）、接受
  空集群（stop，丢 claim 与清 status 留在调用方）、删除 `EtcdCluster`（stop，删 Secret 与
  cluster finalizer 留在调用方）。
- roll 不并入模块；把 `MoveLeader` 移到 quorum 预检之后，被拒绝的重启不移动 leader、不 patch 模板。
- 术语表新增 **Member removal**（已完成）；不新增 ADR（ADR 0009 的双 controller 与 annotation
  协调、ADR 0014 的缩容到 0 例外保持不变）。

## Testing Decisions

- 好测试只断言外部行为：模块的结果、fake etcd 协议看到的调用顺序与次数、集群对象与两张视图的最终
  状态；不断言内部 helper 或实现细节。
- **主接缝**：**Member removal** 模块的接口，用现有脚本化假协议（经传入的 dial 注入）与
  controller-runtime fake client 直接驱动 remove / stop：
  - 拒绝时零副作用（无 `MoveLeader`、无 `Remove`、无标记、无删除，视图不变）；
  - 正常移除顺序（`MoveLeader` 在 `MemberRemove` 之前、随后标记、随后删除；已在删除中的 CR 不再
    调用删除）；
  - 条目为空跳过协议；ghost 无 CR 且两张视图都移除；stop 不调 etcd；
  - 视图按 ID / 名字-或-ID 移除。
- **保留的接缝**：现有 envtest `harness` reconcile 行为测试原样通过（终止/拒绝、缩容、替换、
  CORRUPT 告警、缩容到 0、接受空集群、删除集群、手工成员）；新增一条断言：被拒绝的 roll 重启在
  协议调用记录中没有 `MoveLeader`。
- 不重复钉住各调用方的 stage 文本与条件（roll 排序回归除外）。
- Prior art：现有 `fakeProtocol` 脚本化协议；`client/fake` 是 controller-runtime 标准，按本仓库
  AGENTS 测试策略（unit + fake client 管分支）首次用于 etcd 包。

## Out of Scope

- 其余 7 个架构候选（pass 决策/效果接缝、cluster↔member 契约、operator→snapshot-agent 契约、
  snapshot 生命周期、version gate、Pod hash、cache scope 与 `SetupWithManager`）。
- 不改 API、CRD、状态字段、annotation 名、事件名或拒绝文案。
- 不改缩容到 0 保留 claim、接受空集群、删除集群的 claim/Secret/finalizer 逻辑与语义。
- 不把 roll 并入 **Member removal** 模块（只修排序）。
- 不新增 ADR。

## Further Notes

- 已核对事实：替换与缩容当前只删 `status.members`、不删当轮 etcd 成员列表，所以同一轮的 PDB
  会把已移除成员算作应答 voter；模块统一两张视图会修正这一不一致。
- 术语表条目位于 `GLOSSARY.md` 的 **Member removal**。
