# 协调协议瘦身：一个 restart token，ready 记忆进 status

Status: resolved

## Problem Statement

`EtcdCluster` 与 `EtcdMember` 两个 controller 之间的协调面太宽，读代码的人要先解开六个 annotation 才能
判断「这个 Pod 会不会被重启」：

- 成员上三个跨 controller 信号：`restart-hash`（授权重启到某个 hash）、`restart-token`（要求重建 Pod）、
  `removed-from-etcd`；成员上还有一个只给 cluster controller 自己看的记忆 `ready-template-hash`。
- Pod 上两个回执：`restart-token`（Pod 启动时的 token）与 `pod-template-hash`（Pod 由什么构成）。
- 两个摘要：覆盖生效模板 + 证书 Secret + 信任包的 **Pod hash**，和只覆盖生效模板的 **template hash**；
  计算入口有五个，cluster pass 对同一个成员一轮里最多算四遍。

结果是：同一个「删掉这个 Pod」的决策被拆成两条互不相干的通道（hash 授权一条、token 一条），member
controller 里两条分支各自判断；`ready-template-hash` 是 cluster controller 自己的记忆，却写成成员
annotation，每次记录都额外打一次 metadata patch 并唤醒 member controller。逻辑没错，但不够精炼，
也让人怀疑「到底几个 annotation 才够」。

## Solution

- 成员与 Pod 各只留一个协调 token：`etcd.crochee.io/restart`。member controller 只有一条规则——
  **Pod 上的 token ≠ 成员上的 token 就删 Pod**，下次 pass 按成员 spec 重建。roll 与 recreate 走同
  一条通道。
- cluster controller 仍是唯一的 token 写者，且仍是一次一个成员：roll / 证书轮换把 token 写成**期望
  Pod hash**（quorum 预检之后）；recreate 阶梯把 token 写成 `recreate-<n>`，n 超过成员 token 与**运行中
  Pod 上**已携带的任何编号（token 不复用，预算不被白吃）。
- `ready-template-hash` 从成员 annotation 变成 `EtcdMember.status.readyTemplateHash`，语义不变，
  随成员每轮那一次 status 写入落盘。
- 摘要计算收敛成一个纯函数，同时给出 Pod hash 与 template hash，调用方各取所需；不加缓存。
- 集群 pass 里 retained-data 拒绝（claim 不可用 / cluster ID 不符）的两处重复合并成一个 helper。
- 文档与代码对齐：动作顺序以代码为准（scale down 在 scale up 之前），术语表与 ADR 改成新协议。

annotation 常量从 9 个降到 6 个：`rotate-ca`、`accept-empty-cluster`、`prune`（用户触发）、
`removed-from-etcd`、`restart`（成员与 Pod 共用）、`pod-template-hash`（Pod）。

## User Stories

1. 作为读代码的人，我想只记住一条规则（Pod 的 token 与成员的 token 不同就删 Pod），以便我一眼判断
   任意时刻一个成员 Pod 会不会被重启。
2. 作为读代码的人，我想在成员上只看到一个协调 annotation，以便我不必区分「授权重启」和「要求重建」
   两条通道。
3. 作为运维，我想滚动与证书轮换仍然一次只重启一个成员，以便重启期间 quorum 不掉。
4. 作为运维，我想 recreate 阶梯的每一级都真的重建一次 Pod，以便未应答的成员不会因为 token 复用而
   提前一级被替换。
5. 作为运维，我想一个从未在当前模板上应答过的成员仍然不进 recreate 阶梯、不被替换、数据 claim 不动，
   以便模板写错时不会丢数据。
6. 作为读代码的人，我想在 `EtcdMember.status` 里看到成员最近一次应答时用的 template hash，以便
   控制器自己的记忆和它对外报告的状态放在一起。
7. 作为读代码的人，我想摘要只有一个计算入口，以便我不需要判断五个函数里哪个才是权威。
8. 作为读代码的人，我想集群 pass 里同一个拒绝只写一遍，以便 retained-data 的两条拒绝路径不会各自
   漂移。
9. 作为读文档的人，我想 `AGENTS.md` 描述的动作顺序与代码一致，以便我照文档读代码不会被带偏。
10. 作为读 ADR 的人，我想看到一条 ADR 说明为什么协调面从三个 annotation 收敛成一个 token、ready 记忆
    为什么放 status，以便后来者不会把它再拆回去。

## Implementation Decisions

- **单 token 协议**：成员 annotation `etcd.crochee.io/restart` 与 Pod 上同名 annotation 是同一个键。
  member controller 启动 Pod 时把成员当时的 token 盖到 Pod 上；之后每轮只比较两者，不同就删 Pod
  （立即删，`GracePeriodSeconds(0)`），不区分「重建」与「重启」。删除成员 `restart-hash`、成员
  `restart-token`、Pod `restart-token` 三个常量，以及「Pod 过期但未授权就等」的分支——未授权的成员
  token 不会动，Pod 的 token 自然与它相等，等待语义由 token 相等表达。
- **cluster 侧 token 合成**（唯一写者，幂等：token 相同不 patch）：
  - roll、never-ready 交接、证书轮换：token = 该成员 spec 模板的**期望 Pod hash**（生效模板 + 证书
    Secret + 信任包）。仍然一次一个成员、quorum 预检与 leader 迁移之后才写。
  - recreate 阶梯：token = `recreate-<n>`，n 取「预算已用数」「成员当前 token 的编号 + 1」「运行中
    Pod 上 token 的编号 + 1」三者最大。成员 token 或 Pod token 不是 `recreate-<n>` 形态时编号按 0 计。
    这保住了既有规则：任何运行中 Pod 已携带的 token 都不复用。
- **ready 记忆进 status**：新增可选字段 `EtcdMember.status.readyTemplateHash`（无默认值、无 CEL）。
  判读不变：值与成员 spec 模板当前的 template hash 不同（含空）即 never-ready。记录时机不变（etcd
  可达、成员被列出且应答、其 Pod 存在未终止且确由当前模板与证书构成），但写入并入成员每轮一次的
  status 写，不再单独 patch metadata。删除成员 `ready-template-hash` annotation 常量。
- **摘要入口收敛**：一个纯函数从生效模板 + 证书 Secret + 信任包同时返回 Pod hash 与 template
  hash；一个带 I/O 的入口读 Secret 与信任包后调它；cluster pass 只留一个按成员取这个状态的访问
  函数，调用方各取所需。never-ready 的判读不能依赖证书已签发，所以不带 Secret 的纯 template
  hash 入口保留为唯一的无 I/O 入口。删除其余只算其一的包装入口（包装的包装）。不引入任何缓存
  （术语表把 hash cache 列为 _Avoid_；重复 render 的成本远小于缓存带来的失效风险）。
- **pass 链**：retained-data 的两条拒绝（refresh 前 claim 不可用、refresh 后 cluster ID 不符）合成一个
  helper，两处调用；动作顺序不动。
- **不动的东西**：Pod 的 `pod-template-hash`（过期检测）、`removed-from-etcd` 与成员清理路径、成员
  finalizer、`status.recreateCount` 语义、三个用户触发 annotation、两个摘要各自的覆盖范围（证书轮换
  不能被当成模板变更）。
- **升级**：新代码不再读写旧的三个 annotation 键；旧键留在对象上无害，不做清理。升级后成员的 token
  与其 Pod 的 token 同为空，相等，不会误删 Pod；升级瞬间未应答的成员因 status 无记忆会被判为
  never-ready（不进阶梯、不被替换），一旦它应答一次即恢复记录——保守方向，不丢数据。
- **文档**：新增一条 ADR 记录单 token 与 ready 记忆进 status（问题、选项、后果），并在 ADR 0009 的
  协调段指向它；术语表 **Member Pod state** 与 **Never-ready member** 改成新协议；`AGENTS.md` 的动作
  顺序改为与代码一致（scale down 在 scale up 之前），并把协调 annotation 的清单改成新的。

## Testing Decisions

- 好测试只断言外部可见行为：Pod 是否被删、成员是否被替换、claim 是否还在、status 写了几次；不断言
  内部函数调用顺序。
- **envtest 套件（现有，一个 control plane，不新增缝）**：
  - roll 一次一个：授权一个成员后只有它的 Pod 被重启，其余成员 Pod 不动；证书轮换（Secret 变化、
    模板不变）同样一次一个，且不改变 template hash。
  - recreate 阶梯：连续两次重建请求各删一次 Pod（预算不被白吃）；达到上限仍替换成员。
  - never-ready：成员在当前模板上从未应答时不进阶梯、不被替换、claim 不动；`status.readyTemplateHash`
    记下后恢复阶梯资格。
  - 收敛后的 pass 仍然零写（现有 zero-write 断言必须继续通过）。
- **纯函数单测（现有风格）**：token 合成（roll 写 hash；recreate 编号超过成员与 Pod 上的编号；相同
  token 不变）；摘要函数（模板变 → 两个 hash 都变；证书或信任包变 → 只有 Pod hash 变）。
- 每个票据先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、
  `dryer .` 全绿才算完成。

## Out of Scope

- 让 cluster controller 直接删 Pod、claim、证书并释放成员 finalizer（即把 `removed-from-etcd` 也去掉）
  ——本次不动成员清理路径。
- 合并两个摘要为一个：覆盖范围不同，合并会把证书轮换误判成模板变更。
- 摘要缓存、per-pass memo。
- 调整 pass 的动作优先级顺序（只改文档使其与代码一致）。
- 清理升级后残留的旧 annotation 键。

## Further Notes

- 既有规则「recreate token 的编号只增不减」来自 `.scratch/paused-pass-and-recreate-token`；单 token
  之后这条规则要同时看成员 token 与运行中 Pod 上的 token，因为成员 token 可能被 roll 写成 hash。
- 三个跨 controller annotation 收敛成一个之后，`removed-from-etcd` 是唯一剩下的「授权删除数据」信号，
  语义与本次改动正交。
