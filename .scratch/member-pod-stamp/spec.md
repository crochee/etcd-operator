# 成员 Pod 的状态收口：MemberPod 一次盖上 Pod stamp，一个 Stale Pod 判定，一个 seed 判定

Status: ready-for-agent

## Problem Statement

成员 Pod 的期望状态已经收成一个模块，但用它的地方各自补台：

- `MemberPod` 不盖 **Pod stamp** 的两个注解（**Restart token** 与 `etcd.crochee.io/pod-template-hash`），
  每个调用方都要记得自己补盖，member controller 里有一个单独的 `stampPodToken` 步骤。
- 「Pod 是否该重建」在 6 处各自的 nil / 正在终止 / 比 hash 判断里，每一处都要重新记得这几种情况
  的先后。
- 有两个 seed 判定：一个按名字后缀 `-0`（已在上一轮修成按名判定），另一个 `isSeedBootstrap` 对真
  etcd 是死代码——它的两处调用都在「没有列出任何成员就返回」之后，永远到不了。
- `TestPodTemplateHashAnnotation` 是同义反复（按实现重算一遍期望值），`TestMemberTokenTransition` 测
  的是调用义务而不是最终留下的 Pod。

## Solution

- `MemberPod` 一次写下 Pod stamp：成员当时的 **Restart token** 与 **Member Pod state** 的 Pod hash；
  调用方不再补盖，单独的盖章步骤删除。
- 一个判定：Pod 是否是 **Stale Pod**（不存在、正在终止、或 hash 不等于当前 **Member Pod state**）；
  6 处判断改调它。
- 一个 seed 判定：**Bootstrap seed** 就是名字恰为 `<cluster>-0` 的成员（上一轮已落地）；删除死的
  `isSeedBootstrap`，其余调用按名判断。
- 「该成员最近一次应答在哪份模板上」收成 `answeredOn` 一个判定（读 `status.readyTemplateHash`），
  从 status 判定的测试改到它的缝。

## User Stories

1. 作为读代码的人，我想新 Pod 生来就是完整的 **Pod stamp**，以便不必在每个调用方确认注解有没有补上。
2. 作为读代码的人，我想 **Stale Pod** 只有一处定义，以便我不用在六处判断里找哪处记得终止态。
3. 作为读代码的人，我想 seed 只有一个判定（名字），以便成形期的成员由名字一眼认出。
4. 作为读代码的人，我想死代码被删掉，以便读 `isSeedBootstrap` 的人不必先证明它到不了。
5. 作为维护者，我想测试断言最终留下的 Pod 与返回的结论，而不是按实现重算一遍期望值，以便测试不
   会因为内部重构而失效，也不会在坏的时候通过。
6. 作为运维，我想这次改写不改变任何 Pod 何时被重建的结论，以便升级不触发多余的重启。

## Implementation Decisions

- **Pod stamp 属于 `MemberPod`**：构建 Pod 时同时写 **Restart token** 和 `pod-template-hash`；删除
  `stampPodToken` 与各调用方的补盖。
- **一个 Stale Pod 判定**：一个方法回答「这个 Pod 是否不是当前成员 Pod 状态」（nil、正在终止、hash
  不等皆为是），6 处调用改用它；不改过期 Pod 只有 cluster pass 判定、经 **Restart token** 重建的
  规则（ADR 0015 不重开）。
- **一个 seed 判定**：按名（已落地）；删除死的 `isSeedBootstrap` 及其测试。
- **`answeredOn`**：读 `EtcdMember.status.readyTemplateHash` 判当前模板是否应答过（**Never-ready
  member**），调用方与测试统一用它。
- **测试改动**：删 `TestPodTemplateHashAnnotation`（同义反复）；`TestMemberTokenTransition` 并入
  `MemberPod` 的测试（断言留下的 Pod 的 **Pod stamp**）；status 判定测试改到 `answeredOn`。
- **不动的东西**：不把 token 变成不透明值（会重开 ADR 0015）；不新增加密/编码；不搬文件；不新增
  类型；热路径不新增读与分配。

## Testing Decisions

- 好测试断言留下的 Pod 与返回的结论，不断言哪些内部函数被调用。
- **Member Pod state 缝（现有函数）**：`desiredMemberPodState`、**Stale Pod** 判定、`answeredOn`、
  **Bootstrap seed**、`MemberPod` 的单测（纯输入）；读策略用一个成员带 Pod 时读出零 Secret、零信任包
  的测试覆盖。
- **member controller 的 envtest 缝（现有 harness）**：证书续期只重启对应成员的 Pod 的测试改为在
  动作前读结论；seed 与快照 Pod 测试不变。
- 每个票据先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、
  `crapper .`、`dryer .` 全绿才算完成。

## Out of Scope

- 不透明 token 值、新的状态类型、文件搬迁。
- 改 `EtcdMember.status.readyTemplateHash` 的语义与写入时机。
- 改 roll、recreate 阶梯、never-ready 规则。

## Further Notes

- 上一轮落地了按名判 seed（`memberIsSeed` 比对 `<cluster>-0`，实测 `-0` 结尾手工成员曾另起 etcd
  集群）；本 spec 只剩删死代码与测试改缝。
- 实测：「有运行中 Pod 却不在 etcd 列表里」的成员只有四种能到达的情形（成形中的 seed、保留数据恢复、
  移除进行中、带外 `member remove`），都会收敛，roll 不看它们不造成问题。
