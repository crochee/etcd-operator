# 一轮 pass 的顺序只有一个主人：Step 返回 Stage，Membership 管三个视角，Member Phase 一处写

Status: ready-for-agent

## Problem Statement

读一轮 `EtcdCluster` pass 的人要先在三个驱动（主 pass、缩容到 0 的分支、成员被删除的分支）里逐行对照
18 个 `(bool, stage, error)` 方法才能还原 **Protocol order**：

- 「继续下一步」这个返回值带着一个 `error`，三个驱动都只看 `done`、不看 `err`——有 3 处一个 error
  被丢掉，本轮落进 Ready。
- 70 个裸 `stage{}` 字面量散在 18 个方法里；`Stage` 的 phase、reason、message 和重排队时长被写成字符串
  与时长，写 status 的代码再从 reason 字符串反推「这是个拒绝」「这是个失败」「这是 Ready」。
- **Membership** 的移除只改两个视角、不改第三个，还在原地改调用方手里的切片；`status.endpoints` 只在
  动作之前算一次，新建成员早一轮出现在 status 里、被移除成员晚一轮消失。
- 一个成员的 **Member Phase** 有 7 个写者、3 种条件形状，每处各自 patch；被移除的成员在移除它的那一轮
  还被写一次 `Provisioning / MembershipPending / "etcd does not list … yet"`。
- 步骤无法单独测试：行为藏在「按顺序调用 + 调完读 status」里，测一个步骤要起 envtest 和整个
  reconciler。

## Solution

- **Protocol order** 只在一张有序表里出现一次；每个 **Step** 的接口是 `(Stage, error)`：零值
  `Stage` 是「放行，交给下一步」，`error` 总是结束本轮（永远不和 `Stage` 并存）。三个驱动按同一
  规则处理返回值，error 不再被丢。
- `Stage` 带一个种类（进行中 / 拒绝 / 失败 / Ready / 缩容到 0），写 status 的代码读种类，不再从
  reason 字符串反推。
- **Membership** 以 listed view 为唯一输入，status view 是它的投影；每次变动后三个视角一致，移除
  写时复制，调用方手里的切片不再被原地改。`status.endpoints` 来自 `EtcdMember` 视图，随视角同一轮
  变化。
- **Member Phase** 的写入收成一个模块：每个意图一个方法，一轮 pass 对每个对象至多一次 patch。
  被移除的成员在移除它的那一轮不再被写 status。
- 步骤可以在一个只装了已收敛集群对象图 + 假协议客户端通过的 **pass** 上单独驱动，不需要 envtest。

## User Stories

1. 作为读代码的人，我想在一处看到完整的 **Protocol order**，以便我不必对照三个驱动和 18 个方法
   还原顺序。
2. 作为读代码的人，我想一个 **Step** 的返回值只有「结束本轮的 **Stage**」或「放行」，以便
   「继续却带着错误」这种状态写不出来。
3. 作为读代码的人，我想 error 只走一条通道，以便任何一步的错误都不会被漏掉而让本轮以 Ready 收尾。
4. 作为读代码的人，我想写 status 的代码读 **Stage** 的种类，以便改一句 message 不会改变本轮的性质。
5. 作为读代码的人，我想 **Membership** 的三个视角（CR、实时列表、status）总是一致，以便数 voter
   时不必想我从哪个视角数的。
6. 作为读代码的人，我想移除一个成员不改变别人手里的切片，以便在 remove 之前取到的视图仍然是移除
   之前的事实。
7. 作为用户，我想 `status.endpoints` 与 `status.members` 在同一轮一致，以便新建成员的地址当轮可见、
   被移除成员的地址当轮消失。
8. 作为用户，我想被移除的成员在移除它的那一轮不再被写一次「etcd 还没列出它」，以便 status 不误导，
   也省一次写。
9. 作为读代码的人，我想成员 **Member Phase** 只有一种写入形状，以便我不必在 7 个写者里找哪个是权威。
10. 作为维护者，我想一个步骤能在已收敛集群的夹具上单独驱动，以便测「拒绝是什么」和「写了什么」
    不必起 envtest。
11. 作为维护者，我想既有的 envtest 场景测试原样通过，以便这次改写被证明没有改变收敛后的集群状态。

## Implementation Decisions

- **Step 的接口**：所有协议顺序的方法返回 `(Stage, error)`；`Stage` 为零值即放行；`error` 与
  `Stage` 永不同时非零。放行动作返回零值与 `nil`。`reconcileTerminating` 这类前置步骤留在驱动里
  （它要在列 Pod 之后跑），其余 12 步进有序表。
- **有序表**：单独的数据结构列出步骤及其顺序，是顺序唯一的声明处；驱动只遍历它。
- **Stage 的种类**：进行中、拒绝、失败、Ready、缩容到 0；构造函数是唯一的建造者；写 status 与重排队
  判定读种类（是否等自己的退避、是否报 Warning），不再比较 reason 字符串或时长。
- **Membership**：listed view 是唯一输入（本轮实时列表，或上一轮 status 加本轮探测），status view 由
  投影函数算出；`recordLearner`、`remove`、`clear`、`refresh` 后都重新投影。`remove` 克隆 listed
  再过滤（按 ID 或名字），不原地改。`status.endpoints` 是从 `EtcdMember` 视图算出的 client URL
  列表，在创建与移除后重算。被移除成员在移除之后不在可动作视图里，因而本轮不被写 status、不被排
  快照（现有行为已如此，这里把它变成结构保证）。
- **Member Phase 模块**：意图方法（就绪、进行中、失败、替换、重建、终止）+ 唯一一次 patch；一轮
  pass 对每个对象至多写一次，相同不写。status 已有的 `condition` 形状统一。
- **行为差异（各自成票，先写失败测试）**：
  1. `status.endpoints` 跟随视图：新建成员当轮出现，被移除成员当轮消失。
  2. 被移除成员在移除它的那一轮不再被写一次 status。
- **不动的东西**：动作集合与优先级不变；quorum 算术（**Quorum precheck**、victim、roll 选择）不动；
  status schema 不动；重排队时长不变；缩容被拒时受害者报错的措辞不改（不是行为差异，不做）；稳态
  pass 零分配、零 API 请求、零写（ADR 0018、0015）必须保持。
- **升级**：无 API 变化，无 status 字段变化；同一集群的 status 形状不变。

## Testing Decisions

- 好测试只断言 **Step** 的返回值、etcd 调用顺序和写下的对象；不断言内部方法调用顺序或字段。
- **步骤缝（新的主缝）**：已收敛集群夹具（对象图 + 假协议客户端 + fake client）上通过构造一个
  **pass** 直接调单个步骤。断言：返回的 **Stage**（phase、reason、message、重排队）、etcd 调用、每次
  写入。替换性改写两个既有场景测试（roll 的 quorum 拒绝、未 Ready 成员的重建阶梯）；其余场景测试
  不动。
- **envtest 主 pass 缝（保留）**：既有场景测试断言收敛后的集群状态，证明改写未改变行为；零写断言
  必须继续通过。
- **Membership 缝**：`membership` 直接测——移除写时复制、投影一致、endpoints 跟随；纯切片，不需要
  envtest。
- **Member Phase 模块**没有自己的单测缝：步骤测试观察它写下的 patch。

## Out of Scope

- 调整动作优先级顺序或增删动作。
- 改 quorum 算术、roll 选择、recreate 阶梯。
- 改 status schema、reason 常量值、重排队时长。
- 改被移除成员报错的措辞（调查中否决的第 5 项）。
- 任何缓存（memo、hash 缓存）。

## Further Notes

- 调查中实测：`status.endpoints` 与 `status.members` 在同一份 status 里可以一个是 5 一个是 4；被
  移除成员在同一轮被从 `Ready` 改成 `Provisioning / MembershipPending`。
- 现有返回清单：42 处 `true, stage{}, err`，26 处 `false, stage{}, nil`，没有「放行却带非零
  Stage」；改写由编译器核对。
- 被移除成员的同轮快照已在移除后跳过（status patch 的响应带回了 deletionTimestamp），保持。
- 与 ADR 0015、0018、0009 一致，不重开。
