# 成员视图与 Pod 状态各有一个家（Membership 与 Member Pod state）

Status: ready-for-agent

## Problem Statement

维护者在读、改或测试 `EtcdCluster` 的一轮 reconcile 时，要在四张彼此独立又被手工同步的成员视图之间来回对照：
`EtcdMember` 列表、实时 etcd 列出的成员、`status.members` 和 Pod 列表；把它们连起来的 8 个辅助函数各自有
不同的匹配规则，`entry()` 返回 `nil` 同时表示「etcd 不可达」与「etcd 没列出它」，调用方只能再读
`live`/`liveErr`/`secrets` 猜；「哪些成员这一轮可以动」（未删除、不是外部 owner、是否手工成员）这条
过滤规则在 12 个循环里重复。`Member removal` 模块也直接拿着两张视图的切片指针原地修改，绕过任何归属。

跨两个 reconciler 的「成员 Pod 应该是什么」同样没有单一归属：生效模板、三个证书 Secret 与信任包合成
的 Pod hash 在三处独立组装（`memberPodStateOf`、`pass.memberPodHash`、`memberPodTemplateHash`），
两个 controller 各自读一遍 Secret 与 ConfigMap 再各算一遍摘要，它们靠「算出来的摘要必须相等」这条
只写在注释里的约定协调；成员上的五个 annotation（`removed-from-etcd`、`restart-token`、`restart-hash`、
`ready-template-hash`、`pod-template-hash`）的读写散在两个 reconciler 里。成员模板无法渲染时，
成员 controller 直接返回空结果，把错误静默丢掉。

## Solution

抽出三个深模块，各持有一条接缝：

- **Membership**：一个模块拥有一次 pass 的三张成员视图（`EtcdMember` 列表、实时 etcd 成员列表、
  `status.members`）、实时观测（从成员推导 endpoints、拨号、etcd 无应答时按已知成员探测）、三态查找、
  成员过滤、创建 `EtcdMember` 与移除视图条目；`pass` 只保留传输（协议、身份）、模板与 Pod。
  `Member removal` 改为通过 **Membership** 的接口改视图，不再持有切片指针。
- **Member Pod state**：一个以 reader 为依赖的模块，接收 cluster、member 与 client/PKI，返回生效模板与两个
  摘要（含 Secret/信任包的 Pod hash、只含模板的 template hash），并把「证书未就绪」「模板无效」作为类型化
  错误分类；两个 reconciler 都调用它，不再各自读 Secret、算摘要。
- **成员 annotation 协议**：一个模块拥有五个 annotation 的查询与状态转换（成员被移出、请求重启、授权重启到
  某 hash、最近 Ready 的模板 hash、Pod 的模板 hash），调用方保留 patch 管道。成员 controller 遇到无效模板
  时记录 Warning 事件、不再静默吞掉，并按 `settledRequeue`（30 秒）重排；用户可见条件仍由 cluster controller 写。

术语表新增 **Membership** 与 **Member Pod state**。除成员 controller 的无效模板报告和「已接受的行为例外」
列出的三条外，行为保持不变：现有 envtest 行为测试原样通过。

## User Stories

1. 作为维护者，我想让一次 pass 的成员视图只有一个拥有者，以便修改视图同步逻辑时只改一个模块。
2. 作为维护者，我想让「etcd 不可达」「etcd 没列出该成员」「etcd 列出了该成员」成为查找的三个不同结果，以便调用方不再自己判断 `live`。
3. 作为维护者，我想让「哪些成员可以动」的过滤规则只写一次，以便新增动作不会复制出第四种过滤。
4. 作为维护者，我想让 `Member removal` 通过 **Membership** 的接口移除视图条目，以便没有模块绕过归属原地改切片。
5. 作为维护者，我想让创建 `EtcdMember` 与记录新 learner 也走 **Membership**，以便 CR 视图与状态视图不会被外部追加。
6. 作为维护者，我想让实时观测（推导 endpoints、拨号、无应答时探测已知成员）住在 **Membership** 里，以便这段易错逻辑可以脱离 envtest 直接测试。
7. 作为维护者，我想让 `status.members` 在写状态时才从 **Membership** 拍快照，以便状态视图只有一个写者。
8. 作为维护者，我想能在不启动 envtest 的情况下用脚本化假协议与 fake client 测试 **Membership** 的观测、查找、过滤与视图移除，以便单元测试快而稳定。
9. 作为维护者，我想让现有 envtest 行为测试原样通过，以便重构不改变已承诺的行为。
10. 作为维护者，我想让成员 Pod 的生效模板与两个摘要由一个 reader 支撑的模块产生，以便两个 reconciler 不再各自读 Secret 再拼出同样的摘要。
11. 作为维护者，我想让「证书未就绪」与「模板无效」是类型化错误，以便调用方按类型决定重排或报告，而不是比字符串。
12. 作为维护者，我想让成员 controller 遇到无效模板时发出 Warning 事件，而不是静默返回空结果，以便用户看得见成员为什么没有 Pod。
13. 作为维护者，我想让用户的 `ProtectedFlag` 或 `MemberNeverReady` 条件仍由 cluster controller 写，以便条件所有权不分裂。
14. 作为维护者，我想让五个成员 annotation 的查询与状态转换只在一个模块里定义，以便两个 reconciler 不再手写 `"true"` 与原始 key 比较。
15. 作为维护者，我想让 Pod hash 仍按现有字节规则（模板 JSON + Secret 数据 + 信任包）计算，以便 rollout 不会因为重构被意外触发。
16. 作为维护者，我想让术语表收录 **Membership** 与 **Member Pod state**，以便 spec、代码与文档使用同一个词。
17. 作为维护者，我想让两个重构分两步落地、每步都绿，以便 review 与回滚都容易。

## Implementation Decisions

- 三步落地，顺序固定：**Membership** 模块；**Member Pod state** 模块；成员 annotation 协议与无效模板报告。前一步绿了再开下一步。
- **Membership**：独立未导出类型，与 etcd 控制器同包；持有 cluster、`EtcdMember` 列表、实时 `listed`、`status.members` 与观测状态（是否可用、观测错误、实时 cluster ID）。协议侧的 `Membership` 接口改名 `Reconfiguration`、模块的观测接缝改名 `memberObserver`，术语表里的 **Membership** 只指模块。
  - 观测：模块从非终止成员推导 client endpoints，经传入的 `DialFunc` 拨号，对一个两方法（列出成员 + 无 quorum 探测状态）的协议接缝做观测；成员列表查询失败时按 `status.members` 已知成员探测并把应答写回状态视图；返回打开的协议供 `pass` 使用与关闭。实时 cluster ID 的锁存、版本与告警仍归 `pass`。
  - 查找：`lookup(member)` 返回成员条目与三态（未知 / 未列出 / 已列出）；条目是副本，不指向切片内部。
  - 过滤：`all()`、`terminating()`、`nonTerminating()`、`active()`（非终止且不被外部 controller 拥有，含手工成员）、`managed()`（`active` 且非手工成员）；现有循环改用对应过滤。`upgradeBlockOf` 改收 **Membership**（用 `managed()` 遍历，用 `all()` 判断是否一个成员都没有）；`acceptEmptyCluster` 的循环（含终止中的成员，与 `managed()` 不是一回事）与 `validateMemberTemplates`（在 membership 构造之前调用）保留各自的谓词。
  - 变更：`create` 创建 `EtcdMember` 并加入 CR 视图；`recordLearner` 把新 learner 追加进状态视图并排序；`remove(name, id)` 同时从实时列表（按 member ID）与状态视图（按名字或 member ID）删除；`clearStatus` 供接受空集群路径使用。
  - 状态快照：`status.members` 只在写状态前由 `pass` 从 **Membership** 取得，`Membership` 不持有 `EtcdClusterStatus` 指针。`pass.refresh` 观测后立即取一次（提前 `report` 的路径也写本轮观测），`finish` 再取一次。
  - `Member removal`：去掉 `listed`/`status` 两个切片指针字段，改持 `*membership`（可为空，删除集群的适配器只用 `Stop`）；quorum 预检读取其实时列表，移除后由其 `remove` 改视图。
  - 成员按 peer URL / 名字匹配、状态命名与按名字查状态的规则移入 **Membership**；`membersFromStatus` 仍作为纯函数供成员 controller 构造 PodSpec。
- **Member Pod state**：reader 支撑的模块，接收 cluster、member 与调用方现有 client/PKI，读三个 Secret（经 PKI）与信任包（经缓存 Client），返回生效模板与 `PodHash`/`TemplateHash`；摘要输入与字节规则不变。错误类型化：证书未就绪（`notReady`）与模板无效（`invalidTemplate`，携带原因）。不新增缓存。
- **成员 annotation 协议**：一个模块拥有五个 annotation 的查询与转换（移除标记读写、重建 token 读写、重启授权 hash 读写、Ready 模板 hash 读写、Pod 模板 hash 比较）；patch/update 仍在调用方，模块只给出要写什么与如何判断。
- 成员 controller 遇到无效模板：记录 Warning 事件到该 `EtcdMember`，并返回 `RequeueAfter: settledRequeue`（30 秒）。成员 controller 不看 `EtcdCluster`，渲染却读集群当前的 args：集群模板无效期间丢掉的 Pod 只靠重排补回来（roll 与 recreate ladder 都跳过没有 Pod 的成员）；重复的事件由 recorder 合并。模板为空的成员（等 cluster controller backfill）直接返回，不发事件、不重排；不写状态条件（`EtcdCluster` 条件仍由 cluster controller 写）。
- 已接受的行为例外（review 结论，2026-12-22）：
  - `create` 把新成员加入 CR 视图后，创建那一轮 `finish` 多写一次新成员的 status；配了 `spec.backup` 时其首个 scheduled `EtcdSnapshot` 提前一轮创建（原先在下一轮）。
  - 信任包读失败不再中止 pass：只在算 hash 时才报错，paused pass 不读信任包。
  - 成员 controller 对无效模板每 30 秒重排一次（原先静默返回、不重排）。
- 不改 API、CRD、annotation key、事件兼容性之外的对外契约、阶段、条件文案或 rollout 规则。
- 术语表新增 **Membership** 与 **Member Pod state**；不新增 ADR（模块划分可逆且不改变已有决策）。

## Testing Decisions

- 好测试只断言外部行为：模块的观测结果、查找三态、过滤集合、视图变更后内容；成员 Pod state 的模板/摘要/错误分类；annotation 转换的读值与判断；不断言内部 helper。
- 主接缝：
  - **Membership**：用现有脚本化假协议经传入的 dial 注入、controller-runtime fake client 直接驱动 `refresh`/`lookup`/过滤/`create`/`recordLearner`/`remove`/`clearStatus`。覆盖：正常观测填充两视图与实时 cluster ID；dial 失败为未知且不改状态；成员列表查询失败时探测已知成员并只更新 Ready；空 endpoints 不拨号；三态查找；过滤集合排除终止/外部/手工成员；按 ID 与名字/ID 移除；创建加入 CR 视图；状态快照不随模块后续变更而变。
  - **Member Pod state**：读取相同 Secret/信任包产生与旧行为相同的两个摘要（证书续期不改变 template hash，Secret 变化改变 Pod hash）；未就绪与无效模板分别返回类型化错误。
  - **annotation 协议**：读写五个 annotation 的判断与转换，包括是否已授权重启、是否在该模板 Ready、Pod 是否按该 hash 构建、已在删除中不重复删除、重复授权幂等。
- 保留的接缝：现有 envtest `harness` 行为测试原样通过（扩容、缩容、roll、never-ready、告警、缩容到 0、手工成员、删除、快照）。
- 补充的行为断言：cluster ID 不符的拒绝那一轮写出的 `status.members` 是本轮观测的成员；无效模板发事件并按 30 秒重排；空模板不发事件、不重排。
- 更新的单元测试：`removal_test.go` 的夹具改用 **Membership** 持有视图；不断言内部 helper。
- Prior art：现有 `fakeProtocol` 脚本化协议、`removal_test.go` 的 fake client 与调用顺序记录、`objects_test.go` 的 Pod hash 断言。

## Out of Scope

- 其余架构候选：`(bool, stage, error)` 步骤驱动、证书 bundle 布局、snapshot destination 契约、`Member removal` 接口其余收紧、协议拨号超时模块、`converge` 冲突路径。
- 不改 API、CRD、默认值、CEL、annotation 名、事件名、阶段/条件语义或 rollout / quorum / 保留数据规则。
- 不修 `snapshotStage` 在 seed 创建路径读未加载 `p.pods` 的分支（属步骤驱动候选）。
- 不新增依赖、不改缓存范围或 RBAC。
- 不新增 ADR。

## Further Notes

- 已核对事实：`p.entry()` 的 `nil` 由 8 个调用点各自配合 `p.live` 消歧；`removal.go` 的 `memberRemoval` 持有 `*[]Member` 与 `*[]etcdv1alpha1.EtcdClusterMember`；`podHash` 在同包三处被重新组装；`stage.err` 不在本次范围。
- 术语表条目位于 `GLOSSARY.md` 的 **Membership** 与 **Member Pod state**。
