# 多活分片：所有副本活跃，集群按 cluster label 归属，成员变化时接手

Status: ready-for-agent

## Problem Statement

一个 operator 进程今天撑得住约 1000 个三成员集群：稳态 33 passes/s、约 1 GB 内存、0.16 核；创建风暴
1000 个集群 86–97 秒。超过这个数只有一条路——按 `--namespace` 拆成多个 Deployment。拆的粒度太粗：
一个 namespace 不能由两个 operator 管，namespace 大小不均就浪费容量，增减容量要人工搬集群。

用户要的是超大规模（超过 1000 个集群）下**一个 Deployment 的副本数就是容量**：`kubectl scale` 之后
集群自动重新分布，副本挂掉后它名下的集群由别的副本接手。今天的形态是 leader election 加两个副本
（一个活跃、一个 warm standby），活跃的只有一个，第二个副本不干活。

## Solution

- standalone 默认多活：leader election 关掉，所有副本活跃。每个副本用自己的 Lease 心跳让别的副本
  看到自己，一致性哈希环（带负载上界）决定每个分片键归哪个副本，只有归属的副本调谐那个对象。
- 分片键就是集群身份：`EtcdCluster` 和它的一切（`EtcdMember`——包括用户手工创建的、Pod、PVC、
  Secret、Certificate、ConfigMap、Service、PDB）按 `namespace/<etcd.crochee.io/cluster 的值>` 落片；
  `EtcdSnapshot` 和它的 Job、claim 没有 cluster label，按 `namespace/<snapshot 名>` 落片。
- 归属在每个 pass 入口再查一次：`RequeueAfter` 走 workqueue 的延迟入队，不过事件过滤，丢了片的
  副本必须在自己的 pass 里直接返回。
- 环成员变化时，每个副本从缓存里列出自己名下的 `EtcdCluster` / `EtcdMember` / `EtcdSnapshot` 并
  入队（接手）；启动时等第一次成员同步完成再开始调谐。
- 不做交接栅栏：换片时两个副本可能短暂同时调谐一个集群，靠 pass 的 level-triggered、live-state
  预检和 quorum 预检收敛；用测试证明收敛后的不变量。
- 内嵌模式（kcm）由宿主选：公开 `Options` 上一个开关，nil 表示不分片、宿主的 leader election 决定
  谁活跃；宿主也可以自己开分片。

## User Stories

1. 作为平台运维，我想要把 Deployment 从 2 个副本调到 4 个就得到大约两倍的容量，而不必按 namespace
   拆部署。
2. 作为平台运维，我想要 `kubectl scale` 之后集群自动重新分布，不需要人工搬任何集群。
3. 作为平台运维，我想要一个副本崩溃后，它名下的集群在租约过期后由别的副本接手，告警修复、备份
   调度、滚动继续进行。
4. 作为平台运维，我想要滚动更新期间每个集群都有人管，不出现「谁都不管」的集群。
5. 作为平台运维，我想要一个副本优雅退出时释放自己的租约，别的副本立刻接手，而不是等租约过期。
6. 作为集群使用者，我想要我的集群只被一个副本调谐，状态写入不会在两个副本之间来回。
7. 作为集群使用者，我想要手工创建的 `EtcdMember` 和它的集群落在同一个副本上。
8. 作为集群使用者，我想要 cert-manager 签出 Secret / Certificate 时，唤醒的是我集群所在的那个副本。
9. 作为集群使用者，我想要 `EtcdSnapshot` 和它创建的 Job 落在同一个副本上，同一集群的快照串行化
   照旧成立。
10. 作为集群使用者，我想要副本换片后，我的集群不需要任何 K8s 对象变化就继续被调谐（etcd 侧的变化
    不产生 K8s 事件）。
11. 作为值班 SRE，我想要从指标和日志看出环里有几个成员、每个副本接手了多少对象。
12. 作为值班 SRE，我想要知道改环参数必须先把副本缩到 0（滚动更新期间不同副本不能用不同参数）。
13. 作为 kcm 宿主，我想要在公开 `Options` 上选单 leader 还是分片，两种模式都能跑。
14. 作为平台运维，我想要 RBAC 只增加分片需要的权限：leases 的 list / watch / patch / delete，
    pods 的 get。
15. 作为开发者，我想要分片逻辑收在一个包里，环、键函数、租约过期是纯逻辑，可以单测。
16. 作为开发者，我想要只有一个副本时行为和今天完全一样，`make scale` / `make create` 的数字不变。
17. 作为开发者，我想要现有测试在不分片下原样通过，分片的行为由新增的缝覆盖。

## Implementation Decisions

- **新模块 `internal/sharding`**：配置（Pod 名、租约 namespace、租约前缀、心跳间隔、租约有效期、
  分区数、虚拟节点数、负载上界）；`Setup` 在 manager 上注册两件事——本副本的租约心跳、watch 带
  标签的租约并重算环；对外给出「这个键归不归我」「成员是否已同步」「成员变了没有」三件事。不引入
  `operator-scaling`：它的模块里没有测试，没有成员变更回调，没有栅栏。
- **环**：`buraksezer/consistent` v0.10.0（MIT，带测试），哈希用标准库 FNV-1a 64（跨进程必须确定）。
  参数固定为 509 分区 / 20 虚拟节点 / 1.25 负载上界，不做成 flag。
- **成员发现**：每个副本在 operator 自己的 namespace 维护一个 Lease（名字是前缀加 Pod 名，带标签），
  心跳 10 秒、有效期 30 秒（判定时留 5 秒容差）；watch 到变化就重算环；副本退出时删掉自己的租约。
  租约的 namespace 与 `--namespace` 无关。
- **分片键**：对象带 `etcd.crochee.io/cluster` label → `namespace/<label 的值>`；否则有 controller
  owner → `namespace/<owner 名>`；否则 `namespace/<名>`。snapshot 的 Job 名就是 snapshot 名，所以
  两者同键。
- **三个 controller**：所有事件源上挂分片 predicate；每个 `Reconcile` 入口先查归属，不归自己就
  返回（不写状态、不重排队）；各加一个由「成员变化」驱动的 channel 源，列出缓存里自己名下的
  `EtcdCluster` / `EtcdMember` / `EtcdSnapshot` 发事件，启动时也发一次。
- **启动**：成员第一次同步完成之前不调谐任何对象（此时环里只有自己，会误以为所有集群都归自己）。
- **不做栅栏**（用户决定）：接受换片时的并发窗口。依据是 pass 的 level-triggered、每个动作前的
  live-state 预检和 quorum 预检。并发窗口的来源有三处：启动到第一次成员同步之间、环变化到两个
  副本各自更新之间、旧主 in-flight 的 pass。并发窗口的测试若查出真危害，栅栏另做决定。
- **Options**：内部的和公开的 `Options` 都加一个分片配置（nil = 不分片）。cmd 默认开启；新增
  `--sharding`、租约 namespace、租约前缀三个 flag；分片下 leader election 关闭，`-warm-standby`
  失效。
- **每个副本只拨自己集群的 etcd 连接**：连接池自然随分片缩小，池上限不变。
- **成员级 Secret 的确认**（上一轮遗留）与分片无关：informer 缓存对分片是完整的，label 作用域的
  盲区仍在。按原设计在 cluster pass 里做：Certificate 已签发而 Secret 不在缓存里时直读确认，
  存在但不带本集群 label 的报 `ObjectConflict`。单独一张票。
- **RBAC**：leases 加 list / watch / patch / delete；pods 的 get 已有。
- **部署**：两个副本都活跃；注入 `POD_NAME` / `POD_NAMESPACE`；去掉 `-warm-standby`；PDB 保留。
- **可观测**：环成员数、每个副本接手的对象数、环变化与接手日志。
- **文档**：ADR 0025；README、AGENTS.md、GLOSSARY.md（Shard、Shard key、Shard takeover、
  Handoff window）。

## Testing Decisions

- 好测试只断言外部可见行为：哪个 manager 调谐了哪个对象、API server 上的对象和状态、etcd 协议
  收到的调用、环的成员数；不断言内部调用顺序。
- **envtest + 两个真 manager**（主缝，沿用现有「真 manager + 每集群脚本化 etcd 协议」的模式，各有
  Pod 身份、真的 Lease 和环）：
  - 一个集群只被一个 manager 调谐；非归属的 manager 收到重排队的 key 时什么都不做；
  - 主下线（租约删除或过期）后另一个接手，并且没有 K8s 事件时也在继续调谐；
  - 从 2 个 manager 加到 3 个，每个集群恰有一个主，没有没人管的；
  - snapshot 和它的 Job 落在同一个 manager。
- **并发窗口**（同一缝）：强制两个 manager 同时对同一个集群跑 pass，覆盖扩缩容、滚动、CA 轮换，
  断言收敛后的不变量——etcd 成员等于 spec、claim 都在、认证开着、状态一致。过程中允许出现
  「同时加了两个 learner」这类短暂偏离。这个用例是「无栅栏无害」的证据；查出危害就重新讨论栅栏。
- **kind e2e** 加一例：两个活跃副本，`kubectl scale` 2→3→2，再滚动重启，集群一直 Ready，告警和
  备份不丢。告警这一半由 envtest 的接手测试作证（原主的租约被删后，新主在没有 K8s 事件时处置告警，
  `TestAReplicaTakesOverTheClustersOfTheReplicaWhoseLeaseWasDeleted`）；kind 用例不断言告警，它证明的是备份。
- **纯单测**：`internal/sharding`——同一个键在同样的成员集合下归同一个副本、删一个成员只搬走它的键、
  加一个成员搬走的比按成员数取模少（但远多于新副本那一份，见 Further Notes）、键函数对四类对象（带
  cluster label、有 owner、snapshot、Job）给出预期的键、租约过期判定。
- 现有套件在不分片下原样通过；`make scale` / `make create` 在单成员下数字不变。
- 每个票据先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、
  `crapper .`、`dryer .` 全绿才算完成。

## Out of Scope

- 交接栅栏（每集群一把租约、pass 内的租约校验）。
- 服务端分片 list/watch（KEP-5866）。
- `ShardedClient` 兜底读封装、GVK 白名单、直读限流：informer 缓存对分片是完整的，兜底读解决的
  不是分片问题。
- kcm 仓库自身的改动（这里只提供开关）。
- 把环参数做成 flag；副本之间的自动再平衡以外的迁移策略。
- 跨 namespace 的对象关系（不存在）。

## Further Notes

- 评估 `operator-scaling` v0.0.3 的结论：库是真的（Apache-2.0，2026-01-06），在本仓库的
  controller-runtime v0.25.3 / k8s v0.37.0 上能编译；但它的 `NewShardingPredicate` 只是事件
  predicate——informer 照样缓存全部对象，所以「分片缓存不全、读取要兜底」的前提不成立，分片分摊的
  只有调谐工作；它的 `OwnerAwareKeyFunc` 给子对象拼的键和父对象不是同一个串，父子不会同片；模块里
  没有测试文件；没有成员变更回调（新主不会接手移过来的对象），没有交接栅栏。
- 今天的实测背景：1000 个三成员集群稳态 33 passes/s、进程 396 MiB + 连接池约 567 MiB、约 0.16 核；
  创建风暴 1000 个集群 86–97 秒；连接池上限 4096 ≈ 1024 个三成员集群。
- 「一个集群只被一个副本调谐」是稳态下的性质，换片窗口内不成立（见并发窗口）。
- 加一个副本搬动的键远多于新副本那一份：环的负载上界在成员变化时把分区重新摊开，留下的副本之间也互搬。
  实测 1000 个分片键、300 组随机 Pod 名，1→2 搬 35%–65%，2→3 搬 16%–64%，3→4 搬 11%–60%；份额不均匀
  但有界，2 个副本 35%–65%，4 个副本 5%–35%。数字与测法记在 ADR 0025。只搬必要的键需要归属粘性的环，没有做。
