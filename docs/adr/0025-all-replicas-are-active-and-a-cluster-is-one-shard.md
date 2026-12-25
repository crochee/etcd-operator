---
status: accepted
---

# 所有副本活跃，一个集群是一个分片

## Problem

- 一个进程撑得住约 1000 个三成员集群（稳态 33 passes/s、约 1 GB、0.16 核；连接池上限 4096 ≈ 1024 个
  三成员集群）。再往上只有按 `--namespace` 拆成多个 Deployment：一个 namespace 不能由两个 operator
  管，大小不均就浪费容量，增减容量要人工搬集群。
- 目标超过 1000 个集群，且要「一个 Deployment 的副本数就是容量」。
- 现状是 leader election 加两个副本，活跃的只有一个。

## Decision

- **standalone 默认多活**：leader election 关掉，所有副本活跃；每个副本用 Lease 心跳互相发现，
  一致性哈希环（带负载上界）决定每个分片键归谁，只有归属的副本调谐那个对象。
- **分片键是集群身份**：带 `etcd.crochee.io/cluster` label 的对象用 `namespace/<label 的值>`；
  否则有 controller owner 的用 `namespace/<owner 名>`；否则 `namespace/<名>`。`EtcdSnapshot` 和它的
  Job 同键。
- **归属在每个 pass 入口再查一次**：`RequeueAfter` 走 workqueue 的延迟入队，不过事件过滤。
- **成员变化时接手**：每个副本从缓存列出自己名下的 `EtcdCluster` / `EtcdMember` / `EtcdSnapshot`
  并入队；启动时等第一次成员同步完成再调谐。
- **仓库内实现**：`internal/sharding`，环用 `buraksezer/consistent` v0.10.0，哈希用标准库 FNV-1a；
  租约在 operator 自己的 namespace；参数固定 509 / 20 / 1.25。
- **不做交接栅栏**：换片时两个副本可能短暂同时调谐一个集群，靠 pass 的 level-triggered、live-state
  预检和 quorum 预检收敛；并发窗口的测试是「无害」的证据，查出危害就重新决定。
- **内嵌由宿主选**：公开 `Options` 上的分片配置，nil 表示不分片。

## Considered Options

- **维持 leader election，按 `--namespace` 拆（否决）。** 零新代码，但粒度粗、不均衡、增减容量要人工搬；
  用户的规模目标超出它。
- **`operator-scaling` v0.0.3（否决）。** 库是真的（Apache-2.0），在本仓库的 controller-runtime
  v0.25.3 上能编译。否决的理由：它的 predicate 只是事件过滤，informer 照样缓存全部对象，所以它
  分摊的只有调谐工作；它的 `OwnerAwareKeyFunc` 给子对象拼的键和父对象不是同一个串，父子不同片；
  模块里没有测试文件；没有成员变更回调；没有栅栏。
- **每集群一把交接租约（否决，用户决定）。** 能挡住并发窗口，代价是每集群一个 Lease 和接管逻辑；
  接受并发窗口，用测试证明无害。
- **服务端分片 list/watch，KEP-5866（暂不做）。** 1.36 alpha、1.38 beta；它能缩事件流，不解决归属
  和换片。
- **`ShardedClient` 兜底读封装（不适用）。** informer 缓存对分片是完整的；这里的未命中只来自 label
  作用域，那是归属问题，由 ADR 0024 的确认读处理。

## Consequences

- **扩容的是调谐、连接池和 CPU，不是缓存**：每个副本仍收全量事件、缓存全部对象，watch 带宽和缓存
  内存不随副本数下降。容量上限因此从「一个进程的连接池和内存」变成「副本数 × 各自的连接池」，加
  上每副本的缓存。
- **换片窗口**：「一个集群只被一个副本调谐」在换片时不成立。三个来源：启动到第一次成员同步之间、
  环变化到两边各自更新之间、旧主 in-flight 的 pass。
- **并发窗口的实测与修法**（`internal/etcd/handoff_window_test.go`）：两个不分片的 manager 在一个 envtest
  进程里同时对同一个集群跑 pass（两边的 live refresh 在会合点相遇），覆盖扩缩容 1→3→5→3、滚动与 CA 轮换，
  并与单 manager 的同一组场景对照收敛结果。查出的危害：两个 pass 都对同一个成员调 `AddLearner`，etcd 在
  同一 peer URL 上列出两个 entry（一个 voter、一个永远起不来的 learner）；pass 把两者都当成该成员，
  status 里把成员名写了两次被 API server 拒绝，于是每一轮 pass 都在删到那个幽灵之前就报错结束，集群不
  收敛。修法：幽灵在 promote 与 add 之前先移除，status 里每个成员只出现一次。脚本化协议接受重复的
  peer URL，真实 etcd 可能拒绝第二次 add，两条路都覆盖；双 manager 下其余的只是 workqueue 会重试的冲突
  与 `AlreadyExists`。
- **副本挂掉后**它的集群要等租约过期（约 35 秒）才有人接手；优雅退出时删掉自己的租约，立刻接手。
- **环参数滚动更新期间不能改**，改要缩到 0。
- **leader election、`-warm-standby` 在 standalone 分片下关闭**；RBAC 加 leases 的
  list / watch / patch / delete。
- **kcm 内嵌**默认不分片（kcm 的 leader election 决定谁活跃），宿主可以自己开。
- **复审触发**：并发窗口测试查出危害（→ 栅栏）；KEP-5866 到 GA；规模目标或缓存作用域变化。
