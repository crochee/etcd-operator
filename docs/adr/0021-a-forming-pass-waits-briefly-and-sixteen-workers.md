---
status: accepted
---

# 成形期的 pass 只短暂等 etcd，三个 controller 默认 16 个 worker

## Problem

- **创建没有基准。** `make scale` 量的是已收敛的舰队（ADR 0019）：集群是按 reconciler 收敛后的样子写进去的，
  没有一轮成形期的 pass，也没有 cert-manager 签发和 Pod 启动。「批量创建集群要多久、卡在哪」只有从超时常量和
  worker 数推出的上界，没有数。
- **成形中的集群每轮 pass 等满 10 秒。** 种子 Pod 还在拉镜像、还没监听时，pass 问 `MemberList` 等满
  `protocolTimeout`（10 秒，clientv3 在 ctx 内最多重试 100 次），等完才算不可达。这段时间 worker 什么都没做：
  一个正在创建的舰队里，每个集群至少白占一个 worker 10 秒，退避的每一步再来一次。ADR 0019 把成形中的集群
  和失联的集群一样退避（5、10、20…秒），却没有区分二者等待的成本：失联集群的 pass 还要逐个探测成员（各
  3 秒），成形集群的 pass 只有这一段等。
- **默认 4 个 worker 把创建风暴卡在 worker 上。** 实测（下面）1000 个三成员集群同时创建，cluster controller
  94% 的时间四个 worker 全忙，全部 Ready 要 2 分 01 秒。

## Decision

- **Forming wait**（`Options.FormingProtocolTimeout`，独立部署 `--forming-protocol-timeout`，零值取 2 秒）：
  `status.members` 为空的集群——etcd 从未应答过它——的一轮 pass 问 `MemberList` 只等这么久；其余 pass 仍是
  `protocolTimeout`（10 秒），逐成员探测仍是各 3 秒。判定只看 pass 手里已有的数据，不多读任何对象。
  Unreachable backoff（ADR 0019）不变：等超时的成形 pass 照常计入退避，Pod 变 Running 的事件照旧立即唤醒
  下一轮。
- **三个 controller 默认 16 个 worker**（`defaultMaxConcurrentReconciles`），Deployment 显式传
  `-max-concurrent-reconciles=16`。`controller.Options.MaxConcurrentReconciles` 留零的嵌入方随之从 4 变成 16。
- **`make create`**（`internal/etcd/create_test.go`，`-tags scale`，不进 `make test`）：`CREATE_CLUSTERS` 个
  `CREATE_REPLICAS` 成员的集群同时创建，真实的 manager、三个 controller、每集群一个假 etcd 协议；替身
  cert-manager 给每个 Certificate 立刻签一个 Secret（带 `secretTemplate` 的标签），替身 kubelet 与 etcd 让
  成员在 Pod 建好 `CREATE_POD_DELAY` 后应答并把 Pod 报成 Running——那正是 cluster controller 被唤醒的事件。
  两个替身都 watch 自己处理的对象，对 API server 的负担不随风暴增长。它打印全部 Ready 的时间、每个集群的
  p50/p90/max、每个 controller 的 pass 数与时长、按 verb 的 API 请求、连接池、RSS、队列深度；有 pass 出错或
  有集群到时不 Ready 就失败。

## Considered Options

- **只把超时调短，不看退避（否决）。** 第一版替身不报 Pod Running，成形等待从 10 秒改 2 秒后 300 个集群反而
  从 1 分 16 秒慢到 1 分 27 秒：10 秒的 pass 会一直等到种子起来那一刻直接成功，2 秒的 pass 先失败、再按
  退避等 5 秒、10 秒。生产里 Pod 变 Running 的事件把下一轮立即唤醒，这个差距消失（替身补上 Running 后 p50
  持平、尾部差 5 秒）。结论：成形 pass 失败的代价来自退避，所以这个决定只在事件能唤醒下一轮的前提下成立，
  而这正是集群 controller 已有的行为。
- **成形中的集群不进 Unreachable backoff（否决）。** 它能让慢种子少等一步，但一个永远起不来的种子（镜像拉
  不到、CrashLoop）会每 5 秒占一个 worker 2 秒，直到 `MemberReadyTimeout` 换掉它；ADR 0019 的保护正是为
  这种集群设的。慢种子靠 Pod 事件唤醒，不靠缩短退避。
- **默认仍是 4（否决）。** 1000 集群 2 分 01 秒对 16 个 worker 的 1 分 37 秒，慢 25%。
- **默认 64（否决）。** 1000 集群只再快 5 秒（1 分 31 秒），而每个 pass 慢 2.5 倍（平均 206 毫秒对 81
  毫秒）、pass 多 15%、GET 多 18%、拨号多 14%：worker 越多，同一轮 pass 等在 API server 上的时间越长。
  16 拿到了 4 → 64 这段收益的八成。
- **没有成员 Pod Running 就不拨 etcd（未做）。** 它能把成形期对 etcd 的等待整个去掉，但改的是「什么时候
  观测」的语义（手工成员的 Pod、状态滞后），要单独的决定和测试；这个决定先把等待压到 2 秒。
- **watch Secret 与 Certificate（未做）。** 两个 controller 都不 watch cert-manager 签出的 Secret，每个集群
  为自己的证书等一个 5 秒 tick、每个成员再等一个；这是成形延迟链里最大的一段，与并发无关，是下一个决定。
- **分片（否决，就创建而言）。** 一个进程 97 秒把 1000 个三成员集群全部带到 Ready，cluster controller 85%
  忙，创建不是进程容量的边界；边界仍是稳态的内存与连接池上限（ADR 0019），到那里按 `--namespace` 拆。

## Consequences

- **实测**（`make create`，Pod 建好 10 秒后应答，全部 Ready 的时间 / 集群 p50 / cluster controller 平均
  pass）：

  | 集群 × 3 | worker | forming wait | 全部 Ready | p50 | 平均 pass |
  |---|---|---|---|---|---|
  | 300 | 4 | 10s | 1m32s | 1m28s | 53ms |
  | 300 | 4 | 2s | 1m33s | 1m27s | 52ms |
  | 300 | 16 | 10s | 1m26s | 1m21s | 158ms |
  | 300 | 16 | 2s | 1m19s | 1m15s | 131ms |
  | 300 | 64 | 2s | 1m11s | 1m03s | 248ms |
  | 1000 | 4 | 2s | 2m01s | 1m49s | 35ms |
  | 1000 | 8 | 2s | 1m40s | 1m34s | 49ms |
  | 1000 | 16 | 2s | 1m37s | 1m28s | 81ms |
  | 1000 | 32 | 2s | 1m35s | 1m25s | 123ms |
  | 1000 | 64 | 2s | 1m31s | 1m23s | 206ms |

  Pod 起得慢时差距更大：Pod 30 秒后应答，1000 集群 16 个 worker 2 分 58 秒、64 个 2 分 36 秒；300 集群
  4 个 worker 下 forming wait 10 秒对 2 秒是 3 分 13 秒对 2 分 57 秒。Pod 一建好就应答时 300 个集群 38 秒
  全部 Ready。
- **一个集群的成本**：约 65 次写（含状态）、13 到 27 轮 cluster controller 的 pass（Pod 越慢 pass 越多）、
  约 19 轮 member controller 的 pass。成形期 pass 的最长时长从 11.3 秒降到 2.4 秒。
- **内存不随 worker 变**：1000 集群创建期间测试进程常驻 524 到 610 MiB、峰值 548 到 624 MiB，4 到 64 个
  worker 之间没有单调关系；其中含两个替身自己的缓存。稳态成本与 worker 数无关（`make scale` 不变）。
- **连接池在创建期会撞上限**：主客户端的键含 endpoint 集合，每加一个成员就是一个新键，旧键的客户端空闲
  到被清扫。1000 集群创建期间上限 4096 被撞到，904 次淘汰——创建期固有，空闲的先被淘汰，无害；稳态回到
  每集群 m + 1 条。
- **创建是延迟链，不是吞吐**：Pod 即答时 300 个集群同时创建，p50 36 秒全部走到 Ready，worker 只忙
  61%。按代码推算（没有单独计量），其中每个集群为 cert-manager 签出的 Secret 等 4 个 5 秒 tick
  （集群级一个、每成员一个），因为没有 controller watch 它们；这是下一个杠杆。
- **替身不等于生产**：替身立刻签发、etcd 在进程内应答。真实风暴加上 cert-manager 自己的签发（默认
  `--concurrent-workers=5`，1000 个三成员集群是 8000 个 Certificate）和 etcd 自己的启动时间；这两项没有
  在这里量过。
- **怎么发现越界**：`workqueue_depth{controller="etcdcluster"}` 在创建期间持续等于集群数是正常的（整个
  风暴一次入队）；它降不下去而 `controller_runtime_reconcile_time_seconds` 的均值在涨，是 worker 多过了
  API server 的承受，而不是少了。
- **复审触发**：目标规模超过 1000 集群同时创建且 97 秒不可接受；watch 了 Secret 之后成形延迟链变短，
  16 个 worker 可能不再是拐点，重跑 `make create`。
