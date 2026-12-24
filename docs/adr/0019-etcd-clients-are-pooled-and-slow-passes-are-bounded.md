---
status: accepted
note: 「握手没有归零」与复审触发里的 Status 握手由本记录修订：每个成员一条池化的单端点连接承载它的 Status 与告警，稳态 pass 不握手；连接池上限改为可配（`MaxEtcdClients` / `--max-etcd-clients`，默认 4096）；空闲时限改为 max(90 秒, 2 × 稳态周期)，撞到自己 deadline 的租用归还时不回池
---

# etcd 客户端进连接池复用，慢 pass 设界：并行成员探测、不可达退避与 reconcile 超时

## Problem

- **每轮 pass 重新握手**：主客户端每轮新拨（clientv3 的 round robin 给每个 endpoint 一条连接，m 条）、
  每个成员的 `Status` 一条、每个成员的告警探测一条，3m 条 etcd TLS 连接，用完即关。稳态 1000 个三成员
  集群每 pass 9 条，约每秒 300 次握手，纯开销。
- **告警探测被失联成员拖住**：逐成员串行拨号，每个 10 秒超时（`protocolTimeout`）。一个有成员 endpoint
  死掉的集群一轮 pass 占住 worker 二十多秒；五六个这样的集群就占满默认的 4 个 worker，健康集群的事件
  排在后面。
- **`Status` 仍每次握手**（规模实测）：连接池让主客户端与告警探测复用连接之后，clientv3 v3.7.5 的
  `Client.Status(ctx, endpoint)` 每次调用仍经 `c.Dial(endpoint)` 新开一条 `grpc.ClientConn`、用完即关，
  连接池管不到它。稳态 pass 仍握手 m 次（1000 集群每秒约 100 次，每次约 2–3 毫秒 CPU），而它是每轮
  pass 唯一还在握手的地方。
- **不可达的集群每 5 秒重试一次**，每次等满超时：一个 etcd 整体不可达的集群是每 18 秒里 13 秒的 work，
  同样占着 worker，而它什么时候恢复 operator 并不知道。
- **一次 reconcile 没有总超时**：一个挂起的 API 调用会永久占住 worker。

## Decision

- **Protocol client pool**（`internal/etcd/pool.go`）：一个 `DialFunc`，包在 operator 自带的 dialer 外面。
  键 = 排序后的 endpoints + 身份（CA、证书、私钥）的 SHA-256；值 = 内层 dialer 开出的客户端与它最近一次
  归还的时间。`Dial` 返回的 `Protocol` 是一次租用，`Close()` 只归还、不关连接；调用方每个 dial 恰好
  `Close` 一次，现有代码已满足。空闲超过 max(90 秒, 2 × 稳态周期) 的条目由随 manager 启停的清扫循环
  （每空闲时限的三分之一一次，默认稳态周期下即每 30 秒）关闭并移除，manager 停止时全部关闭；一次
  调用撞到自己 deadline 的租用在归还时不回池，下一轮 pass 重新拨号——对端节点消失后留下的连接不会被
  复用到空闲回收，长连接曾因此有 15 分钟的黑洞；条目超过上限时在获取路径上按 LRU 关闭最久未归还的；
  上限是 `Options.MaxEtcdClients`（独立部署 `--max-etcd-clients`，至少 1，零值取 4096）：每条真实连接
  有内存成本，一个进程能管多少集群由它与内存上限共同决定，更大的部署不必改代码；同一个键的并发
  获取只拨一次。只在调用方没有注入 `Dial` 时建池，注册为 manager 的 Runnable，需要 leader 选举：备机
  副本不持有 etcd 连接。指标注册在 controller-runtime 的 registry 里，无对象标签：命中、未命中、淘汰
  三个计数与当前条目数一个 gauge（`etcd_operator_client_pool_*`）。
- **逐成员探测并行，走池化的单端点连接**（`probeMembers`）：`Members` 只做 `MemberList`，主连接上只剩
  它与 `AuthStatus`；对每个有 client URL 的列出成员并行 `dial([]string{clientURL})`——稳态下是池命中，
  上一轮 pass 留下的同一条连接——先问 `Status`（3 秒，`memberStatusTimeout`）再问告警（3 秒，
  `memberAlarmTimeout`），然后归还。拨不上或不应答的成员不算 Ready、不贡献告警；告警去重。一个成员
  失联，这轮 pass 最多多等 3 秒。`Status` 本身在协议已持有的连接上问
  （`pb.NewMaintenanceClient(client.ActiveConnection())`，带客户端的调用选项与重试），不再经 clientv3
  的 `Client.Status`，所以稳态 pass 的 2 + 2m 个 RPC（`MemberList`、`AuthStatus`，每成员 `Status` 与
  `AlarmList`）全部走池里保持的连接，0 次握手。`MemberList` 失败（失 quorum）时回退到逐个探测 status
  已知的成员，走同样的池化连接；告警不收集，没有 quorum 无从处置。
- **Unreachable backoff**：只有实时 `MemberList` 失败算不可达。reconciler 内一张按 `EtcdCluster` 键的表
  记连续不可达的轮数 n，第 n 轮以 `memberRequeue × 2^(n-1)` 重排队，封顶 2 分钟（5、10、20、40、80、
  120、120…秒）；哪一轮 pass 可达就清零，集群 `NotFound` 时遗忘。它只是重排队提示，不是决策输入：Pod
  事件照旧立即唤醒集群。它落在因不可达而等待的 pass 上：报 EtcdUnavailable 的、集群还在形成的（等
  快照恢复也是）、暂停集群只刷新状态却刷新不到的；做了事的 pass（补齐了成员模板、拒绝了一次移除）
  保持 5 秒，用户才能修的失败（`MemberNeverReady`、快照恢复失败）保持自己的重试间隔。部分成员失联但
  `MemberList` 成功的集群不退避，仍是 5 秒重排队——扩容时等 learner 追上依赖它。
- **reconcile 超时**（`Options.ReconciliationTimeout`，默认 5 分钟，大于一次 S3 删除的 2 分钟上限）：每次
  reconcile 的 context 带 deadline；超时的 pass 以错误返回，走 workqueue 的退避重试，从它已落盘的状态接着
  做——告警处置的进度在 `status.maintenance` 里。独立部署是 `--reconciliation-timeout`，嵌入方经
  `controller.Options` 传同一个值。
- 三个 controller 同一个并发度（`Options.MaxConcurrentReconciles`，默认 4 个对象）是这条决定的前提：
  worker 的数量就是上面「占满」算术里的那个数。

## Considered Options

- **无上限的连接池（否决）**：每个 endpoints + 身份一条连接：1000 集群 × 3 成员约 4000 条，10000 集群
  就是 4 万条。内存与文件描述符随集群数无界增长；上限让「到顶了」有信号（淘汰计数）。
- **不可达的集群直接返回错误，靠 workqueue 的按项退避（否决）**：它封顶 1000 秒，比想要的 2 分钟慢得多；
  Pod 事件虽然立即把集群重新入队，却不重置退避——下一轮仍失败的 pass 排得更久；部分成员失联而
  `MemberList` 成功的集群不返回错误，它一点忙帮不上；而且每轮不可达都记一次 reconcile error，把真正的
  错误淹没。
- **把 `protocolTimeout` 整体调短（否决）**：每个协议调用 10 秒是给大 backend 的 defragment 与 compaction
  留的，它们合法地长。只有逐成员探测需要短超时，所以只给它 3 秒。
- **保留 clientv3 的 `Status`，接受每轮 m 次握手（否决）**：它是稳态里唯一还在握手的地方，纯开销
  （每次约 2–3 毫秒 CPU），而成员的告警探测本来就要为每个成员拨一条单端点连接：在同一条上先问
  `Status` 再问告警，不增加连接，主连接上的那次 `AlarmList` 还省掉了。
- **连接池上限固定 4096（否决）**：上限合 1024 个三成员集群，更大的 fleet 只能按 `--namespace` 拆进程。
  每条真实连接的内存成本是已知的（主连接约 281 KiB、单端点约 100 KiB），所以上限可以和内存上限一起
  由部署定：`MaxEtcdClients` / `--max-etcd-clients`，默认仍是 4096，至少 1。

## Consequences

- **内存有界**：连接池最多 `MaxEtcdClients` 个客户端（默认 4096）；1000 集群 × 3 成员是 1000 × 4（主
  客户端加三个成员的探测连接）约 4000 个，在默认上限之下，默认上限合 1024 个三成员集群、682 个五成员
  集群（六个）。超过上限时握手回来、最久未归还的连接被淘汰：那样的 fleet 调大上限（内存允许时）或
  按 `--namespace` 拆分，不做标签分片。实测（`Dialer`
  开出的真客户端，`client_test.go` 的假 etcd 跑在另一个进程里）：单 endpoint 的客户端常驻约 100 KiB
  RSS——1 条连接、5 个 goroutine；三成员集群的主客户端约 281 KiB——round robin 给每个 endpoint 一条
  连接，9 个 goroutine。4000 个约 567 MiB，与 `make scale` 的 396 MiB（假协议，不含 etcd 客户端）相加
  是 Deployment 内存上限（limit 1536Mi、`GOMEMLIMIT` 1280MiB）的依据；request 是 512Mi，按约 400 个集群
  的需要预留，让小集群也调度得下两个副本，接近目标规模的 fleet 把它调到预期用量（1Gi）。
- **握手归零**：稳态 pass 的 2 + 2m 个 RPC（主连接上的 `MemberList` 与 `AuthStatus`，每个成员自己连接上
  的 `Status` 与 `AlarmList`）全部走池里保持的连接，0 次握手（协议测试数假 etcd 的连接：两轮 pass 每个
  成员一条探测连接，`Status` 不再新开）。`make scale` 的假协议量不到 RPC 的 CPU：按真客户端上测得的
  「不含 Status 的六个 RPC 约 1.5 毫秒」折成每个约 0.25 毫秒，一轮 8 个 RPC 约 2 毫秒，1000 集群 33
  pass/s 约 0.07 核；Deployment 的 CPU 按 0.16 核实测 + 这 0.07 核估算（limit 2；request 250m，按约
  400 个集群的需要预留，接近目标规模时调到 1）。
- **实测**（`make scale`，一个命名空间、稳态周期 30 秒、假协议，ADR 0020 的索引之下）：300 集群 × 3
  成员 10.0 pass/s、平均 2.53 毫秒、40 秒窗口 1 次 LIST、池 1200 条、0 未命中、RSS 169 MiB；1000 集群
  33.3 pass/s、平均 2.56 毫秒、1 次 LIST、池 4000 条、0 未命中、队列深度 0、RSS 396 MiB、约 0.16 核
  （测试进程在窗口内的 CPU 时间）。
- **不可达集群的恢复变慢**：没有 Pod 变化的不可达集群，恢复应答最晚 2 分钟被注意到（原来 5 秒）；有 Pod
  事件时立即。退避表在 reconciler 内存里，进程重启或 leader 切换后从 5 秒重新开始。
- **超时的 pass 以错误返回**：超过 5 分钟的 reconcile 记一次错误并带退避重试；一次 S3 删除的 2 分钟上限
  在 5 分钟之内，不被截断。
- **约定**：租来的 `Protocol` 用完必须 `Close()`，`Close` 之后不能再调用；不 `Close` 的租用永远算在用，
  空闲回收收不走它。撞到自己 deadline 的租用归还时不回池，下一轮 pass 重新拨号。
- **空闲时限跟着稳态周期走**：空闲时限是 max(90 秒, 2 × 稳态周期)，没有单独的旋钮。稳态周期（ADR
  0018，默认 30 秒）调到 90 秒以上时，时限跟着变成它的两倍，连接在两轮 pass 之间不会被清扫，握手
  不回来；默认之下仍是 90 秒。
- **部分失联的集群仍是 5 秒重排队**，每轮为失联成员多付 3 秒，占着一个 worker：默认的 4 个 worker
  被约七个这样的集群占满，一次节点丢失可能留下更多失联成员时调大 `MaxConcurrentReconciles`。
- **怎么发现越界**：`etcd_operator_client_pool_entries` 贴近上限（默认 4096），或
  `etcd_operator_client_pool_evictions_total` 持续上涨——到了上限，内存允许就调大
  `--max-etcd-clients`，否则按 `--namespace` 拆；
  `controller_runtime_reconcile_time_seconds` 的最大值贴近 5 分钟——有 pass 在超时边缘；workqueue 深度
  持续大于 0——worker 被慢 pass 占满，健康集群的事件在排队。
- **更难的地方**：多了一个有生命周期的组件（随 manager 启停，只在 leader 上运行）；退避表是进程内状态，
  测试要注入 dialer 断言 `RequeueAfter` 序列；pass 可能在半途被取消，每一步写都必须幂等（本来就是规矩）。
- **复审触发**：目标规模超过 1000 集群 × 3 成员（连接池上限调到内存上限容不下，或 etcd RPC 的总量
  成为管理面的负载）；需要比 2 分钟更快地发现不可达集群的恢复；出现合法地超过 5 分钟的 pass。
