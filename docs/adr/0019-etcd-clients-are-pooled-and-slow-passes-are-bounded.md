---
status: accepted
---

# etcd 客户端进连接池复用，慢 pass 设界：并行告警探测、不可达退避与 reconcile 超时

## Problem

- **每轮 pass 重新握手**：主连接一次、告警探测每个成员一次，1 + m 条 etcd TLS 连接，用完即关。稳态
  1000 个集群每秒约 133 次握手，纯开销。
- **告警探测被失联成员拖住**：逐成员串行拨号，每个 10 秒超时（`protocolTimeout`）。一个有成员 endpoint
  死掉的集群一轮 pass 占住 worker 二十多秒；五六个这样的集群就占满默认的 4 个 worker，健康集群的事件
  排在后面。
- **不可达的集群每 5 秒重试一次**，每次等满超时：一个 etcd 整体不可达的集群是每 18 秒里 13 秒的 work，
  同样占着 worker，而它什么时候恢复 operator 并不知道。
- **一次 reconcile 没有总超时**：一个挂起的 API 调用会永久占住 worker。

## Decision

- **Protocol client pool**（`internal/etcd/pool.go`）：一个 `DialFunc`，包在 operator 自带的 dialer 外面。
  键 = 排序后的 endpoints + 身份（CA、证书、私钥）的 SHA-256；值 = 内层 dialer 开出的客户端与它最近一次
  归还的时间。`Dial` 返回的 `Protocol` 是一次租用，`Close()` 只归还、不关连接；调用方每个 dial 恰好
  `Close` 一次，现有代码已满足。空闲超过 90 秒的条目由随 manager 启停的清扫循环（每 30 秒一次）关闭并
  移除，manager 停止时全部关闭；条目超过 4096 时在获取路径上按 LRU 关闭最久未归还的；同一个键的并发
  获取只拨一次。只在调用方没有注入 `Dial` 时建池，注册为 manager 的 Runnable，需要 leader 选举：备机
  副本不持有 etcd 连接。指标注册在 controller-runtime 的 registry 里，无对象标签：命中、未命中、淘汰
  三个计数与当前条目数一个 gauge（`etcd_operator_client_pool_*`）。
- **告警探测并行**（`collectAlarms`）：主连接照旧问一次，然后对每个有 client URL 的列出成员并行拨号、问
  告警，各带 3 秒超时（`memberAlarmTimeout`，与成员 Status 探测同量级），结果去重；拨号失败的成员跳过。
  一个成员失联，这轮 pass 最多多等 3 秒。
- **Unreachable backoff**：只有实时 `MemberList` 失败算不可达。reconciler 内一张按 `EtcdCluster` 键的表
  记连续不可达的轮数 n，第 n 轮以 `memberRequeue × 2^(n-1)` 重排队，封顶 2 分钟（5、10、20、40、80、
  120、120…秒）；哪一轮 pass 可达就清零，集群 `NotFound` 时遗忘。它只是重排队提示，不是决策输入：Pod
  事件照旧立即唤醒集群。部分成员失联但 `MemberList` 成功的集群不退避，仍是 5 秒重排队——扩容时等
  learner 追上依赖它。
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
  留的，它们合法地长。只有告警探测需要短超时，所以只给它 3 秒。

## Consequences

- **内存有界**：连接池最多 4096 个客户端；1000 集群 × 3 成员是 1000 × 4（主连接加三个成员的告警探测）
  约 4000 个，在上限之下。超过上限时握手回来、最久未归还的连接被淘汰：那样的 fleet 应该按
  `--namespace` 拆分，不做标签分片。
- **不可达集群的恢复变慢**：没有 Pod 变化的不可达集群，恢复应答最晚 2 分钟被注意到（原来 5 秒）；有 Pod
  事件时立即。退避表在 reconciler 内存里，进程重启或 leader 切换后从 5 秒重新开始。
- **超时的 pass 以错误返回**：超过 5 分钟的 reconcile 记一次错误并带退避重试；一次 S3 删除的 2 分钟上限
  在 5 分钟之内，不被截断。
- **约定**：租来的 `Protocol` 用完必须 `Close()`，`Close` 之后不能再调用；不 `Close` 的租用永远算在用，
  空闲回收收不走它。
- **稳态周期不能越过空闲时限**：连接在两轮 pass 之间靠租用保活，稳态周期（ADR 0018，默认 30 秒）调到
  90 秒以上时，连接在下一轮之前就被清扫，每轮 pass 的握手回来——省握手与省 RPC 不能同时往上调。
- **部分失联的集群仍是 5 秒重排队**，每轮为失联成员多付 3 秒。
- **怎么发现越界**：`etcd_operator_client_pool_entries` 贴近 4096，或
  `etcd_operator_client_pool_evictions_total` 持续上涨——到了上限，按 `--namespace` 拆；
  `controller_runtime_reconcile_time_seconds` 的最大值贴近 5 分钟——有 pass 在超时边缘；workqueue 深度
  持续大于 0——worker 被慢 pass 占满，健康集群的事件在排队。
- **更难的地方**：多了一个有生命周期的组件（随 manager 启停，只在 leader 上运行）；退避表是进程内状态，
  测试要注入 dialer 断言 `RequeueAfter` 序列；pass 可能在半途被取消，每一步写都必须幂等（本来就是规矩）。
- **复审触发**：目标规模超过 1000 集群 × 3 成员（连接池上限不够，或 etcd RPC 的总量成为管理面的负载）；
  需要比 2 分钟更快地发现不可达集群的恢复；出现合法地超过 5 分钟的 pass。
