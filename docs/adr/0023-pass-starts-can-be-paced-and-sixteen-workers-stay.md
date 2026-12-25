---
status: accepted
---

# pass 的起始速率可以限流，量完 16 个 worker 不动

## Problem

- ADR 0022 量到：PKI 事件唤醒 pass 之后，1000 个三成员集群同时创建的风暴里，32 和 64 个 worker 会把
  envtest 的控制面打饱和（132 和 46 个 pass 出错、watch 断开），16 个 worker 干净。留下的假设是：一簇
  事件让多少 pass 同时开始，就有多少并发写，先饱和的是 API server；把 pass 的起始摊平，16 以上就站得住。
- ADR 0022 把「全局限流」记为未做：controller-runtime 的 workqueue 默认只有每项的指数退避，没有全局
  速率。

## Decision

- **`--max-reconciles-per-second`（`Options.MaxReconcilesPerSecond`，默认 0 = 不限）**：每个 controller
  一个 pacer，pass 的起始一个间隔一个（突发 1），出队时等令牌——worker 取出队首的项后等自己的轮次再
  开始（`internal/etcd/queue.go`）。默认不限，三个 controller 的队列仍是 controller-runtime 的默认队列，
  行为一点不变。
- **16 个 worker 不动。** 量完：限流不能让 16 以上站住（见下）。
- 这个开关留给需要把一簇事件压在更弱的 API server 之下的部署，不是提吞吐的手段。

## Considered Options

- **controller-runtime 的 `Options.RateLimiter`（每项退避 + 全局桶的 `MaxOfRateLimiter`）（否决）。** 它
  只在 `AddRateLimited` 时被问，即出错的 pass 和 `Requeue`（v0.25.3
  `pkg/internal/controller/controller.go:490,509`）；对象的事件走 `Add`，优先队列立刻入队
  （`pkg/handler/enqueue.go:92`）。量到的失败正来自事件唤醒，所以它看不到要摊平的东西。
- **入队侧限流（否决）。** 成形期一个集群有 5 到 10 个事件，每个事件占一个令牌：要么令牌被重复事件
  浪费（有效速率随事件重数下降），要么自己再做一遍去重和等待堆。
- **在 Reconcile 里等令牌（否决）。** 占用 pass 的 `ReconciliationTimeout`，而且是 reconcile 里的阻塞。
- **出队侧（采用）。** 令牌只花在真正开始的 pass 上；队列的去重、延迟和重试语义不变；等待不超过一个
  间隔，关闭时最多被拖一个间隔。

## Measured

`make create`，1000 个三成员集群同时创建，Pod 建好 10 秒后应答，envtest 的控制面和测试进程在同一台
机器上。「在途」是 cluster controller 的 worker 忙时折算的并发 pass 数。

| worker | 起始速率 | 全部 Ready | cluster pass | 平均 pass | 在途 | 结果 |
|---|---|---|---|---|---|---|
| 16 | 不限 | 1m26s | 186/s | 75ms | 14 | 干净 |
| 16 | 300 | 1m34s | 165/s | 72ms | 12 | 干净，慢 10% |
| 32 | 不限 | 没跑完 | — | — | — | 132 个 pass 出错（ADR 0022） |
| 32 | 190 | 1m55s | 147/s | 102ms | 15 | 干净 |
| 32 | 300 | 1m32s、1m33s | 180/s | 119ms | 21 | 干净，两次 |
| 32 | 400 | 1m43s | 167/s | 156ms | 26 | 干净 |
| 64 | 不限 | 2m15s | — | 325ms | — | 46 个 pass 出错（ADR 0022） |
| 64 | 400 | 3m53s | 86/s | 668ms | 58 | 1 个 pass 出错，替身超时 |
| 64 | 400 | 1m28s | 216/s | 214ms | 46 | 干净 |
| 64 | 800 | 1m23s | 228/s | 216ms | 49 | 干净 |
| 64 | 800 | 459/1000 | — | — | — | API server 超时，风暴中止 |

- **限流确实消掉了 32 个 worker 的失败**（132 个出错的 pass → 4 次运行 0 个），但没有换来速度：最好
  1m32s，比不限的 16 个 worker 慢 7%。
- **吞吐跟着在途数走，不跟着 worker 数走**：14 个在途 186/s，21 个 180/s，26 个 167/s，46 到 49 个
  216 到 228/s——pass 时长从 75ms 涨到 215ms，只多出 16% 到 23% 的吞吐，而 64 个 worker 的 4 次运行
  里失败了 2 次。
- **16 个 worker 配一个高于自然速率的限流也变慢**（1m34s，−10%）：自然速率是平均值，簇被削平了。

## Consequences

- **默认行为不变**：0 = 不限。
- **开了限流之后**：队列是经典 workqueue，没有优先队列（三个 controller 都不用优先级）；等令牌的
  时间算进 `workqueue` 的处理时长，已取出等令牌的项不在队列深度里。
- **代价是积压延迟**：N 个等待的对象在 N / 速率 秒后才第一次被看；leader 切换后的首次全量观察也是
  这个时间。
- **收益是上限**：一簇事件对 API server 的并发写入有了上界。限流不是吞吐手段。
- **局限**：数字是这台机器的（控制面、替身和测试进程挤在一起），不是生产的；生产上要重量的，是
  真集群的 1000 集群创建和 API server 侧的 APF 配额。
- **复审触发**：在真集群上量到 1000 集群的创建风暴；或 operator 拿到专门的 APF 优先级。
