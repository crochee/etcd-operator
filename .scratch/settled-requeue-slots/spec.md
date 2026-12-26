# 稳态周期按名字落槽位：一个重启后的 fleet 在一个周期内自己摊平

Status: ready-for-agent

## Problem Statement

**Settled requeue** 是一个固定时长（默认 30 秒）。一群一起创建的集群、以及一次 operator 重启之后的
整个 fleet，所有 pass 都落在同一秒回来：

- 实测（150 个集群 × 3 成员，真 manager，周期 10 秒，不做任何手工摊开）：35 秒里 29 秒是 0，另外 6
  秒里三次突发各 150 个 pass、每次都在 200 毫秒内；Client CA Secret 的 LIST 也落在同一秒。
- `make scale` 的数字之所以是平的，是因为测试自己先把 fleet 手工摊开了（测试注释写明「一次起来的
  fleet 会让所有集群在同一秒回来」）。生产里每次重启后就是测试刻意避开的那种锁相 fleet。
- 按已有均值算术：每周期约 0.16 核 × 30 秒 ≈ 4.8 核·秒，在 2 核限额下至少 2.4 秒双核打满；全是
  `spec.ca.issuerRef` 的 fleet 是 3,000 个 GET 挤在同一窗口（约 1,250/s 对均值 100/s）。

加一个随机抖动会让平均周期变长、告警延迟上界变成两个周期，与 ADR 0021 保持 30 秒的理由冲突。

## Solution

一个已收敛对象的重新入队时间落在稳态周期里由它的**名字**决定的一个槽位上：

- `wait = (slot − now mod period) mod period`，为 0 时取整个周期；
- `slot = hash(namespace/name) mod period`（FNV-1a，与分片键用的哈希一致，跨进程确定）；
- 同一对象总是同一个槽位；不同名字在周期内铺开；重启后一个周期内 fleet 自己摊平，不需要测试手工
  摊开。

周期、告警延迟上界（一个周期）、**Client CA Secret** 的两个周期上界都不变。在 `Options.Now` 下可
确定性测试。

## User Stories

1. 作为运维，我想 operator 重启或一批集群同时创建后，各集群的稳态 pass 在一个周期内摊到全周期，
   以便 API server 与 etcd 不挨一次同秒突发。
2. 作为运维，我想告警处置的最长延迟仍是一个稳态周期，以便摊平不拿告警延迟换。
3. 作为运维，我想 Client CA Secret 的变化仍最晚两个周期被看到，以便信任包的新鲜度不变。
4. 作为运维，我想稳态周期仍是 30 秒（etcd RPC 与告警探测节奏不变），以便这次改动只改相位不改频率。
5. 作为读代码的人，我想槽位由对象名确定，以便同一个对象总是同一个槽位、跨重启不变，且测试可预测。
6. 作为维护者，我想槽位计算是纯函数，以便不用起环境就能把边界测完（在槽位上、跨周期、相邻名字）。
7. 作为维护者，我想 `make scale` 不再手工摊开 fleet，以便它测的是真实的重启后形状。

## Implementation Decisions

- **纯函数 `settledWait(name, period, now)`**：返回 `(0, period]` 内的等待时长；`name` 是
  `namespace/name`；哈希用标准库 FNV-1a 64 位（与分片键一致），取模 `period` 纳秒；结果恰为 0 时
  返回整个 `period`；`period` 小于 1 秒时按 1 秒截断（与 **Settled requeue** 的下限一致）。
- **四处重新入队改用它**：集群 Ready、集群 **Scale to zero**、删除中且被别的 finalizer 持有
  （**Finalizer hold**）、成员模板无效时的成员重新入队。其余重新入队（5 秒等变更、etcd 不可达退避、
  成形等待）不变。
- **不动周期**：默认 30 秒不变；`SettledRequeue` 为零取默认、下限 1 秒不变；告警探测节奏与
  Client CA TTL 不变。
- **不动的东西**：不加跨副本协调（每个副本对同一对象算出同一个槽位，分片下谁拥有它都是同一槽位）；
  不在 `RequeueAfter` 上加随机抖动（会拉长平均周期）；不改 `make scale` 的窗口与预算。
- **测试调整**：断言「重排队等于整个周期」的现有测试改成断言「落在 `(0, period]` 且等于该对象的
  槽位」；scale 测试里的 `spread()` 手工摊开删除；fleet 断言「一周期内摊开」而不是「同一秒回来」。

## Testing Decisions

- 好测试断言外部可见的重新入队时长，不断言内部怎么哈希。
- **纯函数缝**：`settledWait` 表驱动——在 `(0, period]` 内、由名字确定、一组名字铺开覆盖周期、
  `now` 恰在槽位上时等整个周期、`period < 1s` 截断、跨周期边界。
- **Reconcile 重排队缝（现有 harness，固定 `Options.Now`）**：四处站点各测一个槽位值；零写、零 API
  请求的稳态断言保持。
- **scale 测试缝**：`spread()` 删除；小规模 `make scale` 证明未摊开的 fleet 在一周期内摊平，稳态预算
  仍通过。
- 每个票据先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、
  `crapper .`、`dryer .` 全绿才算完成。

## Out of Scope

- 改稳态周期默认值或告警探测节奏。
- 随机抖动（加性随机延迟）。
- 改 Client CA Secret 的 TTL 或两个周期上界。
- 改分片键或环。
- 全量 `make scale` 的部署资源重算（这次不改稳态成本，只改相位）。

## Further Notes

- 实测的突发形状：150 集群 × 3 成员、周期 10 秒，35 秒内每秒 pass 数
  `0 0 0 0 0 0 0 0 27 123 0 0 0 0 0 0 0 0 26 124 0 0 0 0 0 0 0 0 16 134 0 0 0 0 0`；
  摊开后是平的 15/s。
- 槽位公式与分片键用同一种哈希（FNV-1a 64 位）但映射不同：分片键决定副本，槽位决定周期内相位。
- 与 ADR 0021 一致（保留周期与延迟上界），不重开。
