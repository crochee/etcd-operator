# 01: paused pass 结束时关闭它打开的协议客户端

**What to build:** `EtcdCluster` 处于 `Paused` 时，每一轮 reconcile 都会经 `observeOnly` → `refresh` 打开一个 etcd 协议客户端，但从不关闭：未暂停的 `run` 在 `refresh` 之后用 `defer` 关闭，paused 这条路径没有。paused 集群每被触发一次 reconcile（成员或 Pod 事件、周期 resync）就泄漏一个客户端及其 gRPC 连接，直到进程重启。修好之后，paused 的一轮 reconcile 无论从哪条路径返回，都关闭它自己打开的客户端，与未暂停的 pass 一致；没有拨号成功时什么都不关。

**Blocked by:** None (can start immediately)

**Status:** resolved

- [x] `observeOnly` 在 `refresh` 之后的所有返回路径上关闭本轮打开的协议客户端；`run` 的行为不变
- [x] 没有可拨的 endpoints 或拨号失败时不关闭任何东西，也不 panic
- [x] 关闭失败不影响这一轮写出的状态与重排（关闭失败不是可重试的错误）
- [x] 现有 paused 行为测试断言这一轮打开的协议客户端全部被关闭（打开数等于 `Close` 调用数）
- [x] `make fmt vet lint test manifests` 无 diff、`go mod tidy -diff` 为空；`crapper .` 与 `dryer .` 通过

## Comments

- 2026-12-22：来自对 `membership-and-pod-state-modules` 的 code review（Spec 评审顺带提到，未计入发现）。已在 `834173f` 与其父提交 `6a1c7fd` 上核实：paused 路径没有关闭，未暂停路径有；改动前就存在。
- 2026-12-22：实现为 `pass.closeProtocol()`，`run` 与 `observeOnly` 各自 `defer`。验收第 4 条从「`Close` 恰好一次」改成「打开数等于关闭数」：paused 的一轮除 refresh 的客户端外，还为每个已列出成员各开一个客户端探测告警，这些本来就关；按总数断言才能区分泄漏的那一个。
