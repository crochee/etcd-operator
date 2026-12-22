# paused pass 关闭协议客户端；recreate token 不复用

Status: resolved

## Problem Statement

两个改动前就存在的缺陷，在对 `membership-and-pod-state-modules` 的 code review 中发现：

- `EtcdCluster` 处于 `Paused` 时，每一轮 reconcile 都经 `observeOnly` 打开一个 etcd 协议客户端，但从不关闭；
  未暂停的 pass 有 `defer` 关闭。paused 集群每被触发一次 reconcile（成员或 Pod 事件、周期 resync）就泄漏
  一个客户端及其 gRPC 连接，直到进程重启。
- 成员恢复 Ready 时 `status.recreateCount` 归零，但成员上的 `restart-token` annotation 与它 Pod 上的同名
  annotation 仍停在 `recreate-N`。下一段不应答里 recreate ladder 的第一次请求又是 `recreate-1`，
  `bumpRestart` 发现 token 相同就不 patch，成员 controller 认为 Pod 已带着这个 token，不重建；下一轮才用
  `recreate-2` 真正重建。一级重建预算被白白吃掉，成员比 `maxRecreates`（默认 3）早一级被替换。

## Solution

- paused 的 pass 与未暂停的 pass 一样，在观测之后的所有返回路径上关闭本轮打开的协议客户端。
- recreate token 的编号只增不减：取「预算已用数」与「成员当前 token 编号加一」中较大的一个，预算归零后的
  第一次请求也会让成员 controller 真的重建 Pod。

## User Stories

1. 作为运维，我想让 paused 的 `EtcdCluster` 不随 reconcile 次数泄漏 etcd 连接，以便长期暂停的集群不拖垮进程。
2. 作为运维，我想让 recreate ladder 的每一级请求都对应一次真实的 Pod 重建，以便成员不会比 `maxRecreates` 早一级被替换。
3. 作为维护者，我想让这两处修复各有一个回归测试，以便以后的重构不会再把它们带回来。

## Implementation Decisions

- `pass.closeProtocol()`：关闭本轮打开的客户端；`run` 与 `observeOnly` 各自 `defer` 它。没有可拨的 endpoints
  或拨号失败时不关任何东西；关闭失败不是可重试的错误。
- `nextRecreateToken(member, count)` 住在成员 annotation 协议模块里：它写 token，也读成员当前 token 的编号；
  `bumpRestart` 的幂等判断与 ladder「先写计数、再 bump token」的顺序不变。
- token 的编号不再等于 `status.recreateCount`（成员可以带 `recreate-6` 而 `recreateCount: 1`）；没有别处解析它。
- 不新增 annotation、status 字段或 ADR。

## Testing Decisions

- envtest + 脚本化协议（`internal/etcd` 现有 harness）：paused 的一轮断言「打开的协议客户端数 = `Close`
  调用数」；预算归零后连续三次请求各重建一次 Pod，第四次超时才替换成员。
- annotation 模块单测：`nextRecreateToken` 的四个用例（无 token、预算领先、预算归零落后、非 recreate 的 token）。
- 只断言外部行为（协议调用序列、Pod 身份、成员 status），不断言实现细节。

## Out of Scope

- 未暂停 pass 的其他协议客户端（例如为每个已列出成员单独拨号的告警探测）——它们本来就关。
- recreate ladder 的预算、超时与替换规则。

## Further Notes

- 两张票：`issues/01-close-protocol-client-on-paused-pass.md`、`issues/02-recreate-token-after-count-reset.md`，均已 resolved。
- 来源：对 `membership-and-pod-state-modules` 的 code review（Spec 评审顺带提到），在 `6a1c7fd` 上已核实。
