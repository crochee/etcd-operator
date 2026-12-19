# 成员状态不再显示 leader

Status: ready-for-agent

## Problem Statement

`EtcdMember.status.leader`（`kubectl get etcdmembers` 的 `Leader` 列）和
`EtcdCluster.status.members[].leader` 把 leadership 显示成成员的一个属性，但它是瞬时的：

- etcd 在优雅关闭时主动转移 leadership（`TryTransferLeadershipOnShutdown`），超时选举会换，
  算子自己在移除/重启成员前也 `MoveLeader`；两轮 reconcile 之间这个值就是旧的。
- 各成员的 `Status` 探测是并发的，转移过程中一轮里可能两个 leader 或一个都没有；
  还没学到新 leader 的成员会报旧 leader。
- etcd 不可达时这一轮把所有成员写成 `leader=false`，健康的集群看起来像没有 leader。

用户看到的是「成员有一个叫 leader 的属性」，会被误导。

## Solution

从 `EtcdMember.status` 与 `EtcdCluster.status.members[]` 都删掉 `leader`，去掉 `etcdmembers` 的
`Leader` printer column。内部协议的 `Member.Leader`（实时探测结果）保持不变：移除前的 `MoveLeader`、
roll 的顺序、leader 优先的版本与 defragment 顺序都照旧。

## User Stories

1. 作为运维，我不想在 `kubectl get etcdmembers` 里看到一个会随时过时的 `Leader` 列，以免据此做判断。
2. 作为运维，我不想在 `EtcdCluster.status.members[]` 里看到同一份误导信息。
3. 作为平台开发者，我想让状态只包含稳定的事实，以便消费方不会读到瞬时值。
4. 作为平台开发者，我想让 leadership 仍然驱动算子的决策（移除前转移、roll 顺序），以便行为不变。

## Implementation Decisions

- 删除 `EtcdMemberStatus.Leader`、`EtcdClusterMember.Leader` 与 `etcdmembers` 的 `Leader` printer column；
  重新生成 CRD。
- 停止在状态里写 leader：成员状态同步、终止中成员的状态、集群成员列表、实时刷新失败时的探测回写，
  都不再写这个字段。
- 内部 `Member`（协议层）的 `Leader` 不变；由状态构造 `Member` 的两处不再填它（它们也不用它做判断）。
- 不新增替代字段；要看谁在 leader，去 etcd 自己的 `endpoint status`。

## Testing Decisions

- **CRD schema 测试**（`schema_test.go`）：`etcdmembers` 的 printer columns 不再含 `Leader`；
  集群与成员状态里不再出现 `leader` 字段。
- **envtest + 脚本化协议**（`internal/etcd` 现有 harness）：脚本把某成员设成 leader，
  断言移除前仍发生 `MoveLeader`、roll 仍把 leader 放最后，而状态里不再有 leader 字段。
- 只断言外部行为（对象、协议调用序列），不断言实现细节。

## Out of Scope

- 内部协议层的 `Member.Leader`。
- 任何替代的 leader 展示（例如 condition、注解、事件）。
- `status.version` 取自 leader 的行为。

## Further Notes

- 这是 v1alpha1 的状态字段删除：读 `.status.leader` 的消费方需要同步改；`kcm` 不在本仓库，
  实现时需在票据里标注这一条待确认项。
- `GLOSSARY.md` 与 `AGENTS.md` 里描述 `kubectl get etcdmembers` 列的地方需要同步。
