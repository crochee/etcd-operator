# 03: 保留数据不可用时拒绝，确认后才建空集群

**What to build:** 运维从 0 扩容时，如果保留的 data claim 不在了、或者起来的 etcd 报告的 cluster ID 与锁存的不一致（数据没保住），算子拒绝继续并报条件，不删任何东西；运维在 `EtcdCluster` 上打确认注解后，才允许按 seed bootstrap 建一个空集群。

**Blocked by:** 02 从 0 扩容在保留数据上恢复原成员

**Status:** ready-for-agent

- [ ] 保留的 claim 不存在或正在删除 → 不创建成员、不起 Pod，集群报稳定 reason 的条件
- [ ] 成员起来后实时 cluster ID 与 `status.clusterID` 不一致 → 停止后续动作（不加成员、不动数据），报条件说明数据没保住
- [ ] 拒绝路径不删除任何 claim、Pod 或成员
- [ ] 打了确认注解后按 seed bootstrap 建空集群，`status.clusterID` 按新集群重新锁存
- [ ] 没有保留 claim 记录（从未缩到 0）时行为不变
- [ ] 第二次 reconcile 不产生任何写入
