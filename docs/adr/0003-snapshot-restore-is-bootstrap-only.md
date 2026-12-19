---
status: accepted
---

# S3 快照只用于新集群 bootstrap 恢复

设计文档里的「成员快照种子 → `MemberAddAsLearner`」路径在 etcd 协议上不成立：
`etcdctl snapshot save` 只导出 bbolt 数据文件与 8 字节 hash，不含 cluster ID / member ID；
`etcdutl snapshot restore` 生成全新的 cluster ID 与 member ID（Cozystack 文档：
"A restored cluster gets a fresh etcd cluster ID"），而本地已有 WAL 的成员直接使用 WAL
中的 cluster ID，与运行中集群的 peer 握手以 cluster ID mismatch 失败。运行中集群的大数据集
扩容只能靠 learner 流式追赶，不能用外部恢复快照绕开（可调 `--snapshot-count` 控制快照频率）。

因此 `spec.snapshot`（S3 桶 + 精确对象 key + 凭据 Secret，可选 CA Secret）只在
`status.clusterID` 为空时作用于种子成员（ordinal 0）：initContainer `install-tools` 从 operator
镜像把二进制拷进共享 emptyDir，`restore` 用目标版本的 etcd 镜像运行 `snapshot-restore`
（stdlib SigV4 下载、`<data-dir>/member` 存在即幂等跳过、用 `etcdutl` 恢复），然后种子以单成员
新集群启动，其余成员照常 learner 加入。`clusterID` 锁存后不再渲染 initContainer。

## Considered Options

- **按原文档做成员快照种子**：不可实现，且在 `MemberList` 里留下幽灵成员。
- **只做外部快照恢复（bootstrap，选定）**：与 Cozystack 生产验证路径一致，etcd 版本与 `etcdutl` 通过 etcd 镜像锁步；完全不需要调整 etcd 运行参数。
- **不做快照**：最简单，但用户要求 S3 恢复能力，且灾难恢复需要它。

## Consequences

- 恢复路径保持 bootstrap-only，与运行期备份 `EtcdSnapshot`（ADR 0011）无关：从 `EtcdSnapshot` 恢复仍不在本模块范围内，新集群只能通过 `spec.snapshot.s3` 在首次启动时恢复。
- 恢复出来的快照若带 auth，必须已包含 operator 的 `etcd-admin`（或关闭 auth），文档注明。
- 下载使用节点临时盘的 emptyDir；超大快照占节点临时存储，需注明容量规划。
- 不再需要「快照新鲜度预检」：bootstrap 恢复是有意的时点恢复。
