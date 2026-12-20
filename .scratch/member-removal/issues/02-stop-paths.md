# 02: 停止路径迁移到 Member removal

**What to build:** 给 **Member removal** 模块加 stop 操作（永不调用 etcd，只打 `removed-from-etcd` 标记并按规则前景删除），把三个不走协议 `MemberRemove` 的路径（缩容到 0 的停止、接受空集群、删除 `EtcdCluster`）迁移过来，删掉各自复制的「打标记 + 前景删除」；保留 claim 的改挂留在 **Retained data claim** 领域，保持 ADR 0014 的一轮一动作。

**Blocked by:** 01 Member removal 模块与协议移除路径

**Status:** ready-for-agent

- [ ] stop 操作永不发起 etcd 调用；打标记；`EtcdMember` 不是删除中时前景删除
- [ ] 缩容到 0 仍先保留 `data` claim（ownerRef 改挂 `EtcdCluster`、保留标记、`status.retainedDataClaim`），下一轮 stop 成员；一轮只做一个动作
- [ ] 接受空集群仍丢弃保留 claim、清空 `status.retainedDataClaim` 与 `status.clusterID`、停掉受管成员
- [ ] 删除 `EtcdCluster` 仍对所有成员 stop，随后删除集群 Secret 并释放 cluster finalizer；保留 claim 随 ownerRef 被 GC
- [ ] 三处不再各自复制「打标记 + 前景删除」
- [ ] stop 的模块接口测试覆盖：etcd 零调用、标记、删除、删除中不重复删除
- [ ] 现有 envtest 行为测试（缩容到 0、从 0 恢复、拒绝与接受空集群、删除级联、手工成员）原样通过
- [ ] `make fmt vet lint test manifests` 无 diff、`go mod tidy -diff` 为空
