# 04: PVC 目标与 prune 删数据

**What to build:** PVC 目标的快照由 operator 新建 PVC、Job 挂载写入并成功；带 prune annotation 删除时数据被删（S3 对象或 PVC）之后 finalizer 才释放。

**Blocked by:** 03

**Status:** resolved

- [ ] pvc 目标：新建名为 `<snapshot>-data` 的 PVC（带 cluster/member/snapshot 标签，不设 ownerRef；不等 Bound 就建 Job），Job 挂载它，`status.location` 为 `pvc://<claim>/snapshot.db`
- [ ] 成功路径的 status 与 S3 目标一致（phase、sizeBytes、revision）
- [ ] 带 prune annotation 删除 S3 目标 CR 时发出 SigV4 DELETE 后放 finalizer；删除失败则保留 finalizer 并重试
- [ ] 带 prune annotation 删除 PVC 目标 CR 时 PVC 被删后放 finalizer
- [ ] 不带 prune annotation 的删除不删数据
