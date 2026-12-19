# 03: EtcdSnapshotReconciler（S3 路径）

**What to build:** 手工建一个 S3 目标的 `EtcdSnapshot`，operator 给它加 finalizer、创建 Job，Job 成功后 CR 变 `Succeeded` 并记录 size、revision 与 location；同一集群同一时刻只跑一个快照；成员不 Ready 时等待；成员终止或不存在时失败；用户删除只放 finalizer、不碰 S3。

**Blocked by:** 01, 02

**Status:** resolved

- [ ] 快照 CR 带 finalizer 后创建 Job（名字 = 快照名、ownerRef 指向 EtcdSnapshot、镜像取 `SnapshotAgentImage`、挂载 admin Secret 与信任包与凭据 Secret、`backoffLimit: 0`、不挂 SA token、非 root）
- [ ] Job 成功且有 termination message 时 status 为 `Succeeded`，`sizeBytes`/`revision`/`location`/`completedAt` 正确
- [ ] Job 失败时 status 为 `Failed`（终态，不重试）
- [ ] 同集群第二个快照在第一个未完成时保持 `Pending` / `AnotherSnapshotRunning`
- [ ] 成员不 Ready 时 `Pending` / `MemberNotReady`；成员终止或不存在时 `Failed` / `MemberUnavailable`
- [ ] 用户删除 CR 时 finalizer 释放且 S3 无请求
- [ ] settled 后零写入；RBAC marker 与 `rbac_test` 覆盖 etcdsnapshots 与 jobs
