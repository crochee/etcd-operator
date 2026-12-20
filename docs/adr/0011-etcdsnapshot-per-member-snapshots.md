---
status: accepted
---

# EtcdSnapshot：按成员维度、由 snapshot-save Job 落地的运行期快照

`EtcdCluster.spec.snapshot` 只在 bootstrap 恢复（ADR 0003），运行中的集群没有任何备份能力：
operator 不在进程里执行 `etcdctl`，也挂不了 PVC。新增 `EtcdSnapshot` CR（namespaced，status
子资源）：**一个 CR = 一个成员的一份快照**。

- `spec.cluster`、`spec.member`、`spec.destination` 必填且创建后不可变（CEL）。
  `spec.destination` 恰好一个 `s3` 或 `pvc`：`s3` 复用 `EtcdS3Snapshot` 的形状
  （`bucket`/`key`/`endpoint?`/`region` 默认 `us-east-1`/`credentialsSecret`/`caCertSecret?`）；
  `pvc` 只写 `size` 与 `storageClassName?`，operator 为该快照新建 `<snapshot>-data` 的 PVC，
  带 `etcd.crochee.io/cluster`、`etcd.crochee.io/member`、`etcd.crochee.io/snapshot` 标签而**不设
  ownerRef**（数据必须比 CR 活得久），文件是 `snapshot.db`。PVC 不等 `Bound` 就创建 Job：
  `WaitForFirstConsumer` 的 StorageClass 要等 Job 的 Pod 调度才绑定 claim。
- `EtcdSnapshotReconciler` 是 `EtcdSnapshot` status 的唯一写入者，watch `For(EtcdSnapshot)`、
  `Owns(Job)`、`Owns(PersistentVolumeClaim)`。每轮先校验成员存在、未终止、属于该集群且 Ready
  （否则 `MemberUnavailable` 终态或 `MemberNotReady` 等待），再按集群串行（见下），收敛
  finalizer、PVC 目标与 Job，把 Job/Pod 状态映射为 `Running`/`Succeeded`/`Failed`，成功时从
  Pod 的 termination message（≤ 4KiB 的 `{"sizeBytes":…,"revision":…}`）取大小与修订。
- **一个 Job 跑 operator 镜像的 `snapshot-save` 子命令**，不是 `etcdctl`，也不在 reconciler
  里流式传输。Job 名字等于快照名，ownerRef 指向 `EtcdSnapshot`，标签是
  `etcd.crochee.io/member` 与 `etcd.crochee.io/snapshot=<snapshot>`、不带
  `etcd.crochee.io/cluster`（成员 Service 按 cluster 标签选 Pod，Job Pod 不能被选进成员
  endpoints），镜像取
  `Options.SnapshotAgentImage`（未配置则 `Failed` + `AgentImageMissing`），
  `/etcd-operator snapshot-save …`，`backoffLimit: 0`，`automountServiceAccountToken: false`，
  非 root；挂载 `<cluster>-admin` Secret 与 `<cluster>-trusted-ca` ConfigMap，S3 目标另挂凭据
  Secret（与可选 CA Secret），PVC 目标挂 `<snapshot>-data`。
- **端点用该成员自己的 client URL**：`https://<member>.<cluster>.<ns>.svc:2379`（以集群命名的
  headless Service 的每成员 DNS：成员 Pod 的 hostname/subdomain 与 server 证书 SAN 都覆盖它，
  见 ADR 0012）。agent 先用 `Status` 取 revision，
  再用 `Maintenance.Snapshot` 流式读出快照。快照由成员自己服务；它只读，不改成员配置。
- **S3 落盘方式是流式 SigV4 PUT**：stdlib 签名，`x-amz-content-sha256: UNSIGNED-PAYLOAD`，不落
  盘；prune 用 SigV4 DELETE。要求 S3 端点支持未签名 payload（AWS S3、MinIO 支持）。**PVC 目标**
  则每个快照一个由 operator 新建的 PVC（不复用用户已有 claim）。
- **集群级串行**：同一集群同一时刻至多一个 Job 在跑；按 `creationTimestamp` 再按名字排序，
  更早的 `Pending`/`Running` 快照挡住后来的，后者保持 `Pending` + `AnotherSnapshotRunning` 并
  requeue。没有共享锁或租约，顺序由列出同集群快照决定。每次 pass 至多写一次 status，且只在
  变化时写。
- `status.phase` 只有 `Pending`、`Running`、`Succeeded`、`Failed`；失败是终态，不重试，用户新建
  CR 重试。`status` 带 `reason`、`message`、`jobName`、`location`（`s3://<bucket>/<key>` 或
  `pvc://<claim>/snapshot.db`）、`sizeBytes`、`revision`、`startedAt`、`completedAt`。
- **定时备份在 `EtcdCluster.spec.backup`**：`every`（≥ `1m`）、`retention`（≥ 1）、
  `destination`（与 `EtcdSnapshot.spec.destination` 同形），三者全有或全无（CEL）。
  `EtcdClusterReconciler` 只在未 `paused`、未删除时运行该分支：到期判定不存时钟状态，取
  「该集群最新 scheduled 快照的创建时间 + `every`」，一个都没有则立即到期；到期为每个成员建
  一个 `etcd.crochee.io/scheduled=true` 的 `EtcdSnapshot`，名字
  `<cluster>-<member>-<tick 的 unix 秒>`（已存在则跳过），ownerRef 指向集群；pass 结束把
  `RequeueAfter` 收敛到下一个 due。
- **按成员保留与剪枝**：每个成员只为 `Succeeded` 的 scheduled 快照计数，按创建时间倒序保留最近
  `retention` 个；超出的 `Succeeded` 与已有更新 scheduled 快照的 `Failed` 快照先 patch
  `etcd.crochee.io/prune=true` 再删除。每个成员最新一份 scheduled 快照即使 `Failed` 也保留到
  下一个 tick：到期时间由「最新 scheduled 快照创建时间 + `every`」推算，剪掉它会让该成员立即
  再次到期、按 requeue 节奏反复重试。`Pending`、`Running` 等未完成（含尚未观测）的快照不剪、
  不占预算：删一个还在写的快照会丢掉备份，PVC 目标上还会让挂载中的 claim 删不掉（Job 拥有者
  finalizer 等 claim 消失、claim 等 Pod 停、Pod 等 Job 删，死锁）。手工建的 CR 永不被剪。
- **finalizer 顺序与用户删除保留数据**：finalizer `etcd.crochee.io/snapshot-data` 在外部数据
  存在前加；删除中若带 `etcd.crochee.io/prune=true`，先删该快照的 Job 并等它的 Pod 都消失
  （Pod 还在写时删数据会与流式 PUT 竞态留下孤儿对象，挂载中的 claim 也删不掉），再删 S3 对象
  或删 PVC（claim 仍在终止就保留 finalizer 并 requeue），确认数据没了才放行 finalizer；用户
  手工删除不带该 annotation 时只释放 finalizer，**不碰数据**，`status.location` 是留存定位
  信息。删除 `EtcdCluster` 时它拥有的 scheduled `EtcdSnapshot` 与 Job 随 ownerRef 级联回收，
  S3 对象保留；PVC 不设 ownerRef，数据只由显式 prune 或 retention 回收。
- **恢复路径不变**：仍只有 bootstrap 的 `spec.snapshot.s3`；本特性不提供从 `EtcdSnapshot` 恢复。

## Considered Options

- **operator 进程内流式读快照并直写 S3/PVC（否决）**：operator 进程挂不了 PVC，长传输会占住
  reconcile worker 与内存，重试语义与 Job 生命周期纠缠。
- **Job 里跑 `etcdctl snapshot save`（否决）**：违反「operator 不 exec etcdctl」约束；镜像里要
  另带与成员版本锁步的 etcdctl；agent 还能用 `Maintenance.Snapshot` 直接流式上传，不落临时盘。
- **S3 上传先落盘再 PUT（否决）**：需要与快照等大的临时存储，和流式读出重复一份数据；流式
  PUT 用 `UNSIGNED-PAYLOAD` 避免二次哈希与缓冲，代价是端点须支持它。
- **一个 PVC 装多份快照 / 复用用户已有 claim（否决）**：命名冲突与容量/清理边界复杂；每个
  快照一个 claim 使命名、size、标签归属与 prune 一对一，语义清楚。
- **集群级共享锁/租约协调并发（否决）**：快照顺序只需要确定性排队，列出同集群未完成快照按
  creationTimestamp 排即可；少一个需要清理的协调对象。
- **失败自动重试（否决）**：成员不可用或 agent 失败重试只会长时间挡住同集群后续快照；失败即
  终态，由用户新建 CR 重试。
- **剪枝时直接删 CR 由 controller 推断数据删除（否决）**：无法区分用户误删与保留策略回收；显式
  `etcd.crochee.io/prune=true` annotation 让「删 CR 留数据」成为默认。

## Consequences

- 快照期间 `Maintenance.Snapshot` 会给目标成员带来 IO 压力；集群级串行是唯一缓解，不做限流或
  leader 迁移。
- S3 流式上传要求 S3 兼容端点支持 `UNSIGNED-PAYLOAD`。
- 用户删除 `EtcdSnapshot` 默认保留 S3 对象或 PVC，回收存储要显式 prune 或由 scheduled retention
  执行；PVC 目标的 claim 不设 ownerRef，删 CR 后仍以同名、带快照标签留在命名空间，需用户自己
  清理（或使用 scheduled 快照的 retention）。
- 恢复仍是 bootstrap-only（ADR 0003）：运维从 `status.location` 取到对象后，把它写进新集群的
  `spec.snapshot.s3` 恢复。
- 测试缝：envtest 用假 Job/Pod 状态与 `httptest` 假 S3 覆盖 controller；agent 单测覆盖 SigV4
  PUT/DELETE 与终止消息；kind e2e 只覆盖 PVC 目标（不伪造 S3 服务）。
