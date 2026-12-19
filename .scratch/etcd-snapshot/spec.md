# EtcdSnapshot：按成员维度的快照

Status: resolved

## Problem Statement

运维需要对运行中的 etcd 集群做数据备份。现在仓库只有 bootstrap 一次性恢复输入
`EtcdCluster.spec.snapshot.s3`（ADR 0003），没有任何运行期备份能力：既不能对某个成员取一份
快照，也没有保留策略。`etcdctl` 不在 operator 里执行（AGENTS 约束），而 operator 进程本身
挂不了 PVC，所以「备份到 PVC」这件事目前无法表达。

## Solution

新增 `EtcdSnapshot` CR（`etcd.crochee.io/v1alpha1`）：一个 CR = 一个成员的一份快照。

- 新的 `EtcdSnapshotReconciler` 为每个快照创建一个 Job，Job 跑 operator 镜像的
  `snapshot-save` 子命令，用 `client/v3` 的 `Maintenance.Snapshot` 从**该成员自己的 client
  URL** 流式读出快照，写到目标：S3（stdlib SigV4 PUT）或 operator 为该快照新建的 PVC。
  reconciler 只创建 Job、读 Job/Pod 状态，不在 reconcile 里流式传输。
- `EtcdCluster.spec.backup` 声明周期（`every`）、保留数（`retention`）与目标；
  `EtcdClusterReconciler` 到期为**每个成员**建一个带
  `etcd.crochee.io/scheduled=true` 标签的 `EtcdSnapshot`，并按成员保留最近 N 个，
  超出的先打 `etcd.crochee.io/prune=true` 再删除——快照 controller 据此删掉 S3 对象 / PVC
  后才放行 finalizer。
- 用户手工删除 `EtcdSnapshot` **不删数据**（`status.location` 是留存定位信息）。
- 恢复路径不变：仍只有 bootstrap 的 `spec.snapshot.s3`。

## User Stories

1. 作为运维，我想手工为一个成员建一份快照到 S3，以便在做危险操作前留一份可用的数据。
2. 作为运维，我想把快照存到 PVC（operator 按 `size`/`storageClassName` 新建），以便集群没有 S3 时也能备份。
3. 作为运维，我想在 `EtcdCluster.spec.backup` 里写 `every: 6h` 与 `retention: 5`，以便每个成员自动保留最近 5 份快照。
4. 作为运维，我想在 `kubectl get etcdsnapshots` 里看到 Cluster、Member、Phase、Size、Age，以便一眼看清备份是否成功。
5. 作为运维，我想从 `status.location`、`status.sizeBytes`、`status.revision` 知道这份快照在哪、多大、对应哪个修订，以便恢复时取用正确的对象。
6. 作为运维，我删除一个 `EtcdSnapshot` 时数据要留在 S3/PVC 里，以便我误删 CR 不丢备份。
7. 作为运维，我想让保留策略真正回收存储（删 S3 对象、删 PVC），以便备份不会无限增长。
8. 作为运维，我不想让多个快照同时压同一个集群：整个集群同一时刻只跑一个快照，其余排队（`Pending` / `AnotherSnapshotRunning`）。
9. 作为运维，成员不 Ready 时快照应等待（`Pending` / `MemberNotReady`），成员正在被移除或已不在 etcd 中时快照应失败并给出稳定 reason（`MemberUnavailable`）。
10. 作为运维，快照失败就是失败（终态，不重试），以便我新建一个 CR 重试而不是让失败的 Job 一直重试。
11. 作为运维，集群 `paused` 时不应产生新快照、也不应剪枝，以便我在维护窗口里完全冻结变更。
12. 作为运维，删除 `EtcdCluster` 时它的 `EtcdSnapshot` 与 Job 应被级联回收，而快照数据（S3 对象与 PVC）保留，以便集群下线不丢备份。
13. 作为运维，快照只读、不改 etcd 成员配置，以便备份不影响 quorum。
14. 作为平台开发者，我想让 `EtcdSnapshot` 遵循「一个 CR 一个 controller」，以便它的状态只有 `EtcdSnapshotReconciler` 写。
15. 作为平台开发者，我想让 `EtcdSnapshot` 的目标在创建后不可变，以便一份快照不会跑到别处去。

## Implementation Decisions

**API（`api/v1alpha1`）**

- `EtcdSnapshot`（namespaced，status 子资源，printer columns：Cluster、Member、Phase、Size、Age）。
- `spec.cluster`、`spec.member`：成员名（`<cluster>-<ordinal>` 或手建成员名），必填、不可变。
- `spec.destination`：恰好一个 `s3` 或 `pvc`（CEL），创建后不可变。
  - `s3` 复用 `EtcdS3Snapshot` 的形状：`bucket`、`key`、`endpoint?`、`region`（默认 `us-east-1`）、
    `credentialsSecret`、`caCertSecret?`。
  - `pvc`：`size`（Quantity）、`storageClassName?`；operator 为该快照新建名为 `<snapshot>-data`
    的 PVC，带 cluster/member/snapshot 标签但**不设 ownerRef**（数据必须比 CR 活得久；删除 CR 不删数据）。不等 PVC `Bound` 就建 Job（`WaitForFirstConsumer` 的 StorageClass 要等 Pod 调度才绑定）。
- `status`：`phase`（`Pending`/`Running`/`Succeeded`/`Failed`）、`reason`、`message`、`jobName`、
  `location`（`s3://<bucket>/<key>` 或 `pvc://<claim>/snapshot.db`）、`sizeBytes`、`revision`、
  `startedAt`、`completedAt`。
- 标签：`etcd.crochee.io/cluster`、`etcd.crochee.io/member`、`etcd.crochee.io/scheduled`（schedule 产生的为 `true`）。
- finalizer `etcd.crochee.io/snapshot-data`；annotation `etcd.crochee.io/prune=true` 表示「删除时连数据一起删」。
- `EtcdCluster.spec.backup?`：`every`（duration，≥ `1m`）、`retention`（int ≥ 1）、`destination`
  （与 `EtcdSnapshot.spec.destination` 同形）。CEL：三者要么都不写，要么都写。

**`EtcdSnapshotReconciler`（新 controller，唯一的 `EtcdSnapshot` status 写入者）**

- Watch：`For(EtcdSnapshot)`、`Owns(Job)`、`Owns(PersistentVolumeClaim)`。
- 每轮：重读 CR；删除中 → 若带 `prune` annotation 则删数据（S3 SigV4 DELETE / 删 PVC）再放
  finalizer，否则直接放 finalizer；成员不存在/正在终止/集群不存在 → `Failed` +
  `MemberUnavailable`（终态）；成员不 Ready → `Pending` + `MemberNotReady` 并 requeue；
  同集群已有更早的 `Pending`/`Running` 快照 → `Pending` + `AnotherSnapshotRunning` 并 requeue；
  否则确保 finalizer → 收敛 PVC（pvc 目标）与 Job → 由 Job/Pod 状态回写 `Running` /
  `Succeeded` / `Failed`，成功时从 Pod 的 termination message 读 `sizeBytes` 与 `revision`。
- Job：名字 = 快照名，ownerRef 指向 `EtcdSnapshot`，镜像 = `Options.SnapshotAgentImage`
  （未配置则 `Failed` + `AgentImageMissing`），命令 `/etcd-operator snapshot-save …`，
  `backoffLimit: 0`，`automountServiceAccountToken: false`，非 root；挂载 `<cluster>-admin`
  Secret、`<cluster>-trusted-ca` ConfigMap；S3 目标再挂凭据 Secret（与可选 `caCertSecret`），
  PVC 目标挂 `<snapshot>-data`。
- 端点：成员自己的 client URL `https://<member>.<cluster>-peers.<ns>.svc:2379`（member Pod 的 hostname/subdomain 与 server 证书 SAN 覆盖的名字；client headless Service 没有每成员 DNS）。
- 集群级串行：同一集群同一时刻至多一个 Job 在跑；顺序按 `creationTimestamp` 再按名字。
- 一次 pass 至多一次 status 写，且只在变化时写。

**`EtcdClusterReconciler` 的备份分支**

- 仅在集群未 `paused`、未删除时运行。
- 到期判定不存时钟状态，按成员判定：`due(member) = 该成员最新的 scheduled 快照的创建时间 + every`；该成员一个都没有则立即到期。某个成员创建失败时下一轮它仍是 due，不会漏掉该 tick。
- 到期的每个成员建一个 `EtcdSnapshot`，名字取 `<cluster>-<member>-<tick 的 unix 秒>`，超过 63 字符时退化为 `sched-<8 位哈希>-<tick>`（Job 名 = 快照名，同样受 63 字符限制；幂等：已存在则跳过），`destination` 从 `spec.backup` 拷贝。
- 保留：每成员按创建时间倒序保留最近 `retention` 个 scheduled 快照；超出的先 patch
  `etcd.crochee.io/prune=true` 再删除（只剪 scheduled，手工 CR 永不被剪）。
- pass 结束时把 `RequeueAfter` 收敛到下一个 due。

**Agent 与 `internal/snapshot`**

- `cmd/etcd-operator` 新增子命令 `snapshot-save`：参数为端点、TLS 材料路径、输出（S3 目标
  的 bucket/key/endpoint/region/凭据路径，或文件路径）。它先 `Status` 取 revision，再
  `Maintenance.Snapshot` 流式读出，写到目标，并把 `{"sizeBytes":…,"revision":…}` 写到
  termination message 路径（≤ 4KiB）。
- S3 上传：流式直传，SigV4 签名用 `x-amz-content-sha256: UNSIGNED-PAYLOAD`，不落盘；
  `internal/snapshot` 新增 `Upload`（SigV4 PUT）与 `Delete`（SigV4 DELETE）。
- 恢复路径与 `Download` 不变。

**RBAC（marker + `rbac_test.go` 表）**

- `etcd.crochee.io/etcdsnapshots`：`get;list;watch;create;patch;delete`（+ status `patch`）。
- `batch/jobs`：`get;list;watch;create;patch;delete`。
- `pods`：读取终止消息需要 `get`（现有 verbs 内确认）。

## Testing Decisions

- 好测试只断言外部可观察行为：CR 的 status/phase、Job/PVC/S3 请求的形状、finalizer 与
  annotation 的收敛，不测私有函数。
- **缝 1（envtest，`internal/etcd`，`EtcdSnapshotReconciler`）**：harness 里用真实 API server
  + 伪造 Job/Pod 状态 + `httptest` 假 S3。覆盖：成功路径（Job 创建的 args/挂载 → Job 成功 +
  termination message → `Succeeded` + size/location）；prune 删除删 S3 对象/PVC 并放
  finalizer；用户删除只放 finalizer、不碰 S3；同集群第二个快照 `AnotherSnapshotRunning`；
  成员不 Ready `MemberNotReady`；成员终止/不存在 `MemberUnavailable`；settled 后零写入。
- **缝 2（envtest，`internal/etcd`，集群备份分支）**：`spec.backup` 到期为每个成员建
  scheduled 快照并拷贝 destination；retention 超出的打 prune annotation 后删除；`paused`
  时不建不剪；tick 名字幂等。
- **缝 3（`internal/snapshot` 单测 + agent）**：SigV4 PUT/DELETE 对 `httptest` server 的签名与
  行为（沿用现有 `Download` 测试的写法）；`snapshot-save` 写文件与 termination message
  （etcd 侧复用现有 protocol 测试的假 gRPC server，需要它实现 `Maintenance.Snapshot` 流）。
- **缝 4（envtest，CRD schema）**：`destination` 恰好一个、CEL 不可变、默认值、printer columns
  （沿用 `schema_test.go` 的写法）。

## Out of Scope

- 从 `EtcdSnapshot` 恢复（恢复仍只走 bootstrap 的 `spec.snapshot.s3`）。
- PVC 目标使用用户已存在的 claim；每个快照一个 PVC，由 operator 新建。
- cron 表达式；按时间的保留；剪手工建的快照。
- 跨集群拷贝、快照校验/修复、S3 lifecycle、metrics、webhook。
- 快照期间对成员做限流或 leader 迁移。

## Further Notes

- 命名与词汇按 `GLOSSARY.md`；本特性够 ADR 三条件时写 `docs/adr/0011-*.md`。
- `SnapshotAgentImage` 复用 restore agent 的镜像选项，Job 与 restore initContainer 用同一份二进制。
- 风险：流式 PUT 用 `UNSIGNED-PAYLOAD`，要求 S3 端点支持未签名 payload（AWS S3、MinIO 支持）；
  `Maintenance.Snapshot` 由成员自己服务，会给该成员带来 IO 压力——集群级串行是唯一的缓解手段。
