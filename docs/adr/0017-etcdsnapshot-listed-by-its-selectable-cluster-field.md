---
status: accepted
---

# EtcdSnapshot 按 `spec.cluster` selectable field 列举：API server 与 informer cache 认同一个选择器

## Problem

ADR 0007 否决了给 CR 加 cache field index，理由是两处口径：索引只存在于 operator 的 informer cache，API
server 不认 CRD 的 field selector，`kubectl` 仍然只能按 label 查；测试替身（直连 client 的 envtest harness）
也得为索引另写一份过滤。于是 `EtcdSnapshot` 的两处列举沿用「按 namespace 全量 List、深拷贝、内存里按
`spec.cluster` 过滤」：

- 备份调度（`clusterSnapshots`）：每个开了 `spec.backup` 的集群，每轮 pass 都把 namespace 里**所有集群**
  的快照读进内存；
- 快照串行化（`earlierSnapshot`）：每个 Pending 快照每 5 秒重复一次。

开了备份之后，成本 ∝ 集群数 × 成员数 × 保留数，与 namespace 内的快照总数一起增长，而不是只与本集群的
快照数有关。

## Decision

- `EtcdSnapshot` 的 CRD 用 controller-gen 的 `+kubebuilder:selectablefield:JSONPath=".spec.cluster"` 把
  `spec.cluster` 声明为 selectable field：API server 认 `fieldSelector=spec.cluster=<name>`，
  `kubectl get etcdsnapshots --field-selector spec.cluster=<name>` 可用。
- operator 注册时在自己的 manager cache 上为 `EtcdSnapshot.spec.cluster` 建 field index，只注册一处：
  `EtcdSnapshotReconciler.SetupWithManager`。公开入口 `controller.SetupWithManager` 总是三个 reconciler 一起
  注册，而 cache 拒绝同一个索引注册两次。
- 两处列举都改为 namespace + `client.MatchingFields{spec.cluster: <name>}`：缓存客户端走索引，直连客户端
  （envtest harness、`kubectl`）走 API server。不再有内存过滤，也不再深拷贝。
- 这修订 ADR 0007 里「在 `spec.cluster` 上加 cache field index」那一条否决，**只对
  `EtcdSnapshot.spec.cluster` 成立**：ADR 0007 反对的不是索引本身，而是「索引只有 operator 的 cache 认」
  造成的两处口径与测试替身；selectable field 让 API server 与 informer cache 认同一个选择器，这两条理由
  对这个字段不再成立。`EtcdMember` 与 Pod 仍按 cluster label 列举，ADR 0007 的决定不变。

## Considered Options

- **保持 namespace 全量 List + 内存过滤（被替换）**：结果正确，但读进内存的对象数随 namespace 内快照总数
  增长，每个开了备份的集群每轮 pass、每个 Pending 快照每 5 秒都付一次。
- **给 `EtcdSnapshot` 加 cluster label、按 label 列举（考虑过）**：与 ADR 0007 同路，但 `spec.cluster` 已经
  是 API 上必填、不可变、被 CEL 与 printer column 引用的归属字段，再加一个必须与它同步的标签是多一处口径。
  而且 CRD 不要求快照带标签——调度生成的带，用户手建的不带——按标签列举会漏掉手建快照，串行化就失效了。
- **只加 cache field index、不改 CRD（ADR 0007 否决的那种，考虑过）**：operator 的 cache 走索引，直连
  client、`kubectl` 与 API server 仍然只能全量 List，harness 还得为索引另写一份过滤：两处口径原样回来。
  selectable field 恰好补上缺的那一半，所以这次不是重做 ADR 0007 否决的事。

## Consequences

- CRD 变更：`etcdsnapshots` 的 v1alpha1 多一项 `selectableFields`（`jsonPath: .spec.cluster`）。
  `CustomResourceFieldSelectors` 在 Kubernetes 1.30 是 alpha、1.31 起 beta（默认开启）、1.32 起 GA；更老的
  API server 拒绝按字段列举，`clusterSnapshots` 与 `earlierSnapshot` 以错误返回，走 workqueue 的退避重试。
- `EtcdClusterReconciler` 的备份分支依赖 `EtcdSnapshotReconciler` 注册的索引：凡经缓存 client 走备份分支
  的部署都必须同时注册快照 reconciler。公开入口 `controller.SetupWithManager` 本来就三个一起注册，
  `internal/etcd` 不对外，所以这只约束仓库内的测试：单独注册集群 reconciler 又给它缓存 client 的测试，
  在集群开了 `spec.backup` 后会在列举时报 `Index with name field:spec.cluster does not exist`。
- 索引只在 `SetupWithManager` 里注册：manager 启动后再加索引会被 informer 拒绝。`IndexField` 在这里
  不等待缓存同步（controller-runtime 以 `BlockUntilSynced(false)` 取 informer），所以用
  `context.Background()` 即可；manager 不提供自己的 context。
- harness 不需要索引替身：直连 client 的 `MatchingFields` 由 API server 执行，前提是 CRD 带 selectable
  field（envtest 从 `config/crd/bases` 安装 CRD，先于任何 reconciler）。CRD 缺这一项时 harness 直接以
  `field label not supported: spec.cluster` 失败，而不是静默退回全量列举。
- `earlierSnapshot` 的其余规则不变：跳过自身、删除中的与已完成的快照，按创建时间再按名字排序；
  `clusterSnapshots` 直接返回列举结果，不再拷贝。
