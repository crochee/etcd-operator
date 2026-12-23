---
status: accepted
---

# EtcdMember 与 Pod 经集群 label 的缓存索引列举：归属仍只认标签，一次 pass 的成本不随命名空间内的集群数增长

## Problem

ADR 0007 让 `EtcdMember` 的归属只认 `etcd.crochee.io/cluster` 标签，成员的 Pod 带同一个标签，pass 用 label
selector 列两者。它否决了在 `spec.cluster` 上加 cache field index：索引只存在于 operator 的 informer cache，
API server 不认，`kubectl` 的查询方式一点没变，测试替身还得另写一份过滤。

ADR 0018 让稳态 pass 的 PKI 读全走缓存之后，`make scale`（票据 06）量出了 label selector 列举的真实成本：
缓存上按 label 列举是「命名空间全量 List + 内存里逐个匹配 label」。一次 pass 列两次成员（开头一次，
`prepare` 判断 CA 轮换时一次）和一次 Pod，单次 pass ≈ 2.7 ms + 3.3 µs × 同命名空间集群数：300 个集群
3.7 ms，1000 个 6.0 ms，二次项在约 740 个集群处追平线性项；1000 个集群时这几处列举占 pass CPU 的 58%。
成本随命名空间里**别的**集群的成员与 Pod 数增长，而列出来的只有本集群的三个成员。

## Decision

- **索引是从 label 派生的访问路径，不是第二个来源**：`EtcdClusterReconciler.SetupWithManager` 在 manager
  cache 上为 `EtcdMember` 与 `Pod` 各注册一个 field index，名字就是 label 的键 `etcd.crochee.io/cluster`，
  桶的值是 label 的值；没有 label 的对象不在任何桶里。归属仍只认 label（ADR 0007 不变）：缓存每收到一个
  对象就按它眼前的 label 重新归桶，watch 的映射（`clusterOfMember`、`clusterOfLabel`）与
  `kubectl get etcdmembers -l` 照旧按 label。
- **三处列举改用 `client.MatchingFields{etcd.crochee.io/cluster: <集群名>}`**：`etcdMembers`、
  `releaseOrphanMembers`（孤儿成员释放）与 `pass.loadPods`。缓存客户端走索引，只深拷贝本集群的对象。
- **只注册一次**：`EtcdClusterReconciler.SetupWithManager` 是唯一注册处，它是唯一按这个索引列举的
  reconciler；cache 拒绝同名索引注册两次。公开入口 `controller.SetupWithManager` 三个 reconciler 一起
  注册，凡经 manager 的 client 走 pass 的部署都有索引。
- **测试 harness 把这一个键翻译成 label selector（仅测试）**：harness 的直连 client（`newDirectClient`）
  上有一个 interceptor，把 `MatchingFields` 里的集群 label 键连同值搬到 `MatchingLabels`，其余 field
  selector 原样放行——`EtcdSnapshot` 的 `spec.cluster` 由 selectable field 支撑，API server 自己认，不翻译
  （ADR 0017）。生产代码里没有这个翻译。

## Considered Options

- **保持 label selector 全扫（被替换）**：结果正确，但成本随命名空间内的集群数线性增长，列出来的却只有
  本集群的对象；1000 个集群时单次 pass 6.0 ms，其中 58% 的 CPU 花在匹配别人的 label 上。
- **给 `EtcdMember` 加回 selectable field `spec.cluster`，照 ADR 0017 的路走（否决）**：ADR 0017 对
  `EtcdSnapshot.spec.cluster` 成立，因为那是 API 上必填、不可变的归属字段；`EtcdMember` 的归属契约是
  label（ADR 0007）：手工成员凭 label 纳管、`kubectl` 按 label 查、watch 按 label 映射，再加一个必须与它
  同步的 spec 字段就是两个来源——正是 ADR 0007 删掉的东西。Pod 更没有可以加字段的 CRD。
- **namespace-per-cluster（否决）**：命名空间由用户选，operator 不替用户决定对象落在哪个命名空间；`kcm`
  与用户都可以在一个命名空间里放多个集群。

## Consequences

- **一次 pass 的成本与命名空间内的集群数无关**：`make scale` 在同一台机器上先后重跑，300 个集群单次 pass
  平均 4.35 ms → 2.56 ms，1000 个 6.78 ms → 2.51 ms（票据 06 记录的改前数字是 3.7 ms 与 6.0 ms）；两个
  规模的均值相近，线性项之外不再有随集群数增长的那一项。缓存多两个索引，每集群常驻内存不变（300 个集群
  572 → 578 KiB，1000 个 405 → 402 KiB，都在噪声里）。
- **ADR 0007 被修订的只是它对 cache field index 的否决，且只对从 label 派生的索引成立**：它反对的是「索引
  只有 operator 的 cache 认」造成的两处口径与测试替身。这里两种口径是等价的——同一个键、同一个值，label
  selector 在 API server、`kubectl` 与直连 client 上照旧可用——运维查询方式没有变；测试替身的代价是
  harness 里一个只翻译这一个键的 interceptor。
- **`Options.Client` 必须是 manager 的 client**：API server 拒绝 label 上的 field selector
  （`field label not supported: etcd.crochee.io/cluster`），嵌入方若把直连 client 当 `Options.Client` 传
  进来，每轮 pass 在列成员时就以错误返回。README 的嵌入说明本来就把 manager 的 client 写成
  `Options.Client`，直连 client 只是 `Options.PKI` 的一种选择（它不列成员）；独立部署传的是
  `mgr.GetClient()`。这一条现在写进 `controller.Options.Client` 的注释。
- **索引只在 `EtcdClusterReconciler.SetupWithManager` 里注册**：单独构造集群 reconciler、不经
  `SetupWithManager` 就给它缓存 client 的测试，列举时报
  `Index with name field:etcd.crochee.io/cluster does not exist`。
- **harness 的直连 client 必须经 `newDirectClient`**：自己 `client.New` 一个直连 client 交给 reconciler
  的测试，会以 `field label not supported: etcd.crochee.io/cluster` 失败，而不是静默退回全量列举。
- **`kubectl` 没有 `--field-selector` 可用**：`kubectl get etcdmembers --field-selector etcd.crochee.io/cluster=x`
  被 API server 拒绝，与改前相同；按 label 查是唯一的运维口径。
- **仍按 label 全扫的列举**：成员 controller 在删除路径上按 `etcd.crochee.io/member` label 列 claim，快照
  reconciler 按 `job-name` label 列 Job 与 Job 的 Pod。它们按别的对象、在少数路径上发生，本决定不动。
- **复审触发**：某个嵌入方必须把直连 client 当 `Options.Client` 传（那时要重新考虑给 `EtcdMember` 加
  selectable field，Pod 仍只能靠 label）；client-go 的 informer 缓存提供 label 索引；`kubectl` 需要按
  字段查成员。
