---
status: accepted
note: 「不带标签的 EtcdMember 不属于任何集群，operator 不读它」被 ADR 0016 收窄为「没有 controller ownerRef 的成员」；带 ownerRef 的成员被认领回来，标签由 operator 补上。「在 spec.cluster 上加 cache field index」的否决对 EtcdSnapshot.spec.cluster 由 ADR 0017 修订——selectable field 让 API server 与 informer cache 认同一个选择器，两处口径与测试替身的顾虑不再成立；EtcdMember 与 Pod 仍只认标签，正文不变；按标签列举 EtcdMember 与 Pod 的方式由 ADR 0020 改为 manager cache 上从标签派生的 field index——标签仍是归属的唯一来源，索引只是访问路径
---

# EtcdMember 归属集群只认 `etcd.crochee.io/cluster` 标签；删除 `spec.cluster`

一个 `EtcdMember` 属于哪个 `EtcdCluster`，**只**由它的 `etcd.crochee.io/cluster` 标签决定：

- 读取：pass 用 label selector（`client.MatchingLabels{etcd.crochee.io/cluster: <集群名>}`）列出本集群的
  成员，不再按 namespace 全量 List 后在内存里过滤；孤儿成员释放（`releaseOrphanMembers`）同样按标签取。
- 事件：`EtcdMember` 的 watch 映射只看标签（`clusterOfMember`），手建成员没有 controller ownerRef，
  靠这条映射把集群入队。
- ownerRef 只用来区分「operator 建的」与「人工建的」（`isManualMember`），不再参与归属判断。
- operator 创建的成员同时带标签与指向集群的 controller ownerRef；用户手工创建的成员**必须自带标签**
  才会被纳管，不带标签的 `EtcdMember` 不属于任何集群，operator 不读它。
- `EtcdMember.spec.cluster`（原必填、不可变）从 API 删除；`kubectl get etcdmembers` 的 `Cluster` 列改读
  标签。

## Considered Options

- **保留 `spec.cluster` 与标签双来源（被替换）**：两处都能声明归属，一旦不一致（成员 spec 指 A、标签指 B）
  两个集群都会把它当成自己的成员；运维查询也有两种口径（`--field-selector` 在 CRD 上根本不可用，只能
  靠 label），口径越多越容易对不上。
- **在 `spec.cluster` 上加 cache field index（考虑过）**：索引只存在于 operator 的 informer cache，API
  server 不认 CRD 的 field selector，`kubectl` 查询方式一点没变，运维仍然两处；标签 selector 既能被
  cache 也能被直连 client 与 API server 使用，不需要索引，也不需要测试替身。
- **保留 `spec.cluster` 只用于发现未打标签的手工成员（考虑过）**：内部仍是两处来源，且「纳管时补标签」
  会让 operator 改写用户对象的 metadata；标签唯一更简单：手工成员不带标签就是不属于任何集群。
- **printer column 用 `.metadata.labels['etcd.crochee.io/cluster']`（被替换）**：API server 的 Table 转换
  取不到值（列显示为空）；必须用转义点的 `.metadata.labels.etcd\.crochee\.io/cluster`，controller-gen
  marker 里写 `"\\."`。

## Consequences

- CRD 变更：`EtcdMember.spec` 只剩 `podTemplate`；已存对象里的 `spec.cluster` 会被 API server 剪掉。
  `v1alpha1` 未发布过带该字段的版本，按 alpha 自由改。
- 手工成员契约变化：必须带 `etcd.crochee.io/cluster` 标签，否则静默不被纳管（ADR 0006 的判据随之更新）。
- 成员列表从「namespace 全量 + 内存过滤」变成 label selector：同一 namespace 里其它集群的成员不再被
  读进内存。
- `Cluster` 列依赖 JSONPath 转义：改 marker 时若写成 `['...']` 形式，列会静默变空（envtest 的
  `TestEtcdMemberNamesItsClusterByItsLabel` 钉住这一点）。
