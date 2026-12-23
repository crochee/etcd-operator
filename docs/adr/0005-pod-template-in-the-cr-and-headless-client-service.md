---
status: accepted
note: 模板渲染部分被 ADR 0008 替换：spec.podTemplate 是用户输入，operator 只叠加协议必需项；客户端 Service 与 status.endpoint 部分被 ADR 0012 替换：只保留一个以集群命名的 headless Service，删除 status.endpoint
---

# Pod 模板放进 CR，客户端 Service 改为 headless

成员启动用的 Pod 模板从 `<cluster>-pod-template` ConfigMap 移进 CR，分两层，归属明确：

- `EtcdCluster.spec.podTemplate` 是集群的**期望**模板：controller 每轮 reconcile 按 spec
  （版本、资源、亲和、探针、证书挂载）渲染，仅在与渲染结果不同时 patch（整字段 JSON patch 替换，
  不做 merge）。它是 controller 维护的生成期望状态，**不是用户输入**：用户改 `spec.version` 或
  `spec.resources`，该字段跟着变。
- `EtcdMember.spec.podTemplate` 是该成员**当前 Pod 的模板**（成员交给 Pod 的模板）：
  `MemberPod`/`ensurePods` 只用它加上成员身份构造 Pod，从不用集群期望模板直接建 Pod。它同样由
  controller 写（`EtcdMember` 由 controller 创建并独占写入，用户不手改 `EtcdCluster.spec.podTemplate`
  与 `EtcdMember.spec.podTemplate`）。
- 成员陈旧的判据：`member.Spec.PodTemplate` 不等于 `cluster.Spec.PodTemplate`，或 Pod 的
  `etcd.crochee.io/pod-template-hash` 注解不等于
  `TemplateHash(member.Spec.PodTemplate, secrets, trustBundle)`（模板 JSON + 证书 Secret 字节 +
  信任包）。roll 每次 pass 只动一个成员（follower 先、leader 后，先 `MoveLeader` 与 quorum 预检）：
  先用乐观锁 patch 把集群期望模板写进 `member.Spec.PodTemplate`，再删除 Pod，让新 Pod 从该模板启动。
  因此 roll 期间成员 spec 保持旧模板直到该成员被滚动，滚完后等于集群期望模板。
- 升级路径：`member.Spec.PodTemplate` 为空的旧成员，若已有 Pod 的 hash 等于当前 hash 则只补齐
  spec、不重启（backfill）；否则补齐并让 roll 重启。
- 滚到期望模板受版本闸门约束（降级或跨超过一个 minor 的跳跃报 `UpgradeBlocked`、不动成员）；
  手工创建的 `EtcdMember` 保留自己的模板、不被滚动。见
  `docs/adr/0006-manual-members-and-version-gated-rollout.md`。
- 遗留的 `<cluster>-pod-template` ConfigMap（属于该 cluster 的）在 `ensureObjects` 里删除，
  不再创建。

客户端 Service 同时改为 headless：`<cluster>-client` 的 `clusterIP: None`，
`publishNotReadyAddresses` 保持 false，因此 DNS 只解析 Ready 的成员。`status.endpoint` 是它的 URL
（`https://<cluster>-client.<ns>.svc:2379`，`kubectl get etcdclusters` 的 Endpoint 列指向它）；
`status.endpoints` 改为 `[]string`（`+listType=set`），是每个非终止 `EtcdMember` 的 client URL，
按成员名排序。服务端证书已覆盖 `<cluster>-client.<ns>.svc` 与 `*.<cluster>-peers.<ns>.svc`，
两种地址都能完成 TLS 校验。

## Considered Options

- **模板留在 ConfigMap（被替换）**：模板与 spec 的对应关系只有 operator 知道，升级是否发生、
  成员跑的是哪份模板在 API 里都看不到；多一个对象、多一次读写，快照/回滚也无从对比。
- **模板只放 `EtcdCluster.status`（考虑过的替代）**：期望模板可见，但 status 是观测结果，
  controller 还得把它当决策输入（roll/ensurePods 据此建 Pod），违背「status 观测字段不作为决策
  输入」（唯一的例外是 ADR 0015 的 `EtcdMember.status.readyTemplateHash`：operator 自己的记忆，
  不是观测字段）；且升级中途 status 里只有期望值，没有成员正在跑的旧值，读者分不清「集群要的」
  与「成员正在用的」。放进 spec 后：集群 spec = 期望，成员 spec = 每个成员当前的模板。
- **用户提供模板（`spec.podTemplate`，考虑的替代）**：字段位置相同，但把 etcd 的参数（TLS-only、
  探针、最小权限、身份注入、快照恢复 initContainer）与证书挂载交给用户就无法保证协议要求，
  升级语义也不再由 operator 定义；因此该字段由 controller 渲染并维持，不是用户输入。
- **模板放 `EtcdMember.status`（考虑的替代）**：status 只是观测结果，不能承载成员要交给 Pod 的
  模板；放 spec 后成员自己声明它分发给 Pod 的模板。
- **客户端 Service 保持 ClusterIP（被替换）**：一个虚拟 IP，客户端只能连到 kube-proxy 选的一个
  成员；`status.endpoints` 只有单个 Service 名，客户端无法列出/轮询每个成员。headless 让一个
  名字解析到所有 Ready 成员，同时保留每成员地址。

## Consequences

- CRD schema 变大（`corev1.PodTemplateSpec` 的完整 schema 出现在 `EtcdCluster.spec` 与
  `EtcdMember.spec`），`EtcdCluster.spec` 与 `EtcdMember.spec` 的体积随之增加。生成 CRD 要带
  `crd:generateEmbeddedObjectMeta=true`（`Makefile` 的 `manifests` 目标已带上）：否则模板的
  `metadata.labels` 没有 schema，会被 API server 剪掉，Pod 就失去 Service/PDB 选择器所依赖的标签。
- 模板 hash 从 ConfigMap data 改为模板的 JSON 编码：升级 operator 后既有 Pod 的 hash 与当前不一致，
  每个集群会逐个滚动一次全部成员（quorum 安全）。
- 旧版本创建的 client Service 带 ClusterIP，而 `clusterIP` 不可变：`convergeClientService` 把它
  删除后重建为 headless。operator 需要 `services` 的 `delete` 权限；删除遗留模板 ConfigMap 需要
  `configmaps` 的 `delete` 权限。
- 消费者（如 `kcm`）读 `EtcdCluster.status.endpoints` 的地方要从 string 改成 `[]string`，或改用
  `status.endpoint`（一个 headless Service 名，解析到 Ready 成员）。
- `status.endpoints` 在同为 `v1alpha1` 的前提下从 string 改成 `[]string`，已存对象里旧的 string
  值会让新版 controller 的 informer 反序列化失败（列表失败）。首次发布前的 alpha 版本可以这样改：
  升级时先删掉/迁移旧对象（或在升级前用旧 controller 清空该字段）。一旦发布过带 string 值的版本，
  这个改动就必须按升级规则处理——升 `v1beta1`/`v1` + conversion，或按版本迁移对象，不能原地改类型。
- `EtcdCluster.spec.podTemplate` 与控制面创建的 `EtcdMember.spec.podTemplate` 都是 controller 写的
  spec 字段：用户手改会被下一次 reconcile 覆盖，API 注释与术语表注明这一点。用户手工创建的
  `EtcdMember` 的 `spec.podTemplate` 例外：它是用户的模板，operator 不改写（见 ADR 0006）。
