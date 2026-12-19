---
status: accepted
---

# 手工 EtcdMember 按「加入并保留」处理；滚动升级按 etcd 版本闸门

## 手工 EtcdMember

用户可以为调试/实验手工创建一个 `EtcdMember`（`spec.cluster` 指向集群，可带
`etcd.crochee.io/cluster` 标签，**没有**指向 `EtcdCluster` 的 controller ownerRef）：

- 判据：`EtcdCluster` 是 controller owner 的成员归 operator 管（controller-managed）；没有 controller
  ownerRef（因此不指向集群）的是**手工成员**（manual）。被别的 controller 拥有的成员仍是外来对象，
  按 `ObjectConflict` 拒绝，不接管。
- 控制器按 `spec.cluster == 集群名` 或集群标签列出**所有**该集群的 `EtcdMember`，手工成员与
  controller 成员一样进入集群成员集合：为它建 PVC，用它 `spec.podTemplate` 构造 Pod（若手工成员把
  模板留空，初始化一次为集群期望模板），作为 learner 加入并照常提升，失败时照常修复（recreate/replace）。
- 手工成员的 `spec.podTemplate` **永不**被改写成集群期望模板、也不因集群模板变化而滚动：用户写什么就是
  该成员交给 Pod 的模板；用户编辑它（hash 变化）时重建它的 Pod。它被排除在自动缩容之外（缩容候选只看
  controller 成员），也不计入 `spec.replicas`（`spec.replicas` 只管 controller 创建的成员），
  但出现在成员集合与 `status.endpoints` 中。

## 版本闸门（UpgradeBlocked）

模板的 etcd 版本取自 etcd 容器镜像的 tag（去掉前导 `v` 与 `-0` 式后缀；模板没有 etcd 容器时回退到
`cluster.spec.version`）。把成员滚到集群期望模板的规则：

- 兼容：major 相同且 minor 相同（patch 任意），或 major 相同且 `desired.minor == current.minor + 1`
  （etcd 的滚动升级一次升一个小版本）。
- 不兼容：降级（desired 的 minor 更低）或跨超过一个 minor 的跳跃（major 不同也按不兼容处理）。
- 不兼容时：不改该成员的 `spec.podTemplate`，不删除它的 Pod，现有成员与 Pod 全部保持；条件
  `UpgradeBlocked=True`（reason `VersionIncompatible`，message 写明成员与两个版本）并记 Warning 事件；
  兼容时 `UpgradeBlocked=False`（reason `VersionsCompatible`）。`Ready` 保持诚实：旧的成员仍在服务时
  `Ready` 仍为 True。
- 不兼容期间**不扩容、不加入新成员**：不创建新 `EtcdMember`、不 `MemberAddAsLearner`，避免新成员以
  不兼容版本加入卡在 learner。兼容后自动继续（同一 major.minor 内的镜像/资源变化始终允许）。
- 兼容时仍是一次一个成员：先把期望模板 patch 进 `member.Spec.PodTemplate`，再重建 Pod，等它回到
  Ready voter（readiness gate 保证）才轮到下一个成员。
- 手工成员保留自己的模板、不被滚到集群模板，因此既不阻塞版本闸门也不被闸门阻塞。

## Considered Options

- **不看版本，模板变了就滚**：etcd 拒绝降级，跨 minor 的成员也起不来或无法加入；会把集群滚坏。
- **只按 `spec.version` 判断**：模板才是成员实际运行的镜像来源（手工成员还可自带版本），判断必须以
  模板里的 etcd 镜像为准，`spec.version` 只作解析失败时的回退。
- **不兼容时把 Ready 置 False**：集群仍在用旧成员正常服务，`Ready=False` 会误报不可用；用独立的
  `UpgradeBlocked` 条件表达闸门，`Ready` 只反映服务状态。
- **手工成员当作普通成员滚动**：用户写的模板会被集群模板覆盖，实验语义丢失；「加入并保留」把模板
  所有权留给用户，operator 只负责把它接入集群。
- **手工成员计入 `spec.replicas`**：手动加的调试成员会让缩容误删或让扩容停住；`replicas` 只约束
  controller 创建的成员，手工成员独立存在、独立删除（无 finalizer 时直接消失，etcd 里的幽灵由
  removeGhosts 清掉）。

## Consequences

- 要升级 etcd 超过一个小版本，用户必须分步改 `spec.version`（或模板）并等每一轮滚完；不兼容的期望
  版本会被条件与事件明确报出而不是静默失败。
- 条件列表多一个 `UpgradeBlocked`，`kubectl get` 的列不变；`kcm` 等消费方无需适配该条件。
- 手工成员的 Pod、PVC 由它自己拥有；删除手工成员后其 Pod/PVC 随 ownerRef GC，etcd 配置里的残留由
  幽灵清理移除。
