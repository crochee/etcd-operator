---
status: accepted
---

# Pod 模板是用户输入，operator 只叠加协议必需项；镜像由 repository+version 决定；存储用 volumeClaimTemplates

替换 ADR 0005 中「`spec.podTemplate` 由 controller 渲染并维持」的部分（headless client
Service 那部分仍有效）。`EtcdCluster` 像 Deployment 那样是期望声明，`EtcdMember` 像
ReplicaSet 那样是每个成员的载体，成员 Pod 从成员自己的模板构造。

- `EtcdCluster.spec.podTemplate` 是**用户输入**（必填）：用户写 Pod 模板，必须含名为 `etcd`
  的容器。resources、探针、亲和、其它卷与环境变量由用户决定。
- operator 在模板上**叠加协议必需项**（幂等）：镜像 `<repository>:<version>`、etcd 容器的
  command、证书卷与挂载（peer/server/admin/ca）、集群标签、
  `automountServiceAccountToken=false`。用户写的同名字段被覆盖（etcd 容器 args 例外：
  按 ADR 0013 与 operator 默认参数合并，同名用户 flag 生效，受保护 flag 拒绝）；模板没有
  `etcd` 容器时报 `ProvisioningFailed`，不建 Pod。
- `spec.repository`（必填）与 `spec.version`（必填）：etcd 容器镜像恒为
  `<repository>:<version>`，模板里的镜像被覆盖；版本闸门、`status.version`、快照 restore
  initContainer 都跟着这两个字段。
- `spec.resources` 删除：resources 在用户模板里。
- `spec.storage` 删除，改为 `spec.volumeClaimTemplates`（StatefulSet 形状，不可变）：
  每个模板每个成员一个 claim，名为 `<template>-<member>`；模板必须有一个名为 `data`，
  overlay 把它作为卷 `data` 挂到 etcd 数据目录，其余模板按名字注入卷、挂不挂由用户模板决定。
- 生效模板 = 用户模板 + overlay，存进 `EtcdMember.spec.podTemplate`（operator 管理的成员）；
  `MemberPod` 按生效模板构造 Pod，再加成员身份 env、claim 卷、data 挂载与 restore
  initContainer。手工成员保留自己的模板，`MemberPod` 构造时同样 overlay；其 Pod hash 按生效
  模板算，所以 `spec.version` 变化也会重启手工成员的 Pod。
- 模板 hash 仍覆盖模板、证书 Secret 与信任包；版本变化改变生效模板的 hash 与成员 spec，roll
  照旧一次一个成员、leader 最后。

## Considered Options

- **controller 渲染模板（ADR 0005，被替换）**：字段位置相同，但用户无法表达 resources/探针/
  亲和之外的定制，每加一个旋钮就要加一个 spec 字段；ownerRef 与 Pod 模板分离，像给
  StatefulSet 加了一层不可见的模板渲染。
- **模板完全按用户写的用，不做 overlay（否决）**：用户漏一个证书挂载或 flag，etcd 起不来，
  集群不可用；协议必需项必须由 operator 保证。
- **overlay 只注入 identity env（否决）**：TLS-only 与数据目录挂载同样是协议要求，漏掉就是
  明文或静默丢数据。
- **存储放 Pod 模板的 volumeClaimTemplates（否决）**：StatefulSet 形状把 claim 模板放在
  Pod 模板之外，物化为 `<template>-<member>`；放模板里没法按成员命名，也表达不了不可变。
- **镜像留在模板里（否决）**：版本闸门、status.version、restore initContainer 都要从镜像
  tag 解析版本，模板里 image 与 repository/version 两处可冲突；由 repository+version 决定后
  版本是一等输入。

## Consequences

- CRD 变更（未发布，v1alpha1 可直接破坏）：`EtcdCluster.spec` 增加必填 `repository`、
  `volumeClaimTemplates`、`podTemplate` 改用户输入必填；删除 `storage`、`resources`；claim
  命名从 `<member>-data` 改为 `data-<member>`；镜像不再取自模板。
- 用户模板没有 `etcd` 容器或缺少 `data` claim 模板时被 API server（claim 模板）或
  reconcile（容器）拒绝，报可读错误。
- 版本变化不再直接改 `spec.podTemplate`，而是改 `spec.version`（镜像覆盖）与成员生效模板。
- 手工成员仍可自带 resources 等，镜像由集群 overlay 决定；args 按 ADR 0013 合并（集群模板
  的 args 作底，手工成员自己模板的 args 覆盖同名项）。
