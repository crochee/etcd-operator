---
status: accepted
---

# 每成员的 peer/server 证书与 Secret 归 EtcdMember

集群级保留：CA（自签根 Secret 与 Issuer，或 `spec.ca.issuerRef` 指向的 Issuer）、admin 客户端证书
`<cluster>-admin`（operator 身份，etcdctl 探针与 operator 拨号用）、信任包 ConfigMap。

每个成员拥有自己的 peer/server 证书：

- 两个 Certificate：`<member>-peer` 与 `<member>-server`，ownerRef 指向该 `EtcdMember`，由
  `EtcdMemberReconciler` 创建/收敛（`MemberCertificates`），签发到同名 Secret。
- SAN：两者都含 `<member>`、`<member>.<cluster>-peers`、`<member>.<cluster>-peers.<ns>.svc`、
  `localhost` 与 `127.0.0.1`；server 证书另含 `<cluster>-client.<ns>.svc`（客户端经 headless
  client Service 连到任一成员）。
- 删除：`EtcdMemberReconciler` 清理成员时显式删除这两个 Certificate 与其 Secret（cert-manager
  不给 Secret 设 ownerRef，GC 不会级联），因此同名 ordinal 的替换成员不会撞上旧成员拥有的
  Certificate，凭据也不残留。
- 模板：`overlayTemplate` 只叠加 admin 卷与信任包；`memberTemplate` 把 peer/server 卷指向成员
  自己的 Secret；`MemberPod` 用 `memberTemplate`。成员 Pod hash 覆盖 memberTemplate、成员自己的
  peer/server Secret、admin Secret 与信任包。
- CA rotation：`etcdLeavesNotIssuedBy` 遍历 admin 与每个成员的 peer/server Secret；重建叶子时
  同样按成员重签。
- RBAC 增加 `cert-manager.io/certificates` 的 `delete`。

## Considered Options

- **集群级共享 peer/server Secret（被替换）**：所有成员共用一份含通配 SAN 的证书；成员被删或
  替换时凭据留在集群里，成员不是自包含单元，也无法按成员独立轮换。
- **一个 Secret `<member>-tls` 装两套证书（否决）**：cert-manager 的一个 Certificate 只签一张
  证书；两套证书仍需两个 Certificate，拆成两个 Secret 与证书名一致更直白。
- **由 cluster controller 创建成员 Certificate（否决）**：Certificate 属于成员对象，应随成员的
  生命周期由成员 controller 收敛。

## Consequences

- 成员 Pod 挂载 `<member>-peer`、`<member>-server`、`<cluster>-admin` 与信任包。
- 成员替换/缩容时 Certificate 与 Secret 随成员清理；新成员从空的证书开始。
- 测试 harness 模拟 cert-manager：为每个非终止成员写 `<member>-peer`/`<member>-server` Secret。
