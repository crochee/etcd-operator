---
status: accepted
---

# 消费方边界：不设 EtcdClient，发布管理凭据与 Client CA 约定

专精的 etcd operator 服务各类数据面消费方（Kubernetes apiserver、用 etcd
client SDK 的服务等），不为某个平台定义消费方 CRD。模块的 API 只有
`EtcdCluster` 与 `EtcdMember`：

- 认证默认开启（`root` 与无密码的 `etcd-admin` 用户）；`<cluster>-admin`
  Secret 持有 `etcd-admin` 的客户端证书与 CA，`status.endpoints` 是客户端
  Service，`status.adminSecret` 指向该 Secret。消费方用它自行创建用户与角色。
- 需要成员额外信任某个客户端 CA 的消费方，在同命名空间放一个带
  `etcd.crochee.io/client-ca=true` 标签的 Secret，键 `ca.crt` 即 PEM；
  操作员把它们并入 `<cluster>-trusted-ca` 的 `ca.crt`，`own.crt` 仍是本集群
  自己的 CA。
- 需要集群在 `EtcdCluster` 删除时继续服务的消费方，在 `EtcdCluster` 上持有一个
  非本模块的 finalizer：只要还有别的 finalizer，操作员保持 etcd 集群服务，最后
  才拆除成员；这替代了 `InUse` 条件与消费方扫描。
- `kubectl get etcdclusters`（短名 `etcd`）面向用户展示 Ready、Phase、Version、
  Endpoints、Admin Secret、Age；`EtcdMember` 的列（Phase、State、Ready、Leader、
  Member ID）面向技术人员。

## Considered Options

- **保留 EtcdClient CRD（选定方案的替代）**：把 kcm 的消费方模型（CN/CA/前缀）固化进专精 operator，对用 SDK 连 endpoint 的服务没有意义，且让 operator 被迫理解平台账号体系。
- **不发布管理凭据，只做集群 CRUD**：最简，但消费方无法受限地使用集群，只能共享同一个 admin 身份；安全边界更差。
- **kcm 保留自己的 EtcdClient CRD 与控制器（选定）**：`kcm` 用模块发布的 admin 凭据同步每个 Cluster 的用户/角色，用 Client CA Secret 声明 Cluster CA，用 `kcm.io/etcd-cluster-in-use-<Cluster>` finalizer 持有被引用的 EtcdCluster。

## Consequences

- 模块无任何平台专属常量（前缀、角色名、认证用户只留 `etcd-admin`）。
- 消费方的信任变更通过 Secret 标签触发；操作员每次 settle 都会重算信任包，不依赖 watch。
- 删除 `EtcdCluster` 时若其他 finalizer 未释放，集群保持服务；这是 `kcm` 的删除保护基础。
