---
status: accepted
---

# 一个以集群命名的 headless Service，按成员 client URL 发布

## Decision

EtcdCluster 只渲染一个 headless Service，名字就是集群名（`<cluster>`，`clusterIP: None`），
selector 仍是 `etcd.crochee.io/cluster=<cluster>`，端口 peer 2380 与 client 2379 都在它上面，
`publishNotReadyAddresses: true`。成员 Pod 的 hostname=`<member>`、subdomain=`<cluster>`，
所以每成员的稳定名字是：

- `https://<member>.<cluster>.<ns>.svc:2380`（peer URL）
- `https://<member>.<cluster>.<ns>.svc:2379`（client URL）

成员之间、operator、快照 Job 和客户端都用这一套名字；server 证书 SAN 覆盖
`<member>.<cluster>.<ns>.svc`（不再包含旧的 client Service 名字）。

**删除** `<cluster>-client` Service 与 `status.endpoint` 字段。客户端契约只有
`status.endpoints`：按成员名排序的 client URL 列表；`kubectl get etcdclusters`（短名
`etcd`）的 `Endpoints` 列打印该列表，`Admin Secret` 列是 `.status.adminSecret`。

## Why

- etcd 的 `clientv3` 把 endpoints 列表里的**每个字符串**当成一个端点（v3.7.5 的
  `internal/resolver` 是 manual resolver，`loadBalancingPolicy: round_robin`，一个字符串一个
  `resolver.Endpoint`，不做 DNS 展开）。一个集群级 DNS 名字因此只是一个端点：客户端连到其中一员，
  连接断开才重连；成员僵死时客户端一直卡在它身上。
- 要故障转移就得给多个端点，也就是 `status.endpoints` 的每成员 URL。既然客户端都走它，再留一个
  集群级名字只会误导消费者以为那是多端点入口，还多一个 Service、一份证书 SAN 和一个状态字段。
- 剩下的 headless Service 同时承载 peer 与 client 端口、服务成员与客户端，它不再只是「peers」，
  所以名字退掉 `-peers` 后缀，直接用集群名（与 StatefulSet 的 governing service 同名惯例一致）。

## Considered Options

- **保留 `<cluster>-client` 与 `status.endpoint`**：对「图省事」的客户端有一个 Ready-only 的固定
  名字，但它是单端点（与 etcd 客户端多端点故障转移相悖），且 `kcm` 本来就优先用
  `status.endpoints`。否。
- **把 `<cluster>-client` 做成非 headless（ClusterIP）入口**：客户端会得到一个 VIP 负载均衡到
  Ready 成员，但它不再是 endpoint 列表语义（etcd 客户端会把它当一个成员，`endpoint status` 只看到
  被选中的那个），还要维护两个 Service 的选择语义。否。
- **保留两个 headless Service，只改名**：仍要为同一个字段二选一的问题（未 Ready 成员是否进
  DNS）维护两个对象；多端点方案下客户端入口直接由每成员 URL 构成，不需要 Ready 过滤的第二个
  Service。否。

## Consequences

- `status.endpoint` 与 `-client` Service 从 API 与清单中移除；已是 v1alpha1、未发版，破坏性变更
  可接受。
- 客户端（含 kube-apiserver 的 `--etcd-servers`）用 `status.endpoints` 的多端点列表；成员被替换时
  同名 DNS 不变，扩缩容需要消费者更新列表。
- 客户端拿到的是含未 Ready 成员吗？会：这个 Service `publishNotReadyAddresses: true`（成员在
  选出 leader 前必须能互相解析）。客户端按 `status.members[].ready` 过滤即可只连 Ready 成员。
- 滚动/初始化的成员发现不受影响：名字来源与之前相同，只是域名从 `<cluster>-peers` 变成
  `<cluster>`。
