---
status: accepted
---

# 一个 restart token 协调两个 controller；ready 记忆放成员 status

## Problem

`EtcdCluster` 与 `EtcdMember` 两个 controller 之间的协调面太宽，读代码的人要先解开六个协调
annotation 才能判断一个 Pod 会不会被重启：

- 六个协调 annotation：成员上三个（`restart-hash`、`restart-token`、`removed-from-etcd`），Pod 上
  两个（`restart-token`、`pod-template-hash`），再加上 ready 记忆 `ready-template-hash`。
- 两个摘要（**Pod hash** 与 template hash）有五个计算入口。
- ready 记忆是 cluster controller 自己的记忆，却由它写成成员 annotation。

## Decision

- 成员与其 Pod 共用一个 annotation `etcd.crochee.io/restart`（术语表 **Restart token**）。cluster
  controller 仍是唯一写者、一次只给一个成员写：roll、证书轮换、never-ready 交接写该成员期望的
  **Pod hash**（quorum 预检与 leader 迁移之后）；recreate 阶梯写 `recreate-<n>`，n 超过成员 token
  与运行中 Pod 已携带的编号（token 不复用，recreate 预算不被白吃）。member controller 启动 Pod 时
  盖上成员当时的 token，之后只有一条规则：**Pod 上的 token 与成员不同就删 Pod**。
  原来的 `restart-hash`、成员 `restart-token`、Pod `restart-token` 三个键删除。
- never-ready 记忆从成员注解 `etcd.crochee.io/ready-template-hash` 改为
  `EtcdMember.status.readyTemplateHash`，随成员每轮一次的 status 写落盘；判读不变（值不等于当前
  spec 模板的 template hash 即 **Never-ready member**）。
- 摘要入口收敛成一个纯函数（生效模板 + 证书 Secret + 信任包 → Pod hash 与 template hash）、一个
  调它的带 I/O 入口、一个不带 Secret 的纯 template hash 入口（never-ready 的判读不能依赖证书已
  签发）。不加缓存。
- `etcd.crochee.io/removed-from-etcd`（授权删除成员数据）与 Pod 上的
  `etcd.crochee.io/pod-template-hash`（过期检测）不变。

## Considered Options

- **保持两条通道**（hash 授权 + recreate token）：同一件事（删 Pod）两套信号、两处判断，读代码的
  人要同时解开六个 annotation 才能判断一个 Pod 会不会被重启。
- **cluster controller 直接删 Pod、claim、证书并释放成员 finalizer**：能把协调面压到零，但要重划
  成员清理路径、RBAC 边界与「成员控制器拥有自己的 Pod」，改动面远大于收益。本次不做，
  `removed-from-etcd` 留着。
- **两个摘要合并成一个**：证书轮换会被当成模板变更，never-ready 护栏会误拦 recreate 阶梯。否决。
- **摘要缓存 / per-pass memo**：术语表把 hash cache 列为 _Avoid_；重复 render 的成本远小于缓存
  失效风险。否决。
- **ready 记忆继续放 annotation**：cluster controller 自己的记忆写成 metadata，每次记录多一次
  patch 并唤醒 member controller；放 status 后成员控制器的更新谓词直接忽略它。

## Consequences

- 跨 controller 的 annotation 从三个降到两个（`restart`、`removed-from-etcd`）；Pod 上两个
  （`restart`、`pod-template-hash`）。
- 升级后旧的三个键留在对象上不被读写，无害、不清理；升级瞬间未应答的成员因 status 无记忆被判为
  never-ready（保守方向：不进阶梯、不被替换、数据不动），应答一次即恢复记录。
- member controller 不再区分「重建」与「重启」，两种情况都记 `MemberRestarted` 事件。
- cluster pass 不再为记 ready 单独 patch 成员 metadata，成员 status 一次写完。
- 只剩一个 token 之后，成员与 Pod 的 token 相同，member controller 就不再重启一个相对它自己算出的
  期望状态已过期的 Pod（改动之前，只要成员被授权到它自己算出的 hash，member controller 自己的过期
  检查就会重启这样的 Pod）。两个 controller 若对同一个成员算出不同的 Pod hash，cluster pass 会一直
  把这次滚动报成进行中，直到两边的视图一致。
