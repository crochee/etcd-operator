---
status: accepted
---

# PKI 对象读走按 cluster label 收窄的缓存：稳态 pass 不请求 API server

## Problem

一个 Ready 的自签 CA 集群每 30 秒重跑一次完整 pass，而稳态的 pass 什么都不改：读进来的 PKI 对象与上一轮
一模一样。但 PKI 当时一律直连 API server 读——宿主（`kcm`）可能按自己的口径过滤 Secret，operator 不能
假设 manager 缓存里有它们。一个 m 个成员的集群每轮 pass 付 13 + 2m 次直连请求（m = 3 时是 18 GET +
1 LIST），串行、全在缓存之外，无论有没有变化都照做；1000 个集群就是每秒约 630 个请求，并随集群数线性
增长。其中那一次 LIST 是本命名空间的 Client CA Secret：信任包每轮都重新列一遍。

## Decision

- **缓存范围**：`controller.CacheOptions()` 在原有的高基数对象之外新增三类，都按
  `etcd.crochee.io/cluster` 标签收窄：Secret、cert-manager Certificate、cert-manager Issuer。
- **operator 自己的 PKI 对象读走缓存**：带 cluster label 的对象——operator 的 Issuer 与 Certificate、
  cert-manager 为它们签发的 Secret（`<cluster>-ca`、`<cluster>-admin`、`<member>-peer`、
  `<member>-server`）、operator 自己写的签名 Secret `<cluster>-ca-rotating`——经 `Options.PKI` 读，它
  可以是缓存客户端。写永远直连。
- **用户自有的对象不进缓存，经 `directReader()` 直连读**：`spec.ca.issuerRef` 指的 Issuer、它的 CA
  Secret、Client CA Secret、快照的 S3 凭据 Secret 与 CA Secret。它们不带 cluster label，永远不在收窄的
  缓存里。
- **不可逆决定之前直连读**：删除集群或成员的 Secret / Certificate 之前、创建撞名后的归属判定、要求
  cert-manager 重签（在 `RetryOnConflict` 里）之前的读，以及收敛用的创建撞名兜底读，都走
  `directReader()`。缓存是最终一致的，删东西之前要看 API server 眼前的状态。
- **独立部署不再单独建直连 PKI client**：`PKI` 留空取 manager 的 client。嵌入方有两条路：合并
  `controller.CacheOptions()` 后传 manager 的 client，得到稳态零请求；继续传直连 client，行为与之前
  一致（正确，只是没有收益）。不强制任何宿主缓存 Secret。
- **Client CA Secret 的列表缓存一个稳态周期**：进程内一张表存全部命名空间里带 client-ca 标签的 Secret
  的证书，每个稳态周期至多列举一次——`SetupWithManager` 把时效设为稳态周期，零值表示不缓存、每次
  列举（harness 如此）。新增或删除一个 Client CA Secret 最晚一个稳态周期后进信任包或从信任包消失，
  与原来每 30 秒列举一次的上限相同。
- **稳态周期可配、默认不变**：`Options.SettledRequeue`（独立部署 `--settled-requeue`，默认 30 秒，不小于
  1 秒）取代 `settledRequeue` 常量的全部用处：Ready、缩容到 0、别的 finalizer 持有的删除中集群、成员
  模板无效。默认不放大：它是 NOSPACE / CORRUPT 告警的探测节奏（etcd 没有告警推送），也是证书续期与
  Client CA 变化被看到的最长期限。
- **续期不需要 watch**：证书续期最晚在下一次稳态 pass 被看到，和之前一样。
- **RBAC**：Secrets 新增 `watch`；Certificates、Issuers 新增 `list;watch`——缓存读的前提。

## Considered Options

- **保持直连读，只把稳态周期拉长（否决）**：请求数仍是 O(集群数)，只是系数变小；而拉长周期直接推迟
  NOSPACE / CORRUPT 告警的发现。etcd 没有告警推送，这是拿告警处置延迟换 API 负载。
- **watch Secret 与 Certificate，去掉稳态轮询（否决）**：缓存收窄到 cluster label 之后 watch 本来就跟着
  来（缓存读需要 `list;watch`），但去掉轮询不行：etcd 告警只能靠 pass 问出来。而且要让每个宿主都为
  Secret 建 informer，正是嵌入方不要的强制。
- **缓存命名空间里全部 Secret，用 Transform 剥掉别人的数据（否决）**：要 watch 命名空间里每一个
  Secret——service account token、每个应用的凭据——内存与 watch 负载都不受 operator 控制；按标签收窄只看
  自己的对象，范围更紧。
- **把 pass 拆成便宜的 etcd 刷新与按指纹门控的 PKI 收敛（否决）**：读走了缓存之后，PKI 收敛每轮只花大约
  一毫秒，指纹与内存状态换不来什么。

## Consequences

- **稳态 pass 的成本**：直连请求 13 + 2m → 0（Client CA 列举每进程每稳态周期至多一次，不按集群计）；
  etcd RPC 不变（3 + 2m）；TLS 握手 1 + m → 0 由连接池完成（ADR 0019）。常规套件的稳态预算测试钉住
  它：5 个已 Ready 的集群、稳态周期调到 1 秒，稳定后 GET 与写的增量为 0、LIST 增量每周期至多 1、成员
  与快照 controller 不 reconcile、连接池未命中为 0。
- **RBAC 变宽**：Secrets 多了 `watch`，Certificates 与 Issuers 多了 `list;watch`。operator 本来就能读这些
  对象，新增的只是 watch；但受管集群的私钥（`<cluster>-ca`、`<cluster>-admin`、成员的 peer/server 私钥）
  现在留在进程内存里，与 informer 同寿。同一个 RBAC，驻留更久。
- **读是最终一致的**：证书续期最晚一个稳态周期后被看到，与之前相同。需要 read-your-writes 的路径
  （创建撞名后的归属判定、要求重签、删除之前）必须走 `directReader()`。这是新增的一条规矩：每新增一处
  PKI 读都要先分类——自己的、可逆的走缓存；别人的、不可逆的走直连。
- **嵌入方的义务**：传 manager 的 client 当 `PKI` 的宿主必须合并 `controller.CacheOptions()`（或自己把
  同样的三类对象收窄到 cluster label）；继续传直连 client 的宿主行为不变，只是没有收益。
- **更难的地方**：缓存模式（`spec.ca.issuerRef` 的集群收敛、稳态预算）只有 envtest + 真 manager 才证明
  得了，原有 harness 用的是直连 client；稳态周期可配之后，harness 里断言 `RequeueAfter` 的用例要跟着
  配置走。
- **不做的事**：不做标签分片，横向扩展仍靠 `--namespace`；EtcdMember 与 Pod 仍按 cluster label 列举，
  不加 field index（ADR 0007 不变）；不用 watch 代替稳态轮询去发现证书续期或 Client CA 变化。
- **复审触发**：宿主无法按标签收窄 Secret（只能全量缓存或全不缓存）；某条路径需要 read-your-writes 而
  `directReader()` 给不了；稳态周期需要与告警探测节奏分开（例如把告警探测拆成独立、更快的节奏）。
