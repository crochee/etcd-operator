---
status: accepted
---

# PKI 对象读走按 cluster label 收窄的缓存：自建 CA 的集群稳态 pass 不请求 API server

## Problem

一个 Ready 的自签 CA 集群每 30 秒重跑一次完整 pass，而稳态的 pass 什么都不改：读进来的 PKI 对象与上一轮
一模一样。但 PKI 当时一律直连 API server 读——宿主（`kcm`）可能按自己的口径过滤 Secret，operator 不能
假设 manager 缓存里有它们。一个三成员集群每轮 pass 付 33 次直连请求，串行、全在缓存之外，无论有没有变化
都照做——按改动前的代码在 harness 里数出来：32 GET + 1 LIST，即 19 个 Secret、10 个 Certificate、2 个
Issuer、旧版 `<cluster>-pod-template` ConfigMap 各一次 GET，Client CA Secret 一次 LIST；1000 个集群就是
每秒约 1100 个请求，并随集群数线性增长。其中那一次 LIST 是本命名空间的 Client CA Secret：信任包每轮都
重新列一遍。

## Decision

- **缓存范围**：`controller.CacheOptions()` 在原有的高基数对象之外新增三类，都按
  `etcd.crochee.io/cluster` 标签收窄：Secret、cert-manager Certificate、cert-manager Issuer。
- **operator 自己的 PKI 对象读走缓存**：带 cluster label 的对象——operator 的 Issuer 与 Certificate、
  cert-manager 为它们签发的 Secret（`<cluster>-ca`、`<cluster>-admin`、`<member>-peer`、
  `<member>-server`）、operator 自己写的签名 Secret `<cluster>-ca-rotating`——经 `Options.PKI` 读，它
  可以是缓存客户端。写永远直连。签出的 Secret 之所以带 cluster label，是因为 cert-manager 只把
  Certificate 的 `spec.secretTemplate.labels` 复制到它签发的 Secret 上，不复制 Certificate 自己的 labels
  （v1.21.3，`pkg/controller/certificates/issuing/internal/secret.go`），而 operator 在 `newCertificate` 与
  `newMemberCertificate`（`internal/etcd/objects.go`）里把 cluster label 写在 secretTemplate 里：这是
  label 收窄的 Secret 缓存装得下签发 Secret 的全部原因。
- **旧版 `<cluster>-pod-template` ConfigMap 是带 label 的非 PKI 对象，例外地读走缓存**：它不是 PKI，但
  更早的版本写它时也带了 cluster label，所以收窄的缓存里有它，`deletePodTemplateConfigMap` 经 manager 的
  client 从缓存读它（`internal/etcd/pki.go`），这一读不再请求 API server。标签被手工去掉的残留不在缓存
  里，看不到，也就留下。
- **用户自有的对象不进缓存，经 `directReader()` 直连读**：`spec.ca.issuerRef` 指的 Issuer、它的 CA
  Secret、Client CA Secret、快照的 S3 凭据 Secret 与 CA Secret。它们不带 cluster label，永远不在收窄的
  缓存里。代价落在带 `spec.ca.issuerRef` 的 Ready 集群上：它每轮 pass 仍直连读 3 次——`issued()` 读一次
  Issuer，`activeCA()` 再读一次 Issuer 与它的 CA Secret——1000 个这样的集群约每秒 100 个请求。
- **不可逆决定之前直连读**：删除集群或成员的 Secret / Certificate 之前、创建撞名后的归属判定、要求
  cert-manager 重签（在 `RetryOnConflict` 里）之前的读，以及收敛用的创建撞名兜底读，都走
  `directReader()`。缓存是最终一致的，删东西之前要看 API server 眼前的状态。
- **独立部署不再单独建直连 PKI client**：`PKI` 留空取 manager 的 client。嵌入方有两条路：合并
  `controller.CacheOptions()` 后传 manager 的 client，得到自建 CA 集群的稳态零请求；继续传直连
  client，行为与之前一致（正确，只是没有收益）。不强制任何宿主缓存 Secret。
- **Client CA Secret 的列表按命名空间缓存一个稳态周期**：进程内一张表，每个命名空间一份该命名空间里
  带 client-ca 标签的 Secret 的证书（按名字排序），每份在它的命名空间有集群 pass 时每个稳态周期至多
  列举一次，`List` 限定在该命名空间——它是 `Options.ClientCAs`，`etcd.SetupWithManager` 总是把它建成
  `NewClientCAStore(settledRequeue, now)`，时效即稳态周期；零值时效表示不缓存、每次列举（harness 不设
  store，效果相同）。只管一个命名空间的 `--namespace` 部署只列自己的命名空间，一个命名空间级的 Role
  就够。列表活一个稳态周期，而一个集群的 pass 每周期来一次：新增或删除一个 Client CA Secret 最晚两个
  稳态周期（默认 60 秒）后进信任包或从信任包消失，原来每轮 pass 列举一次时是一个稳态周期；换来的是
  每个命名空间每周期一次 LIST，而不是每轮 pass 一次。
- **稳态周期可配、默认不变**：`Options.SettledRequeue`（独立部署 `--settled-requeue`，默认 30 秒，不小于
  1 秒）取代 `settledRequeue` 常量的全部用处：Ready、缩容到 0、别的 finalizer 持有的删除中集群、成员
  模板无效。默认不放大：它是 NOSPACE / CORRUPT 告警的探测节奏（etcd 没有告警推送），也是证书续期被
  看到的最长期限；Client CA 变化被看到的最长期限是它的两倍。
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

- **稳态 pass 的成本**：自建 CA 的集群直连请求 33 → 0（三成员集群：32 GET + 1 LIST；Client CA 列举每个
  命名空间每稳态周期至多一次，不按集群计），带 `spec.ca.issuerRef` 的集群是 33 → 3 个 GET；etcd RPC 不变
  （2 + 2m）；TLS 握手为 0（ADR 0019：成员的 `Status` 走池化的单端点连接）。常规套件的稳态预算测试
  （`internal/etcd/steady_state_test.go`）钉住自建 CA 的那一半：5 个已 Ready 的集群（同一个命名空间）、
  稳态周期调到 1 秒，稳定后 GET 与写的增量为 0、LIST 增量每周期至多 1、成员与快照 controller 不
  reconcile、连接池未命中为 0；带 `spec.ca.issuerRef` 的 Ready 集群每轮恰好 3 个 GET 另有测试钉住。
  `make scale` 在一个命名空间、稳态周期 30 秒、ADR 0020 的索引之下量过：300 集群 × 3 成员 10.0 pass/s、
  平均 2.53 毫秒、40 秒窗口 1 次 LIST、池 1200 条、0 未命中、RSS 169 MiB；1000 集群 33.3 pass/s、平均
  2.56 毫秒、1 次 LIST、池 4000 条（上限 4096）、0 未命中、队列深度 0、RSS 396 MiB、约 0.16 核。
- **RBAC 变宽**：Secrets 多了 `watch`，Certificates 与 Issuers 多了 `list;watch`。operator 本来就能读这些
  对象，新增的只是 watch；但受管集群的私钥（`<cluster>-ca`、`<cluster>-admin`、成员的 peer/server 私钥）
  现在留在进程内存里，与 informer 同寿。同一个 RBAC，驻留更久。
- **读是最终一致的**：证书续期最晚一个稳态周期后被看到，与之前相同；Client CA Secret 的变化最晚两个
  稳态周期后被看到，比原来每轮 pass 列举一次多一个周期。需要 read-your-writes 的路径
  （创建撞名后的归属判定、要求重签、删除之前）必须走 `directReader()`。这是新增的一条规矩：每新增一处
  PKI 读都要先分类——自己的、可逆的走缓存；别人的、不可逆的走直连。
- **嵌入方的义务**：传 manager 的 client 当 `PKI` 的宿主必须合并 `controller.CacheOptions()`（或自己把
  同样的三类对象收窄到 cluster label）；继续传直连 client 的宿主行为不变，只是没有收益。两者都不做的
  宿主——`PKI` 留空，也不合并——并不回到直连：operator 自己的 PKI 读仍然落在 manager 的缓存上。
  controller-runtime 的 client 读一个还没有 informer 的类型时会把 informer 起起来，除非宿主自己收窄过，
  否则不带任何 label selector，并等它 list 完所有 watch 的命名空间才返回；于是第一次读 Secret、
  Certificate、Issuer 各付一次全量 list，宿主的内存里从此留着这些命名空间的每一个 Secret，不只是
  operator 的。行为正确、自建 CA 的稳态同样零请求，但这正是直连那条路避免的缓存；用户自有的 PKI 不受
  影响，它本来就走 manager 的 API reader（`directReader()`）。反过来，合并了 `CacheOptions()` 的宿主也
  不能再经 manager 的 client 读自己不带 label 的 Secret、Certificate、Issuer：宿主要么经 manager 的 API
  reader 读它们，要么不合并、继续传直连 client。
- **更难的地方**：缓存模式（`spec.ca.issuerRef` 的集群收敛、稳态预算）只有 envtest + 真 manager 才证明
  得了，原有 harness 用的是直连 client；稳态周期可配之后，harness 里断言 `RequeueAfter` 的用例要跟着
  配置走。
- **不做的事**：不做标签分片，横向扩展仍靠 `--namespace`；不用 watch 代替稳态轮询去发现证书续期或
  Client CA 变化。EtcdMember 与 Pod 本 ADR 写成时仍按 cluster label 扫描列举（平均 3.7 毫秒在 300
  集群，6.0 毫秒在 1000 集群），规模实测后改为按 label 建的缓存索引，见 ADR 0020；一个进程的容量
  从此按集群计——内存与连接池条目——再多的 fleet 按 `--namespace` 拆。
- **复审触发**：宿主无法按标签收窄 Secret（只能全量缓存或全不缓存）；某条路径需要 read-your-writes 而
  `directReader()` 给不了；稳态周期需要与告警探测节奏分开（例如把告警探测拆成独立、更快的节奏）；
  带 `spec.ca.issuerRef` 的集群多到它每轮 3 个 GET 成为管理面的负载。
