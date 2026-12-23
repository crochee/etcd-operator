# 稳态成本与吞吐：自建 CA 的稳态 pass 零 API 请求，三个 controller 并行，etcd 连接复用

Status: resolved

## Problem Statement

平台要在一个管理集群里管上千个 `EtcdCluster`，并且会批量创建。按现状读代码计数，一个 Ready 的 3 成员
自签 CA 集群每 30 秒重跑一次完整 pass，每次直连 API server 19 次（18 GET + 1 LIST，全在缓存之外、
串行）、新建 4 条 etcd TLS 连接，而且无论有没有变化都照做：1000 个集群就是每秒约 630 个请求、
133 次握手。除此之外：

- `EtcdMember` 与 `EtcdSnapshot` 两个 controller 用的是 controller-runtime 的默认值 1 个 worker，所有
  集群所有成员的 claim、Pod、证书操作挤在一个 goroutine 上，kcm 嵌入时也调不了。
- `EtcdSnapshot` 的两处列举按命名空间全量 List 并深拷贝，再在内存里按 `spec.cluster` 过滤；开了备份
  之后成本 ∝ 集群数 × 成员数 × 保留数，Pending 快照每 5 秒重复一次。
- 告警探测逐成员串行拨号，每个 10 秒超时：一个有成员失联的集群一次 pass 占住 worker 二十多秒，五六个
  这样的集群就占满默认的 4 个 worker，健康集群的事件排在后面。
- etcd 不可达的集群每 5 秒重试一次，每次等满超时。
- 一次 reconcile 没有总超时，挂起的 API 调用会永久占住 worker。
- 仓库里没有任何规模测试，容量数字全是推算；默认 Deployment 的上限是 500m CPU / 256Mi。

## Solution

- **自建 CA 的稳态 pass 不请求 API server**：operator 自己创建的 PKI 对象（Issuer、Certificate，以及
  cert-manager 为它们签发的 Secret）都带 cluster label，按 label 进 manager 缓存，读取走缓存、写入直连；
  用户自有的 PKI 对象（`spec.ca.issuerRef` 指的 Issuer 及其 CA Secret、Client CA Secret）不进缓存，
  走直连读——所以带 `spec.ca.issuerRef` 的 Ready 集群每轮 pass 仍付 3 个 GET。Client CA Secret 的列举
  结果在进程内按命名空间各缓存一个稳态周期，变化最晚两个稳态周期被看到。删除、冲突这类不可逆决定
  之前仍然直连读。
- **稳态周期可配、默认不变**：稳态周期默认仍是 30 秒——它同时是 NOSPACE / CORRUPT 告警的探测节奏，
  etcd 没有告警推送。独立部署用 `--settled-requeue`、嵌入方用 `controller.Options` 调整。
- **三个 controller 同一个并发度**：`MaxConcurrentReconciles` 对 EtcdCluster、EtcdMember、EtcdSnapshot
  三个 controller 都生效；每次 reconcile 带总超时。
- **快照按字段选择器列举**：`EtcdSnapshot` 的 CRD 把 `spec.cluster` 声明为 selectable field，operator
  在自己的 informer cache 上为它建 field index；两处列举改为按 `spec.cluster` 的字段选择器——缓存
  客户端走索引，直连客户端走 API server。这修订了 ADR 0007 里「不给 CR 加 cache field index」的判断。
- **慢 pass 设界**：告警探测对每个成员并行、各带 3 秒超时；etcd 不可达的集群按
  5s → 10s → … → 2 分钟封顶退避，集群恢复应答或消失时清零。
- **etcd 连接复用**：operator 自带的 dialer 包一层有界连接池（按 endpoints + 身份摘要为键，空闲
  max(90 秒, 2 × 稳态周期) 回收，上限 4096 条、`--max-etcd-clients` 可调，LRU 淘汰），随 manager 启停；
  调用方的 `Close()` 变成归还。
- **规模可测**：envtest 上用真 manager + 每集群一个假 etcd 协议造 N 个已 Ready 的集群，`make scale`
  报告 pass 延迟、API 请求、RSS、队列深度；常规套件里一个小 N 的稳态预算测试钉住「自建 CA 的零 API 请求」。
- **部署与文档**：Deployment 的 limit 与 `GOMEMLIMIT` 按 1000 集群 × 3 成员的实测设定并带并发参数，
  request 按 400 个集群左右的需要预留（小集群也调度得下两个副本，接近目标规模时调高）；备机预热用
  flag 开启；README、`AGENTS.md`、术语表、ADR 对齐。

## User Stories

1. 作为管理上千个 etcd 集群的平台运维，我想自建 CA 的 Ready 集群稳态 pass 不再请求 API server，以便
   集群数增长时管理面 API server 的负载不随之线性增长（带 `spec.ca.issuerRef` 的集群例外：每轮
   3 个 GET）。
2. 作为运维，我想批量创建集群时所有成员的 claim、Pod、证书操作并行执行，以便批量创建不被一个
   goroutine 拖慢。
3. 作为运维，我想快照的列举只取本集群的快照，以便开了备份之后成本不随命名空间内快照总数增长。
4. 作为运维，我想 `kubectl get etcdsnapshots --field-selector spec.cluster=<name>` 可用，以便排障时
   按集群筛快照。
5. 作为运维，我想告警探测并行、对失联成员有短超时，以便部分成员失联时一次 pass 仍是秒级。
6. 作为运维，我想 etcd 不可达的集群逐步放慢重试，以便少数故障集群不拖慢健康集群的事件处理。
7. 作为运维，我想 NOSPACE / CORRUPT 告警仍在 30 秒内被发现，以便降负载不以告警处置延迟为代价；
   需要时我可以自己把稳态周期调大。
8. 作为运维，我想 etcd 连接在 pass 之间复用，以便稳态不反复做 TLS 握手。
9. 作为运维，我想连接池有上限，以便它不会随集群数无限占用内存和文件描述符。
10. 作为运维，我想一次 reconcile 有总超时，以便挂起的 API 调用不会永久占住 worker。
11. 作为嵌入方（kcm），我想同样的开关通过 `controller.Options` 生效，以便内嵌模式获得同样的吞吐。
12. 作为嵌入方，我不想被强制缓存 Secret，以便不合并缓存配置、继续传直连 PKI client 时行为与现状
    一致。
13. 作为 SRE，我想 `make scale` 给出 pass 延迟、API 请求、RSS、队列深度，以便容量规划有数据而不是
    推算。
14. 作为 SRE，我想 Deployment 的资源按 1000 集群设定并带并发参数，以便默认部署在目标规模内不被
    CPU / 内存限死。
15. 作为运维，我想备机副本预热缓存，以便 leader 切换后不必从冷缓存开始。
16. 作为读代码的人，我想 ADR 与术语表记下这些决定及其边界，以便后来者不会把它们改回去。

## Implementation Decisions

**并发度与 reconcile 超时（票据 01）**

- `etcd.Options.MaxConcurrentReconciles` 对三个 controller 都生效，零取默认 4；文档从「多少个集群并行」
  改成「多少个对象并行」。
- 新增 `etcd.Options.ReconciliationTimeout`：每次 reconcile 的 context 带这个 deadline，零取默认 5 分钟
  （大于一次 S3 删除的 2 分钟上限）。超时的 pass 以错误返回，走 workqueue 的退避重试；告警处置的进度
  在 `status.maintenance` 里，下一次 pass 接着做。独立部署与嵌入方共用同一个值，经 `controller.Options`
  传入。

**快照按 `spec.cluster` 字段选择器列举（票据 02）**

- `EtcdSnapshot` 的 CRD 用 controller-gen 的 selectable field 标记声明 `spec.cluster`（Kubernetes 1.32
  起 GA），API server 认 `fieldSelector=spec.cluster=<name>`。
- operator 注册时在自己的 manager cache 上为 `EtcdSnapshot.spec.cluster` 建 field index；缓存客户端的
  `MatchingFields` 走索引，直连客户端（envtest harness、`kubectl`）走 API server。
- 备份调度的「本集群快照」与快照串行化的「同集群更早的未完成快照」两处列举都改为命名空间 +
  `MatchingFields{spec.cluster}`。成员与 Pod 仍按 cluster label 列举（ADR 0007 不变：label 扫描不拷贝
  非匹配对象，成本可接受）。
- 新 ADR 修订 ADR 0007 中「不给 CR 加 cache field index」的那条选项：selectable field 让 API server 与
  缓存认同一个选择器，ADR 0007 当时反对的理由（两处口径、harness 要改）不再成立。ADR 0007 的 front
  matter 加 note 指向新 ADR。

**etcd 连接池（票据 03）**

- 连接池是一个 `DialFunc`：键 = 排序后的 endpoints + 身份（CA、证书、私钥）的 SHA-256；值 = 内层
  dialer 开出的客户端与其最近一次归还时间。身份变了（证书续期、CA 轮换）就是另一个键，旧条目空闲
  后回收。
- 归还：`Dial` 返回的 `Protocol` 的 `Close()` 只更新最近归还时间，不关连接。调用方每个 dial 恰好
  `Close` 一次，这点现有代码已满足。
- 回收与上限：空闲超过 max(90 秒, 2 × 稳态周期) 的条目由随 manager 启动的清扫循环（ticker +
  `ctx.Done()`）关闭并移除，manager 停止时全部关闭；一次调用撞到自己 deadline 的租用归还时不回池，
  下一轮 pass 重新拨号；条目数超过 `MaxEtcdClients`（独立部署 `--max-etcd-clients`，默认 4096）时在
  获取路径上按 LRU 淘汰并关闭最旧的。同一键的并发获取只拨一次（singleflight）。
- 只有 operator 自带的 dialer 被包进连接池：`controller.SetupWithManager` 在调用方没有提供 `Dial`
  时建池、注册为 manager 的 Runnable、用池的 `Dial`。测试注入的 dialer 行为不变。
- 指标：命中、未命中、淘汰三个计数与当前条目数一个 gauge，注册在 controller-runtime 的 registry 里，
  无对象标签。

**PKI 读走缓存（票据 04）**

- `controller.CacheOptions()` 新增三类按 cluster label 收窄的缓存：Secret、cert-manager Certificate、
  cert-manager Issuer。
- 读写口径：operator 自己的 PKI 对象经 `Options.PKI` 读（可以是缓存客户端），写永远直连；用户自有的
  PKI 对象经 `directReader()` 读——`spec.ca.issuerRef` 指的 Issuer、它的 CA Secret、Client CA Secret，
  带 `spec.ca.issuerRef` 的 Ready 集群每轮 pass 为此付 3 个 GET（Issuer 两次、CA Secret 一次）。
  不可逆决定（删除集群或成员的 Secret / Certificate、创建撞名后的归属判定、要求 cert-manager 重签）
  之前的读走 `directReader()`。收敛用的创建撞名兜底读也走 `directReader()`。
- 独立部署不再单独建直连 PKI client：`PKI` 留空取 manager 的 client。嵌入方可以继续传直连 client
  （行为与现状一致，只是没有收益），或合并 `CacheOptions()` 后传 manager 的 client。
- 续期不需要 watch：稳态周期仍然是证书续期的上限，最晚在下一次稳态 pass 被看到，和现状一样。
- Client CA Secret：进程内一张表，按命名空间各存一份该命名空间里带 client-ca 标签的 Secret 的证书
  列表，每份最多每个稳态周期列举一次，`List` 限定在该命名空间（`Options.ClientCAs`，一个
  `NewClientCAStore(ttl, now)`，`etcd.SetupWithManager` 总是以稳态周期为 TTL 建它，用 `Options.Now`
  的时钟；harness 不设它，每次列举）。只管一个命名空间的 `--namespace` 部署只列自己的命名空间，一个
  命名空间级的 Role 就够。列表活一个稳态周期，而一个集群的 pass 每周期来一次：新增或删除一个 Client
  CA Secret 最晚两个稳态周期（默认 60 秒）后进信任包或从信任包消失，原来每轮 pass 列举一次时上限是
  一个稳态周期；换来的是每个命名空间每周期一次 LIST，而不是每轮 pass 一次。
- 稳态周期：新增 `Options.SettledRequeue`，零取 30 秒；取代所有用 `settledRequeue` 常量的地方
  （Ready、缩容到 0、别的 finalizer 持有的删除中集群、成员模板无效）。独立部署的 flag 是
  `--settled-requeue`，校验不小于 1 秒。
- RBAC：Secrets 新增 `watch`；Certificates、Issuers 新增 `list;watch`（缓存读取需要）。

**EtcdMember 与 Pod 按集群 label 的缓存索引列举（票据 08，规模实测后追加）**

- 规模实测（`make scale`）暴露了一处超线性成本：一次 pass 按集群 label 列成员与 Pod，缓存做的是
  「命名空间全扫 + label 匹配」，单次 pass ≈ 2.7 ms + 3.3 µs × 同命名空间集群数，二次项在约 740 个
  集群处追平线性项。
- operator 注册时在 manager cache 上按集群 label 的值为 `EtcdMember` 与 `Pod` 各建一个 field index；
  pass 列成员、孤儿成员释放、pass 列 Pod 三处改用 `MatchingFields{集群 label 键: 集群名}`。归属口径
  不变（ADR 0007：只认 label）：索引是从 label 派生的访问路径，不是第二个来源。
- 测试 harness 用直连 client，API server 不认这个 field selector：harness client 上的 interceptor 把
  这一个键翻译成 label selector（仅测试）。`EtcdSnapshot` 的 `spec.cluster` 字段选择器由 selectable
  field 支撑，不翻译。
- 新 ADR 修订 ADR 0007 对 cache field index 的判断（ADR 0020）。

**每个成员一条池化连接承载它的 Status 与告警（票据 09，规模实测后追加）**

- 票据 07 实测：clientv3 v3.7.5 的 `Status(ctx, endpoint)` 每次调用新开一条 TLS 连接，稳态 pass 仍是
  m 次握手（1000 个集群每秒 100 次）。改后：每个列出成员从连接池租一条单端点连接，先 `Status` 后告警，
  再归还；主连接只剩 `MemberList` 与 `AuthStatus`；失 quorum 时的回退探测同样走池化连接。稳态握手为 0，
  etcd RPC 仍是 2 + 2m（只省掉主连接上那次 `AlarmList`：改前是 3 + 2m）。
- `Protocol`：`Members` 只列成员；新增 `Status`；删除 `MemberStatuses`；告警收集并入逐成员探测。
- 连接池上限可配：`MaxEtcdClients` / `--max-etcd-clients`（默认 4096）。每条真实连接有内存成本
  （主连接 281 KiB、单端点 100 KiB），一个进程的容量由它和内存上限共同决定。

**告警并行与不可达退避（票据 05）**

- `collectAlarms`：主连接照旧问一次，然后对每个有 client URL 的列出成员并行拨号、问告警，各自带
  3 秒超时（新常量，与成员 Status 探测同量级），结果去重。拨号失败的成员照旧跳过。票据 09 之后告警
  并入逐成员的探测，主连接不再问告警，见下。
- 退避：reconciler 内一张按 EtcdCluster 键的表，记「连续多少次 pass 实时 etcd 不可达（`MemberList`
  失败）」。第 n 次不可达的 pass 以 `memberRequeue × 2^(n-1)` 重排队，封顶 2 分钟；一旦可达就清零，
  集群不存在（`NotFound`）时遗忘。它只是重排队提示，不是决策输入：Pod 事件仍然立即唤醒集群。部分
  成员失联但 `MemberList` 成功的集群不退避（扩容时等 learner 追上依赖 5 秒重排队）。

**规模测试（票据 06）**

- 测试基础设施（无 build tag，常规套件也用）：在 envtest 上起一个真 manager，三个 controller 经
  `controller.SetupWithManager` 注册；一个按集群分开的假 etcd 协议（从 endpoints 的主机名认出集群），
  每个集群三个 Ready voter、认证已开；一个把 N 个已 Ready 集群的对象（EtcdCluster、带模板与状态的
  EtcdMember、Ready 的 Pod、Secret、Service、ConfigMap、PDB、Issuer、Certificate）按真实渲染器写进
  API server 的造数函数。指标从 controller-runtime 的 registry 里读。
- 常规套件的稳态预算测试：小 N（5 个集群，同一个命名空间），稳态周期调短，跑过若干个周期后断言
  非 watch 的 API 请求增量 ≤ 1（Client CA 列举）、三个 controller 的 reconcile 次数没有热循环、连接池
  未命中为 0。
- `make scale`（`-tags scale`，不进常规套件）：`SCALE_CLUSTERS`（默认 300）个集群，稳定后观察一个窗口，
  报告每 controller 的 reconcile 速率与平均/最大耗时、按动词的 API 请求数、连接池命中/未命中、RSS、
  队列深度，并以预算断言（稳态 API 请求率、reconcile 速率 ≈ N / 稳态周期、RSS / 集群上限）。
- Deployment 的 limit 与 `GOMEMLIMIT` 取自 1000 集群的那次运行；request 取约 400 个集群的需要。

**部署与文档（票据 07）**

- Deployment：显式传 `-max-concurrent-reconciles`；CPU / 内存的 limit 与 `GOMEMLIMIT` 按 1000 集群 × 3
  成员的实测 RSS 与 CPU 设定并留余量；request 是例外：按 400 个集群左右的需要设定（250m CPU / 512Mi），
  让小集群调度得下两个副本，接近目标规模的 fleet 调到预期用量；注释写明依据；`-warm-standby` 让
  备机副本预热缓存（controller-runtime 的 `EnableWarmup`，manager 级，默认关）。
- README 的规模段落改成新的成本模型与开关；`AGENTS.md` 的架构描述、Important Files 与 Verification
  清单对齐；术语表新增 **Settled requeue**、**Protocol client pool**、**Unreachable backoff**，修订
  **Client CA Secret** 的时效描述；ADR：PKI 读走缓存、快照按 selectable field 列举、etcd 连接池与慢 pass
  设界各一条。

## Testing Decisions

- 好测试只断言外部可见行为：API server 收到多少请求、对象是否收敛、`RequeueAfter` 是多少、连接被拨了
  几次关了几次；不断言内部调用顺序。
- **envtest + 真 manager + `controller.SetupWithManager`**（新增的缝，票据 01、04、06 用）：并发度
  （ barrier 让三个对象的第一次读等到三个同时在飞）、reconcile deadline（dialer 收到的 context 带
  deadline）、自建 CA 的稳态零 API 请求、`spec.ca.issuerRef` 的集群在缓存模式下照常收敛并钉住每轮
  3 个 GET、规模数字。先例：`TestAMemberAUserCreatedEnqueuesItsCluster`。
- **现有 harness（直连 client + fakeProtocol）**：快照按字段列举（直连客户端走 API server 的 selectable
  field，备份与串行化的既有用例全部保留并新增「同命名空间另一个集群的快照不被列出」）、退避表、
  告警并行（barrier 证明三个成员的探测同时在飞）、Client CA 缓存的时效。
- **纯单测（`-race`）**：连接池——同键复用只拨一次、身份变化重拨、`Close` 归还不关连接、空闲回收、
  上限 LRU 淘汰、同键并发只拨一次、manager 停止时全部关闭；退避表。
- 每个票据先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、
  `dryer .` 全绿才算完成。

## Out of Scope

- 标签分片（决定不做）；横向扩展仍靠 `--namespace`。
- 默认放大稳态周期：默认 30 秒不变，只做成可配置。
- 用 watch 代替稳态轮询去发现证书续期或 Client CA Secret 变化。
- 把 etcd 告警探测从稳态 pass 里拆出来（etcd 没有告警推送）。
- kind e2e 新增用例；kcm 仓库的改动。

## Further Notes

- 评估时数出来的稳态成本（自签 CA、m 个成员）：直连 API server 13 + 2m 次请求、1 + m 次新建 TLS 连接、
  3 + 2m 次 etcd RPC，每 30 秒一次。本次之后自签 CA 的稳态 pass 直连请求为 0（Client CA 列举每个稳态
  周期每个命名空间一次；带 `spec.ca.issuerRef` 的集群每轮 3 个 GET），握手为 0，etcd RPC 不变
  （2 + 2m）。
- 默认限速器是按项指数退避、没有全局桶；`GetConfig` 关闭了客户端限速，上限由 APF 决定。本次不动。
- 用户决定：稳态周期默认保持 30 秒（可配）；快照列举用 field index + selectable field（修订 ADR 0007
  的判断）；不做标签分片。
