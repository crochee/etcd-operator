---
status: accepted
---

# 标签作用域缓存的未命中只确认，不 fallback

## Problem

- 拿来参考的设计是一个分片场景下的 `ShardedClient`：Get 缓存优先，缓存 NotFound 时按 GVK 白名单直读
  API Server；List 保持分片缓存语义，全量列表显式走 `ListAll`；直读统一过一个 `rate.Limiter`；
  `GetConfirmedNotFound` 让需要严格判定「确实不存在」的调用点显式确认；写操作用 `RetryOnConflict`。
- 本仓库的缓存不是按分片切分，而是按 label 切分（`CacheOptions`：对象带 `etcd.crochee.io/cluster`
  才进 PKI 缓存）。未命中的含义因此不同：不是「在别的分片」，而是「不是 operator 的对象」。
- 沿用未命中 fallback 会把两者混为一谈：直读回来的 Secret 没有人保证它带本集群的 label。

## Decision

- **不引入 `ShardedClient`，不做未命中 fallback。**
- **吸收「显式确认」，先用在集群级的调用点**：`issued`（`internal/etcd/pki.go`）。Certificate
  已签发（Ready=True）而它签出的 Secret 不在缓存里时，直读一次 API Server：
  - 存在但不带本集群的 cluster label → `ObjectConflict`（`Failed`），消息说出怎么修；
  - 不存在 → 仍 `CertificatesPending`（cert-manager 的 Secret 被删了，它会再签）；
  - 存在且带本集群 label → 缓存还没追上，照旧等待。
  - Certificate 未签发时不确认：那时 Secret 本来就该不在。
- **成员级的 Secret 同样确认**（peer / server，原先留给单独的决定）：
  `confirmMemberSecrets`（同文件）。只查没有 Pod 可跑（不存在或正在删除）的成员。
  - 何时查，看它是否在当前模板下应答过：从未应答过 → 立即查，在报 `MemberNeverReady` 或滚动
    它之前；此前应答过 → 只在就绪超时之后查，Pod 的正常重建不花请求。
  - 存在但不带本集群的 cluster label → `ObjectConflict`（`Failed`），消息点名 Secret、成员和
    label，并说出怎么修（把 label 放回去，或删掉 Secret 让 cert-manager 再签）；
  - 不存在，或存在且带本集群 label → 照旧等待；Certificate 未签发时不查。
- **finalizer 的写带 resourceVersion**：`ensureFinalizer` 与 `releaseFinalizer`
  （`internal/etcd/converge.go`）的 patch 用 `MergeFromWithOptimisticLock`。finalizer 列表在 merge
  patch 里被整体替换，不带乐观锁的 patch 会把别人在读与写之间加的 finalizer 无声丢掉。
- 设计里其余各条在仓库里的对应物，不重复造：
  - **List 语义边界**：缓存里的 List 都是完整 namespace 缓存或按 label 索引（ADR 0020）；跨边界的
    Client CA 列表本来就是显式的直读 List（`Options.ClientCAs`，每个 namespace 每个 settled 周期
    至多一次）。
  - **确认存在性**：`directReader()` 用于用户自有对象、每个不可逆决定之前
    （`internal/etcd/direct_read_test.go` 三个用例）和 create 冲突之后
    （`createDesired`、`internal/etcd/cache_scope_test.go`）。
  - **写冲突**：`requestCertificateIssuance` 是 `RetryOnConflict` 里先直读再带乐观锁 patch
    （`internal/etcd/ca_rotation.go`），`members.go` 与 `ca_rotation.go` 里另有两处写也带乐观锁。
    仓库里没有 `Update` 调用，状态与收敛的 patch 是 `MergeFrom`，不带 resourceVersion。finalizer 的
    patch 此前也是 `MergeFrom`，与其注释所写相反；现在带 resourceVersion，冲突是 transient
    error，由 workqueue 重试。参考设计里的 `UpdateWithConflictRetry` 不重读就重试同一个写，解决不了
    冲突，没有采用。
  - **直读限流**：直读只发生在 pass 里，pass 的起始速率已由 `--max-reconciles-per-second`
    （ADR 0023）在源头限定；再加一个令牌桶只是多一个队列。

## Considered Options

- **透明 fallback（否决）。** 缓存未命中就直读并使用结果：直读回来的 Secret 可能是任何人用这个名字
  建的、没带 cluster label 的对象，把它当集群的 admin 凭据和信任根，削弱了
  「label 是归属」这条规则（`adoptObject`）；而且等证书的 pass 会为每个还没签出的 Secret 每 5 秒
  直读一次。
- **每次未命中都确认、但不使用结果（否决）。** 每次等证书的 pass 都多一次直读，换来的诊断在
  Certificate 未签发时没有意义。
- **Certificate 已签发才确认（采用）。** cert-manager 写完 Secret 才置 Ready，所以「已签发却不在
  缓存里」按构造就是异常态；异常态才花一次直读。

## Consequences

- **稳态与成形期不变**：稳态命中缓存；成形期 Certificate 未签发不确认。单测钉住两条路径的直读
  次数都是 0（`internal/etcd/pki_confirm_test.go`）。成员级同理：稳态的成员有 Pod 可跑，不查；
  成形期签出的 Secret 带 cluster label、在缓存里，查也不直读。单测同样钉住缓存在和 Certificate
  未签发两条路径的直读次数是 0（`internal/etcd/member_secret_confirm_test.go`）。
- **多出的直读**：只在「已签发却看不到」时，一次 GET。
- **成员级确认多出的直读**（按代码路径推得，未量）：报一次 `ObjectConflict` 直读一次，至多两次
  （peer 的 Secret 不在、server 的才挡路），`failed` 一分钟后重来；Secret 确实不在时，成员停在这种
  状态的每一轮 pass 为每个不在缓存里的已签发 Secret 各直读一次，直到 cert-manager 把它再签出来。
- **finalizer 的 patch 现在会冲突**：object 在读与写之间被改过时，pass 报错重试，多一趟 pass；
  丢别人 finalizer 的窗口没有了。量过（`make create`，1000 个三成员集群、16 个 worker、Pod 10 秒后
  应答）：带乐观锁的 finalizer patch 没有冲突（出错的 pass 为 0），全部 Ready 1m25.7s，与改动前
  同一配置的 1m25.9s 相同。第一次跑出 1m36.2s，是机器负载的波动：同一份代码重跑就是 1m25.7s。
- **不 fallback 意味着标签被摘掉的 Secret 不会被自动信任**：operator 报 `ObjectConflict` 并给出
  修法，而不是悄悄继续。
- **没有量过的**：真 cert-manager 下「Ready 事件与 Secret 事件到达的先后」决定成形期有多少 pass
  会撞上「已签发、缓存里还没有」；那时的确认读到带 label 的 Secret，按等待处理，不报错。压测的
  替身不置 Ready，所以 `make create` 量不到这条路径。成员级的确认撞的也是这个窗口，读到的
  一样是带 label 的 Secret，照旧等待。
- **仍不处理，留给单独的决定**：
  - 缓存命中时不校验 cluster label 的值：名字对、带任意 cluster label 的 Secret 会被当成该集群的
    签出 Secret。
- **复审触发**：给 EtcdMember 加状态来说明签出 Secret 的问题；或缓存的作用域不再是 label。
