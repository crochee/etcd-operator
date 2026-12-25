---
status: accepted
---

# PKI 对象的事件唤醒等证书的 pass

## Problem

- **成形期是一条延迟链，链上挂着 5 秒的 tick。** 一个集群从创建到 Ready 要等 cert-manager 签出：
  集群级一个（`<cluster>-admin` Secret），每个成员再各一个（`<member>-peer`、`<member>-server`）。
  两个 controller 都不 watch Secret 和 Certificate（ADR 0021 把它列为「未做」），等证书的 pass 只能
  按 `memberRequeue`（5 秒）回来再看。实测（`make create`，Pod 一建好就应答）300 个三成员集群从创建
  到全部 Ready 要 38 秒，p50 36 秒——一个什么都不缺的集群本来几轮 pass 就能走完。
- **自己写出的 Certificate 也要等。** pass 写完 Certificate 立刻从 label 作用域的缓存读它，缓存还没
  跟上就报 `EtcdCertificatesPending`（`Certificate %s is not there yet`），同样 5 秒后才回来。
- **证书失败和续期也按最慢的节奏被看见。** cert-manager 把一个 Certificate 标成 Failed 时，集群要到
  下一轮 pass 才报 `EtcdCertificatesFailed`；续期后的 Secret 要等一个稳态周期（30 秒）才被读到。

## Decision

- **两个 controller 各 watch Secret 与 Certificate 两个 kind**，事件来自 manager 的缓存：在
  `CacheOptions` 之下它们已按 cluster label 收敛，不新增 informer、不新增 API 请求、不新增 RBAC
  （secrets、certificates 本就 `list;watch`）。
- **映射按 label，不按 ownerRef。** cert-manager 签出的 Secret 默认没有 owner reference
  （`--enable-certificate-owner-ref` 不开就没有），唯一稳定的映射是 operator 写进
  `spec.secretTemplate.labels` 的那两个 label——cert-manager 把它们复制到 Secret 上。cluster controller
  用已有的 `clusterOfLabel`；member controller 用 `memberOfLabel`。
- **cluster controller 只被集群自己的 PKI 唤醒**（`clusterPKIUpdates`：带 cluster label、**不带**
  member label）。成员的证书归 member controller；成形期的 cluster pass 是会等 etcd 的那一种，每集群
  三个成员证书若都唤醒它，就是 3000 轮白跑（1000 集群）。
- **member controller 只被带 member label 的 PKI 唤醒**（`memberPKIUpdates`）。
- **update 只在 pass 会读的变更上放行**（`pkiChanged`）：`metadataChanged`（spec、label、annotation、
  ownerRef、finalizer、删除），Secret 的 `data` 变了，或 Certificate 的 cert-manager 状态变了
  （`certstate.StateOf`）。一次续期重写 status 的 revision、notAfter 而状态不变，不唤醒。create、
  delete、generic 一律放行。
- **重排队不动。** 事件负责唤醒，`memberRequeue` 仍是兜底：cert-manager 不在、Secret 永远不来，
  pass 照旧回来。

## Considered Options

- **update 全放行（否决）。** operator 自己的 adopt patch 会动 Secret 的 metadata，cert-manager 每次
  签发都重写 Certificate 的 status；全放行把这些都变成 pass。pass 幂等，不会写，但成形风暴里它们
  占 worker。
- **cluster controller 也被成员 PKI 唤醒（否决）。** 见上。由测试钉住：
  `TestAClusterWaitingForItsCertificatesIsWokenByTheSecret` 先写一个带 member label 的 Secret，断言
  一秒内 cluster controller 一轮 pass 都没有，再写 admin Secret，断言种子成员在 2.5 秒内出现。
- **按 ownerRef 用 `Owns`（否决）。** Certificate 有 ownerRef（集群级归 `EtcdCluster`，成员级归
  `EtcdMember`），Secret 没有；两种映射不如一种 label 映射，而且 `Owns` 不映射被别的 owner 收养的对象。
- **也 watch Issuer（否决）。** pass 不等 Issuer 的事件：operator 自己写它，读不到就重排队。
- **去掉等证书的 5 秒重排队（否决）。** 事件不是保证——Secret 被用户手工删掉又建、cert-manager 换了
  leader——重排队是兜底，成本只是 5 秒一轮的空 pass。
- **metadata-only watch（否决）。** Secret 的事件要看 `data` 变没变，metadata-only 看不到。

## Consequences

- **实测**（`make create`，16 个 worker、成形等待 2 秒；括号里是 watch 之前，ADR 0021 的数）：

  | 集群 × 3 | Pod 应答 | 全部 Ready | p50 | cluster controller 平均 pass | worker 忙 |
  |---|---|---|---|---|---|
  | 300 | 即答 | **23.3s**（38.3s，−39%） | 19.8s（35.8s） | 74.7ms（84.6ms） | 76%（61%） |
  | 300 | 10 秒后 | **1m03s**（1m19s，−21%） | 1m01s（1m15s） | 130ms（131ms） | 59% |
  | 1000 | 10 秒后 | **1m26s**（1m37s，−11%） | 1m19s（1m28s） | 74.7ms（81ms） | 86%（85%） |
  | 1000 | 30 秒后 | **2m48s**（2m58s，−6%） | 2m40s | 82.2ms | 71% |

  Pod 即答时 cluster controller 的 pass 数从 4402 降到 3783：等证书的 tick 不再各跑一轮空 pass。
  每个集群的写仍是约 65 次。Pod 起得越慢、集群越多，剩下的时间越是 Pod 启动和 worker 吞吐，
  watch 的占比越小。
- **并发曲线变了：事件唤醒让负载成簇，16 个 worker 仍是拐点，以上控制面先饱和。** 1000 集群、
  Pod 10 秒后应答（括号里是 watch 之前）：

  | worker | 全部 Ready | 平均 pass | cluster controller worker 忙 | 出错的 pass |
  |---|---|---|---|---|
  | 4 | 1m46s（2m01s） | 32.7ms | 96% | 0 |
  | 8 | 1m34s（1m40s） | 52.9ms | 96% | 0 |
  | 16 | **1m26s**（1m37s） | 74.7ms | 86% | 0 |
  | 32 | 没跑完（1m35s） | — | — | cluster 89、member 43，watch 断开 |
  | 64 | 2m15s（1m31s） | 324.5ms | 78% | cluster 23、member 23 |

  watch 之前等证书的 pass 各自按 5 秒的重排队错开；之后 cert-manager 签出多少 Secret，就有多少
  pass 同时醒来。替身一次签出全部（8 路并发，立即），比生产的 cert-manager（默认
  `numberOfConcurrentWorkers` 5，v1.21.3 `defaults.go`）簇得多，envtest 的控制面又和测试进程挤在
  一台机器上，所以 32 和 64 这两行量的是这个台子的上限，不是生产的数；但方向是事件驱动负载的
  性质：worker 越多，一簇事件变成的并发写入越多，先饱和的是 API server，pass 以超时失败、watch
  断开、重试再来。默认保持 16：它之上没有量到收益，只量到失败。
- **全局限流：已量，见 ADR 0023。** 限流消掉了 32 个 worker 的失败，但不换来速度，16 个 worker 不动。
- **稳态不变。** `make scale`（300 集群，40 秒窗口）：GET 0、写 0、每窗口 1 次 LIST、连接池 miss 0、
  174.9MiB（597KiB/集群）——收敛的舰队里没有 PKI 事件。一次续期会唤醒一轮 pass；它幂等，不写。
- **嵌入方必须 merge `controller.CacheOptions()`。** 不 merge 的 host（README 的「Neither」一档）
  原本只是读的时候起一个不收敛的 Secret informer，现在是为了 watch 一定会起：namespace 里所有
  Secret 都进它的内存。
- **对象不再是集群自己的，就不再唤醒集群。** 一个集群级 Secret 被加上 member label 之后，cluster
  controller 不再被它唤醒，下一轮 pass 仍按名字读到它。
- **怎么发现它坏了。** 新建集群的 status 停在 `EtcdCertificatesPending` 而对应 Secret 已存在超过 5 秒，
  是事件没到（label 作用域的缓存没看见它：Secret 缺 cluster label，或 host 的缓存另加了 selector）。
- **复审触发**：换成 watch 不到的对象（例如 cert-manager 的 CertificateRequest），或 cache 的作用域
  改变；或要在 1000 集群同时创建的风暴里把 worker 加到 16 以上——先量全局限流。
