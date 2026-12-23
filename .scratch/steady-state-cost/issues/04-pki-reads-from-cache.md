# 04: PKI 读走缓存，稳态 pass 零 API 请求

**What to build:** 一个 Ready 的集群在稳态 pass 里不再请求 API server。operator 自己创建的 PKI 对象
（Issuer、Certificate，以及 cert-manager 为它们签发的 Secret）都带 cluster label，按 label 进 manager
缓存，读取走缓存、写入直连；用户自有的 PKI 对象（`spec.ca.issuerRef` 指的 Issuer 及其 CA Secret、
Client CA Secret）不进缓存，走直连读。独立部署不再单独建直连 PKI client。Client CA Secret 的列举结果
在进程内缓存一个稳态周期。稳态周期做成可配（`Options.SettledRequeue` / `--settled-requeue`，默认仍是
30 秒：它是 NOSPACE / CORRUPT 告警的探测节奏）。嵌入方可以继续传直连 PKI client（行为与现状一致）。
测试基础设施（供票据 06 复用）：envtest 上的真 manager、三个 controller 经 `controller.SetupWithManager`、
按集群分开的假 etcd 协议、把 N 个已 Ready 集群的对象按真实渲染器写进 API server 的造数函数。

**Blocked by:** 01

**Status:** ready-for-agent

- [ ] `controller.CacheOptions()` 新增按 cluster label 收窄的 Secret、Certificate、Issuer 缓存；
      `cache_test` 覆盖
- [ ] 读写口径落地：收敛路径的 PKI 读经 `Options.PKI`；用户自有的 Issuer / CA Secret / Client CA Secret
      经 `directReader()`；不可逆决定（删除、创建撞名后的归属判定、要求 cert-manager 重签）之前与
      收敛的创建撞名兜底读经 `directReader()`
- [ ] 独立部署不再建直连 PKI client；RBAC 标记新增 Secrets `watch`、Certificates 与 Issuers
      `list;watch`，`rbac_test` 的表同步
- [ ] 在 cert-manager v1.21.3 的源码里确认 Certificate 的 labels 被克隆到它签发的 Secret 上；若不是，
      operator 的 Certificate 通过 `secretTemplate` 让签出的 Secret 带 cluster label
- [ ] envtest + 真 manager：`spec.ca.issuerRef` 的集群（用户 Issuer 与 CA Secret 不带 cluster label）在
      缓存模式下照常收敛到 Ready
- [ ] envtest + 真 manager（稳态预算测试）：5 个已 Ready 的集群、同一个命名空间、稳态周期调短，跑过
      若干周期后非 watch 的 API 请求增量 ≤ 1，三个 controller 没有 reconcile 热循环
- [ ] harness：Client CA 缓存——首次列举；稳态周期内不重复列举（LIST 计数）；周期过后新增或删除的
      Client CA Secret 进出信任包；`ClientCATTL` 为零时每次列举
- [ ] 稳态周期：未配置取 30 秒；`--settled-requeue` 校验不小于 1 秒；Ready、缩容到 0、别的 finalizer
      持有的删除中集群、成员模板无效四处都跟着配置走（harness 断言 `RequeueAfter`）
- [ ] 现有 harness 套件（直连 PKI client）全部通过
- [ ] `make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
