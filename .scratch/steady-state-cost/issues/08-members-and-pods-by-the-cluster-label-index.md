# 08: EtcdMember 与 Pod 按集群 label 的缓存索引列举

**What to build:** 规模实测（票据 06）暴露的超线性成本：一次 pass 按集群 label 列本集群的 `EtcdMember` 与
Pod，缓存做的是「命名空间全扫 + label 匹配」，单次 pass ≈ 2.7 ms + 3.3 µs × 同命名空间集群数（300 个
集群 3.7 ms，1000 个 6.0 ms；二次项在约 740 个集群处追平线性项）。改成索引列举：operator 注册时在
manager cache 上为 `EtcdCluster` label 的值建两个 field index（`EtcdMember`、`Pod`），三处列举
（pass 列成员、孤儿成员释放、pass 列 Pod）改用 `MatchingFields{etcd.crochee.io/cluster: <集群名>}`，
单次 pass 的成本不再随命名空间内集群数增长。归属口径不变（ADR 0007：只认 label）——索引是从 label 派生
的访问路径，不是第二个来源。测试 harness 用直连 client，API server 不认这个 field selector，由 harness
client 上的 interceptor 把这一个键翻译成 label selector（仅测试）。用户已批准这一条，它修订规格原来的
Out of Scope 与 ADR 0007 对 cache field index 的判断。

**Blocked by:** 06

**Status:** ready-for-agent

- [ ] envtest + 真 manager（`etcd.SetupWithManager`）：经 manager client 按集群 label 的 `MatchingFields`
      列 `EtcdMember` 与 Pod，只返回该集群的；同命名空间另一个集群的不出现
- [ ] harness（直连 client + interceptor）：三处列举在直连 client 上照常工作；`EtcdSnapshot` 的
      `spec.cluster` 字段选择器不被翻译（它由 selectable field 支撑）
- [ ] 生产代码里不再有按集群 label 列 `EtcdMember` / Pod 的 `MatchingLabels`；索引只在
      `EtcdClusterReconciler.SetupWithManager` 注册一次（它是这两处列举的使用者）
- [ ] `make scale` 在 1000 个集群上重跑：单次 pass 平均耗时不随集群数增长（300 与 1000 的均值相近），
      数字写进报告
- [ ] 新 ADR：修订 ADR 0007 对 cache field index 的判断（对从 label 派生的索引、仅限缓存内访问路径）；
      ADR 0007 的 front matter note 指向它
- [ ] README / `AGENTS.md` / 术语表 **Cluster label** 对齐；`AGENTS.md` 的「每个 `MatchingFields` 都有
      索引或 selectable field」核对成立
- [ ] 规格 `.scratch/steady-state-cost/spec.md` 的 Out of Scope 与 Implementation Decisions 对齐本票
- [ ] `make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
