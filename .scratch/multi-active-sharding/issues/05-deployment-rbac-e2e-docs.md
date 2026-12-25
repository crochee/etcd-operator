# 05: 部署、RBAC、e2e 与文档

**What to build:** 按文档部署出来的两个副本就是多活的，换片不丢管。Deployment 两个副本都活跃，注入 `POD_NAME` / `POD_NAMESPACE`，去掉 `-warm-standby`；RBAC 补上分片需要的 leases 动词（marker、RBAC 表测试、生成的角色一起改）；kind e2e 加一例；README 和 AGENTS.md 写明多活、换片窗口、租约过期时间、环参数的改法、kcm 内嵌的开关。

**Blocked by:** 03

**Status:** ready-for-agent

- [x] `make manifests` 无 diff，RBAC 表测试包含新的 leases 动词
- [x] e2e：两个活跃副本下集群 Ready；`kubectl scale` 2→3→2 和滚动重启之后集群一直 Ready、成员数不变、备份不丢
- [ ] 同一场景下告警也不丢（kind 用例不断言告警；告警接手由 envtest 的接手测试证明，见下方评论）
- [x] 文档写明：换片窗口、租约过期约 35 秒、优雅退出立刻接手、环参数要改先缩到 0、kcm 内嵌的开关
- [ ] 先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 全绿

## Comments

- 告警接手在 envtest 里证明，不在 kind：`TestAReplicaTakesOverTheClustersOfTheReplicaWhoseLeaseWasDeleted`（`internal/etcd/sharding_test.go`）——原主的租约被删后，新主在没有 K8s 事件的情况下发现并处置一个只在 etcd 里升起的 NOSPACE 告警。`test/e2e/sharding_test.go` 证明的是真实镜像下 `kubectl scale` 2→3→2 与滚动重启之间集群一直 Ready、成员与 Pod 不变、定时备份不丢节拍；它不断言告警。
