# 03: 换片接手

**What to build:** 环成员变化之后，移到一个副本名下的对象立刻有人管。成员变化时，每个副本从缓存里列出自己名下的 `EtcdCluster`、`EtcdMember`、`EtcdSnapshot` 并入队；启动时也做一次；副本优雅退出时删掉自己的租约，别家立刻接手而不是等租约过期。envtest 里两个真 manager：主下线后另一个接手，并且没有 K8s 事件时也在继续调谐；从 2 个 manager 加到 3 个，每个集群恰有一个主；snapshot 和它创建的 Job 落在同一个 manager。

**Blocked by:** 02

**Status:** ready-for-agent

- [ ] 主的 Lease 被删或过期后，另一个 manager 在没有任何 K8s 事件的情况下继续调谐那个集群（etcd 侧的变化也被处理）
- [ ] 从 2 个 manager 加到 3 个之后，每个集群恰有一个主，没有没人管的集群
- [ ] snapshot 和它创建的 Job 落在同一个 manager
- [ ] 用户手工创建的 `EtcdMember` 与它的集群落在同一个 manager
- [ ] 成员稳定之后，同一个集群只在一个 manager 上有 pass
- [ ] 先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 全绿
