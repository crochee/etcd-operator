# 01: 缩容到 0 保留最后一个成员的 data claim

**What to build:** 运维把 `spec.replicas` 改成 0，集群停掉、成员全部消失，但缩容最后剩下的那个成员（当时的 leader）的 data claim 留在原处、归 `EtcdCluster` 所有；`status` 记下这份 claim，集群报一个「0 成员、数据保留」的 reason。误删成员不再等于丢数据。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] `spec.replicas: 0` 被 API server 接受；2、4、6 仍被拒；其余 CEL 规则不变；`make manifests` 无 diff
- [ ] 缩容到 0 的最后一步先把该成员的 data claim 的 ownerRef 改挂 `EtcdCluster` 并打保留标记，本轮不再做别的动作
- [ ] 下一轮停掉这个成员：**不调用**协议 `MemberRemove`；成员清理删除它的 Pod 和其余 claim，带保留标记的 data claim 保留
- [ ] `EtcdCluster.status` 记录保留的 claim 名；0 成员时集群报专门的 reason
- [ ] etcd 不应答、或被保留的成员不是健康 voter 时拒绝这一步，不动任何数据，并报条件
- [ ] `replicas: 0` 时手工创建的 `EtcdMember` 不被删除，也不触发保留
- [ ] 3→1 这类不到 0 的缩容不保留任何 claim
- [ ] 第二次 reconcile 不产生任何写入
