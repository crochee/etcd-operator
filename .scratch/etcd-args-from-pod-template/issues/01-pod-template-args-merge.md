# 01: Pod 模板 args 与算子参数合并渲染

**What to build:** 运维在 `EtcdCluster.spec.podTemplate` 的 `etcd` 容器 `args` 里写参数（`--feature-gates=…`、`--experimental-*`、覆盖 `--quota-backend-bytes` 之类），每个成员 Pod 的 etcd 命令行都带上它们：算子参数在前作底，重名 flag 以用户为准；改参数按现有的逐个滚动生效。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 用户写在模板里的参数出现在每个成员 Pod 的 args 中，顺序为算子参数在前、用户参数在后
- [ ] 与算子重名的 flag 以用户的值为准（`--flag value` 与 `--flag=value` 两种写法都成立）
- [ ] 无值 flag（布尔开关）正确合并
- [ ] 合并幂等：对已经合并过的参数列表再合并一次，输出不变
- [ ] 手工创建的 `EtcdMember` 同样按集群模板合并
- [ ] 改参数触发现有 roll：一次只动一个成员，followers 先、leader 后；版本闸门不变
- [ ] 不新增任何 spec 字段
