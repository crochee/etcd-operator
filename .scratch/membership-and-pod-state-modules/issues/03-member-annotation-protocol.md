# 03: 成员 annotation 协议与无效模板报告

**What to build:** 一个模块拥有五个成员/ Pod annotation 的查询与状态转换：`removed-from-etcd`、`restart-token`、`restart-hash`、`ready-template-hash`、`pod-template-hash`；两个 reconciler 不再手写键与 `"true"` 比较，patch 管道留在调用方。成员 controller 遇到无效模板时记录 Warning 事件并按 `memberRequeue` 重排，不再静默返回空结果；用户可见条件仍由 cluster controller 写。

**Blocked by:** 02（Member Pod state 模块）

**Status:** ready-for-agent

- [ ] 模块拥有五个 annotation 的读写与判断：移除标记（已读/写）、重建 token（读/写 token 转换）、重启授权 hash（读/写/是否已授权）、Ready 模板 hash（读/记与是否在该模板 Ready）、Pod 模板 hash（读/比较）
- [ ] 转换幂等：已标记移出不重复 patch、已授权同一 hash 不重复 patch、已在删除中的成员不重复删除
- [ ] cluster pass 与成员 controller 改用模块，annotation 键与原始字符串比较不再散落
- [ ] 成员 controller 对无效模板记录 Warning 事件并返回 `RequeueAfter: memberRequeue`；不写状态条件
- [ ] 现有 envtest 行为测试原样通过
- [ ] 模块单元测试覆盖五个 annotation 的判断与转换
- [ ] `make fmt vet lint test manifests` 无 diff、`go mod tidy -diff` 为空；第二 reconcile 零写入
