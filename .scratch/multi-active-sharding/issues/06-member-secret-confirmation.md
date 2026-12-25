# 06: 成员级 Secret 的确认

**What to build:** 成员的签出 Secret 被摘掉 cluster label 之后，今天集群只会一直说成员没起来；这张票让 cluster pass 说出真正的原因。成员没有 Pod 可跑（不存在或正在删除）、它的 peer / server Certificate 已签发、而对应的 Secret 不在 label 作用域的缓存里时，直读 API server 确认一次：存在但不带本集群 label 的报 `ObjectConflict`（`Failed`，消息点名 Secret、成员和 label，并给出修法）；不存在的照旧等待；带本集群 label 的照旧等待（缓存还没追上）。Certificate 未签发时不确认。与分片无关。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 单测覆盖四条路径：缓存在、存在但不带本集群 label、不存在、Certificate 未签发；各自的阶段、原因和直读次数都对
- [ ] 缓存在和 Certificate 未签发两条路径的直读次数是 0
- [ ] 报 `ObjectConflict` 的消息点名 Secret、成员和 label
- [ ] 稳态和成形期的 API 请求数不变（稳态预算测试照旧通过）
- [ ] 先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 全绿
