# 02: 快照按 `spec.cluster` 字段选择器列举

**What to build:** 备份调度取「本集群的快照」、快照串行化取「同集群更早的未完成快照」时，只取出该集群的
`EtcdSnapshot`，不再按命名空间全量 List 并深拷贝后在内存里过滤。做法：`EtcdSnapshot` 的 CRD 把
`spec.cluster` 声明为 selectable field（API server 认 `fieldSelector=spec.cluster=<name>`，
`kubectl get etcdsnapshots --field-selector spec.cluster=<name>` 可用）；operator 注册时在自己的 manager
cache 上为这个字段建 field index；两处列举改为命名空间 + `MatchingFields`——缓存客户端走索引，直连
客户端（envtest harness）走 API server。成员与 Pod 仍按 cluster label 列举，ADR 0007 的决定不变。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] envtest harness（直连 client）：备份调度与快照串行化的既有用例全部通过；新增用例——同命名空间里
      另一个集群的快照不被列出（既不计入备份预算与到期时间，也不阻塞本集群的快照）
- [ ] envtest + 真 manager（`controller.SetupWithManager`）：经 manager client 按 `spec.cluster` 列举只
      返回该集群的快照（field index 已注册）
- [ ] `make manifests` 生成的 CRD 含 `spec.cluster` 的 selectable field；`api_validation_test` 一类的
      CRD 断言覆盖它
- [ ] 新 ADR：selectable field 让 API server 与 informer cache 认同一个选择器，ADR 0007 当时反对 field
      index 的理由（两处口径、harness 要改）不再成立；ADR 0007 的 front matter 加 note 指向它（正文
      保留）
- [ ] `make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
