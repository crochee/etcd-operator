# 02: ready 记忆进 `EtcdMember.status.readyTemplateHash`

**What to build:** 成员「最近一次应答 etcd 协议时用的 template hash」从成员 annotation 变成
`EtcdMember.status.readyTemplateHash`（可选字段，无默认值、无 CEL）。语义与判读不变：值与成员 spec 模板
当前的 template hash 不同（含空）即 **Never-ready member**——不进 recreate 阶梯、不被替换、数据 claim
不动。记录时机不变（成员作为 voter 应答、且其 Pod 确由当前模板与证书构成），但写入并入成员每轮一次的
status 写，不再单独 patch metadata。成员 `ready-template-hash` annotation 常量删除。

**Blocked by:** 01 一个 restart token

**Status:** resolved

- [ ] `EtcdMember.status.readyTemplateHash` 存在且 `make manifests` 生成的 CRD 无多余 diff
- [ ] envtest：从未在当前模板上应答的成员不进阶梯、不被替换、claim 不动，超时后集群报 `MemberNeverReady`
- [ ] envtest：成员应答一次后记忆写进 status，随后恢复阶梯资格
- [ ] envtest：模板变更后旧记忆失效（成员重新变成 never-ready，直到它在新模板上应答）
- [ ] 记录不再产生额外的 metadata patch；收敛后的 pass 零写
- [ ] 成员 `ready-template-hash` 常量删除，无残留引用
- [ ] `make fmt vet lint test`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
