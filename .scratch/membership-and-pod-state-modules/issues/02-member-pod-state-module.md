# 02: Member Pod state 模块统一模板与摘要

**What to build:** 把成员 Pod 的生效模板与两个摘要收进一个 reader 支撑的 **Member Pod state** 模块：接收 cluster、member 与调用方现有的 client/PKI，读三个证书 Secret 与信任包，返回生效模板、`PodHash` 与 `TemplateHash`；未就绪与无效模板作为类型化错误。cluster pass 与成员 controller 都改用它，删掉各自重复的 Secret 读取、模板叠加与摘要组装。

**Blocked by:** 01（Membership 模块）

**Status:** ready-for-agent

- [ ] 模块以调用方现有 client/PKI 读取 Secret（经 PKI）与信任包（经缓存 Client），不新增缓存
- [ ] 返回生效模板与两个摘要，摘要输入与字节规则不变：证书续期不改变 template hash，Secret 数据变化改变 Pod hash
- [ ] 证书未就绪与模板无效分别返回类型化错误（携带原因），调用方按类型分支
- [ ] cluster pass 的模板 hash、Pod hash、never-ready 的模板 hash 都走该模块；成员 controller 的期望状态也走该模块
- [ ] 现有 envtest 行为测试原样通过，roll 与 never-ready 行为不变
- [ ] 模块单元测试覆盖模板叠加、两个摘要、未就绪与无效模板错误
- [ ] `make fmt vet lint test manifests` 无 diff、`go mod tidy -diff` 为空；第二 reconcile 零写入
