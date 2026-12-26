# 06: 快速开始装发布镜像

**What to build:** 快速开始从「自己构建镜像」改成「拉取发布镜像并校验签名」，自己构建留作未发布提交的路径；升级一节改成换成目标版本的镜像。AGENTS.md 加一行指向发版说明。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] `docs/quickstart.md`「Before you begin」：镜像那一条改为 ghcr 上有发布镜像（写明在哪看版本），删掉「Nothing is published」
- [ ] 第 2 步：用发布镜像（`ghcr.io/crochee/etcd-operator:<release tag>`，以 `v0.1.0` 为例），附 `cosign verify` 命令（身份、签发者按 spec）；「Building from source」小节保留原来的构建命令，说明它用于未发布的提交
- [ ] 第 10 步：升级改为换成目标版本的镜像，其余不变；kind 一段不变
- [ ] `cosign verify` 的每个参数都与 cosign v2.6.6 的 `verify --help` 一致（用 `go run github.com/sigstore/cosign/v2/cmd/cosign@v2.6.6 verify --help` 核对），命令里的身份和签发者与 spec 一致
- [ ] `AGENTS.md`「Working in this repo」加一行导航指针：发版看 `CHANGELOG.md` 顶部的说明，`v*` tag 先跑端到端再发布
- [ ] 用 GLOSSARY.md 的词
