# 发版流水线：打 tag 先过端到端，再构建、签名、出 SBOM、发布

Status: ready-for-agent

## Problem Statement

要把 `master` 发成生产版本 `v0.1.0`，现在发不出去：

- **镜像没有发布。** 快速开始要求用户自己从源码构建镜像并推到自己的仓库；`ghcr.io` 上没有可以拉取的
  镜像。要装到生产集群，用户得先装 Go 和 docker。
- **没有发版流程。** 仓库里一个 tag 都没有；打 tag 不会构建、推送或签名任何东西；没有发布说明。
- **端到端没有在这份代码上跑过。** 仓库的规则是发版前要在构建出的镜像上跑端到端，但端到端工作流只在
  PR 上触发，而这周的工作都是直接推 `master` 的，它一次都没运行过。
- **CI 的 action 按大版本标签引用**（`@v4`、`@v5`）。标签可以被移动，发版用的流水线不能建立在这上面。

## Solution

- 推送 `master` 和提 PR 都跑端到端，`master` 一直是可发版的状态。
- 推送 `v*` tag 触发发版流水线：先对 tag 指向的提交跑端到端；通过了才构建镜像（带 SLSA provenance）、
  推到 `ghcr.io`、用 cosign 签名、生成 SBOM 并附到镜像上、创建 GitHub Release。端到端不过，什么都不发布。
- Release 附带：渲染好的安装清单、SBOM、发布说明、镜像 digest 和校验签名的命令。
- 发布说明来自 `CHANGELOG.md` 里该 tag 的一节，没有这一节发版就失败。
- 快速开始改成拉取发布镜像；未发布的提交仍然可以自己构建。
- 所有 action 固定到 commit。

## User Stories

1. 作为运维，我想按快速开始直接拉取发布镜像，不需要 Go 和 docker 就能把 operator 装到生产集群，以便安装步骤少、出错的地方少。
2. 作为运维，我想用一条命令确认镜像确实由这个仓库的发版流水线构建，以便在集群里运行之前就能验证来源。
3. 作为运维，我想拿到发布镜像的 SBOM，以便审计依赖和排查漏洞。
4. 作为运维，我想下载与版本对应的渲染好的安装清单，以便审阅后一次 apply。
5. 作为运维，我想读发布说明知道每个版本改了什么、有什么已知限制，以便决定是否升级。
6. 作为运维，我想 tag 对应的镜像一定是过了端到端的，以便不必自己再验一遍。
7. 作为运维，我想镜像 tag 永远不被覆盖，以便按 tag 安装的结果可以复现。
8. 作为运维，我想升级时换成目标版本的镜像就行，以便升级路径和安装路径一致。
9. 作为仓库维护者，我想每次推 `master` 都跑端到端，以便随时可以打 tag。
10. 作为仓库维护者，我想先用预发布 tag 彩排整条流水线，以便正式 tag 不出意外。
11. 作为仓库维护者，我想忘了写发布说明时发版直接失败，以便不会发出没有说明的版本。
12. 作为仓库维护者，我想所有 action 固定到 commit，以便有人移动标签时 CI 不会悄悄换了代码。
13. 作为仓库维护者，我想同一个 tag 的重复推送不会并发发布，以便镜像仓库里不会出现两个结果。
14. 作为仓库维护者，我想发版用的构建和渲染与本机部署是同一条命令，以便发出去的清单就是本机部署验证过的那份。
15. 作为库的使用方（例如 `kcm`），我想 `go get …@v0.1.0` 拿到确定的版本，以便依赖可复现。
16. 作为仓库维护者，我想以后发版只需要写一节说明、打一个 tag，以便发版不是一次手工冒险。

## Implementation Decisions

**触发与门禁**

- 端到端工作流在 PR、`master` 推送（沿用现有的路径过滤）上触发，并且可以被别的工作流调用。
- 发版工作流由 `v*` tag 触发，两个 job：`e2e`（调用端到端工作流，检出的是 tag 指向的提交）和
  `release`（`needs: e2e`）。tag 不再直接触发端到端工作流，同一个 tag 只跑一遍端到端。

**版本与预发布**

- tag 形如 `vX.Y.Z` 或 `vX.Y.Z-<后缀>`；带后缀的发布为 GitHub Pre-release，镜像 tag 相同。
- 正式版之前先用 `v0.1.0-rc.1` 彩排整条流水线。

**镜像**

- `ghcr.io/crochee/etcd-operator:<tag>`，只推这一个 tag：不推 `latest`，不推 `v0.1` 这类会移动的 tag。
- 平台只有 `linux/amd64`：本机没法在 arm64 上跑端到端，v0.1.0 不发没测过的平台。
- 用 buildx 的容器驱动构建，BuildKit 生成 SLSA provenance（`mode=max`），和镜像一起推送。

**签名与 SBOM**

- cosign keyless（GitHub OIDC）。证书身份是
  `https://github.com/crochee/etcd-operator/.github/workflows/release.yml@refs/tags/<tag>`，签发者是
  `https://token.actions.githubusercontent.com`；签名会进 Rekor 公共日志。
- SBOM 由 syft 生成（SPDX JSON），用 `cosign attest` 附到镜像上，同时作为 Release 附件。

**Release**

- 附件：渲染好的安装清单（镜像引用为 `:<tag>`）和 `sbom.spdx.json`。
- 正文：`CHANGELOG.md` 里该 tag 的一节，加上镜像 digest 和校验签名的命令。

**发布说明**

- 新增 `CHANGELOG.md`：顶部是「怎么发版」，下面是 `Unreleased` 和 `v0.1.0` 两节；`v0.1.0` 的一节在本次
  写出（能力、运维方式、已知限制）。
- 一个脚本抽出某个 tag 的一节；没有这一节时非零退出，发版失败。

**固定 action 与工具版本**

- 现有 `actions/checkout`（v4）和 `actions/setup-go`（v5）固定到它们当前解析到的 commit，不升大版本。
- 新增 `sigstore/cosign-installer`（v3）和 `anchore/sbom-action`（v0），固定到 commit；cosign 固定
  `v2.6.6`，syft 固定 `v1.58.0`。

**一个来源**

- Makefile 新增两个目标：渲染带指定镜像 tag 的安装清单；带 provenance 构建并推送镜像。工作流只调用
  目标，安装清单的渲染和 `make deploy` 共用同一个改写镜像引用的表达式。

**权限与并发**

- 工作流默认只读；只有 `release` job 有 contents、packages 的写权限和 OIDC。同一个 tag 的发布串行。

**不在这条流水线能力内的事**

- 首次推送创建的 ghcr 包是私有的，需要仓库管理员在包的设置里改为公开。

**文档**

- 快速开始：第 2 步改为使用发布镜像并校验签名，自己构建保留为「未发布的提交」的路径；「Before you
  begin」里「Nothing is published」相应改写；第 10 步升级改为换成目标版本的镜像。kind 试验段不变。
- `AGENTS.md` 加一行导航指针，指向 `CHANGELOG.md` 顶部的发版说明。
- `.scratch/` 保持入库，不动。

## 术语表改动

无：这次改的是仓库的发版流水线、构建与文档，没有新增或改写 etcd operator 的领域词条。文档里的 "release tag" 与 "install manifest" 是普通英语说法，不是要统一的术语；若之后成为要统一叫法的概念再收入 `GLOSSARY.md`。

## Testing Decisions

好的测试只断言外部行为：工作流的触发条件和依赖关系、脚本对给定输入的输出；不断言 YAML 的排版或
步骤的顺序。

**`test/ci`（随 `make test` 跑），先见红**

- 工作流里每个外部 `uses:` 都以 40 位 commit 结尾（本地可复用的工作流除外）。
- 发版工作流由 `v*` tag 触发，发布 job 依赖端到端 job；端到端工作流可被调用，并在 PR 和 `master`
  推送上触发。
- 说明抽取脚本：只返回该 tag 的一节（不含 `Unreleased` 和更早的版本），缺这一节时非零退出。

**本机**

- 渲染出的安装清单过 `kubectl apply --dry-run=client`。
- 构建目标对一个本地 registry 跑一次，确认 provenance attestation 和镜像一起存在；不推 ghcr。
- shellcheck 过脚本；actionlint 过三个工作流。

**先例**：`test/ci/workflows_test.go` 已经解析工作流的 YAML 并核对它引用的 make 目标。

**这些测试抓不到的**：GitHub runner 上的真实行为。第一次真实验证分两步，都要在合并之后：推送
`master` 后端到端工作流的第一次运行；`v0.1.0-rc.1` 触发的完整发版（预发布）。

## Out of Scope

- `linux/arm64` 镜像；`latest`、`v0.1` 这类会移动的 tag。
- 从上一版升级的验证（没有上一版）。
- 在集群侧强制校验镜像签名（例如 `ImageValidatingPolicy`）。
- 1000 集群的 `make scale` 复测和 Deployment 资源规格的调整。
- 把 `.scratch/` 移出仓库。
- 用 Dependabot 或 Renovate 更新这些 commit。

## Further Notes

- tag 一旦被人 `go get` 过就收不回。顺序是：`master` 的端到端变绿，`v0.1.0-rc.1` 彩排通过，再打
  `v0.1.0`。
- 本机 `make e2e` 的构建阶段在容器里经主机的模块代理下载时会卡住（响应头到了，正文不来）；用
  `GOPROXY=https://proxy.golang.org,direct make e2e` 可以通过，已验证。GitHub runner 不受影响。
- 发版之后要手工做的一件事：把 ghcr 上新创建的包设为公开，否则快速开始里的匿名拉取会失败。
