# 05: 发版工作流

**What to build:** 推送 `v*` tag 触发：先对 tag 指向的提交跑端到端；通过了才构建并推送镜像、签名、附上 SBOM、创建 GitHub Release。端到端不过，什么都不发布。

**Blocked by:** 01, 02, 03, 04

**Status:** ready-for-agent

- [ ] `release.yml`：只由 `v*` tag 的推送触发；同一个 ref 串行；工作流默认权限只读；两个 job：`e2e`（调用端到端工作流）和 `release`（`needs: [e2e]`，权限 `contents: write`、`packages: write`、`id-token: write`，有超时）
- [ ] `release` job：校验 tag 形如 `vX.Y.Z` 或 `vX.Y.Z-<后缀>`；用说明脚本抽出该 tag 的一节（没有就失败）；`make install-manifest` 渲染安装清单；用 `GITHUB_TOKEN` 登录 ghcr；`make image-release` 并取 digest；签名；生成 SBOM 并附到镜像；说明末尾附上 digest 和校验签名的命令；`gh release create`，带 `--verify-tag`，tag 带后缀时带 `--prerelease`，附件是安装清单和 `sbom.spdx.json`
- [ ] 签名：cosign-installer 固定到 `398d4b0eeef1380460a10c8013a76f728fb906ac`（v3），`cosign-release: v2.6.6`；对 `name@digest` 签名；SBOM：sbom-action 固定到 `e22c389904149dbc22b58101806040fa8d37a610`（v0），`syft-version: v1.58.0`、`format: spdx-json`、`output-file: sbom.spdx.json`、`upload-artifact: false`、`upload-release-assets: false`，带 registry 凭据；再 `cosign attest --type spdxjson`
- [ ] `test/ci` 新增一条测试：发版工作流只由 `v*` tag 触发；发布 job 依赖 `e2e` job，后者 `uses` 的是端到端工作流；改动前失败，失败的输出记在票的 `## Comments` 里
- [ ] actionlint 对三个工作流没有报告；`make fmt vet lint` 通过
- [ ] `go test -race -shuffle=on ./test/ci/` 通过
