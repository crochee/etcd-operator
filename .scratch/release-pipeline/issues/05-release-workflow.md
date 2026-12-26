# 05: 发版工作流

**What to build:** 推送 `v*` tag 触发：先对 tag 指向的提交跑端到端；通过了才构建并推送镜像、签名、附上 SBOM、创建 GitHub Release。端到端不过，什么都不发布。

**Blocked by:** 01, 02, 03, 04

**Status:** ready-for-agent

- [x] `release.yml`：只由 `v*` tag 的推送触发；同一个 ref 串行；工作流默认权限只读；两个 job：`e2e`（调用端到端工作流）和 `release`（`needs: [e2e]`，权限 `contents: write`、`packages: write`、`id-token: write`，有超时）
- [x] `release` job：校验 tag 形如 `vX.Y.Z` 或 `vX.Y.Z-<后缀>`；用说明脚本抽出该 tag 的一节（没有就失败）；`make install-manifest` 渲染安装清单；用 `GITHUB_TOKEN` 登录 ghcr；`make image-release` 并取 digest；签名；生成 SBOM 并附到镜像；说明末尾附上 digest 和校验签名的命令；`gh release create`，带 `--verify-tag`，tag 带后缀时带 `--prerelease`，附件是安装清单和 `sbom.spdx.json`
- [x] 签名：cosign-installer 固定到 `398d4b0eeef1380460a10c8013a76f728fb906ac`（v3），`cosign-release: v2.6.6`；对 `name@digest` 签名；SBOM：sbom-action 固定到 `e22c389904149dbc22b58101806040fa8d37a610`（v0），`syft-version: v1.58.0`、`format: spdx-json`、`output-file: sbom.spdx.json`、`upload-artifact: false`、`upload-release-assets: false`，带 registry 凭据；再 `cosign attest --type spdxjson`
- [x] `test/ci` 新增一条测试：发版工作流只由 `v*` tag 触发；发布 job 依赖 `e2e` job，后者 `uses` 的是端到端工作流；改动前失败，失败的输出记在票的 `## Comments` 里
- [x] actionlint 对三个工作流没有报告；`make fmt vet lint` 通过
- [x] `go test -race -shuffle=on ./test/ci/` 通过

## Comments

### Red，改动前

先写 `test/ci/release_test.go`，`release.yml` 还不存在时运行：

```
$ go test -race -shuffle=on -count=1 -run '^TestAReleasePublishesOnlyAfterTheEndToEnd$' ./test/ci/
-test.shuffle 1798295538905169517
--- FAIL: TestAReleasePublishesOnlyAfterTheEndToEnd (0.00s)
    release_test.go:17: release.yml is missing: pushing a v* tag would release nothing
FAIL
FAIL	github.com/crochee/etcd-operator/test/ci	0.014s
FAIL
```

### Green

- `go test -race -shuffle=on -count=1 ./test/ci/`：`ok github.com/crochee/etcd-operator/test/ci 1.081s`
- `make fmt vet lint`：`go vet` 两次通过，`golangci-lint` 三组（默认、`--build-tags e2e ./test/...`、`--build-tags scale ./internal/... ./controller/...`）都是 `0 issues.`
- `go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12`：无输出，退出 0。本机 PATH 上有 shellcheck 0.12.0，actionlint 确实用它检查了 `run:`（对一个故意不引用的脚本它会报 SC2086，所以这次干净包含 shellcheck 的结果）
- `gofmt -l .` 无输出；`go vet ./...`、`go vet -tags e2e ./test/...`、`go tool golangci-lint run`、`go tool golangci-lint run --build-tags e2e ./test/...` 均通过；`go mod tidy -diff` 无输出

### Decisions

- 构建步骤把 `name@digest` 写成输出 `image`（`echo "image=${IMAGE%:*}@$digest" >> "$GITHUB_OUTPUT"`，由 `make image-release` 在 stdout 上的唯一一行 digest 拼成）。sbom-action 的 `image:` 在 `with:` 里读不到 `GITHUB_ENV`（`env` 上下文只有 YAML 的 `env:`），所以一个输出同时供 `with:` 和三个 shell 步骤使用，镜像名不在工作流里出现第二处。
- `gh release create` 用 `${PRERELEASE:+"$PRERELEASE"}` 而不是裸写 `$PRERELEASE`：裸展开被 actionlint 的 shellcheck 报 SC2086（info 级也报）。这个写法在 `PRERELEASE` 为空时展开成零个词、为 `--prerelease` 时展开成一个词；两种 argv 都在 bash 里实际展开核对过。
- cosign 的参数逐一对照 `github.com/sigstore/cosign/v2@v2.6.6` 的源码：`--yes` 在 `cmd/cosign/cli/options/sign.go:111` 和 `options/attest.go:85`（`BoolVarP(&o.SkipConfirmation, "yes", "y", ...)`）；`attest --type`/`--predicate` 在 `options/predicate.go:65`/`:94`，`spdxjson` 是 `options/predicate.go:35` 的 `PredicateSPDXJSON`；`verify --certificate-identity`/`--certificate-oidc-issuer` 在 `options/certificate.go:51`/`:57`，由 `options/verify.go:96` 的 `o.CertVerify.AddFlags(cmd)` 挂到 `verify` 上。

### 评审补充：已发布的 tag 不重建

`release` job 在 tag 校验之后、changelog 抽取之前加了 `the tag has no release yet` 一步：`gh release view "$TAG"` 成功就以非零退出。这一步来自评审，为满足用户故事 7「镜像 tag 永远不被覆盖」：没有它时，同一个 tag 的第二次推送或已完成 run 的重新运行会先构建并推送同一镜像 tag，直到 `gh release create` 才失败。`gh release view` 失败时不拦，所以中途失败、还没留下 Release 的 run 仍可重试。

`test/ci/release_test.go` 的 `TestAReleasePublishesOnlyAfterTheEndToEnd` 断言 `release` job 有一个 `run` 提到 `gh release view` 的步骤，且排在 `run` 提到 `make image-release` 的步骤之前。先改测试，看到失败：

```
$ go test -race -shuffle=on -count=1 -run '^TestAReleasePublishesOnlyAfterTheEndToEnd$' ./test/ci/
-test.shuffle 1798296439559777288
--- FAIL: TestAReleasePublishesOnlyAfterTheEndToEnd (0.01s)
    release_test.go:77: release.yml job release has no step that runs gh release view: a published tag could be rebuilt and overwritten
FAIL
FAIL	github.com/crochee/etcd-operator/test/ci	0.017s
```

加步骤后转绿。
