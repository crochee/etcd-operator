# 06: 快速开始装发布镜像

**What to build:** 快速开始从「自己构建镜像」改成「拉取发布镜像并校验签名」，自己构建留作未发布提交的路径；升级一节改成换成目标版本的镜像。AGENTS.md 加一行指向发版说明。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [x] `docs/quickstart.md`「Before you begin」：镜像那一条改为 ghcr 上有发布镜像（写明在哪看版本），删掉「Nothing is published」
- [x] 第 2 步：用发布镜像（`ghcr.io/crochee/etcd-operator:<release tag>`，以 `v0.1.0` 为例），附 `cosign verify` 命令（身份、签发者按 spec）；「Building from source」小节保留原来的构建命令，说明它用于未发布的提交
- [x] 第 10 步：升级改为换成目标版本的镜像，其余不变；kind 一段不变
- [x] `cosign verify` 的参数与 cosign v2.6.6 的源码一致（`cmd/cosign/cli/options/certificate.go`；`verify --help` 在本机编译不出，见 Comments），命令里的身份和签发者与 spec 一致
- [x] `AGENTS.md`「Working in this repo」加一行导航指针：发版看 `CHANGELOG.md` 顶部的说明，`v*` tag 先跑端到端再发布
- [x] 用 GLOSSARY.md 的词
- [x] `GLOSSARY.md` 已按 spec 的「术语表改动」一节处理：无新增或改写的词条

## Comments

改动只有文档：`docs/quickstart.md`、`AGENTS.md` 各一处。没有新增测试：这里能写的测试只会断言文档原文。红绿证据是对文档的同名检查，改动前后各跑一次；命令都在工作树根目录执行。

### 红（改动前）

```
$ grep -n 'Nothing is published' docs/quickstart.md
22:- **An image the cluster can pull.** Nothing is published: you build it from
$ grep -c 'cosign verify' docs/quickstart.md
0
$ grep -c 'ghcr.io/crochee/etcd-operator:v0.1.0' docs/quickstart.md
0
$ grep -n 'Build the commit you are moving to' docs/quickstart.md
364:Build the commit you are moving to (step 2), then render and apply again
$ grep -c 'CHANGELOG.md' AGENTS.md
0
```

### 绿（改动后）

```
$ grep -c 'Nothing is published' docs/quickstart.md
0
$ grep -n 'cosign verify' docs/quickstart.md
67:cosign verify "$IMAGE" \
$ grep -n 'ghcr.io/crochee/etcd-operator:v0.1.0' docs/quickstart.md
66:export IMAGE=ghcr.io/crochee/etcd-operator:v0.1.0
$ grep -c 'Build the commit you are moving to' docs/quickstart.md
0
$ grep -n 'release you are moving to' docs/quickstart.md
399:Set `$IMAGE` to the image of the release you are moving to and verify it as
$ grep -n 'CHANGELOG.md' AGENTS.md
635:- Releases are cut as the preamble of `CHANGELOG.md` says: a `v*` tag runs
$ git diff --stat 3443d65 -- AGENTS.md docs/quickstart.md
 AGENTS.md          |  2 ++
 docs/quickstart.md | 76 ++++++++++++++++++++++++++++++++++++++++--------------
 2 files changed, 58 insertions(+), 20 deletions(-)
```

「Trying it on kind」一段没有改动：上面的 diff 里没有它的块。新增的文字用的还是页面原有的词（operator、member、snapshot Job、init container，对应 GLOSSARY.md 的 **EtcdSnapshot**、**Snapshot restore**），没有引入新术语。

### cosign 参数核对

`go run github.com/sigstore/cosign/v2/cmd/cosign@v2.6.6 verify --help` 在这台机器上跑了两次都没有拿到输出：第一次 900 s 超时，第二次 23 分钟后仍卡在模块代理的下载上，被主代理终止。按主代理的指示改为核对固定版本的源码，`verify --help` 的条目就是由这些定义生成的：

```
$ GOPROXY=https://proxy.golang.org,direct go mod download -json github.com/sigstore/cosign/v2@v2.6.6
	"Path": "github.com/sigstore/cosign/v2",
	"Version": "v2.6.6",
	"Dir": "/home/crochee/go/pkg/mod/github.com/sigstore/cosign/v2@v2.6.6",
	"Sum": "h1:Ty3lXRsdTWZ/wSkGTmPUNUqHDEqSDGNLhbiWrwlFkRI=",
```

命令里的两个参数，在 `Dir` 下（逐字）：

```
cmd/cosign/cli/options/certificate.go:51
	cmd.Flags().StringVar(&o.CertIdentity, "certificate-identity", "",
		"The identity expected in a valid Fulcio certificate. Valid values include email address, DNS names, IP addresses, and URIs. Either --certificate-identity or --certificate-identity-regexp must be set for keyless flows.")
cmd/cosign/cli/options/certificate.go:57
	cmd.Flags().StringVar(&o.CertOidcIssuer, "certificate-oidc-issuer", "",
		"The OIDC issuer expected in a valid Fulcio certificate, e.g. https://token.actions.githubusercontent.com or https://oauth2.sigstore.dev/auth. Either --certificate-oidc-issuer or --certificate-oidc-issuer-regexp must be set for keyless flows.")
```

- 两者注册在 `verify` 上：`cmd/cosign/cli/verify.go:35` `Use: "verify"`，`:92` `Args: cobra.MinimumNArgs(1)`（位置参数是镜像引用），`:164` `o.AddFlags(cmd)`，再到 `cmd/cosign/cli/options/verify.go:93` 的 `VerifyOptions.AddFlags`，它在 `:96` 调 `o.CertVerify.AddFlags(cmd)`。
- keyless 下两者都必填：`cmd/cosign/cli/options/certificate.go:111` 和 `:114`。没有参数与命令不一致的地方。
- 位置参数按镜像引用解析，tag 和 digest 都可以：`cmd/cosign/cli/verify/verify.go:350` `name.ParseReference(img, c.NameOptions...)`。
- 身份 `https://github.com/crochee/etcd-operator/.github/workflows/release.yml@refs/tags/v0.1.0` 和签发者 `https://token.actions.githubusercontent.com` 与 spec、与 `CHANGELOG.md` 顶部「How to release」第 3 步写的一致。GitHub 文档里 token 的 `iss` 就是这个签发者，`job_workflow_ref` 的形式是 `<owner>/<repo>/.github/workflows/<file>@<ref>`（<https://docs.github.com/en/actions/concepts/security/openid-connect>）。
- 页面里「成功时打印 JSON、退出 0；非零退出就是没通过」的依据：`cmd/cosign/cli/verify/verify.go:386`（`PrintVerificationHeader`）、`:410`（`PrintVerification`，默认分支从 `:453` 起，在 `:522` 以 JSON 输出），出错时 `cmd/cosign/main.go:64-74` 以 `log.Fatalf` 退出 1。

本机另装的 cosign 是 v3.1.6，只作旁证：它的 `verify --help` 对这两个参数的描述与上面的定义相同。

### 页面里其余的命令和路径

- 路径都在：`deploy/build/Dockerfile`、`deploy/kind/load-image.sh`、`deploy/kind/local-path-storage.yaml`、`config/samples/etcd.crochee.io_v1alpha1_etcdcluster.yaml`、`config/default`、`config/manager/deployment.yaml`、`docs/adr/0003-snapshot-restore-is-bootstrap-only.md`、`docs/adr/0025-all-replicas-are-active-and-a-cluster-is-one-shard.md`、`GLOSSARY.md`。`.github/workflows/release.yml` 由 05 号票创建，本票合并 `release-pipeline`（`7cbb6e1`）时它还没有进来；它出现在页面里的位置是证书身份的字符串。
- 标志都在本机各自的 `--help` 里：`kubectl apply --server-side --force-conflicts`、`kubectl rollout status --timeout`、`helm repo add --force-update`、`helm install --version --namespace --create-namespace --set`、`kind create cluster --name`、`docker build -f --build-arg`。
- `kubectl kustomize config/default` 渲染成功，镜像引用出现两处（`-snapshot-agent-image=ghcr.io/crochee/etcd-operator:dev` 和 `image: ghcr.io/crochee/etcd-operator:dev`）；第 3 步的 `sed` 原样不动，tag 和 digest 都能替换进去。
- `https://github.com/crochee/etcd-operator/releases` 和仓库首页都返回 200。

### 跑过的检查

```
$ gofmt -l .
$ go vet ./...
$ go tool golangci-lint run
0 issues.
$ go tool golangci-lint run --build-tags e2e ./test/...
0 issues.
$ go test -race -shuffle=on -count=1 ./test/ci/
ok  	github.com/crochee/etcd-operator/test/ci	1.017s
```

没有改 Go 文件，也没有改 `test/`：`go.mod`、`go.sum` 与改动前逐字节一致（`cmp`），所以没有跑 `go vet -tags e2e ./test/...` 和 `go mod tidy -diff`。

做这张票期间 `release-pipeline` 离开了起点：先到 `7cbb6e1`（带进了 01–03 号票和 `CHANGELOG.md`），报告前又到 `e062faf`（04 号票）。两次都合并进了本分支，没有冲突，合并后重跑这五条，结果相同；上面的绿输出和行号是在合并后的树上重新核对过的。`git diff --stat release-pipeline` 只涉及本票的三个文件。

### 票里没有写明、自己定的几处

- 第 2 步标题用「Pull the release image」；拉取镜像的是集群（第 3 步 apply 之后），读者在这一步做的是设 `IMAGE` 和校验签名，正文第一句说明了。
- 「What you need on your machine」补了 `etcdctl`：第 7 步的命令用它，原来的清单漏了。
- 第 3 步「with your image in place of the committed `dev` tag」改成「with `$IMAGE` in place ...」，与 `sed` 的替换一一对应。
- `go` 只在「Building from source」里出现一次（`go env GOPROXY`，在模块代理后面时才用），所以清单写的是 `docker` 和 `go` 只在那条路径下需要。
- 「Trying it on kind」里「the `docker build` of step 2」这个指向没动：它现在落在第 2 步的「Building from source」小节。

### 评审补充

- 「`GLOSSARY.md` 已按 spec 的「术语表改动」一节处理：无新增或改写的词条」这一条验收项是评审时加的；spec 的「术语表改动」一节写的是无：这次改的是发版流水线、构建与文档，没有新增或改写 etcd operator 的领域词条，`release tag` 与 `install manifest` 是普通英语说法，不收入 `GLOSSARY.md`。
- 第 4 条验收项在评审时改写为与证据一致：本机两次都没拿到 `verify --help` 的输出，核对的是固定版本 cosign v2.6.6 的源码 `cmd/cosign/cli/options/certificate.go`。
- 机上清单的两处改动评审确认保留：补 `etcdctl`（第 7 步用它，原清单漏了）；以及 `docker`、`go` 只在「Building from source」下需要（`make` 不需要）的措辞。
