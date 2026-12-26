# 04: 发版用的两个 make 目标

**What to build:** 发版工作流只调用 make 目标，和本机部署用同一条命令：一个把安装清单渲染出来并把镜像引用换成指定的 tag（`make deploy` 用的就是同一个改写）；一个用 buildx 的容器驱动构建镜像、带 SLSA provenance、推送，并打印推上去的 digest。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [x] `make install-manifest IMG_TAG=<tag>` 只输出清单本身（配方行不回显），镜像引用换成 `<registry>:<tag>`；输出过 `kubectl apply --dry-run=client -f -`
- [x] `make image-release IMG_TAG=<tag>`：用名为一个变量的 buildx 构建器（不存在就创建，`--driver docker-container`，不切换默认构建器，`build` 和 `imagetools` 都显式指定它），`--platform linux/amd64`、`--provenance=mode=max`、`--push`，沿用 Dockerfile 和 `GOPROXY` 构建参数；最后一行 stdout 是推上去的 manifest list 的 digest；构建器可带一份可选的 buildkitd 配置（本地彩排要用）
- [x] 本地彩排，不碰 ghcr：起一个本地 registry，`make image-release IMG_REGISTRY=127.0.0.1:<port>/etcd-operator IMG_TAG=v0.1.0-rc.1`，然后从 registry 取原始 manifest：是一个 manifest list，其中有 `attestation-manifest`，它的层里是一份 `predicateType` 为 `https://slsa.dev/provenance/v1` 的 in-toto 语句；取到的证据（命令和输出摘录）记在票的 `## Comments` 里
- [x] 彩排之后清理：停掉并删除本地 registry 容器和彩排用的构建器；`docker buildx ls` 里原有的构建器原样保留，默认构建器没有被切换
- [x] `test/ci` 的 `TestWorkflowsReferenceExistingTargets` 通过

## Comments

### 改动（只动了 `Makefile`）

- `install-manifest`：`@kubectl kustomize config/default | $(retag)`。`retag` 是 `deploy` 和 `e2e` 已经在用的改写表达式，现在三个目标共用，`retag` 上方的注释点明了这一点。
- `image-release`：`BUILDX_BUILDER ?= etcd-operator-release`，`BUILDX_CONFIG =`（空）。配方三步：
  1. `docker buildx inspect --bootstrap $(BUILDX_BUILDER) >/dev/null 2>&1 || docker buildx create --name $(BUILDX_BUILDER) --driver docker-container [--buildkitd-config $(BUILDX_CONFIG)]`；`create` 不带 `--use`。
  2. `docker buildx build --builder $(BUILDX_BUILDER) --build-arg GOPROXY=$(shell $(GO) env GOPROXY) -f deploy/build/Dockerfile --platform linux/amd64 --provenance=mode=max --push --tag $(IMG_REGISTRY):$(IMG_TAG) . 1>&2`。
  3. `docker buildx imagetools inspect --builder $(BUILDX_BUILDER) $(IMG_REGISTRY):$(IMG_TAG) --format '{{printf "%s\n" .Manifest.Digest}}'`。
- 两个目标进了 `.PHONY` 行，各带一条 `## help` 注释。既有 17 个目标的 `make -n` 输出与改动前逐字相同（同一 `GOPROXY` 下 `diff` 为空）。

### 票没有写明的决定

1. **`unexport BUILDX_CONFIG`，并且用 `=` 而不是 `?=`。** `BUILDX_CONFIG` 同时是 buildx 自己读的环境变量（它的配置目录）。命令行传入的 make 变量会进入配方的环境，第一次彩排因此失败：`ERROR: stat /tmp/release-04-rehearsal/buildkitd.toml/instances: not a directory`。`unexport` 之后配方里的 buildx 看不到这个变量；`=` 让为 buildx 导出的同名环境变量不会被当成 buildkitd 配置。`make image-release BUILDX_CONFIG=<file>` 的用法不变。
2. **`--buildkitd-config` 挂在 `create` 上。** buildx v0.39.1 的 `docker buildx build` 没有这个 flag，`docker buildx create` 有（`--buildkitd-config string   BuildKit daemon config file`）。配置在目标创建构建器时写进 buildkitd 容器，已经存在的构建器沿用创建时的配置。
3. **digest 行以换行结尾。** `--format '{{.Manifest.Digest}}'` 的输出不带换行（71 字节）；接在它后面写进 `$GITHUB_OUTPUT` 的下一行会和它粘在一起。
4. **`inspect --bootstrap` 的输出整体丢弃。** 全新 runner 上构建器一定不存在，否则每次发版日志的开头都是一行 `ERROR: no builder named`。代价：构建器存在但起不来时，报出来的是随后 `create` 的 `existing instance` 错误。
5. **彩排的构建器由 `docker buildx create --name etcd-operator-release --driver docker-container --driver-opt network=host --buildkitd-config <file>` 预先创建。** 目标自建的构建器在 bridge 网络上，连不到发布在宿主机 `127.0.0.1:5055` 的 registry（下面的第 1 次运行）。Makefile 的 `create` 行保持任务指定的样子，推 ghcr 不需要这个选项。
6. registry 镜像用 `registry:3`，拉取成功，没有回退到 `registry:2`。

### 先见红

目标不存在（改动前，worktree 根目录）：

```
$ make -n install-manifest IMG_TAG=x
make: *** No rule to make target 'install-manifest'.  Stop.
$ make -n image-release IMG_TAG=x
make: *** No rule to make target 'image-release'.  Stop.
```

`TestWorkflowsReferenceExistingTargets`：把 `3443d65` 用 `git archive` 导出到一个临时目录，加一个调用两个目标的 stub `release.yml`（`make install-manifest IMG_TAG=v0.1.0-rc.1 > install-manifest.yaml`、`make image-release IMG_TAG=v0.1.0-rc.1`），在那里跑：

```
$ go test -race -shuffle=on -count=1 ./test/ci/ -run 'TestWorkflowsReferenceExistingTargets'
--- FAIL: TestWorkflowsReferenceExistingTargets (0.00s)
    workflows_test.go:50: release.yml names make target "install-manifest", which the Makefile lacks
    workflows_test.go:50: release.yml names make target "image-release", which the Makefile lacks
FAIL
FAIL	github.com/crochee/etcd-operator/test/ci	0.017s
```

### 绿

同一导出目录、同一 stub 工作流，只换上改过的 `Makefile`：

```
$ go test -race -shuffle=on -count=1 -v ./test/ci/ -run 'TestWorkflowsReferenceExistingTargets'
--- PASS: TestWorkflowsReferenceExistingTargets (0.00s)
ok  	github.com/crochee/etcd-operator/test/ci	1.017s
```

worktree 里（最终的 `Makefile`）：

```
$ go test -race -shuffle=on -count=1 ./test/ci/
ok  	github.com/crochee/etcd-operator/test/ci	1.017s
```

### `make -n`

```
$ make -n install-manifest IMG_TAG=x
kubectl kustomize config/default | sed -e 's|ghcr.io/crochee/etcd-operator:[A-Za-z0-9._-]*|ghcr.io/crochee/etcd-operator:x|g'
$ make -n image-release IMG_TAG=x
docker buildx inspect --bootstrap etcd-operator-release >/dev/null 2>&1 || \
	docker buildx create --name etcd-operator-release --driver docker-container >/dev/null
docker buildx build --builder etcd-operator-release \
	--build-arg GOPROXY=https://goproxy.cn,direct -f deploy/build/Dockerfile \
	--platform linux/amd64 --provenance=mode=max --push --tag ghcr.io/crochee/etcd-operator:x . 1>&2
docker buildx imagetools inspect --builder etcd-operator-release ghcr.io/crochee/etcd-operator:x --format '{{printf "%s\n" .Manifest.Digest}}'
```

带 `BUILDX_CONFIG` 时只有 `create` 行多一个 flag（其余两行同上）：

```
$ make -n image-release IMG_TAG=x BUILDX_CONFIG=/tmp/release-04-rehearsal/buildkitd.toml
	docker buildx create --name etcd-operator-release --driver docker-container --buildkitd-config /tmp/release-04-rehearsal/buildkitd.toml >/dev/null
```

`IMG_REGISTRY` 同样进改写表达式：

```
$ make -n install-manifest IMG_REGISTRY=registry.example:5000/op IMG_TAG=v1.2.3
kubectl kustomize config/default | sed -e 's|ghcr.io/crochee/etcd-operator:[A-Za-z0-9._-]*|registry.example:5000/op:v1.2.3|g'
```

### 本地彩排（ghcr 未碰）

```
$ export GOPROXY=https://proxy.golang.org,direct
$ docker run -d --name etcd-operator-release-rehearsal -p 127.0.0.1:5055:5000 registry:3
Unable to find image 'registry:3' locally
3: Pulling from library/registry
Status: Downloaded newer image for registry:3
dbe8a68659fdd50a52460b16466e90082a72dd6b2a4aba0374271fe24bb7b8c4
$ curl -s -o /dev/null -w '%{http_code}\n' http://127.0.0.1:5055/v2/
200
$ cat /tmp/release-04-rehearsal/buildkitd.toml
[registry."127.0.0.1:5055"]
  http = true
  insecure = true
```

**第 1 次运行：构建器不存在，由目标创建。**

```
$ docker buildx ls | grep -c etcd-operator-release
0
$ make image-release IMG_REGISTRY=127.0.0.1:5055/etcd-operator IMG_TAG=v0.1.0-rc.1 BUILDX_CONFIG=/tmp/release-04-rehearsal/buildkitd.toml
#19 exporting attestation manifest sha256:48faf50ed12de0b51545325e42fb263223564107c93b23c616bda9866cb8266e 0.0s done
#19 ERROR: failed to push 127.0.0.1:5055/etcd-operator:v0.1.0-rc.1: failed to do request: Head "https://127.0.0.1:5055/v2/etcd-operator/blobs/sha256:3a5962a24115e2278ce57821c855d48e9ecfc6566a3effe7e722f4a4782f0224": dial tcp 127.0.0.1:5055: connect: connection refused
make: *** [Makefile:108: image-release] Error 1
```

目标建出了构建器，镜像也构建出来了，只有推送失败：

```
$ docker buildx inspect etcd-operator-release | sed -n '1,8p'
Name:          etcd-operator-release
Driver:        docker-container
Last Activity: 2026-12-26 13:48:48 +0000 UTC

Nodes:
Name:                  etcd-operator-release0
Endpoint:              unix:///var/run/docker.sock
Status:                running
$ docker inspect buildx_buildkit_etcd-operator-release0 --format 'NetworkMode={{.HostConfig.NetworkMode}}'
NetworkMode=bridge
$ docker exec buildx_buildkit_etcd-operator-release0 cat /etc/buildkit/buildkitd.toml
[registry]
[registry.'127.0.0.1:5055']
http = true
insecure = true
$ docker buildx ls | grep -E '^\S+\*' | awk '{print $1}'
default*
```

`127.0.0.1:5055` 发布在宿主机的 loopback 上，bridge 网络里的容器连不到。于是删掉它，按决定 5 在宿主机网络上重建（没有 `--use`），默认构建器仍是 `default*`：

```
$ docker buildx rm etcd-operator-release
etcd-operator-release removed
$ docker buildx create --name etcd-operator-release --driver docker-container --driver-opt network=host --buildkitd-config /tmp/release-04-rehearsal/buildkitd.toml
etcd-operator-release
$ docker buildx inspect --bootstrap etcd-operator-release | grep -E '^(Name|Driver|Status|BuildKit)|Options|Config|Network|http|insecure|127.0.0.1' | head -14
Name:          etcd-operator-release
Driver:        docker-container
Name:                  etcd-operator-release0
Driver Options:        network="host"
Status:                running
BuildKit daemon flags: --allow-insecure-entitlement=network.host
BuildKit version:      v0.35.2
 > [registry.'127.0.0.1:5055']
 > http = true
 > insecure = true
$ docker buildx ls | grep -E '^\S+\*' | awk '{print $1}'
default*
```

**第 2 次运行**：`make image-release IMG_REGISTRY=127.0.0.1:5055/etcd-operator IMG_TAG=v0.1.0-rc.1 BUILDX_CONFIG=/tmp/release-04-rehearsal/buildkitd.toml`，退出码 0，stdout 只有 digest 一行（当时还是不带换行的 `{{.Manifest.Digest}}` 格式，71 字节）。随后把格式改成 `{{printf "%s\n" .Manifest.Digest}}`。

**第 3 次运行：最终的 `Makefile`**（构建器存在，构建命中缓存）：

```
$ make image-release IMG_REGISTRY=127.0.0.1:5055/etcd-operator IMG_TAG=v0.1.0-rc.1 BUILDX_CONFIG=/tmp/release-04-rehearsal/buildkitd.toml > stdout 2> stderr; echo $?
0
$ cat stdout
sha256:8dd4a8c01b1c75fc52c404fe80d86284037e81fe442f652239212bcd34b4e05c
$ wc -l stdout; wc -c stdout; wc -l stderr
1 stdout
72 stdout
70 stderr
$ tail -2 stderr
#18 pushing manifest for 127.0.0.1:5055/etcd-operator:v0.1.0-rc.1@sha256:8dd4a8c01b1c75fc52c404fe80d86284037e81fe442f652239212bcd34b4e05c 0.0s done
#18 DONE 0.1s
```

**从 registry 取证据。** 原始 manifest 是一个 OCI image index：一个 `linux/amd64` 的镜像 manifest，和一个带 `vnd.docker.reference.type=attestation-manifest` 注解的 manifest。

```
$ docker buildx imagetools inspect 127.0.0.1:5055/etcd-operator:v0.1.0-rc.1 --raw | jq -c '{mediaType, manifests: [.manifests[] | {digest, mediaType, platform, "reference.type": .annotations["vnd.docker.reference.type"], "reference.digest": .annotations["vnd.docker.reference.digest"]}]}'
{"mediaType":"application/vnd.oci.image.index.v1+json","manifests":[{"digest":"sha256:cbf132c312edc439e9320e449f01f3df9d6fdda1a8e4426008460f3c3101d4c6","mediaType":"application/vnd.oci.image.manifest.v1+json","platform":{"architecture":"amd64","os":"linux"},"reference.type":null,"reference.digest":null},{"digest":"sha256:6675ca940a02168b4ab8470e9fbe3e740cf125db632863e3923380467a115ff4","mediaType":"application/vnd.oci.image.manifest.v1+json","platform":{"architecture":"unknown","os":"unknown"},"reference.type":"attestation-manifest","reference.digest":"sha256:cbf132c312edc439e9320e449f01f3df9d6fdda1a8e4426008460f3c3101d4c6"}]}
```

目标打印的 digest 就是这个 index 的 digest：

```
$ docker buildx imagetools inspect 127.0.0.1:5055/etcd-operator:v0.1.0-rc.1 --format '{{json .Manifest}}' | jq -r .digest
sha256:8dd4a8c01b1c75fc52c404fe80d86284037e81fe442f652239212bcd34b4e05c
$ curl -s -H 'Accept: application/vnd.oci.image.index.v1+json' http://127.0.0.1:5055/v2/etcd-operator/manifests/sha256:8dd4a8c01b1c75fc52c404fe80d86284037e81fe442f652239212bcd34b4e05c | sha256sum
8dd4a8c01b1c75fc52c404fe80d86284037e81fe442f652239212bcd34b4e05c  -
```

attestation manifest 和它的层：

```
$ docker buildx imagetools inspect 127.0.0.1:5055/etcd-operator@sha256:6675ca940a02168b4ab8470e9fbe3e740cf125db632863e3923380467a115ff4 --raw | jq -c '{mediaType, layers}'
{"mediaType":"application/vnd.oci.image.manifest.v1+json","layers":[{"mediaType":"application/vnd.in-toto+json","digest":"sha256:c209b467d386d984543573bd1113731757811c6eaccc81cbd8ed61fa3b7e7b59","size":16090}]}
$ curl -s http://127.0.0.1:5055/v2/etcd-operator/blobs/sha256:c209b467d386d984543573bd1113731757811c6eaccc81cbd8ed61fa3b7e7b59 | sha256sum
c209b467d386d984543573bd1113731757811c6eaccc81cbd8ed61fa3b7e7b59  -
```

层的 `mediaType` 是 `application/vnd.in-toto+json`，不以 `+gzip` 结尾，不用解压。它就是 in-toto 语句：

```
$ curl -s http://127.0.0.1:5055/v2/etcd-operator/blobs/sha256:c209b467d386d984543573bd1113731757811c6eaccc81cbd8ed61fa3b7e7b59 | jq '{_type, predicateType, subject}'
{
  "_type": "https://in-toto.io/Statement/v1",
  "predicateType": "https://slsa.dev/provenance/v1",
  "subject": [
    {
      "name": "pkg:docker/127.0.0.1:5055/etcd-operator@v0.1.0-rc.1?platform=linux%2Famd64",
      "digest": {
        "sha256": "cbf132c312edc439e9320e449f01f3df9d6fdda1a8e4426008460f3c3101d4c6"
      }
    }
  ]
}
```

subject 的 digest 就是 index 里那个镜像 manifest 的 digest。`mode=max` 带上了完整的构建定义，其中有 `request.args.build-arg:GOPROXY = https://proxy.golang.org,direct`、`vcs:revision = 3443d653bd0bdec8662af2e4809b353ec31f8a36` 和逐步的 `llbDefinition`。

### `install-manifest`

```
$ make install-manifest IMG_TAG=v0.1.0-rc.1 > install-manifest.yaml 2> install-manifest.stderr; echo $?
0
$ wc -l install-manifest.yaml; wc -c install-manifest.stderr
19252 install-manifest.yaml
0 install-manifest.stderr
$ head -1 install-manifest.yaml
apiVersion: v1
$ yq eval-all '.kind' install-manifest.yaml | wc -l
17
```

17 个 YAML 文档，9 个对象：Namespace、3 个 CRD、ServiceAccount、ClusterRole、ClusterRoleBinding、Deployment、PodDisruptionBudget。以 `kubectl`、`make`、`sed` 开头的行（回显的配方）是 0 行。

镜像引用：`kubectl kustomize config/default` 里有 2 处 `ghcr.io/crochee/etcd-operator:dev`（第 19177 行 `-snapshot-agent-image=`，第 19190 行 `image:`）；渲染结果里这 2 处都是 `ghcr.io/crochee/etcd-operator:v0.1.0-rc.1`，`:dev` 剩 0 处；与 `kubectl kustomize config/default` 的 `diff` 只有 4 行（这两处）。

对着一次性 kind 集群做 dry-run（kubectl 用这个 kubeconfig，`~/.kube/config` 不动）：

```
$ KUBECONFIG=$(mktemp) kind create cluster --name etcd-operator-release-rehearsal
Set kubectl context to "kind-etcd-operator-release-rehearsal"
$ make install-manifest IMG_TAG=v0.1.0-rc.1 | KUBECONFIG=<上面那个文件> kubectl apply --dry-run=client -f -
namespace/etcd-operator-system created (dry run)
customresourcedefinition.apiextensions.k8s.io/etcdclusters.etcd.crochee.io created (dry run)
customresourcedefinition.apiextensions.k8s.io/etcdmembers.etcd.crochee.io created (dry run)
customresourcedefinition.apiextensions.k8s.io/etcdsnapshots.etcd.crochee.io created (dry run)
serviceaccount/etcd-operator created (dry run)
clusterrole.rbac.authorization.k8s.io/etcd-operator created (dry run)
clusterrolebinding.rbac.authorization.k8s.io/etcd-operator created (dry run)
deployment.apps/etcd-operator created (dry run)
poddisruptionbudget.policy/etcd-operator created (dry run)
```

make 和 kubectl 的退出码都是 0，kubectl 的 stderr 为空。`IMG_REGISTRY` 也生效：`make install-manifest IMG_REGISTRY=registry.example:5000/op IMG_TAG=v1.2.3 | grep -c 'registry.example:5000/op:v1.2.3'` 得 2，`ghcr.io` 剩 0 处。

### 清理

```
$ KUBECONFIG=<上面那个文件> kind delete cluster --name etcd-operator-release-rehearsal
Deleting cluster "etcd-operator-release-rehearsal" ...
Deleted nodes: ["etcd-operator-release-rehearsal-control-plane"]
$ kind get clusters
No kind clusters found.
$ docker rm -f etcd-operator-release-rehearsal
etcd-operator-release-rehearsal
$ docker buildx rm etcd-operator-release
etcd-operator-release removed
$ docker buildx ls
NAME/NODE             DRIVER/ENDPOINT                   STATUS    BUILDKIT   PLATFORMS
multarch-drill        docker-container
 \_ multarch-drill0    \_ unix:///var/run/docker.sock   running   v0.35.2    linux/amd64 (+3), linux/386
default*              docker
 \_ default            \_ default                       running   v0.35.2    linux/amd64 (+3)
```

与彩排前的 `docker buildx ls` 相同：`multarch-drill`、`default` 都在，`*` 仍在 `default` 上。名字里带 `etcd-operator-release` 的容器、卷、网络都是 0 个；`docker ps -a` 只剩原有的 `buildx_buildkit_multarch-drill0` 和 `cim-registry`。临时目录 `/tmp/release-04-rehearsal`（buildkitd 配置、kubeconfig、导出的副本、日志）和彩排拉下来的 `registry:3` 镜像已删除；`~/.kube/config` 里没有任何 rehearsal 的 context。

### 跑过的命令（worktree 根目录，最终的 `Makefile`）

- `gofmt -l .`：无输出。
- `go vet ./...`、`go vet -tags e2e ./test/...`：退出码 0。
- `go tool golangci-lint run`、`go tool golangci-lint run --build-tags e2e ./test/...`：`0 issues.`
- `go test -race -shuffle=on -count=1 ./test/ci/`：`ok`。
- `go mod tidy -diff`：没有碰 Go 文件，未运行。
- `make test`、`make e2e`、`crapper`、`dryer`：按约定留给集成分支。
