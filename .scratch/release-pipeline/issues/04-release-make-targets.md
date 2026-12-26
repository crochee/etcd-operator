# 04: 发版用的两个 make 目标

**What to build:** 发版工作流只调用 make 目标，和本机部署用同一条命令：一个把安装清单渲染出来并把镜像引用换成指定的 tag（`make deploy` 用的就是同一个改写）；一个用 buildx 的容器驱动构建镜像、带 SLSA provenance、推送，并打印推上去的 digest。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] `make install-manifest IMG_TAG=<tag>` 只输出清单本身（配方行不回显），镜像引用换成 `<registry>:<tag>`；输出过 `kubectl apply --dry-run=client -f -`
- [ ] `make image-release IMG_TAG=<tag>`：用名为一个变量的 buildx 构建器（不存在就创建，`--driver docker-container`，不切换默认构建器，`build` 和 `imagetools` 都显式指定它），`--platform linux/amd64`、`--provenance=mode=max`、`--push`，沿用 Dockerfile 和 `GOPROXY` 构建参数；最后一行 stdout 是推上去的 manifest list 的 digest；构建器可带一份可选的 buildkitd 配置（本地彩排要用）
- [ ] 本地彩排，不碰 ghcr：起一个本地 registry，`make image-release IMG_REGISTRY=127.0.0.1:<port>/etcd-operator IMG_TAG=v0.1.0-rc.1`，然后从 registry 取原始 manifest：是一个 manifest list，其中有 `attestation-manifest`，它的层里是一份 `predicateType` 为 `https://slsa.dev/provenance/v1` 的 in-toto 语句；取到的证据（命令和输出摘录）记在票的 `## Comments` 里
- [ ] 彩排之后清理：停掉并删除本地 registry 容器和彩排用的构建器；`docker buildx ls` 里原有的构建器原样保留，默认构建器没有被切换
- [ ] `test/ci` 的 `TestWorkflowsReferenceExistingTargets` 通过
