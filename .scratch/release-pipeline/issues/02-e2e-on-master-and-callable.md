# 02: 端到端在 master 推送时触发，并可被别的工作流调用

**What to build:** 每一次改动被监听路径的 `master` 推送都跑一遍端到端，`master` 一直是可发版的状态；端到端工作流可以被别的工作流调用，发版工作流在发布之前对 tag 指向的提交跑它。

**Blocked by:** 01（改的是同一个文件）

**Status:** ready-for-agent

- [ ] `e2e.yml` 的触发：`pull_request`（路径过滤不变）、`push` 到 `master`（同样的路径过滤）、`workflow_call`；tag 不直接触发它，同一个 tag 只跑一遍端到端
- [ ] `test/ci` 新增一条测试：端到端工作流可被调用，并在 `pull_request` 和 `push` 到 `master` 上触发；改动前失败，失败的输出记在票的 `## Comments` 里
- [ ] 失败时上传 `bin/` 的步骤在三种触发下都保留；job 的超时不变
- [ ] actionlint 对 `e2e.yml` 没有报告（本机没有就用 `go run github.com/rhysd/actionlint/cmd/actionlint@<最新的固定版本>` 跑一次，版本号记在票里）
- [ ] `go test -race -shuffle=on ./test/ci/`、`gofmt -l .`、`go vet ./...`、`go tool golangci-lint run` 通过
