# 02: 端到端在 master 推送时触发，并可被别的工作流调用

**What to build:** 每一次改动被监听路径的 `master` 推送都跑一遍端到端，`master` 一直是可发版的状态；端到端工作流可以被别的工作流调用，发版工作流在发布之前对 tag 指向的提交跑它。

**Blocked by:** 01（改的是同一个文件）

**Status:** ready-for-agent

- [x] `e2e.yml` 的触发：`pull_request`（路径过滤不变）、`push` 到 `master`（同样的路径过滤）、`workflow_call`；tag 不直接触发它，同一个 tag 只跑一遍端到端
- [x] `test/ci` 新增一条测试：端到端工作流可被调用，并在 `pull_request` 和 `push` 到 `master` 上触发；改动前失败，失败的输出记在票的 `## Comments` 里
- [x] 失败时上传 `bin/` 的步骤在三种触发下都保留；job 的超时不变
- [x] actionlint 对 `e2e.yml` 没有报告（本机没有就用 `go run github.com/rhysd/actionlint/cmd/actionlint@<最新的固定版本>` 跑一次，版本号记在票里）
- [x] `go test -race -shuffle=on ./test/ci/`、`gofmt -l .`、`go vet ./...`、`go tool golangci-lint run` 通过

## Comments

### 改动

- `e2e.yml` 的 `on:` 下新增 `push`（`branches: [master]`，`paths` 与 `pull_request` 的逐项相同）和空的 `workflow_call:`。GitHub 的工作流解析器不支持 YAML 锚点，所以路径列表整份复制。`git diff -- .github/workflows/e2e.yml` 只有 15 行新增、没有删除：job、步骤、pin、`timeout-minutes: 45`、失败时上传 `bin/` 的步骤都不变。`push` 下没有 `tags`：tag 只经发版工作流（05）的 `workflow_call` 到达端到端，同一个 tag 只跑一遍。
- `test/ci/triggers_test.go` 新增 `TestTheEndToEndRunsOnMasterPushesAndIsCallable`，复用 `loadWorkflows(t)`，只看 `e2e.yml`：
  - 触发恰好是 `pull_request`、`push`、`workflow_call` 三个。多出 `release`、`create` 之类同样被拒，否则 tag 会再直接触发一遍；
  - `pull_request.paths` 含 `internal/**` 与 `Makefile`，不逐项断言整张表；
  - `push.branches` 恰为 `[master]`，`push.paths` 与 `pull_request.paths` 相等，`push` 没有 `tags`；
  - 每个 job 的 `timeout-minutes` 仍是 45，并且有一个 `if: failure()`（`always()` 也算）的步骤用 `actions/upload-artifact@<commit>` 上传 `bin/`。
- 解析器的坑：`sigs.k8s.io/yaml` 按 YAML 1.1 读，裸键 `on` 就是布尔 `true`，所以触发挂在键 `"true"` 下，不在 `"on"` 下；`triggersOf` 只接受这两种拼法，带一行注释说明原因。数字解析成 `float64`（`timeout-minutes` 是 `float64(45)`）。
- 变异核对：每次只改 `e2e.yml` 的一处、跑这一个测试、随即还原（还原后与改动后的文件 `cmp` 一致）。每条断言都咬得住：

  ```
  timeout-minutes: 45 -> 44
      triggers_test.go:59: e2e.yml job "e2e" times out after 44 minutes, want 45
  if: failure() -> if: success()
      triggers_test.go:72: e2e.yml job "e2e" has no step that uploads bin/ on failure: the logs of a failed run would be lost
  push 加 tags: ["v*"]
      triggers_test.go:55: push filters by tags: a tag must reach the end-to-end only through the release workflow
  删掉 workflow_call:
      triggers_test.go:40: e2e.yml is triggered by [pull_request push], want exactly [pull_request push workflow_call]: a tag must reach the end-to-end once, through the release workflow
  删掉 push.paths 里的 internal/**
      triggers_test.go:52: push paths are [api/** cmd/** controller/** config/** deploy/** test/** Makefile go.mod go.sum], want the pull_request ones [api/** cmd/** controller/** internal/** config/** deploy/** test/** Makefile go.mod go.sum]
  ```

### 红（加触发之前）

```
$ go test -race -shuffle=on -count=1 -run TestTheEndToEndRunsOnMasterPushesAndIsCallable ./test/ci/
-test.shuffle 1798293553834463448
--- FAIL: TestTheEndToEndRunsOnMasterPushesAndIsCallable (0.00s)
    triggers_test.go:40: e2e.yml is triggered by [pull_request], want exactly [pull_request push workflow_call]: a tag must reach the end-to-end once, through the release workflow
    triggers_test.go:49: push branches are [], want [master]
    triggers_test.go:52: push paths are [], want the pull_request ones [api/** cmd/** controller/** internal/** config/** deploy/** test/** Makefile go.mod go.sum]
FAIL
FAIL	github.com/crochee/etcd-operator/test/ci	0.015s
FAIL
```

### 绿（加触发之后）

```
$ go test -race -shuffle=on -count=1 -v ./test/ci/
-test.shuffle 1798293587525460681
=== RUN   TestWorkflowsReferenceExistingTargets
--- PASS: TestWorkflowsReferenceExistingTargets (0.00s)
=== RUN   TestWorkflowsPinActionsToCommits
--- PASS: TestWorkflowsPinActionsToCommits (0.00s)
=== RUN   TestTheEndToEndRunsOnMasterPushesAndIsCallable
--- PASS: TestTheEndToEndRunsOnMasterPushesAndIsCallable (0.00s)
PASS
ok  	github.com/crochee/etcd-operator/test/ci	1.025s
```

### actionlint

本机没有 actionlint。从工作树根目录跑 `go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12`（先下载模块，不动 `go.mod`）：不带参数时对仓库的全部工作流（`e2e.yml`、`pr.yml`），再单独对 `.github/workflows/e2e.yml` 跑一次，两次都没有任何输出，退出码 0。

### 门禁

- `gofmt -l .`：无输出
- `go vet ./...`：通过
- `go vet -tags e2e ./test/...`：通过
- `go tool golangci-lint run`：`0 issues.`
- `go tool golangci-lint run --build-tags e2e ./test/...`：`0 issues.`
- `go mod tidy -diff`：无输出
