# 01: CI 的 action 固定到 commit

**What to build:** 工作流里每一个外部 action 都以 40 位 commit 引用，旁边一行注释写明大版本。标签可以被移动，commit 不能：CI 运行的就是评审过的那份代码，之后的发版流水线也建在这上面。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [x] `test/ci` 新增一条测试：`.github/workflows/*.yml` 里每个不以 `./` 开头的 `uses:` 都以 `@` 加 40 位小写十六进制结尾；改动前它对现有的 `@v4`、`@v5` 失败，失败的输出记在票的 `## Comments` 里
- [x] `pr.yml` 与 `e2e.yml`：`actions/checkout` 固定到 v4 当前解析到的 commit `11d5960a326750d5838078e36cf38b85af677262`，`actions/setup-go` 固定到 v5 的 `40f1582b2485089dde7abd97c1529aa768e1baff`，各带一行 `# vX` 注释；不升大版本
- [x] 两个工作流的其他内容不变（触发、矩阵、步骤、超时）
- [x] `go test -race -shuffle=on ./test/ci/`、`gofmt -l .`、`go vet ./...`、`go tool golangci-lint run` 通过

## Comments

### 改动

- `test/ci/workflows_test.go` 新增 `TestWorkflowsPinActionsToCommits`：`jobs.<id>.steps[]` 与 `jobs.<id>.uses` 的每个 `uses:`，以 `./` 开头的照单接受，其余必须以 `@` 加 40 位小写十六进制结尾。
- 读取和解析工作流的代码抽成 `loadWorkflows(t)`：按文件名返回解析后的工作流，读或 YAML 出错时 `t.Fatalf`。`TestWorkflowsReferenceExistingTargets` 改为调用它，`make` 目标的正则从原始文本改为只扫每个步骤的 `run`；现有工作流里 `make` 只出现在 `run:` 中，命中的目标相同。把 `pr.yml` 的 `make vuln` 临时改成 `make vulnz`，它照样失败：

  ```
  --- FAIL: TestWorkflowsReferenceExistingTargets (0.00s)
      workflows_test.go:95: pr.yml job "checks" names make target "vulnz", which the Makefile lacks
  ```

- `e2e.yml` 还有第三个外部 action：失败时上传 `bin/` 的 `actions/upload-artifact@v4`。票只给了 checkout 与 setup-go 的 commit，但第一条验收要求每个外部 `uses:` 都以 commit 结尾，其他票也不固定它（05 的 `upload-artifact: false` 是 sbom-action 的输入），所以这里一并固定到 `v4` 当前解析到的 commit `ea165f8d65b6e75b540449e92b4886f43607fa02`，同样不升大版本。
- 三个 commit 用 `git ls-remote https://github.com/<owner>/<action>.git refs/tags/v<major>` 核对过：checkout `v4` = `11d5960a…`，setup-go `v5` = `40f1582b…`，upload-artifact `v4` = `ea165f8d…`，都是直接指向这些 commit 的轻量标签。

### 红（固定之前）

```
$ go test -race -shuffle=on -count=1 -v ./test/ci/
=== RUN   TestWorkflowsPinActionsToCommits
    workflows_test.go:122: e2e.yml job "e2e" step 1 uses "actions/checkout@v4", which is not a commit
    workflows_test.go:122: e2e.yml job "e2e" step 2 uses "actions/setup-go@v5", which is not a commit
    workflows_test.go:122: e2e.yml job "e2e" step 4 uses "actions/upload-artifact@v4", which is not a commit
    workflows_test.go:122: pr.yml job "checks" step 1 uses "actions/checkout@v4", which is not a commit
    workflows_test.go:122: pr.yml job "checks" step 2 uses "actions/setup-go@v5", which is not a commit
--- FAIL: TestWorkflowsPinActionsToCommits (0.00s)
=== RUN   TestWorkflowsReferenceExistingTargets
--- PASS: TestWorkflowsReferenceExistingTargets (0.00s)
FAIL
FAIL	github.com/crochee/etcd-operator/test/ci	0.016s
```

### 绿（固定之后）

```
$ go test -race -shuffle=on -count=1 -v ./test/ci/
=== RUN   TestWorkflowsReferenceExistingTargets
--- PASS: TestWorkflowsReferenceExistingTargets (0.01s)
=== RUN   TestWorkflowsPinActionsToCommits
--- PASS: TestWorkflowsPinActionsToCommits (0.01s)
PASS
ok  	github.com/crochee/etcd-operator/test/ci	1.040s
```

`git diff -- .github/workflows/` 只有五行 `uses:`（每行带 `# vX` 注释）：`pr.yml` 的 checkout 与 setup-go，`e2e.yml` 的 checkout、setup-go 与 upload-artifact；触发、矩阵、步骤、超时不变。

### 门禁

- `gofmt -l .`：无输出
- `go vet ./...`：通过
- `go vet -tags e2e ./test/...`：通过
- `go tool golangci-lint run`：`0 issues.`
- `go tool golangci-lint run --build-tags e2e ./test/...`：`0 issues.`
- `go mod tidy -diff`：无输出
