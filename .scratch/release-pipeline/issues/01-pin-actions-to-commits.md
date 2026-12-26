# 01: CI 的 action 固定到 commit

**What to build:** 工作流里每一个外部 action 都以 40 位 commit 引用，旁边一行注释写明大版本。标签可以被移动，commit 不能：CI 运行的就是评审过的那份代码，之后的发版流水线也建在这上面。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] `test/ci` 新增一条测试：`.github/workflows/*.yml` 里每个不以 `./` 开头的 `uses:` 都以 `@` 加 40 位小写十六进制结尾；改动前它对现有的 `@v4`、`@v5` 失败，失败的输出记在票的 `## Comments` 里
- [ ] `pr.yml` 与 `e2e.yml`：`actions/checkout` 固定到 v4 当前解析到的 commit `11d5960a326750d5838078e36cf38b85af677262`，`actions/setup-go` 固定到 v5 的 `40f1582b2485089dde7abd97c1529aa768e1baff`，各带一行 `# vX` 注释；不升大版本
- [ ] 两个工作流的其他内容不变（触发、矩阵、步骤、超时）
- [ ] `go test -race -shuffle=on ./test/ci/`、`gofmt -l .`、`go vet ./...`、`go tool golangci-lint run` 通过
