# 03: CHANGELOG 与发布说明的抽取

**What to build:** 一份 `CHANGELOG.md`，写下 `v0.1.0` 的发布说明；一个脚本抽出某个 tag 的那一节，没有这一节就失败。打 tag 的人忘写说明时，发版在构建任何东西之前就停下。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] `CHANGELOG.md`（英文，和 README 一致）：顶部是「怎么发版」（加一节、打 `vX.Y.Z` tag、流水线做什么、先用 `vX.Y.Z-rc.1` 彩排、发后把 ghcr 的包设为公开）；`## Unreleased`；`## v0.1.0` 分「Added」「Operating」「Known limitations」三部分，每一条都能在 README、AGENTS.md 或 GLOSSARY.md 里找到出处，用其中的术语
- [ ] `deploy/release/notes.sh <tag> [file]`：输出该 tag 那一节的正文（不含标题行，到下一个二级标题为止）；缺这一节时在 stderr 说明并以非零退出；`file` 缺省为仓库根的 `CHANGELOG.md`
- [ ] `test/ci` 新增一条测试，对一个含 `Unreleased`、`v0.1.0`、`v0.0.9` 三节的临时文件：抽 `v0.1.0` 只得到它的正文；抽 `v9.9.9` 非零退出；改动前失败，失败的输出记在票的 `## Comments` 里
- [ ] `go tool shellcheck deploy/release/notes.sh` 无输出；脚本以 `#!/usr/bin/env bash` 和 `set -euo pipefail` 开头
- [ ] `go test -race -shuffle=on ./test/ci/`、`gofmt -l .`、`go vet ./...`、`go tool golangci-lint run` 通过
