# 03: CHANGELOG 与发布说明的抽取

**What to build:** 一份 `CHANGELOG.md`，写下 `v0.1.0` 的发布说明；一个脚本抽出某个 tag 的那一节，没有这一节就失败。打 tag 的人忘写说明时，发版在构建任何东西之前就停下。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [x] `CHANGELOG.md`（英文，和 README 一致）：顶部是「怎么发版」（加一节、打 `vX.Y.Z` tag、流水线做什么、先用 `vX.Y.Z-rc.1` 彩排、发后把 ghcr 的包设为公开）；`## Unreleased`；`## v0.1.0` 分「Added」「Operating」「Known limitations」三部分，每一条都能在 README、AGENTS.md、GLOSSARY.md 或 docs/quickstart.md（或 Deployment 的注释）里找到出处，用其中的术语
- [x] `deploy/release/notes.sh <tag> [file]`：输出该 tag 那一节的正文（不含标题行，到下一个二级标题为止）；缺这一节时在 stderr 说明并以非零退出；`file` 缺省为仓库根的 `CHANGELOG.md`
- [x] `test/ci` 新增一条测试，对一个含 `Unreleased`、`v0.1.0`、`v0.0.9` 三节的临时文件：抽 `v0.1.0` 只得到它的正文；抽 `v9.9.9` 非零退出；改动前失败，失败的输出记在票的 `## Comments` 里
- [x] `go tool shellcheck deploy/release/notes.sh` 无输出；脚本以 `#!/usr/bin/env bash` 和 `set -euo pipefail` 开头
- [x] `go test -race -shuffle=on ./test/ci/`、`gofmt -l .`、`go vet ./...`、`go tool golangci-lint run` 通过

## Comments

### Red 1: the script does not exist

`test/ci/notes_test.go` written first; `deploy/release/notes.sh` absent.

```
$ go test -race -shuffle=on -count=1 ./test/ci/
-test.shuffle 1798292457814659229
--- FAIL: TestNotesFailOnATagWithoutASection (0.00s)
    notes_test.go:97: running /tmp/etcd-wt/release-03/deploy/release/notes.sh: fork/exec /tmp/etcd-wt/release-03/deploy/release/notes.sh: no such file or directory
--- FAIL: TestNotesReadTheChangelogOfTheRepository (0.00s)
    notes_test.go:115: running /tmp/etcd-wt/release-03/deploy/release/notes.sh: fork/exec /tmp/etcd-wt/release-03/deploy/release/notes.sh: no such file or directory
--- FAIL: TestNotesRefuseAWrongNumberOfArguments (0.00s)
    notes_test.go:136: running /tmp/etcd-wt/release-03/deploy/release/notes.sh: fork/exec /tmp/etcd-wt/release-03/deploy/release/notes.sh: no such file or directory
--- FAIL: TestNotesPrintTheSectionOfTheTag (0.00s)
    --- FAIL: TestNotesPrintTheSectionOfTheTag/between_Unreleased_and_an_older_version (0.00s)
        notes_test.go:83: running /tmp/etcd-wt/release-03/deploy/release/notes.sh: fork/exec /tmp/etcd-wt/release-03/deploy/release/notes.sh: no such file or directory
    --- FAIL: TestNotesPrintTheSectionOfTheTag/bracketed_heading,_after_the_release_candidate,_last_in_the_file (0.00s)
        notes_test.go:83: running /tmp/etcd-wt/release-03/deploy/release/notes.sh: fork/exec /tmp/etcd-wt/release-03/deploy/release/notes.sh: no such file or directory
FAIL
FAIL	github.com/crochee/etcd-operator/test/ci	0.026s
```

The test then caught a defect in the first draft of the script (`while (pending-- > 0)` decrements even when the comparison is false): the leading blank line printed and the blank lines between the paragraphs were swallowed.

```
--- FAIL: TestNotesPrintTheSectionOfTheTag (0.03s)
    --- FAIL: TestNotesPrintTheSectionOfTheTag/between_Unreleased_and_an_older_version (0.02s)
        notes_test.go:88: stdout "\n### Added\n- V0.1.0: the first line\n### Operating\n- V0.1.0: the second line\n", want "### Added\n\n- V0.1.0: the first line\n\n### Operating\n\n- V0.1.0: the second line\n"
    --- FAIL: TestNotesPrintTheSectionOfTheTag/bracketed_heading,_after_the_release_candidate,_last_in_the_file (0.01s)
        notes_test.go:88: stdout "\n- V0.1.0: the release\n", want "- V0.1.0: the release\n"
```

### Red 2: the script exists, `CHANGELOG.md` does not

```
$ go test -race -shuffle=on -count=1 ./test/ci/
-test.shuffle 1798292653915195384
--- FAIL: TestNotesReadTheChangelogOfTheRepository (0.01s)
    notes_test.go:117: exit code 2, stderr:
        awk: fatal: cannot open file `/tmp/etcd-wt/release-03/CHANGELOG.md' for reading: No such file or directory
FAIL
FAIL	github.com/crochee/etcd-operator/test/ci	0.054s
```

### Green

```
$ go test -race -shuffle=on -count=1 -v ./test/ci/
-test.shuffle 1798292804865777144
=== RUN   TestNotesFailOnATagWithoutASection
--- PASS: TestNotesFailOnATagWithoutASection (0.01s)
=== RUN   TestNotesReadTheChangelogOfTheRepository
--- PASS: TestNotesReadTheChangelogOfTheRepository (0.02s)
=== RUN   TestWorkflowsReferenceExistingTargets
--- PASS: TestWorkflowsReferenceExistingTargets (0.00s)
=== RUN   TestNotesPrintTheSectionOfTheTag
=== RUN   TestNotesPrintTheSectionOfTheTag/between_Unreleased_and_an_older_version
=== RUN   TestNotesPrintTheSectionOfTheTag/bracketed_heading,_after_the_release_candidate,_last_in_the_file
--- PASS: TestNotesPrintTheSectionOfTheTag (0.02s)
=== RUN   TestNotesRefuseAWrongNumberOfArguments
--- PASS: TestNotesRefuseAWrongNumberOfArguments (0.01s)
PASS
ok  	github.com/crochee/etcd-operator/test/ci	1.064s
```

The script by hand, from another working directory:

```
$ deploy/release/notes.sh v9.9.9 /tmp/notes-03-probe.md
notes.sh: no section for v9.9.9 in /tmp/notes-03-probe.md
exit 1
$ deploy/release/notes.sh
usage: notes.sh <tag> [file]
exit 2
$ deploy/release/notes.sh v0.1.0 a b
usage: notes.sh <tag> [file]
exit 2
$ cd /tmp && /tmp/etcd-wt/release-03/deploy/release/notes.sh v0.1.0 | sed -n '1p;$p'
The first release. The operator runs standalone (`cmd/etcd-operator`) or is
- Built and tested against Kubernetes 1.37 and etcd 3.7.
$ /tmp/etcd-wt/release-03/deploy/release/notes.sh v0.1.0-rc.1
notes.sh: no section for v0.1.0-rc.1 in /tmp/etcd-wt/release-03/CHANGELOG.md
exit 1
```

### Commands

- `go tool shellcheck deploy/release/notes.sh`: no output, exit 0.
- `gofmt -l .`: no output.
- `go vet ./...`: exit 0. `go vet -tags e2e ./test/...`: exit 0.
- `go tool golangci-lint run`: `0 issues.` `go tool golangci-lint run --build-tags e2e ./test/...`: `0 issues.`
- `go mod tidy -diff`: no output.

### 评审补充：验收措辞与出处审计

验收措辞在评审时补上 docs/quickstart.md：第一条验收项原来只写「README、AGENTS.md 或 GLOSSARY.md」，而 `docs/quickstart.md`（以及 Deployment 的注释）也是仓库里的合法出处，Operating 的端点和容量等条目有只出自这里的，所以改成「README、AGENTS.md、GLOSSARY.md 或 docs/quickstart.md（或 Deployment 的注释）」。

出处审计（按 bullet 组列支撑文件）：

- **Added**：README.md「CRDs」与「Design rules」（每条能力的正文；「Every replica is active」一段支撑多活分片条目）和 GLOSSARY.md（每条的域词条：EtcdMember、Learner、Scale to zero、Retained data claim、Replacement、Roll、Version gate、Alarm remediation、Paused、Pod template、Protected etcd args、PDB、CA rotation、Backup schedule、EtcdSnapshot、Snapshot restore、Client CA Secret、Manual member、Admin credential、Shard、Shard takeover）；保留 data claim、data loss 替换、快照保留/prune 与 bootstrap-only restore 的规则另见 AGENTS.md「Working in this repo」。
- **Operating**：安装条目来自 docs/quickstart.md 第 2 步（镜像与 `cosign verify`）和第 3 步；两副本/PDB 与端点来自 docs/quickstart.md「The Deployment as shipped」和 config/manager/deployment.yaml（端口、探针与容量注释；容量数字同时来自 README「Scale and cost」）；flags 条目来自 cmd/etcd-operator/main.go 的十六个注册（README「Scale and cost」的 Knobs 与「Design rules」描述其中大部分）；升级条目来自 docs/quickstart.md 第 10 步；kubectl 视图来自 README「CRDs」（`kubectl get etcd`、`etcdmembers`）与「Design rules」（`etcdsnapshots --field-selector`）。
- **Known limitations**：`v1alpha1` / 公开包条目来自 docs/adr/0001-standalone-module-and-embedded-library.md（第 27 行：公开包的兼容性成为契约）与 go.mod 的 `v0` 模块；无 handoff 栅栏来自 README「Design rules」（"The handoff window has no fence"）；Deployment 资源规格未在分片 fleet 上复测来自 README「Scale and cost」的「Capacity」与 deployment.yaml 的注释；健康与指标端点无鉴权来自 docs/quickstart.md「The Deployment as shipped」；snapshot restore 只在 bootstrap 来自 README「Design rules」、docs/adr/0003-snapshot-restore-is-bootstrap-only.md 与 AGENTS.md；Kubernetes 1.37 与 etcd 3.7 来自 docs/quickstart.md 第 35 行。

评审时 F2 更正的三处（从什么改成什么）：

- Operating 的 flags 条目：原文说这十一项是 README「Scale and cost」里独立 operator 的全部旋钮、`--sharding=false` 才加上 `--leader-election-namespace` 和 `-warm-standby`；实际 cmd/etcd-operator/main.go 注册十六个（漏了 `--member-ready-timeout`、`--max-recreates`、`--snapshot-agent-image`），且 `--leader-election-namespace` 与 `-warm-standby` 总是注册、后者在分片下被拒绝。改为列全十六个，`--sharding=false` 选单 leader 模式，`-warm-standby` 需要 `--sharding=false`，只引 README 真正描述 flag 的章节。
- Operating 的 endpoints 条目：原文说「README 的 'What to watch' 列出要看的指标」；README 没有名为 "What to watch" 的一节（指标在「Design rules」里描述，`etcd_operator_shard_*`；同名的是「Scale and cost」下的一个条目）。改为按 docs/quickstart.md「The Deployment as shipped」与 config/manager/deployment.yaml 写端点，按 README「Design rules」写指标。
- Known limitations 的 `v1alpha1` 条目：原文说「no compatibility is promised across releases yet」，与 ADR 0001 第 27 行（公开包兼容性是契约）相反；改为模块 `v0`、API `etcd.crochee.io/v1alpha1`、公开包 `api/v1alpha1` 与 `controller`，改动按 ADR 0001 处理。
