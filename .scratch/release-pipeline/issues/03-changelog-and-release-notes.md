# 03: CHANGELOG 与发布说明的抽取

**What to build:** 一份 `CHANGELOG.md`，写下 `v0.1.0` 的发布说明；一个脚本抽出某个 tag 的那一节，没有这一节就失败。打 tag 的人忘写说明时，发版在构建任何东西之前就停下。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [x] `CHANGELOG.md`（英文，和 README 一致）：顶部是「怎么发版」（加一节、打 `vX.Y.Z` tag、流水线做什么、先用 `vX.Y.Z-rc.1` 彩排、发后把 ghcr 的包设为公开）；`## Unreleased`；`## v0.1.0` 分「Added」「Operating」「Known limitations」三部分，每一条都能在 README、AGENTS.md 或 GLOSSARY.md 里找到出处，用其中的术语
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
