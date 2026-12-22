# 02: recreateCount 归零后第一次重建请求要真的重建 Pod

**What to build:** 成员恢复 Ready 时 `status.recreateCount` 归零，但成员上的 `restart-token` annotation 与它 Pod 上的同名 annotation 仍停在 `recreate-N`。之后成员再次不应答，recreate ladder 从 1 重新计数，请求的 token 又是 `recreate-1`；`bumpRestart` 发现 token 与成员上已有的相同就不 patch，成员 controller 也就认为 Pod 已经带着这个 token，不会重建。下一轮 pass 才用 `recreate-2` 真正重建：一级重建预算被白白吃掉，成员比 `maxRecreates`（默认 3）早一级被替换。修好之后，recreate ladder 的每一级请求都对应一次真实的 Pod 重建，计数归零不消耗预算。

**Blocked by:** None (can start immediately)

**Status:** resolved

- [x] `status.recreateCount` 归零之后发出的第一次重建请求，会让成员 controller 真的重建 Pod
- [x] 重建预算不被浪费：连续 `maxRecreates` 次真实重建之后才替换成员
- [x] 幂等与崩溃安全不变：同一级重建重复请求不重复重建；「先写计数，再删 Pod」的顺序保持
- [x] 新增测试钉住「归零后第一次请求就重建」，现有 recreate / replace 行为测试原样通过
- [x] `make fmt vet lint test manifests` 无 diff、`go mod tidy -diff` 为空；`crapper .` 与 `dryer .` 通过

## Comments

- 2026-12-22：来自对 `membership-and-pod-state-modules` 的 code review（Spec 评审顺带提到，未计入发现）。已核实机制：`syncMembers` 在成员 Ready 时把 `RecreateCount` 置 0；ladder 用 `recreate-<count>` 作 token，`bumpRestart` 遇到相同 token 直接返回；成员 controller 只在 Pod 的 token 与成员的不同时才重建；ladder 不改 Ready 条件的 `lastTransitionTime`，所以下一轮会再走一级。改动前就存在（`6a1c7fd` 同样如此）。
- 2026-12-22：实现为 annotation 模块的 `nextRecreateToken(member, count)`：token 的编号取「预算已用数」与「成员当前 token 编号加一」中较大的一个，编号只增不减；ladder 仍先写计数再 bump token。
