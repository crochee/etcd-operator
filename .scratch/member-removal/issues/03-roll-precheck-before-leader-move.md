# 03: roll 的 quorum 预检先于 leader 移动

**What to build:** roll 重启成员前先做 quorum 预检、再做 best-effort `MoveLeader`；被拒绝的重启不移动 leader、不 patch 成员的 **Pod template**。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 重启被 quorum 预检拒绝时，协议调用记录中没有 `MoveLeader`
- [ ] 被拒绝的重启不 patch 成员的 Pod template
- [ ] 未被拒绝的重启仍先 `MoveLeader` 再 authorise 重启，行为与现有测试一致
- [ ] 新增 envtest 断言覆盖被拒绝重启零 `MoveLeader`
- [ ] `make fmt vet lint test manifests` 无 diff、`go mod tidy -diff` 为空
