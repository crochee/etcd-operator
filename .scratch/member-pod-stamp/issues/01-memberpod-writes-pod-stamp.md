# 01: MemberPod 一次盖上 Pod stamp

**What to build:** `MemberPod` 构造 Pod 时同时写下成员当时的 **Restart token** 与 **Member Pod state** 的 Pod hash（`etcd.crochee.io/pod-template-hash`）；删除各调用方的补盖步骤（`stampPodToken`）。`TestMemberTokenTransition` 并入 `MemberPod` 的测试，断言留下的 Pod 带完整 **Pod stamp**。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 新 Pod 由 `MemberPod` 生来带两个 stamp；单独盖章的步骤与调用方补盖删除
- [ ] `MemberPod` 测试断言两个注解；`TestMemberTokenTransition` 并删
- [ ] 既有 member 场景测试（重启、滚动、证书续期）通过
- [ ] `make test`、`crapper .`、`dryer .`、`make fmt vet lint` 通过
