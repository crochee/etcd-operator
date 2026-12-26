# 02: 一个 Stale Pod 判定

**What to build:** 一个判定回答「Pod 是否不是当前 **Member Pod state**」（不存在、正在终止、或 hash 不等），收拢 6 处各自的 nil / 终止 / 比 hash 判断；过期 Pod 只有 cluster pass 判定、经 **Restart token** 重建的规则不变（ADR 0015 不重开）。删除同义反复的 `TestPodTemplateHashAnnotation`，改由判定测试与 `MemberPod` 测试覆盖。

**Blocked by:** 01

**Status:** ready-for-agent

- [ ] 一个 Stale Pod 判定，6 处调用改用它
- [ ] `TestPodTemplateHashAnnotation` 删除；判定测试覆盖 nil、终止中、hash 不等、hash 相等
- [ ] 既有 member 场景测试通过
- [ ] `make test`、`crapper .`、`dryer .`、`make fmt vet lint` 通过
