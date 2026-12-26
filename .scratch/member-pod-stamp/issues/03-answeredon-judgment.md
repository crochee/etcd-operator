# 03: `answeredOn` 一个判定

**What to build:** 「该成员是否在当前模板上应答过」收成 `answeredOn` 一个判定（读 `EtcdMember.status.readyTemplateHash` 与当前 template hash，含空与不可渲染），调用方与测试统一用它（**Never-ready member** 规则不变）。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] `answeredOn` 是唯一判定；既有 status 判定的测试改到它的缝
- [ ] 既有 never-ready 场景测试通过
- [ ] `make test`、`crapper .`、`dryer .`、`make fmt vet lint` 通过
