# 04: 删死代码 `isSeedBootstrap`，seed 判定只按名

**What to build:** 删除对真 etcd 到不了的 `isSeedBootstrap` 及其测试；**Bootstrap seed** 只有按名判定（名字恰为 `<cluster>-0` 的成员，上一轮已落地 `memberIsSeed`），其余引用按名判断。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] `isSeedBootstrap` 与它的测试删除；只剩按名的 seed 判定，无残留引用
- [ ] seed / manual member 场景测试通过
- [ ] `make test`、`crapper .`、`dryer .`、`make fmt vet lint` 通过
