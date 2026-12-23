# 04: pass 链的 retained-data 拒绝合并成一个 helper

**What to build:** 集群 pass 里 retained-data 的两条拒绝——refresh 之前「保留的 data claim 不在或在删除中」
与 refresh 之后「恢复起来的 cluster ID 与锁存的不符」——目前各写一遍同样的「用户已接受空集群就丢弃保留
数据，否则报 `RetainedDataUnavailable`」。合并成一个 helper，两处调用。动作顺序与行为不变。

**Blocked by:** 03 摘要入口收敛

**Status:** resolved

- [ ] 两条拒绝路径共用同一个 helper，只剩一处 `accept-empty-cluster` 判定与一处 `RetainedDataUnavailable` 上报
- [ ] envtest：claim 不在 / claim 在删除中 / cluster ID 不符三种情况仍各自拒绝；带 `accept-empty-cluster` 时仍丢弃保留数据并清锁存
- [ ] 收敛后的 pass 零写
- [ ] `make fmt vet lint test`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
