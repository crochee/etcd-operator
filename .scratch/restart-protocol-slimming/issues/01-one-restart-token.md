# 01: 一个 restart token：成员与 Pod 共用 `etcd.crochee.io/restart`

**What to build:** 成员与 Pod 各只留一个协调 token，roll、证书轮换与 recreate 阶梯走同一条通道：
member controller 只有一条规则——Pod 上的 token 与成员上的 token 不同就删 Pod，下次按成员 spec 重建。
cluster controller 仍是唯一写者且一次只动一个成员：roll / never-ready 交接 / 证书轮换把 token 写成该成员
的期望 **Pod hash**（quorum 预检与 leader 迁移之后）；recreate 阶梯写成 `recreate-<n>`，n 超过成员 token 与
运行中 Pod 上已携带的任何编号（token 不复用，预算不被白吃）。成员 `restart-hash`、成员 `restart-token`、
Pod `restart-token` 三个常量与「Pod 过期但未授权就等」的分支删除；未授权的成员 token 不动，等待语义由
「token 相等」表达。

**Blocked by:** None (can start immediately)

**Status:** resolved

- [ ] envtest：授权一个成员后只有它的 Pod 被重启，其余成员 Pod 不动
- [ ] envtest：证书轮换（Secret 变、模板不变）仍一次只重启一个成员，template hash 不变
- [ ] envtest：连续两次 recreate 请求各删一次 Pod（预算不被白吃）；达到上限仍替换成员
- [ ] envtest：收敛后的 pass 零写
- [ ] 单测：token 合成——roll 写期望 Pod hash；recreate 编号超过成员 token 与运行中 Pod 上的编号；相同 token 不 patch
- [ ] 三个旧 annotation 常量与「过期但未授权」分支删除，无残留引用；`make manifests` 无 diff
- [ ] `make fmt vet lint test`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
