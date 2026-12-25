# 02: 一个集群只归一个副本

**What to build:** 多活下每个集群只有一个副本在调谐。三个 controller 的所有事件源挂上分片 predicate；每个 pass 入口先查归属，不归自己就返回（不写状态、不重排队）；成员第一次同步完成之前不调谐任何对象。内部和公开的 Options 各有一个分片开关（nil 表示不分片，现有行为不变）；cmd 默认开启，多出三个 flag，分片下 leader election 关闭。envtest 里两个真 manager：一个集群的 pass 只发生在一个 manager 上，非归属的 manager 收到重排队的 key 时什么都不做。

**Blocked by:** 01

**Status:** resolved

- [x] 两个 manager 下，一个集群的 pass 只在一个 manager 上发生，另一个的计数为 0
- [x] 非归属的 manager 收到重排队的 key（`RequeueAfter` 的延迟入队）时不写任何对象、不再重排队
- [x] 成员第一次同步完成之前不调谐任何对象
- [x] 分片关闭时现有套件原样通过；单成员下 `make scale` / `make create` 的数字不变
- [x] cmd 默认开启分片并在分片下关闭 leader election；关闭分片的 flag 存在，非法取值被拒绝
- [x] 先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 全绿

## Comments

- 合并后由父级在集成分支上实测（`3fa64f9`，16 个 worker、Pod 10 秒后应答）。不分片：300 集群 1m03.0s，1000 集群 1m24.4s（65.2 次写/集群，出错 0）。单成员分片（临时改动，不进仓库）：300 集群 1m02.5s，1000 集群 1m30.0s（65.1 次写/集群，另加每 10 秒一次的 Lease 心跳和 3 次 LIST，出错 0）——与之前同一份代码 1m25.7s / 1m36.2s 的波动范围相比，分片开关本身量不出差别。`make scale` 不分片：300 集群平均 pass 2.57ms、pool 1200、miss 0、174.0 MiB；1000 集群 2.43ms、pool 4000、miss 0、412.5 MiB。
