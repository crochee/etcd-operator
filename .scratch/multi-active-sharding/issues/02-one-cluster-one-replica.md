# 02: 一个集群只归一个副本

**What to build:** 多活下每个集群只有一个副本在调谐。三个 controller 的所有事件源挂上分片 predicate；每个 pass 入口先查归属，不归自己就返回（不写状态、不重排队）；成员第一次同步完成之前不调谐任何对象。内部和公开的 Options 各有一个分片开关（nil 表示不分片，现有行为不变）；cmd 默认开启，多出三个 flag，分片下 leader election 关闭。envtest 里两个真 manager：一个集群的 pass 只发生在一个 manager 上，非归属的 manager 收到重排队的 key 时什么都不做。

**Blocked by:** 01

**Status:** ready-for-agent

- [x] 两个 manager 下，一个集群的 pass 只在一个 manager 上发生，另一个的计数为 0
- [x] 非归属的 manager 收到重排队的 key（`RequeueAfter` 的延迟入队）时不写任何对象、不再重排队
- [x] 成员第一次同步完成之前不调谐任何对象
- [ ] 分片关闭时现有套件原样通过；单成员下 `make scale` / `make create` 的数字不变
- [x] cmd 默认开启分片并在分片下关闭 leader election；关闭分片的 flag 存在，非法取值被拒绝
- [ ] 先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 全绿
