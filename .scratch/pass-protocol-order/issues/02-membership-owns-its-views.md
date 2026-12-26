# 02: Membership 三个视角一个输入；endpoints 跟随视图

**What to build:** **Membership** 以 listed view 为唯一输入，status view 是它的投影，每次变动（记录 learner、移除、清空、刷新）后三个视角一致；移除写时复制，调用方手里的切片不再被原地改。`status.endpoints` 来自 `EtcdMember` 视图，与 `status.members` 同一轮一致：新建成员的地址在创建它的那一轮出现，被移除成员的地址在移除它的那一轮消失。先写会失败的测试：新建成员的 URL 当轮在 `status.endpoints`，被移除成员的 URL 当轮不在。本票带入已收敛集群夹具（对象图 + 假协议客户端 + fake client）与第一个步骤测试。

**Blocked by:** 01

**Status:** ready-for-agent

- [ ] listed view 是唯一输入，status view 由投影得出；一次变动后 voter 数、名单、endpoints 一致
- [ ] 移除不原地改调用方持有的切片（测试断言移除前取到的视图保持移除前的事实）
- [ ] 失败后复现的 `status.endpoints` 滞后：新建成员当轮出现、被移除成员当轮消失
- [ ] 已收敛集群夹具可供步骤测试复用（无需 envtest 启动控制平面）
- [ ] `make test`、`crapper .`、`dryer .`、`make fmt vet lint` 通过
