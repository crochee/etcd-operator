# 01: Step 契约与唯一的顺序表

**What to build:** 每个协议顺序的步骤返回 `(Stage, error)`：零值 **Stage** 是放行，`error` 总是结束本轮，两者不再并存。**Protocol order** 只在一张有序表里声明一次，驱动只遍历它。`Stage` 带种类（进行中 / 拒绝 / 失败 / Ready / 缩容到 0），写 status 与重排队的代码读种类，不再比较 reason 字符串或时长。三个驱动（主 pass、缩容到 0、成员被删除）按同一规则路由 error。行为不变：既有 envtest 场景测试原样通过，稳态零写、零 API 请求保持。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 所有协议步骤返回 `(Stage, error)`，零值即放行；`Stage` 与 `error` 永不同时非零（由编译器或单一检查点保证）
- [ ] 顺序表是顺序唯一的声明处；三个驱动不再各自手写顺序
- [ ] 三个驱动不再只看 `done`，error 不再被丢掉
- [ ] 写 status、Warning 判定、自身退避判定读 `Stage` 种类，不再比较 reason 字符串或时长
- [ ] `make test`（race、shuffle）全部通过，既有场景测试断言不变
- [ ] 稳态预算测试（零 GET、零写、无池未命中）通过
- [ ] `make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
