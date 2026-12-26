# 01: 按名字落槽位的稳态等待

**What to build:** 一个纯函数按对象名给出 **Settled requeue** 里的槽位：`wait = (slot − now mod period) mod period`，为 0 时取整个周期；`slot = FNV-1a 64(namespace/name) mod period`；结果在 `(0, period]` 内。四处重新入队站点（集群 Ready、**Scale to zero**、**Finalizer hold** 的删除中集群、成员模板无效的成员）改用它。周期（默认 30 秒、下限 1 秒）、告警延迟上界、**Client CA Secret** 的两个周期上界不变。既有断言整周期的测试改成断言该对象的槽位。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 纯函数 `settledWait` 表驱动测试：在 `(0, period]`、由名确定、一组名铺开覆盖周期、`now` 恰在槽位上等整个周期、`period < 1s` 截断、跨周期边界
- [ ] 四处站点用槽位；固定 `Options.Now` 的测试断言各站点返回值
- [ ] 稳态零写、零 API 请求断言通过
- [ ] `make test`、`crapper .`、`dryer .`、`make fmt vet lint` 通过
