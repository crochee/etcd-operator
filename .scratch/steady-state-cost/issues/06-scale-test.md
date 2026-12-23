# 06: 规模测试与 `make scale`

**What to build:** 容量规划有数据而不是推算。`make scale`（`-tags scale`，不进常规套件）在 envtest 上
用真 manager 与三个 controller、每集群一个假 etcd 协议，造 `SCALE_CLUSTERS`（默认 300）个已 Ready 的
集群（对象由真实渲染器生成：EtcdCluster、带模板与状态的 EtcdMember、Ready 的 Pod、Secret、Service、
ConfigMap、PDB、Issuer、Certificate），全部稳定后观察一个稳态周期以上的窗口，报告：

- 每个 controller 的 reconcile 速率与平均 / 最大耗时
- 按动词的 API 请求数（watch 除外）与请求率
- 连接池命中 / 未命中
- RSS
- 队列深度

并以预算断言：稳态 API 请求率接近零、reconcile 速率 ≈ N / 稳态周期、RSS / 集群不超上限、没有 reconcile
错误。数字写进测试日志。票据 07 的 Deployment 资源取自 `SCALE_CLUSTERS=1000` 的那次运行。

**Blocked by:** 03, 04

**Status:** ready-for-agent

- [ ] `make scale` 存在，默认 300 个集群；`SCALE_CLUSTERS`、`SCALE_WINDOW` 可调
- [ ] 日志里有上面五项数字的表格
- [ ] 预算断言存在且在默认规模下通过；断言不依赖机器快慢（速率类预算带余量，耗时类只报告不断言或给
      很宽的上限）
- [ ] 造数走真实渲染器，Pod 与 EtcdMember 的大小贴近真实对象
- [ ] 队列深度可读（registry 里能取到 workqueue / 优先队列的深度指标；取不到就记下原因并换可观测
      的替代指标，不伪造）
- [ ] `SCALE_CLUSTERS=1000` 跑通一次，数字抄进票据 07
- [ ] `go tool golangci-lint run --build-tags scale ./internal/... ./controller/...` 无新问题；
      `make fmt vet lint`、`crapper .`、`dryer .` 通过
