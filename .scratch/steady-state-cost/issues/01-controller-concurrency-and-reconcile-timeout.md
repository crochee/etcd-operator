# 01: 三个 controller 同一个并发度，每次 reconcile 带总超时

**What to build:** `EtcdCluster`、`EtcdMember`、`EtcdSnapshot` 三个 controller 用同一个并发度
（`etcd.Options.MaxConcurrentReconciles`，零取默认 4）：批量创建集群时，所有成员的 claim、Pod、证书
操作与快照的 Job 收敛并行执行，kcm 嵌入时经 `controller.Options` 得到同样的并发。每次 reconcile 的
context 带 deadline（新增 `etcd.Options.ReconciliationTimeout`，零取默认 5 分钟，独立部署与嵌入方共用，
经 `controller.Options` 传入）：一次挂起的 API 调用最晚在这个期限后以错误返回、走 workqueue 的退避
重试，不再永久占住 worker；告警处置的进度在 `status.maintenance` 里，下一次 pass 接着做。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [x] envtest + 真 manager（`controller.SetupWithManager`）：三个 EtcdMember 的第一次读各等到三个同时在飞
      才放行，并发度 3 时三个成员都收敛；同样的事对三个 EtcdSnapshot 成立
- [x] envtest + 真 manager：dialer 收到的 context 带 deadline，与配置的 `ReconciliationTimeout` 一致
- [x] 并发度与超时未配置时取默认值；`controller.Options` 把两者传到三个 controller
- [x] `Options.MaxConcurrentReconciles` 的文档从「多少个集群并行」改成「多少个对象并行」
- [x] `make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
