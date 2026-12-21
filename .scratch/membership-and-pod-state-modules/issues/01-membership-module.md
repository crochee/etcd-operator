# 01: Membership 模块拥有 pass 的成员视图

**What to build:** 新增 **Membership** 模块，拥有一次 pass 的 `EtcdMember` 列表、实时 etcd 成员列表、`status.members` 视图与观测状态（可用性、观测错误、实时 cluster ID），并拥有三态查找、成员过滤、创建 `EtcdMember`、记录新 learner、从两张视图移除条目与清空状态视图。把 `pass`、**Member removal**、**Retained data claim**、never-ready guard、备份调度与 PDB 迁移到模块上，删掉四张视图的手工同步、`entry()` 的 `nil` 歧义、重复的成员过滤和 `memberRemoval` 的切片指针。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 模块独立成类型，测试可直接构造，不依赖 pass 或 envtest；观测通过传入的 dial 与两方法协议接缝完成
- [ ] 观测：从非终止成员推导 endpoints 并拨号；正常应答填充实时列表与状态视图并暴露实时 cluster ID；dial 失败为未知且不改状态；成员列表查询失败时按已知状态成员探测并更新 Ready；空 endpoints 不拨号
- [ ] 查找返回三态（未知 / 未列出 / 已列出）与条目副本；现有调用方不再自己用 `live` 消歧
- [ ] 过滤集合：全部、终止中、非终止、可动作（非终止且非外部 owner，含手工成员）、受管（可动作且非手工成员）；现有循环改用过滤
- [ ] 创建 `EtcdMember` 与记录新 learner 走模块；状态视图在写状态前才拍快照
- [ ] `Member removal` 通过模块改两张视图，不再持有切片指针；删除集群适配器只用 `Stop` 且不需要成员视图
- [ ] 接受空集群路径清空状态视图走模块；现有行为不变
- [ ] 模块单元测试覆盖观测、查找、过滤、创建、记录、移除与状态快照
- [ ] 现有 envtest 行为测试原样通过；`make fmt vet lint test manifests` 无 diff、`go mod tidy -diff` 为空；第二 reconcile 零写入
