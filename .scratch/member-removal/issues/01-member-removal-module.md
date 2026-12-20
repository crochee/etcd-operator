# 01: Member removal 模块与协议移除路径

**What to build:** 新增 **Member removal** 模块的 remove 操作，由它拥有成员移出的完整顺序：**Quorum precheck** → best-effort `MoveLeader` → 协议 `MemberRemove` → 打 `removed-from-etcd` 标记 → 非删除中时前景删除 `EtcdMember`，并拥有把目标从当轮 etcd 成员列表与 `status.members` 两张视图移除。把四个协议移除调用点（终止中成员、替换、缩容、ghost）迁移过来，删掉各自复制的顺序与拒绝文本。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 模块独立于 pass 状态，依赖从外部传入（dial、identity、etcd endpoints、client、recorder、时钟、成员视图值），测试可直接构造
- [ ] quorum 预检不通过时零副作用：无 `MoveLeader`、无 `MemberRemove`、无标记、无删除、两张视图不变；返回带 voter 数与应答数的类型化结果
- [ ] 移除顺序固定：`MoveLeader` 在 `MemberRemove` 之前，随后打标记，随后前景删除；`EtcdMember` 已在删除中时不调用删除
- [ ] etcd 成员条目为空（未列出）时跳过协议，仍打标记并按规则删除
- [ ] ghost 移除没有 CR，仍从两张视图移除（etcd 成员列表按 member ID、`status.members` 按名字或 member ID）
- [ ] 替换与缩容在同一轮把被移除成员从 etcd 成员列表与 `status.members` 都去掉，同一轮 PDB 的应答 voter 数不再包含它
- [ ] 四个调用点保留各自的原因、事件与成员状态（`Replacing` 阶段与条件、`Terminating`、`QuorumAtRisk`）；终止中成员的「etcd 不可达且旧状态仍列有该成员 → 等待」策略留在调用方
- [ ] 模块接口测试（脚本化假协议 + fake client）覆盖顺序、拒绝、条目为空、ghost 与两张视图移除
- [ ] 现有 envtest 行为测试原样通过；`make fmt vet lint test manifests` 无 diff、`go mod tidy -diff` 为空
- [ ] 第二次 reconcile 无写入
