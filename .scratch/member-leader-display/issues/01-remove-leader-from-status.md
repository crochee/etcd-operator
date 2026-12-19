# 01: 从成员状态与集群成员列表里删掉 leader

**What to build:** 运维在 `kubectl get etcdmembers` 和 `EtcdCluster.status.members[]` 里不再看到会随时过时的 leader；算子自己的 leadership 决策（移除前转移、roll 把 leader 放最后、defragment 顺序）行为不变。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] `EtcdMember.status` 与 `EtcdCluster.status.members[]` 不再有 `leader` 字段；`etcdmembers` 的 printer columns 不再有 `Leader`；`make manifests` 无 diff
- [ ] 成员状态同步、终止中成员状态、集群成员列表、实时刷新失败时的回写都不再写 leader
- [ ] 内部协议层的 `Member.Leader` 不变：脚本指定 leader 时，缩容/替换前仍发生 `MoveLeader`，roll 仍把 leader 放最后，defragment 仍 leader 最后
- [ ] 由状态构造 `Member` 的地方不再填 `Leader`，quorum 算术与 `--initial-cluster` 渲染不变
- [ ] `GLOSSARY.md` 与 `AGENTS.md` 里描述 `etcdmembers` 列的地方同步
- [ ] 票据里记录待确认项：`kcm`（不在本仓库）是否读 `.status.leader`
- [ ] `go test -race -shuffle=on ./...` 通过；`crapper .` 与 `dryer .` 通过

## Comments

- 待确认（本仓库外）：独立仓库 `kcm` 是否读取 `.status.leader`，需在 `kcm` 仓库确认；本仓库内无法确认。
