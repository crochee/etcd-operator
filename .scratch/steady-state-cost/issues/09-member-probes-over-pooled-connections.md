# 09: 每个成员一个池化连接承载它的 Status 与告警；连接池上限可配

**What to build:** 票据 07 实测发现稳态 pass 仍有握手：clientv3 v3.7.5 的 `Status(ctx, endpoint)` 每次调用
新开一条 TLS 连接，所以一次 pass 仍是 m 次握手（1000 个集群每秒 100 次，每个 2–3 ms CPU）。改成每个
列出成员用一条从连接池租来的单端点连接，在同一条上先问 `Status` 再问告警，然后归还：稳态 pass 的
握手真正归零，etcd RPC 从 3 + 2m 降到 2 + m（主连接只剩 `MemberList` 与 `AuthStatus`，主连接上那次
`AlarmList` 被逐成员的探测覆盖）。`MemberList` 失败（失 quorum）时的回退探测同样走池化的单端点连接。
`Protocol` 接口随之变化：`Members` 只列成员不再探测，新增 `Status`（这条连接所指成员的状态），
`MemberStatuses` 删除，探测与告警收集合为一处。连接池上限做成可配
（`etcd.Options.MaxEtcdClients` / `controller.Options.MaxEtcdClients` / `--max-etcd-clients`，默认 4096）：
每条真实连接有内存成本（实测主连接 281 KiB、单端点 100 KiB），一个进程能管多少集群由它和内存上限
共同决定，更大的部署不必改代码。

**Blocked by:** 07

**Status:** ready-for-agent

- [ ] 协议测试（假 TLS etcd）：`Members` 只做 `MemberList`；对单个端点拨号后 `Status` 返回该成员的
      Raft 与数据库字段；`Status` 走的是这条连接自己的连接（假服务器只见到一条连接）
- [ ] harness：三个成员的 Status 与告警探测各等到三个同时在飞（barrier）；每个成员一次拨号、一次
      归还（打开数 = 归还数）；一个不应答的成员在超时后被跳过，其余成员的状态与告警照常
- [ ] harness：`MemberList` 失败时回退到逐个已知成员的 `Status`（走池化连接），`Ready` 按应答填写
- [ ] 稳态预算测试与 `make scale`（300 与 1000 个集群）仍然通过：每 pass 仍是 1 + m 次租借、
      0 次未命中；数字写进报告
- [ ] `--max-etcd-clients` 校验为正；未配置取 4096；`controller.Options` 与 `etcd.Options` 透传到
      `NewClientPool`；`main_test` 覆盖校验
- [ ] README / `AGENTS.md` / 术语表 **Live refresh** / ADR 0019 与 Deployment 注释里的 CPU 算式对齐：
      稳态无握手；主连接只剩两个 RPC
- [ ] `make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
