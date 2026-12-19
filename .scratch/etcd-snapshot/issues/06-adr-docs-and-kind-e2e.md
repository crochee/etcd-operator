# 06: ADR、文档与 kind e2e

**What to build:** 决策与词汇落到仓库文档，并在 kind 上真实跑通一次快照。

**Blocked by:** 03, 04, 05

**Status:** resolved

- [ ] `docs/adr/0011` 记录 `EtcdSnapshot` 的决策、被否方案与后果；ADR 0003 注明恢复路径不变
- [ ] `GLOSSARY.md` 收录 `EtcdSnapshot` 及其 phase；`AGENTS.md` 的架构与数据流补上快照分支
- [ ] kind e2e：PVC 目标快照在真实集群上 `Succeeded`，PVC 与文件存在；用户删除 CR 后数据仍在
- [ ] `crapper .` 与 `dryer .` 通过
