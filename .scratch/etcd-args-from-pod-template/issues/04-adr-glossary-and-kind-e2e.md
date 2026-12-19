# 04: ADR、GLOSSARY 与 kind e2e

**What to build:** 合并语义改动了 ADR 0008 里「算子覆盖 etcd 容器 command/args」的描述，落到一条新 ADR 与 `GLOSSARY.md` 的 **Pod template** 词条上；并用真实 etcd 证明额外 flag 能起来、未知 flag 不会变成数据丢失。

**Blocked by:** 02 禁止覆盖的 flag 被拒绝, 03 当前模板下从未 Ready 的成员不被替换

**Status:** ready-for-agent

- [ ] `docs/adr/` 新增一条 ADR：参数来自 Pod 模板、算子参数作底、重名以用户为准、幂等、禁止清单、从未 Ready 的成员不替换；含被否决的选项与后果
- [ ] `GLOSSARY.md` 的 **Pod template** 词条补上 args 的合并规则
- [ ] kind e2e：模板里加一个额外 flag，真实 etcd 起来并正常工作，成员全部 Ready
- [ ] kind e2e：模板里写一个未知 flag，Pod 起不来，成员不被替换、data claim 仍在，集群报条件
- [ ] kind e2e：把 flag 改回可用值后集群恢复 Ready
- [ ] 仓库文档里描述 etcd 命令行由算子覆盖的地方与新行为一致
