# 04: ADR、GLOSSARY 与 kind e2e

**What to build:** 这条改动推翻了「成员先出 etcd 再删 PVC」的既有不变量，落到一条 ADR 与 `GLOSSARY.md` 的两个词条上；并用真实 etcd 证明缩到 0 再拉回来，数据与 cluster ID 都还在。

**Blocked by:** 03 保留数据不可用时拒绝，确认后才建空集群

**Status:** ready-for-agent

- [ ] `docs/adr/` 新增一条 ADR：保留 data claim、归属 `EtcdCluster`、最后一个成员跳过协议 Remove、恢复走 WAL 原样重启；含被否决的选项与后果
- [ ] `GLOSSARY.md` 补「保留数据 claim」与「缩容到 0」两个词条，用词与 spec、代码一致
- [ ] kind e2e：3 成员集群写入一个 key，缩容到 0，data claim 仍在且成员与 Pod 全部消失
- [ ] kind e2e：扩容回 1，cluster ID 与缩容前一致，写入的 key 仍可读
- [ ] kind e2e：删除保留的 claim 后扩容被拒绝，集群报条件，数据未被新建的集群覆盖
- [ ] 仓库文档里描述缩容与 PVC 生命周期的地方与新行为一致
