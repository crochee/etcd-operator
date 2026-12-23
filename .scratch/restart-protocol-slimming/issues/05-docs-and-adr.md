# 05: 文档对齐：AGENTS.md 顺序、术语表、ADR

**What to build:** 文档与代码一致，并给新协议一条 ADR 依据：

- `AGENTS.md`：动作优先级里 scale down 与 scale up 的顺序改成与代码一致（scale down 在前）；协调
  annotation 的清单改成 `removed-from-etcd`、`restart`（成员与 Pod 共用）、`pod-template-hash`（Pod）；
  「成员在当前模板上从未应答」的描述改成读 `EtcdMember.status.readyTemplateHash`。
- `GLOSSARY.md`：**Member Pod state** 与 **Never-ready member** 改成新协议（一个 token；ready 记忆在 status）。
- 新增一条 ADR：问题（六个 annotation、两个摘要五个入口）、考虑过的选项（cluster controller 直接删 Pod
  与数据；合并两个摘要为一个；摘要缓存）、选定方案与后果（`removed-from-etcd` 仍是唯一授权删除数据的信号；
  升级后旧 annotation 键残留无害、不清理）。ADR 0009 的协调段指向它。

**Blocked by:** 01, 02, 03, 04

**Status:** resolved

- [ ] `AGENTS.md` 的动作顺序与代码一致，协调 annotation 清单是新的
- [ ] `GLOSSARY.md` 的 **Member Pod state** 与 **Never-ready member** 与代码一致
- [ ] 新 ADR 写明问题、选项、决定、后果；ADR 0009 的协调段指向它
- [ ] 活文档（`AGENTS.md`、`GLOSSARY.md` 正文）不再把 `restart-hash`、`restart-token`、`ready-template-hash` 描述为当前协议；历史 ADR 正文保留原文，但在仍读作「当前协议」的段落旁就地指向 ADR 0015
- [ ] `make fmt vet lint test`、`crapper .`、`dryer .` 通过
