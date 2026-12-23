# 07: 部署与文档：资源、备机预热、README、AGENTS.md、术语表、ADR

**What to build:** 默认部署在目标规模（1000 集群 × 3 成员）内不被 CPU / 内存限死，文档与代码一致。

- Deployment：显式传 `-max-concurrent-reconciles`；CPU / 内存的 request 与 limit、`GOMEMLIMIT` 按票据
  06 在 1000 集群那次运行的实测 RSS 与 CPU 设定并留余量，注释写明依据；`-warm-standby`（新 flag，
  默认关）让备机副本预热缓存（controller-runtime 的 `EnableWarmup`，manager 级）。
- README：规模段落改成新的成本模型（稳态 pass 零 API 请求、etcd RPC 不变、握手为零）、开关
  （并发度、稳态周期、reconcile 超时、连接池上限与空闲、`--namespace`）、容量与分片指引（一个进程
  的目标规模；超出后按 namespace 拆分）、嵌入方要合并 `controller.CacheOptions()` 才享受缓存读。
- `AGENTS.md`：架构描述（PKI 读走缓存、快照按 selectable field 列举、连接池、告警并行与退避、reconcile
  超时）、Important Files、Verification 清单对齐。
- `GLOSSARY.md`：新增 **Settled requeue**、**Protocol client pool**、**Unreachable backoff**；修订
  **Client CA Secret** 的时效描述与 **Live refresh**（告警探测并行）。
- ADR 三条：PKI 读走缓存（含 Client CA 缓存与稳态周期可配）、快照按 selectable field 列举（票据 02
  已写则在此核对）、etcd 连接池与慢 pass 设界。
- `.scratch/steady-state-cost/issues/` 各票据的 `Status` 改为 `resolved`，spec 的 `Status` 改为
  `resolved`。

**Blocked by:** 01, 02, 03, 04, 05, 06

**Status:** ready-for-agent

- [ ] Deployment 的参数与资源如上；`make deploy` 的 kustomize 输出含新参数
- [ ] `-warm-standby` 默认关；开启时 manager 级 `EnableWarmup` 生效
- [ ] README / `AGENTS.md` / `GLOSSARY.md` 与代码一致，用术语表的词
- [ ] 三条 ADR 写明问题、选项、决定、后果；ADR 0007 的 note 指向新 ADR
- [ ] `.scratch` 的 spec 与票据状态为 `resolved`
- [ ] `make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
