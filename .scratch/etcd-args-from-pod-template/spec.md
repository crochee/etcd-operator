# etcd 启动参数由 Pod 模板提供

Status: ready-for-agent

## Problem Statement

etcd 的命令行现在完全由算子覆盖：叠加模板时直接用算子自己的参数列表替换 `etcd` 容器的 args，
用户模板里写的 args 被丢弃。后果：

- 某些 etcd 版本需要开/关的 feature（`--feature-gates`、`--experimental-*`）无法启用或关闭；
- 算子写死的默认值（`--quota-backend-bytes`、`--auto-compaction-*` 等）无法调整；
- 用户只能靠改 `command` 之类的手段绕开，而那会破坏算子对协议必需项的保证。

用户要的是：默认参数仍是算子那套原版，自己可以在 Pod 模板里**追加**参数，重名 flag 以用户输入为准。

## Solution

- 不新增任何 spec 字段：参数写在 `EtcdCluster.spec.podTemplate` 的 `etcd` 容器 `args` 里，
  渲染 Pod 时自动合并——算子参数在前作底，用户参数在后，重名 flag 以用户为准。
- 算子必须掌握的身份/协议/TLS 参数禁止覆盖：模板里出现就拒绝，报条件，不静默丢弃。
- 参数是模板的一部分，改动按现有的逐个滚动生效（followers 先、leader 后、版本闸门不变）。
- 护栏：一个拼错的 flag 会让 etcd 进程直接退出，Pod 起不来；现有 recreate 阶梯在
  `MaxRecreates` 之后会**替换成员、删掉它的数据**。因此自上次模板变更以来从未 Ready 过的成员
  不进 recreate 阶梯、不被替换，只报条件。

## User Stories

1. 作为运维，我想在 Pod 模板的 `etcd` 容器 args 里写 `--feature-gates=…`，以便按 etcd 版本开启或关闭某个 feature。
2. 作为运维，我想写 `--experimental-*` 参数，以便用上某个版本里的实验特性。
3. 作为运维，我想覆盖算子写死的 `--quota-backend-bytes`、`--auto-compaction-*`，以便按我的负载调参。
4. 作为运维，我不想新增一个 spec 字段来放参数，以便参数和 Pod 模板待在一起、少一处认知。
5. 作为运维，我写了和算子重名的 flag 时要以我的为准，以便我改默认值不必先知道算子写了什么。
6. 作为运维，我写的参数要出现在每个成员 Pod 上，包括我手工创建的成员，以便全集群行为一致。
7. 作为运维，我改了参数后希望成员一个一个滚动，而不是同时重启，以便 quorum 不受影响。
8. 作为运维，我写了 `--name`、`--data-dir`、`--initial-cluster` 这类参数时要被明确拒绝，以便我不会把集群写坏而不知道原因。
9. 作为运维，我拼错一个 flag 导致 Pod 起不来时，算子不要把这个成员替换掉、删掉它的数据，以便一个配置错误不会变成数据丢失。
10. 作为运维，Pod 起不来时我要在集群状态上看到原因，以便我知道是参数问题而不是 etcd 挂了。
11. 作为平台开发者，我想让合并是幂等的，以便成员 spec 里存着的已叠加模板被再叠加一次也不会变形。
12. 作为平台开发者，我想让禁止清单是一份显式的常量，以便评审时能一眼看出算子放开了什么、收住了什么。

## Implementation Decisions

**参数来源与合并**

- 参数只来自 `EtcdCluster.spec.podTemplate` 的 `etcd` 容器 `args`；不新增 spec 字段。
- 合并规则（渲染 Pod 与计算生效模板共用，幂等）：
  - 把参数列表按 flag 分组：以 `--` 开头的 token 开始一组，其后不以 `--` 开头的 token 是它的值
    （`--flag=value` 形式自成一组）。
  - 算子的参数保持算子的顺序与位置；用户与算子**重名**的 flag 取代算子那一组（用户值生效）；
    用户独有的 flag 按用户顺序追加在算子参数之后。
  - 幂等：对已经合并过的列表再合并一次，输出不变（算子 flag 按名字识别，不会重复追加）。
- 叠加对所有成员生效，包括手工创建的成员（叠加本来就是集群级的）。
- 参数进生效模板 → 模板 hash 变化 → 走现有 roll（一次一个、followers 先、版本闸门不变）。

**禁止覆盖的 flag**

- 拒绝清单：`--name`、`--data-dir`、`--listen-peer-urls`、`--listen-client-urls`、
  `--initial-advertise-peer-urls`、`--advertise-client-urls`、`--initial-cluster`、
  `--initial-cluster-token`、`--initial-cluster-state`、`--cert-file`、`--key-file`、
  `--trusted-ca-file`、`--peer-cert-file`、`--peer-key-file`、`--peer-trusted-ca-file`、
  `--client-cert-auth`、`--peer-client-cert-auth`。
- 模板 args 命中清单 → 算子判为 permanent error，在集群上报条件（稳定 reason，message 点名 flag），
  不改成员、不删 Pod、不静默丢弃用户的参数。
- `--feature-gates`、`--experimental-*` 以及清单之外的任何 flag 一律放行，不做按版本的白名单校验。

**护栏：从未 Ready 的成员不被替换**

- recreate 阶梯与「达到 `MaxRecreates` 即替换」只适用于**自上次模板变更以来至少 Ready 过一次**的成员。
- 判定需要一点持久状态：成员最近一次 Ready 时所对应的模板 hash（成员上的注解即可）。
  当前 hash 下从未 Ready 过 → 只报条件（稳定 reason，message 说明 Pod 从未在该模板下就绪），
  不重建 Pod、不替换、不删数据；模板改回可用值后照常恢复。
- 数据丢失、告警等其他替换路径不受影响。

## Testing Decisions

- **纯函数单测**（`objects_test.go` 同款）：合并函数——追加、重名覆盖（`--flag value` 与
  `--flag=value` 两种写法）、无值 flag、幂等性、禁止清单命中。
- **envtest + 脚本化协议**（`internal/etcd` 现有 harness）：
  - 模板 args 出现在成员 Pod 的 args 里，顺序为「算子参数在前、用户参数在后」，重名以用户为准；
  - 改参数触发逐个滚动（一次只动一个，leader 最后）；
  - 命中禁止清单 → 集群报条件，成员与 Pod 不变；
  - 某成员在当前模板下从未 Ready → 超过就绪超时与 `MaxRecreates` 也不重建、不替换，数据 claim 仍在。
- **kind e2e**（`test/e2e`）：真实 etcd 带一个额外 flag 起来并正常工作；一个未知 flag 让 Pod 起不来时，
  成员与数据都还在、集群报条件。
- 测试只断言外部行为（Pod args、状态、滚动顺序、claim 是否还在），不断言实现细节。

## Out of Scope

- 按 etcd 版本校验 flag 是否存在（维护成本随每次发版增长；由护栏兜底）。
- 新增 spec 字段承载参数。
- 每个成员不同的参数（手工成员可以用自己的模板 args，合并规则相同）。
- 覆盖禁止清单里的 flag（永久拒绝，不提供逃生口）。
- 修改算子自身的默认参数值。

## Further Notes

- etcd 用 stdlib `flag.FlagSet` 解析命令行，重复 flag 取后者——「用户参数追加在后」天然就是覆盖语义；
  合并时按 flag 名归并只是为了幂等与可读的顺序，不是 etcd 的要求。
- 这条改动了 ADR 0008 描述的「算子覆盖 etcd 容器 command/args」的语义，需要一条 ADR；
  `GLOSSARY.md` 的 **Pod template** 词条需补一句 args 的合并规则。
