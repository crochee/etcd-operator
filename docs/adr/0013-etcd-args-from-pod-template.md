---
status: accepted
note: ready-template-hash 注解被 ADR 0015 替换为 EtcdMember.status.readyTemplateHash；其余决定不变
---

# etcd 启动参数来自 Pod 模板：operator 参数作底，用户 flag 覆盖，受保护的 flag 拒绝

替换 ADR 0008 中「etcd 容器的 command 与 args 由 operator 叠加覆盖」的部分：command 仍固定
为 `/usr/local/bin/etcd`，args 改为以 operator 的参数为底、与用户写在 Pod 模板 `etcd` 容器
`args` 里的参数合并。不新增任何 spec 字段，参数和 Pod 模板待在一起。

## Decision

- **参数只来自 `EtcdCluster.spec.podTemplate` 的 `etcd` 容器 `args`**（手工成员来自自己模板的
  `args`，合并规则相同）：不新增 `spec` 字段，也不修改 operator 自己的默认参数值。
- **合并规则**（渲染 Pod 与计算生效模板共用，幂等）：
  - 把参数列表按 flag 分组：以 `--` 开头的 token 开始一组，紧随其后、不以 `--` 开头的 token
    是它的值；`--flag=value` 自成一组；不带值的 boolean flag 自成一组。
  - operator 的参数保持自己的顺序与位置，作为底。
  - 与 operator **重名**的用户 flag 取代 operator 那一组，用户值生效（`--flag value` 与
    `--flag=value` 两种写法都识别；同一 flag 在用户参数里重复出现时取最后一个，与 etcd 用
    stdlib `flag` 解析命令行的语义一致）。
  - 用户独有的 flag 按用户顺序追加在 operator 参数之后。
  - 合并幂等：对已经合并过的参数列表再合并一次，输出不变（operator 自己的受保护 flag 能按
    组识别为已合并且值相同，不会因幂等检查被拒绝）。生效模板存进成员 `spec.podTemplate` 后
    再叠加不变形，settled reconcile 零写入。
- **参数变化走现有滚动**：args 进入生效模板，模板 hash 随之变化；成员逐个滚动（followers
  先、leader 后、quorum precheck、版本闸门都不变），对包括手工成员在内的所有成员生效。
- **operator 掌握的身份/协议/TLS flag 禁止覆盖**：显式的导出常量
  `api/v1alpha1.EtcdProtectedArgs` 列出 `--name`、`--data-dir`、`--listen-peer-urls`、
  `--listen-client-urls`、`--initial-advertise-peer-urls`、`--advertise-client-urls`、
  `--initial-cluster`、`--initial-cluster-token`、`--initial-cluster-state`、`--cert-file`、
  `--key-file`、`--trusted-ca-file`、`--peer-cert-file`、`--peer-key-file`、
  `--peer-trusted-ca-file`、`--client-cert-auth`、`--peer-client-cert-auth`。用户模板的 args
  命中清单（`--flag value`、`--flag=value` 或无值写法）时是**永久错误**：集群报
  `Ready=False`、reason `ProtectedFlag`，message 点名 flag；不改成员模板、不删 Pod、不动
  数据，也不静默丢弃用户参数。已经叠加过的生效模板携带的 operator 自身受保护 flag 不在此列
  （保证幂等）。清单之外的 flag（`--feature-gates`、`--experimental-*`、`--quota-backend-bytes`
  等）一律放行，不按 etcd 版本做白名单校验。
- **当前模板下从未 Ready 的成员不被重建或替换**：成员上的注解
  `etcd.crochee.io/ready-template-hash` 记录它最近一次应答 etcd 协议时、其 spec 模板叠加后的
  hash（该注解已被 ADR 0015 替换为 `EtcdMember.status.readyTemplateHash`）。若成员当前 spec 模板的
  hash 与该注解不符（或没有注解、或模板无法渲染），说明自上次模板变更以来它从未 Ready 过；这类
  成员不进 recreate 阶梯，超过就绪超时并达到 `MaxRecreates` 也不会被重建 Pod 或替换成员，数据
  claim 保持不动。超过就绪超时后集群报 `Ready=False`、reason `MemberNeverReady`，message 点名
  成员。集群模板改成可用值后，该成员取新模板并重启 Pod（手工成员取自己改后的模板），恢复 Ready
  并清零 `recreateCount`；数据丢失、CORRUPT、告警等其他替换路径不受影响。

## Considered Options

- **保持 operator 完全覆盖 args（否决）**：etcd 版本的 `--feature-gates`、`--experimental-*`
  和算子写死的默认值（`--quota-backend-bytes`、`--auto-compaction-*`）无法调整；用户只能改
  `command` 绕开，而那会破坏 operator 对协议必需项的保证。
- **新增 spec 字段承载参数（否决）**：同一个 `etcd` 容器已经在 `podTemplate` 里，多一处输入
  多一份认知与冲突；参数随模板滚动也更自然。
- **用户 args 完整替换 operator args（否决）**：用户必须知道全部协议必需 flag，漏一个就起不来
  或破坏 TLS；operator 必须保有身份、数据目录与 TLS 的底线。
- **直接禁止用户写任何 args（否决）**：无法按 etcd 版本开/关 feature 或调参，等于把上一个
  否决选项的痛点留下。
- **按 etcd 版本维护允许参数的白名单（否决）**：维护成本随每次 etcd 发版增长；未知 flag
  由下面的 never-ready 护栏兜底，不预设版本知识。
- **受保护 flag 被 operator 值静默覆盖（否决）**：用户以为参数生效却被丢弃；永久条件点名
  flag 让错误可见且不改变任何成员、Pod 或数据。
- **沿用 recreate 阶梯到 `MaxRecreates` 后替换成员（否决）**：一个拼错或版本不支持的 flag
  让 Pod 起不来，重建 Pod 修不了模板，替换成员会删掉它的数据；配置错误不能变成数据丢失。

## Consequences

- 用户可以在 `podTemplate` 的 `etcd` 容器 `args` 里追加 flag、覆盖 operator 非保护的默认值；
  重名以用户为准，改动随模板 hash 逐个成员滚动，且对已有成员（含手工成员）一致生效。
- 命中 `EtcdProtectedArgs` 是永久失败条件 `ProtectedFlag`（集群 phase `Failed`）；修正模板
  后自动恢复，期间成员与数据保持不变。
- 成员在当前模板下从未 Ready 时超过就绪超时后集群报 `MemberNeverReady`，该成员不被重建、
  不被替换、数据 claim 不动；代价是一个真正坏掉的成员会留在 etcd 配置中等待用户修正模板
  而不是被自动替换——这是为避免配置错误变成数据丢失的刻意取舍。修正模板后成员恢复 Ready。
- 持久状态只多成员上的 `etcd.crochee.io/ready-template-hash` 注解（该注解已被 ADR 0015 替换为
  `EtcdMember.status.readyTemplateHash`）；模板无法渲染时按从未 Ready 处理。
- 合并、拒绝清单、滚动顺序与 never-ready 护栏由 `internal/etcd` 的纯函数单测与 envtest 覆盖；
  kind e2e 用真实 etcd 证明额外 flag 能起来、未知 flag 不被替换且数据还在、改回可用值后恢复
  Ready。
