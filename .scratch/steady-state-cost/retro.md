# 复盘：稳态成本与吞吐

## 做对的

- 先数成本再动手：评估阶段的计数给出了方向（直连请求线性增长、两个 controller 单 worker、快照全量深拷贝），
  用户据此定了范围。
- 每张票据在自己的 worktree 里先写失败测试；合并时的冲突只在文档，代码只有一次常量块的相邻改动。
- 规模测试（票据 06）在实现中途就落地，立刻暴露了读代码看不出来的超线性成本（label 扫描），并把它变成了
  一张有数据的追加票（ADR 0020）。
- 三轴评审各抓到一件实现者没看见的事：长连接在节点静默死亡后的黑洞、全集群 LIST 撞上命名空间级 RBAC、
  新规矩没有守卫测试。

## 读代码数错的

- 评估时数出「每次 pass 19 个直连请求」，实测是 33：漏算了 Issuer、签发链上的重复读和旧 ConfigMap。
- 规格写「握手归零」，实测 clientv3 的 `Status` 每次调用新开连接，稳态仍是 m 次握手。两次都靠计数器纠正，
  不是靠更仔细地读。

## 候选的流程改动（按严重程度）

1. **manager 型测试的启动方式**（导航 + 自动检查）。三个 agent 各自发现「controller 名字是进程全局的」和
   「manager 在 source 还没同步时被停掉会随机失败」，票据 06 才把 `startManagerWithCache` 补成确定性的。
   已写进 `AGENTS.md`「Working in this repo」：manager 型测试一律经 `startManagerWithCache` 与
   `etcd.SetupWithManager`。可再加一条机械检查（测试文件里不允许直接 `ctrl.NewManager`，除 suite 与该
   helper 本身），本次没做。
2. **成本数字只能来自计数器**（评审规则）。已写进 `AGENTS.md` 同一条。
3. **`crapper .` 需要 `KUBEBUILDER_ASSETS`**（自动检查静默失效）。不导出时 `internal/etcd` 的覆盖率跑不起来，
   分数记成 0%，退出码仍是 0。建议加 `make crapper` / `make dryer` 两个 target 把变量带上；本次没改 Makefile。
4. **并行票据不要各自改共享文档**（工具经济）。README 与 `AGENTS.md` 在四次合并里各冲突一次，全是数字和
   「当前行为」的句子。下次把引用数字的文档留给最后一张票，并行票只交事实。
5. **评审发现的黑洞类问题靠推理不靠测试**（信息获取）。「节点静默死亡后 gRPC 子通道仍是 READY」是从 clientv3
   与 gRPC 默认值推出来的，没有对着真 etcd 测过。能补的是一条假的 TLS etcd 用例：接受连接后不再应答。

## 留给以后的

- 一个成员不应答的集群每轮占住 worker 约 3 秒（`Status` 超时）再加 3 秒（告警超时），4 个 worker 约 7 个
  这样的集群就占满；节点故障可能同时影响几十个集群。只有 `MemberList` 失败才退避，这是有意的（扩容时等
  learner 追上依赖 5 秒重排队）。要改得先分清「探测超时」和「成员在 defragment」。
- `spec.ca.issuerRef` 的集群稳态每 pass 仍有 3 个直连读（用户的 Issuer 读两次、它的 CA Secret 一次）。
  要归零得把用户自有的 PKI 对象也纳入某种带 TTL 的缓存，与「用户自有的对象走直连」的规则相反，需要单独决定。
- 快照侧还有两处按 label 的扫描没建索引：删除成员时按 member label 列 claim（删除路径，很少走），快照
  控制器按 job-name 列 Job 的 Pod（每个快照 pass 两次）。备份很密的大 fleet 下值得量一下。
