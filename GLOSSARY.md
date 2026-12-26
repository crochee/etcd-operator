# etcd-operator

`etcd-operator` 把 `EtcdCluster` 资源收敛成一组 etcd 成员：每个成员有独立的身份、PVC 和 Pod，扩容 learner 先行、缩容 quorum 预检、故障按 ordinal 替换、告警自动处置、可选的 S3 快照 bootstrap 恢复。它既能独立部署，也能作为库被 `kcm-operator` 内嵌进同一个进程。

## Language

**EtcdCluster**:
`etcd.crochee.io` API 中的一个自定义资源，代表一个独立的 etcd 集群：`spec.replicas`（0 或奇数：0、1、3、5、7）个成员，每个成员对应一个 `EtcdMember`、一个 Pod 和一个 PVC；`0` 表示集群缩容到 0（见 **Scale to zero**），不运行成员、保留最后一个成员的 data claim（见 **Retained data claim**）。
_Avoid_: etcd statefulset, etcd group, 数据库集群

**EtcdMember**:
`EtcdCluster` 的一个成员，一个 CRD；名字固定为 `<cluster>-<ordinal>`（ordinal 从 0 开始），拥有自己的 Pod（同名）和 PVC（`<member>-data`）。删除它即要求在同一 ordinal 上用新身份替换它；例外是缩容到 0 后恢复：原成员名在保留的 data claim 上重建（见 **Retained data claim**），该 claim 归 `EtcdCluster` 所有，成员清理跳过它。
_Avoid_: replica, etcd Pod, ordinal（单独使用）

**Member ordinal**:
`<cluster>-<ordinal>` 里的序号；同一 ordinal 的旧 `EtcdMember` 完全删除（finalizer 完成 `MemberRemove`、Pod 与 PVC 消失）后才创建同名新成员，使 DNS 名与 PVC 名稳定。缩容到 0 再扩容时旧成员已停止并删除，同名新 `EtcdMember` 在原保留 data claim 上起 Pod。
_Avoid_: slot, index

**Admin credential**:
`<cluster>-admin` Secret：`tls.crt`/`tls.key` 是 `etcd-admin`（root 角色）的客户端证书与私钥，`ca.crt` 是信任包；`status.adminSecret` 指向它，`status.endpoints` 是每个成员的 client URL 列表（`https://<member>.<cluster>.<ns>.svc:2379`，按成员名排序；成员 DNS 在以集群命名的那个 headless Service 下，该 Service 同时承载 peer 与 client 端口，并发布未 Ready 成员的地址以便成员互相发现）。消费方用它自建用户与角色（`kcm` 的 `EtcdClient` 控制器就是这么做的）。
_Avoid_: root password, admin key

**Pod template**:
`EtcdCluster.spec.podTemplate` 是用户输入的 Pod 模板（必须含名为 `etcd` 的容器）；operator 在其上叠加协议必需项（镜像 `<repository>:<version>`、command、证书卷与挂载、集群标签、`automountServiceAccountToken=false`），并把用户写在 `etcd` 容器 `args` 里的参数合并进 operator 的启动参数：operator 的参数保持顺序与位置作底，与 operator 重名的用户 flag 取代 operator 那一组（用户值生效，`--flag value` 与 `--flag=value` 都识别），用户独有的 flag 按用户顺序追加在后；合并在已叠加的模板上再叠加也不变（幂等），受保护 flag 见 **Protected etcd args**。成员送进 Pod 的「生效模板」= 用户模板 + overlay。`EtcdMember.spec.podTemplate` 是该成员的生效模板（operator 写，手工成员例外；`MemberPod` 按它加成员身份、claim 卷与 data 挂载、restore initContainer 构造 Pod）。roll 时成员 spec 保持旧模板直到该成员被滚动：先用乐观锁把集群生效模板 patch 进成员 spec，再删除 Pod 让新 Pod 从它启动；成员 spec 为空的旧对象由 backfill 补齐。Pod 的 `etcd.crochee.io/pod-template-hash` 注解是生效模板 JSON、证书 Secret 与信任包的哈希。
_Avoid_: Pod template ConfigMap, template in EtcdCluster status

**Member Pod state**:
一个成员 Pod 的期望状态：**Pod template** 的生效模板（用户模板叠加协议必需项与合并后的 etcd args），以及两个摘要——覆盖生效模板、成员证书 Secret 与信任包的 Pod hash，和只覆盖生效模板的 template hash。Pod 是否已过期看 Pod 上的 `etcd.crochee.io/pod-template-hash` 是否等于当前状态的 Pod hash，Pod 是否该重启看 **Restart token**，成员是否曾在当前模板上 Ready 看 `EtcdMember.status.readyTemplateHash`（见 **Never-ready member**）。证书未就绪与模板无效在 **Member Pod state** 中分类。
_Avoid_: pod spec, member checksum, hash cache

**Pod stamp**:
member controller 启动 Pod 时盖在 Pod 上的两样东西：成员当时的 **Restart token**，和该 Pod 所用 **Member Pod state** 的 Pod hash（`etcd.crochee.io/pod-template-hash`）。新 Pod 生来带着它们，不由调用方补盖。
_Avoid_: pod annotations（泛指时）, pod marker

**Stale Pod**:
不是其成员当前 **Member Pod state** 的 Pod：Pod 不存在、正在终止（有 deletionTimestamp），或 `etcd.crochee.io/pod-template-hash` 不等于当前 **Member Pod state** 的 Pod hash。只有 cluster pass 判定它过期，并经 **Restart token** 让 member controller 重建它。
_Avoid_: outdated Pod, drifted Pod

**Restart token**:
成员与其 Pod 上同一个 annotation `etcd.crochee.io/restart`：cluster controller 一次只给一个成员写（roll、证书轮换、never-ready 交接写该成员期望的 Pod hash；recreate 阶梯写 `recreate-<n>`，n 超过成员 token 与运行中 Pod 已携带的编号，token 不复用），member controller 启动 Pod 时盖上成员当时的 token，Pod 上的 token 与成员不同即删 Pod。`etcd.crochee.io/removed-from-etcd`（授权删除成员数据）与 Pod 上的 `etcd.crochee.io/pod-template-hash`（过期检测）不属于它。
_Avoid_: restart-hash, restart-token, recreate token

**Protected etcd args**:
`api/v1alpha1.EtcdProtectedArgs` 显式列出的 etcd flag：成员身份、数据目录、监听与广播地址、initial cluster 与 TLS 设置（`--name`、`--data-dir`、`--listen-peer-urls`、`--initial-cluster`、`--cert-file` 等 17 个）。用户 Pod 模板的 `etcd` 容器 `args` 命中清单（`--flag value`、`--flag=value` 或无值写法）时模板被永久拒绝：集群 `Ready=False`、reason `ProtectedFlag`、message 点名 flag；不改成员模板、不删 Pod、不动数据，不静默丢弃也不覆盖，没有逃生口（已叠加生效模板自带的 operator 受保护 flag 除外，保证幂等）。清单之外的 flag（`--feature-gates`、`--experimental-*`、`--quota-backend-bytes` 等）一律放行，不按 etcd 版本做白名单校验。
_Avoid_: reserved flags, locked flags

**Never-ready member**:
在其 spec 当前 Pod 模板下从未应答过 etcd 协议的成员：`EtcdMember.status.readyTemplateHash` 不等于其 spec 模板叠加后的 template hash（含字段为空），或模板无法渲染。这份记忆随成员每轮一次的 status 写落盘。这类成员不进 recreate 阶梯，超过就绪超时、达到 `MaxRecreates` 也不会被重建 Pod 或替换成员，数据 claim 保持不动；超时后集群报 `Ready=False`、reason `MemberNeverReady`，message 点名成员。集群模板改成可用值后它取新模板并重启 Pod（手工成员重启自己的模板），恢复 Ready 并使 `recreateCount` 清零；数据丢失、CORRUPT 告警等其他替换路径不受影响。
_Avoid_: stuck member, bad member

**Cluster label**:
`etcd.crochee.io/cluster=<集群名>`：声明一个对象属于哪个 `EtcdCluster`。`EtcdMember` 的归属只认它——cluster pass 按它列成员与 Pod（经 manager cache 上按它建的索引，见 ADR 0020）、watch 按它映射、`kubectl get etcdmembers -l` 按它查询。operator 创建的 `EtcdMember` 还带指向集群的 controller ownerRef，这是更强的归属声明：标签被删或改成别的集群时，member controller 把它改回去（见 ADR 0016），否则没有哪个 pass 再列出这个成员，它的 ordinal 也建不出新的。没有 controller ownerRef 的成员（**Manual member**）只凭标签归属，不带标签就不属于任何集群，operator 不读它。
_Avoid_: spec.cluster, ownerRef 归属, membership field

**Manual member**:
用户手工创建的 `EtcdMember`（无 controller ownerRef 指向集群，带 `etcd.crochee.io/cluster` 标签指向它）：照常加入、提升、修复并出现在 `status.endpoints`，但 `spec.podTemplate` 归用户（留空时初始化一次为集群期望模板，之后永不改写、不因集群模板变化而滚动，用户改它则按新 hash 重建 Pod），不计入 `spec.replicas`，也不被自动缩容删除。
_Avoid_: unmanaged member, foreign member（那是被别的 controller 拥有的、按 `ObjectConflict` 拒绝的对象）

**Version gate**:
把成员滚到集群期望模板前校验 etcd 版本（取自模板 etcd 容器镜像 tag，去前导 `v` 与 `-0` 后缀，否则回退 `spec.version`）：同 major.minor（patch 任意）或 minor 恰好 +1 才允许；降级或跨超过一个 minor 不兼容时不改成员 spec、不删 Pod、不扩容/不加 learner，报条件 `UpgradeBlocked=True`（reason `VersionIncompatible`，message 写明成员与两个版本）与 Warning 事件，`Ready` 保持诚实；兼容时 `UpgradeBlocked=False`（reason `VersionsCompatible`）。
_Avoid_: auto-upgrade, forced roll

**Client CA Secret**:
命名空间里带 `etcd.crochee.io/client-ca` 标签的 Secret，`ca.crt` 键是本模块额外信任的客户端 CA；不引入消费方 CRD，任何外部消费方（apiserver、SDK 服务）都可以这样声明自己的 CA。它是用户自有的对象，不带 cluster label，进不了按 label 收窄的 manager 缓存，直连 API server 列举；列举结果存在进程内的表里（`Options.ClientCAs`，`etcd.NewClientCAStore(ttl, now)`，`etcd.SetupWithManager` 总是以稳态周期为 TTL 建它），按命名空间各存一份（该命名空间的 Client CA Secret，按名字排序），每个稳态周期（见 **Settled requeue**）每个命名空间至多列举一次，`--namespace` 部署只列自己的命名空间（命名空间级的 Role 就够）。列表活一个稳态周期，而一个集群的 pass 每周期来一次：新增或删除一个 Client CA Secret 最晚两个稳态周期（默认 60 秒）后进信任包或从信任包消失——原来每轮 pass 列举一次时上限是一个稳态周期，换来的是每个命名空间每周期一次 LIST，而不是每轮 pass 一次。
_Avoid_: EtcdClient, consumer CR, trust secret

**Finalizer hold**:
当 `EtcdCluster` 上除本模块 finalizer 外还有别的 finalizer 时，本模块保持 etcd 集群继续服务、不拆成员；最后一个 finalizer 剩下才清理。需要集群存活的消费方（如 `kcm` 的 Cluster）以此持有集群。
_Avoid_: InUse condition, deletion guard

**Learner**:
etcd 中只复制不投票的成员；每集群至多一个。扩容与替换都先 `MemberAddAsLearner`，由 etcd 在 `MemberPromote` 时按自身 Raft 进度判定是否可提升（未追上返回 learner-not-ready）。
_Avoid_: learner voter, syncing member

**Voter**:
有投票权的成员；集群 quorum 是 voter 的多数。缩容前预检移除后仍有 quorum 的 voter 应答。
_Avoid_: voting member

**Quorum precheck**:
任何移除或重启 voter 前，用实时查询的 voter 数与应答数判断操作后是否仍有多数应答；不满足则拒绝并报 `QuorumWouldBreak`。缩容到 0 移除最后一个受管 voter 时不用多数应答算术，改为要求实时 etcd 有应答且幸存者是健康 voter（见 **Scale to zero**）。
_Avoid_: quorum check（泛称时）

**Scale-down victim**:
缩容选中的成员：ordinal 最高且移除后仍不破 quorum 的那个；若它是 leader，先 best-effort `MoveLeader` 到最低 ordinal 的健康 voter。目标为 0 的最后一步不走普通 victim：最后一个受管成员先保留其 data claim 再以停止代替 `MemberRemove`（见 **Scale to zero**）。
_Avoid_: victim（泛称时）

**Member removal**:
把成员从集群里移出的过程：先做 **Quorum precheck**，被移除者是 leader 时先 best-effort `MoveLeader`，再对 etcd 做 `MemberRemove`，然后给 `EtcdMember` 打已移出标记，最后以 foreground 删除它，由成员控制器删除 Pod 与 claim 并释放 finalizer；已移出标记先于删除写入，删除没有完成的成员留在原地，下一轮 pass 先把它删掉再继续；数据永远在成员离开 etcd 之后才删。缩容到 0 的最后成员、删除 `EtcdCluster` 与 **Accept-empty confirmation** 不走协议 `MemberRemove`，直接标记并停止（见 **Scale to zero**）；etcd 里没有被 `EtcdMember` 代表的成员（ghost）同样按此移除但无 CR 可删。
_Avoid_: member deletion, member stop（泛称时）, removal protocol（泛称时）

**Scale to zero**:
把 `spec.replicas` 设为 0 的缩容：`replicas: 0` 合法（0 或奇数 0/1/3/5/7），没有成员运行；最后一个 operator 管理的成员先把自己的 `data` claim 改挂给 `EtcdCluster` 并打保留标记，下一轮不经协议 `MemberRemove` 直接停止（etcd 拒绝移除最后一个 voter），成员控制器清理它的 Pod 与其余 claim、跳过保留 claim；集群报 `Ready=False`、reason `ScaledToZero`，`status.retainedDataClaim` 记下保留的 claim。再扩容时按原成员名在保留 claim 上起 Pod（WAL 原样恢复旧 cluster ID 与数据，不调 `MemberAddAsLearner`），其余 ordinal 走 learner 先行；手工成员不被删除、不触发保留，3→1 等普通缩容不保留。
_Avoid_: shutdown, stop cluster（泛称时）

**Retained data claim**:
缩容到 0 时最后那个 operator 管理成员的 `data` claim（`data-<member>`）：controller ownerRef 从 `EtcdMember` 改挂到 `EtcdCluster`，带 `etcd.crochee.io/retained-data=true`，名字记在 `status.retainedDataClaim`；成员清理跳过它，删除 `EtcdCluster` 时随 ownerRef 被 GC。从 0 扩容时按 claim 名得到原成员名并复用它起 Pod，成员成为健康 voter 后 ownerRef 改回该成员并清除标记；保留 claim 不存在/删除中，或恢复后实时 cluster ID 与 `status.clusterID` 不符，则集群报 `RetainedDataUnavailable` 并拒绝扩容，直到 **Accept-empty confirmation**。
_Avoid_: leftover PVC, orphan claim, saved volume

**Accept-empty confirmation**:
`EtcdCluster` 上的注解 `etcd.crochee.io/accept-empty-cluster=true`：在 **Retained data claim** 不可用导致扩容被拒后，用户显式确认接受空集群；算子清掉保留标记并删除该 claim，清空 `status.retainedDataClaim` 与 `status.clusterID`，再按 seed bootstrap 建新的空集群并重新锁存它的 cluster ID。
_Avoid_: auto empty cluster, force recreate

**Roll**:
版本、证书或 Pod 模板变化时逐个重建成员 Pod：先 follower（按 ordinal 升序）后 leader，leader 前先 `MoveLeader`，每次重建前做 quorum precheck，一次只动一个。
_Avoid_: upgrade rollout（单独使用）

**RecreateCount**:
成员 Pod 未 Ready 时被重建的次数，存在 `EtcdMember.status.recreateCount`，删除 Pod 前写入、成员 Ready 时清零；达到 3 次改为替换（`Phase: Replacing`）。当前模板下从未 Ready 的成员不进此阶梯（见 **Never-ready member**）。
_Avoid_: restart count, retry count

**Replacement**:
把成员从 etcd 移除、等旧 Pod 与 PVC 消失后，在同一 ordinal 上以新身份（新 member ID）作为 learner 加入。数据丢失（PVC 消失）、CORRUPT 告警或连续三次重建失败会触发；当前模板下从未 Ready 的成员不会触发替换（见 **Never-ready member**）。缩容到 0 后恢复原成员不是替换：数据还在保留 claim 的 WAL 里，cluster ID 不变（见 **Retained data claim**）。
_Avoid_: recreate（原地重建 Pod 时）, rejoin

**Data loss**:
成员 PVC 丢失或正在删除而 etcd 仍列出该成员；绝不让空数据目录以旧身份启动，直接替换。缩容到 0 的 **Retained data claim** 是显式例外：原 data claim 与 WAL 还在，按原成员名原样恢复；claim 不见了或被删除属于保留数据不可用（见 **Accept-empty confirmation**），不是数据丢失替换。
_Avoid_: missing PVC

**Bootstrap seed**:
集群里名字恰为 `<cluster>-0` 的那个成员：只有它以 `--initial-cluster-state=new` 独占形成单成员集群。名字以 `-0` 结尾的 **Manual member** 不是 seed，它和其余成员一样以 `existing` 作为 learner 加入。从 0 恢复不是 seed bootstrap：原成员名在保留的 WAL 上以 `existing` 起 Pod，不调 `MemberAddAsLearner`（见 **Retained data claim**）。
_Avoid_: initial member, seed（单独使用）

**Snapshot restore**:
新集群的 bootstrap 路径：种子成员 Pod 的 initContainer 从 S3 兼容存储下载指定对象、`etcdutl snapshot restore` 后以单成员新集群启动（得到新的 cluster ID）；运行中的集群扩容只走 learner 追赶，不能用恢复快照加入。
_Avoid_: snapshot seeding, learner snapshot

**EtcdSnapshot**:
`etcd.crochee.io` API 中的一个自定义资源，代表**一个成员的一份运行期快照**：`EtcdSnapshotReconciler` 为它建一个 Job，Job 跑 operator 镜像的 `snapshot-save` 子命令，从该成员自己的 client URL 流式读出快照并写到目标（`spec.destination` 恰好一个 `s3` 或 `pvc`，创建后不可变）；PVC 目标由 operator 新建 `<snapshot>-data`（带 cluster/member/snapshot 标签、不设 ownerRef，数据比 CR 活得久；不等 `Bound` 就建 Job），S3 目标流式 SigV4 PUT。同集群同一时刻只有一个快照在跑（其余 `Pending` + `AnotherSnapshotRunning`）。`status.location`（`s3://…` 或 `pvc://<claim>/snapshot.db`）记录留存位置；`EtcdSnapshotPhase` 为 `Pending`、`Running`、`Succeeded`、`Failed`（失败终态，不重试）。finalizer `etcd.crochee.io/snapshot-data` 在删除时生效：带 `etcd.crochee.io/prune=true` 时先删该快照的 Job 并等其 Pod 消失，再删数据（S3 对象或 claim），最后放行，否则只放行 finalizer、数据保留；`etcd.crochee.io/scheduled=true` 标记备份调度生成的快照，按成员保留最近 `retention` 个。
_Avoid_: backup CR（泛称时）, etcd backup job

**Backup schedule**:
`EtcdCluster.spec.backup`（`every`、`retention`、`destination`，三者全有或全无）：`EtcdClusterReconciler` 在未 `paused`、未删除时到期为每个成员建一个 `scheduled=true` 的 `EtcdSnapshot`（名字 `<cluster>-<member>-<tick unix 秒>`），并按成员保留最近 `retention` 个 `Succeeded` 快照：超出的 `Succeeded` 和已有更新 scheduled 快照的 `Failed` 快照先打 `etcd.crochee.io/prune=true` 再删除（每个成员最新那份 scheduled 快照即使 `Failed` 也保留到下一个 tick：下一次到期时间由它的创建时间推算）；`Pending`、`Running` 等未完成（含尚未观测）的快照不剪也不计入预算；手工 CR 不被剪。
_Avoid_: cron, snapshot policy

**ClusterID latch**:
`status.clusterID`：首次从 etcd 应答中取得后永久锁存；只有它为空时才会渲染 snapshot restore initContainer。**Accept-empty confirmation** 会清空它，让新的空集群重新锁存自己的 cluster ID；从 0 恢复时实时 cluster ID 必须与它一致，否则报 `RetainedDataUnavailable`。
_Avoid_: cluster id cache

**Alarm remediation**:
对 etcd 告警的自动处置：CORRUPT 抢占 NOSPACE，直接移除损坏成员并逐个成员 disarm；NOSPACE 依次 compact、逐成员 defragment（leader 最后、已完成不重做）、逐个成员 disarm；进度存在 `status.maintenance`。
_Avoid_: alarm fix, defrag job

**PDB**:
每个 `EtcdCluster` 一个 PodDisruptionBudget，只选择 `etcd.crochee.io/role=voter` 的 Pod，`minAvailable = quorum(max(live voters, spec.replicas))`。
_Avoid_: disruption budget（泛称时）

**Paused**:
`spec.paused=true` 时抑制所有变更动作，但继续刷新状态观测。
_Avoid_: suspended, frozen

**Live refresh**:
每轮 reconcile 开头无条件实时查询 etcd（成员、状态、告警、认证开关、cluster ID）：集群自己的客户端只做 `MemberList`（`AuthStatus` 也在它上面问）；然后对每个有 client URL 的列出成员，各用一条只拨到该成员的连接并行先问 `Status` 再问告警（一轮 pass 合计 2 + 2m 次 RPC），各带 3 秒超时，连接用完归还 **Protocol client pool**，所以稳态 pass 不握手。拨不上或不应答的成员不算 Ready、也不贡献告警，告警去重——一个成员失联只让这轮 pass 多等 3 秒。`MemberList` 没回来（失 quorum）时，同样逐个探测 status 已知的成员，readiness 照常移动，告警不收集（没有 quorum 无从处置）。状态里的观测字段只供展示，绝不作为决策输入——唯一的例外是成员自己的 `EtcdMember.status.readyTemplateHash`：它是 operator 对该成员最近一次应答 etcd 协议时所用模板的记忆，不是观测字段。etcd 整体不可达时的节奏见 **Unreachable backoff**。
_Avoid_: status cache, snapshot（指状态时）

**Protocol order**:
一轮 live pass 在 **Live refresh** 之后依次执行的固定步骤序列（成形门 forming gate、认证 authentication、处置告警 alarm remediation、移除 ghost ghost removal、提升 learner learner promotion、加入 learner learner addition、修复成员 member repair、就绪门 readiness gate、恢复保留数据 retained-data restore、缩容 scale-down、扩容 scale-up、roll）：第一个给出 **Stage** 的 **Step** 结束本轮，其后的不再执行；全部放行则本轮以 Ready 收尾。
_Avoid_: ladder（与 recreate 阶梯撞名）, reconcile chain, priority list

**Step**:
**Protocol order** 里的一步：放行（无事可做，交给下一步），或给出结束本轮的 **Stage**；一步只做一个动作，做之前先重读各视图。
_Avoid_: rung, phase（与 Member Phase、集群 phase 撞名）

**Stage**:
一轮 pass 的结局：它写进集群 status 的 phase、reason 与 message，以及重排队方式（继续等、退避或稳态周期）；error 不与它并存。
_Avoid_: outcome, result, decision

**Settled requeue**:
一个已收敛的 `EtcdCluster`（Ready、没有待办变更）两轮 pass 之间的等待时间，也叫稳态周期：`Options.SettledRequeue`，独立部署的 flag 是 `--settled-requeue`，零值取 30 秒，不小于 1 秒。默认保持 30 秒，因为这轮 pass 同时是 NOSPACE / CORRUPT 告警的探测节奏——etcd 没有告警推送，告警只在 pass 里问出来——也是证书续期被看到的最长期限（Client CA Secret 的变化最晚两个稳态周期被看到，见 **Client CA Secret**）；调大它省的是 etcd RPC，付的是告警处置延迟。Ready、缩容到 0、别的 finalizer 持有的删除中集群、成员模板无效这几处的重排队都跟着它走，且按对象名落在周期内的一个槽位：`slot = FNV-1a 64(namespace/name) mod period`，`wait = (slot − now mod period) mod period`（为 0 取整个周期），所以一起创建或重启后的 fleet 在一个周期内自然摊开、同一对象总是同一槽位，告警延迟上界仍是一个周期；等 etcd 或等变更的 5 秒重排队不是它。自建 CA 的稳态 pass 不请求 API server、不写任何对象，带 `spec.ca.issuerRef` 的集群每轮为用户的 Issuer 与它的 CA Secret 付 3 个 GET（`make scale` 实测，全部自建 CA：300 集群 × 3 成员平均 2.53 毫秒、RSS 169 MiB，1000 集群平均 2.56 毫秒、RSS 396 MiB、约 0.16 核，假协议），每个周期只付 2 + 2m 次 etcd RPC（m 个成员，全部走 **Protocol client pool** 保持的连接），不握手。
_Avoid_: poll interval, reconcile interval, idle period（泛称时）

**Forming wait**:
etcd 从未应答过的 `EtcdCluster`（`status.members` 为空，种子 Pod 还在启动）的一轮 pass 等待实时 `MemberList` 的时间：`Options.FormingProtocolTimeout`，独立部署的 flag 是 `--forming-protocol-timeout`，零值取 2 秒；其余 pass 的 `MemberList` 等满 10 秒（`protocolTimeout`）。种子还没起来时这段等待花在一个还不存在的成员上，占着 cluster controller 的一个 worker，所以它短；等超时的 pass 照常按 **Unreachable backoff** 重排队，Pod 变 Running 的事件立即唤醒下一轮。ADR 0021 实测（PKI wake-up 之前）它把成形期 pass 的最长时长从 11.3 秒压到 2.4 秒；300 个集群同时创建时早 1 秒（4 个 worker）到 7 秒（16 个 worker）全部 Ready，Pod 起得慢（30 秒）时早 16 秒。
_Avoid_: seed timeout, bootstrap wait, unreachable wait（成形不是不可达：etcd 是还没起来，不是停止应答）

**PKI wake-up**:
operator 自己的 PKI 对象上的事件唤醒等证书的 pass：cluster controller 只被集群自己的对象唤醒（带 cluster label、不带 member label 的 Secret 与 Certificate），member controller 被带 member label 的唤醒；只有 pass 会读的变更才算（Secret 的 `data`、Certificate 的 spec／metadata／cert-manager 报告的状态），其余更新不唤醒。映射按 label 做（`clusterOfLabel`、`memberOfLabel`），不按 ownerRef：cert-manager 签出的 Secret 默认没有 owner reference。没有它，等证书的 pass 靠 5 秒的 `memberRequeue` 回来。
_Avoid_: secret watch, cert watch, informer trigger

**Unreachable backoff**:
etcd 整体不可达（这轮 pass 的实时 `MemberList` 没有回来）的 `EtcdCluster` 的重排队节奏：第 n 轮连续不可达的 pass 以 5 秒 × 2^(n-1) 重排队——5、10、20、40、80、120 秒——封顶 2 分钟；之后哪一轮 pass 可达就清零，集群不存在（`NotFound`）时遗忘。它落在因不可达而等待的 pass 上：报 EtcdUnavailable 的、集群还在形成的（等快照恢复也是）、暂停集群只刷新状态却刷新不到的，一样计数、一样退避；做了事的 pass（补齐了成员模板、拒绝了一次移除）保持自己的 5 秒，用户才能修的失败（`MemberNeverReady`、快照恢复失败）保持自己的重试间隔。它只是重排队提示，不是决策输入：Pod 事件照旧立即唤醒集群，pass 里的判断不看它。只有 `MemberList` 失败才算不可达：部分成员失联但 `MemberList` 成功的集群不退避，仍是 5 秒重排队（扩容时等 learner 追上依赖它）。表在 reconciler 的内存里，不落盘。
_Avoid_: error backoff, retry penalty, failure counter

**Membership**:
一个 `EtcdCluster` 的成员在三个视角下的一致视图：该集群的 `EtcdMember`、etcd 实时列出的成员、`status.members` 记录的观测；还包括哪些成员这一轮可以动作（未终止、不被外部 controller 拥有）与哪些是 **Manual member**。etcd 未应答时成员是否被列出是「未知」，区别于「etcd 未列出」。
_Avoid_: member list, replica set, member view（泛称时）

**Member Phase**:
`EtcdMember.status.phase`：`Pending`、`Provisioning`、`Ready`、`Recreating`、`Replacing`、`Terminating`，在动作之前写入。
_Avoid_: state（与 `status.state` 的 learner/voter 混淆时）

**Operator embed**:
`kcm-operator` 通过 `github.com/crochee/etcd-operator/controller` 把 etcd 控制器注册进自己的 manager，默认单进程运行；`--etcd-operator=external` 时不注册，由独立的 `etcd-operator` 接管。
_Avoid_: sidecar, in-process mode

**Pass start rate**:
一个 controller 每秒最多开始的 pass 数（`--max-reconciles-per-second`，0 = 不限）：worker 从队列取出队首的项后等自己的轮次再开始，一个间隔一个。出队侧限流，令牌只花在真正开始的 pass 上；它给一簇事件对 API server 的并发写入一个上界，不是吞吐手段——实测它不让 16 个 worker 以上变得有用（ADR 0023）。
_Avoid_: rate limiter（controller-runtime 的 RateLimiter 只管出错的 pass）, QPS limit, throttle

**Protocol client pool**:
包在 operator 自带 etcd dialer 外面的有界连接池（`ClientPool`）：键是排序后的 endpoints 加身份（CA、证书、私钥）的 SHA-256，值是内层 dialer 开出的客户端。`Dial` 返回的 `Protocol` 是一次租用，`Close()` 只归还、不关连接，下一轮 pass 同一个键直接复用——稳态 pass 的每个 RPC 都走在池里保持的连接上，不握手：主客户端承载 `MemberList` 与 `AuthStatus`，每个成员另有一条单端点客户端承载它的 `Status` 与 `AlarmList`（clientv3 自带的 `Status` 每次调用新开一条连接、用完即关，operator 改在拨到该成员的那条连接上问）。一次调用撞到自己 deadline 的租用不归还：下一轮 pass 重新拨号，对端消失后留下的连接不会被复用到空闲回收，长连接曾因此有 15 分钟的黑洞。证书续期或 CA 轮换后身份变了就是另一个键，旧条目空闲后回收。空闲超过 max(90 秒, 2 × 稳态周期) 的客户端由随 manager 启停的清扫循环关闭（默认稳态周期下是 90 秒，没有单独的旋钮），manager 停止时全部关闭；池里最多 `MaxEtcdClients` 个客户端（在用的加空闲的；独立部署的 flag 是 `--max-etcd-clients`，零值取 4096），满了按 LRU 关闭最久未归还的、它下一轮 pass 重新拨号（握手回来）；每条真实连接有内存成本，所以上限与内存上限一起定。同一个键的并发获取只拨一次。只在调用方没有注入 `Dial` 时建立；多活分片下每个副本的池只装它那一片的集群，不分片时只在 leader 副本上运行、备机副本不持有 etcd 连接。指标无对象标签：命中、未命中、淘汰三个计数与当前条目数（`etcd_operator_client_pool_*`）。一个三成员集群占 4 个条目（主客户端 1 个，每个成员的探测 1 个），五成员集群占 6 个，所以 4096 的默认上限合 1024 个三成员集群。实测（假 etcd 在另一个进程里）：单 endpoint 的客户端常驻约 100 KiB RSS（1 条连接、5 个 goroutine），三成员集群的主客户端约 281 KiB（clientv3 的 round robin 给每个 endpoint 一条连接，9 个 goroutine），1000 集群的约 4000 个客户端合计约 567 MiB，不包含在 `make scale` 的 RSS 里。淘汰计数持续上涨说明到了上限：加副本，或连同内存上限一起调大 `--max-etcd-clients`。
_Avoid_: connection pool（泛指时）, keep-alive, session cache

**Trusted CA bundle**:
`<cluster>-trusted-ca` ConfigMap：`ca.crt` 是成员校验客户端与 peer 的信任包（自建 CA 加所有 Client CA Secret 的证书），`own.crt` 是本集群自己的 CA 部分；`kcm` 读取这两个键。
_Avoid_: CA configmap（泛称时）

**CA rotation**:
自建 CA 的 `EtcdCluster` 换根的三阶段：`Overlap`（新 CA 由旧 CA 签发、信任点持旧+新、叶子重签）、`Waiting`（等每个成员运行新证书与旧+新信任包）、`Complete`（只留新 CA、退役旧根）。由 `spec.ca.rotateBefore` 到期或注解 `etcd.crochee.io/rotate-ca` 触发，状态在 `status.ca.rotation`，条件 `CARotated`。
_Avoid_: CA renewal, root rotation

**Confirmed miss**:
label 作用域缓存未命中时向 API server 的一次直读确认，只在「Certificate 已签发而它签出的 Secret 不在缓存里」时发生：区分「Secret 还没写出来」（仍 `CertificatesPending`）与「Secret 在但不带本集群 label、不是本集群的」（报 `ObjectConflict`）。缓存未命中本身从不 fallback——缓存里没有，只说明它不是 operator 的对象。
_Avoid_: cache fallback, read-through

**Shard**:
多活分片里一个副本负责的那部分对象：分片键经一致性哈希环（带负载上界）落到某个副本，环的成员是各副本的 Lease 心跳。standalone 默认多活（leader election 关掉）；宿主内嵌时可选，不分片时由宿主的 leader election 决定谁活跃。
_Avoid_: partition（环的分区，不是分片）

**Shard key**:
决定对象落哪个分片的字符串（`sharding.Key`）：`EtcdCluster` 和 `EtcdSnapshot` 永远用 `namespace/<自己的名>`，Job 用 `namespace/<它的 controller owner 名>`（即它的 snapshot），其余对象带 `etcd.crochee.io/cluster` label 的用 `namespace/<label 的值>`（集群的一切同片），否则有 controller owner 的用 `namespace/<owner 名>`，否则 `namespace/<名>`。归属在每个 pass 入口再查一次，因为 `RequeueAfter` 不过事件过滤。
_Avoid_: hash key, partition key

**Shard takeover**:
环成员变化后，副本从缓存列出自己名下的 `EtcdCluster` / `EtcdMember` / `EtcdSnapshot` 并入队；启动时也做一次。没有它，移走的集群在新主上没有任何 pass——etcd 侧的变化不产生 K8s 事件。
_Avoid_: rebalance, resync

**Handoff window**:
换片时两个副本可能同时调谐一个集群的短暂窗口：启动到第一次成员同步之间、环变化到两边各自更新之间、旧主 in-flight 的 pass。不做栅栏，靠 pass 的 level-triggered、live-state 预检和 quorum 预检收敛，测试断言收敛后的不变量。
_Avoid_: split brain（分片不是脑裂）
