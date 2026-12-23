# 03: etcd 连接池

**What to build:** operator 自带 dialer 开出的 etcd 协议连接在 pass 之间复用：同一集群、同一身份的
下一次 dial 直接拿到上一次归还的连接，稳态不再每次 pass 做 4 次 TLS 握手。连接池是一个 `DialFunc`：
键 = 排序后的 endpoints + 身份（CA、证书、私钥）的 SHA-256；`Dial` 返回的 `Protocol` 的 `Close()` 只
归还，不关连接；空闲超过 90 秒的条目由随 manager 启停的清扫循环关闭，manager 停止时全部关闭；条目数
超过 4096 时在获取路径上按 LRU 淘汰并关闭最旧的；同一键的并发获取只拨一次。只有 operator 自带的
dialer 被包进连接池：`controller.SetupWithManager` 在调用方没有提供 `Dial` 时建池、注册为 manager 的
Runnable、用池的 `Dial`；测试注入的 dialer 行为不变。指标：命中、未命中、淘汰三个计数与当前条目数
一个 gauge，注册在 controller-runtime 的 registry，无对象标签。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 单测（`-race`，内层 dialer 计数）：同键连续两次 dial、各 `Close` 一次，只拨一次、不关
- [ ] 单测：身份变化（证书续期）是另一个键，重新拨号；旧条目空闲后被回收
- [ ] 单测：空闲回收——清扫循环运行时，超过 TTL 未归还使用的条目被关闭并移除；`Start` 的 context
      取消时全部关闭
- [ ] 单测：超过上限时最旧的条目被淘汰并关闭；同键并发获取只拨一次
- [ ] 单测：池化连接上的协议调用透传给内层连接
- [ ] `controller.SetupWithManager` 在没有 `Dial` 时建池并注册为 Runnable；提供了 `Dial` 时不建池
- [ ] 指标可从 registry 读到（命中、未命中、淘汰、条目数）
- [ ] 导出符号有以符号名开头的 doc comment；`make fmt vet lint manifests`、`go mod tidy -diff`、
      `crapper .`、`dryer .` 通过
