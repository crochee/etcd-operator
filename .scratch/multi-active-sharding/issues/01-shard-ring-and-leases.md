# 01: 分片环、键函数与租约成员发现

**What to build:** 一个独立的分片包，别的什么都不碰：配置（Pod 名、租约 namespace、租约前缀、心跳间隔、租约有效期、环参数）；按分片键决定归属的一致性哈希环（带负载上界，哈希跨进程确定）；本副本的 Lease 心跳，和对带标签 Lease 的 watch，成员变化时重算环；对外给出三件事——这个键归不归我、成员是否已同步、成员变了没有。两个只跑分片的 manager 在 envtest 里通过 Lease 互相发现，并对每个键的归属达成一致。

**Blocked by:** None (can start immediately)

**Status:** ready-for-agent

- [ ] 同一个键在同样的成员集合下，在两个副本上都归同一个副本（单测）
- [ ] 加一个成员后没有键无主、新副本拿到一份、搬走的键少于按成员数取模；它搬走的远多于新副本那一份（实测 1000 个键里 6%–65%，看环里的名字和大小，记在 ADR 0025）。删一个成员后它的键全部有主、别的键不动（单测）
- [ ] 键函数对四类对象给出预期的键：带 cluster label 的、有 controller owner 的、snapshot、snapshot 的 Job（单测）
- [ ] 租约过期判定带容差，过期的成员不在环里（单测）
- [ ] envtest 里两个 manager 各自建自己的 Lease，互相看到对方，环成员数为 2，归属一致
- [ ] 一个 manager 停止时删掉自己的 Lease，另一个的环成员数回到 1
- [ ] 先写会失败的测试再改实现；`make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 全绿
