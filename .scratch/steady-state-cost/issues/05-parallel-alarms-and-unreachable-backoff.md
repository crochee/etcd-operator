# 05: 告警探测并行，不可达的集群退避

**What to build:** 一次 pass 的告警探测不再被失联成员拖住：主连接照旧问一次告警，然后对每个有 client URL
的列出成员**并行**拨号、问告警，各自带 3 秒超时，结果去重；拨号失败的成员照旧跳过。一个有成员失联的
集群一次 pass 从二十多秒回到秒级。etcd 整体不可达（`MemberList` 失败）的集群按
5s → 10s → 20s → 40s → 80s → 120s 封顶退避，而不是每 5 秒重试一次；集群恢复应答时清零，集群消失
（`NotFound`）时遗忘。退避只是重排队提示，不是决策输入：Pod 事件仍然立即唤醒集群。部分成员失联但
`MemberList` 成功的集群不退避（扩容时等 learner 追上依赖 5 秒重排队）。

**Blocked by:** 01

**Status:** ready-for-agent

- [ ] harness（自定义 dialer）：三个成员的告警探测各等到三个同时在飞才返回——证明并行；串行实现下
      这个 barrier 到不了
- [ ] harness：某个成员的告警探测一直不应答时，pass 在该成员的超时后结束，告警列表来自其余成员
- [ ] harness（`RequeueAfter`）：dialer 一直失败的集群，连续 pass 的重排队依次是 5s、10s、20s、40s、
      80s、120s、120s；恢复可达一次后再次不可达时回到 5s
- [ ] harness：部分成员失联但 `MemberList` 成功的集群不退避（仍是 5s）
- [ ] 退避表在集群 `NotFound` 时遗忘该集群；`-race` 下并发安全
- [ ] 既有告警处置用例全部通过
- [ ] `make fmt vet lint manifests`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
