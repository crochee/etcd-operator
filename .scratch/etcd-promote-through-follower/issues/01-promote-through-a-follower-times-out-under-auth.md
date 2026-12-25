# 01: 经 follower 转发的 MemberPromote 在认证开启后超时

**What to build:** 扩容不能卡在提升上。今天在 kind 上，e2e 生命周期用例四次里有三次把第四个成员提升为 voter 卡了至少八分钟：operator 的 `MemberPromote` 每次重试都返回 `etcdserver: request timed out`，而 etcd 本身健康、三个 voter 都 Ready；leader 日志是 `failed to promote a member … auth: user name is empty`。用 `etcdctl` 带 admin 证书复现：发给 leader 端点的 promote 立刻成功，发给 follower 端点的超时。查清这是 etcd 对「认证下由 follower 转发的请求」的行为，还是 operator 发出的请求有问题，然后让提升能落地——要么让 `MemberPromote` 直接发给 leader 的端点，要么按根因来。同时看第四次运行里紧跟着的 never-ready 步骤：条件点名的是 `e2e-0`，而拿到坏 flag 的是 `e2e-1`，并且 `e2e-1` 被替换了（成员 UID 和 data claim 都是新的）。

**Blocked by:** None (can start immediately)

**Status:** needs-triage

- [ ] 复现测试：认证开启时经 follower 提升，对着真 etcd（kind）或改成与真 etcd 一致的协议替身
- [ ] 根因和证据写下来：哪个成员记了什么日志，operator 当时拨的是哪个端点
- [ ] 扩容不再出现八分钟的停顿，有回归测试
- [ ] never-ready 的报告点名拿到坏模板的那个成员，且该成员不被替换
