# 04: 步骤测试缝替换两个场景测试

**What to build:** 把两个既有的 envtest 场景测试（roll 的 quorum 拒绝、未 Ready 成员的重建阶梯）改写成在已收敛集群夹具上直接驱动单个步骤的测试，替换而非叠加；断言返回的 **Stage**（phase、reason、message、重排队）、etcd 调用与写记录。其余 envtest 场景测试不动。

**Blocked by:** 02

**Status:** ready-for-agent

- [ ] 两个场景测试改写为步骤测试并从 envtest 套件移除其环境依赖；新测试等价断言失败后的状态
- [ ] 其余 envtest 场景测试保留且通过
- [ ] `make test`、`crapper .`、`dryer .`、`make fmt vet lint` 通过
