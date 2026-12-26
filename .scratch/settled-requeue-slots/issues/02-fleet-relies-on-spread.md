# 02: fleet 测试依赖摊开

**What to build:** 删除 scale 测试里手工摊开 fleet 的步骤；fleet 断言改为「一个稳态周期内摊开」而不是「同一秒回来」；小规模 `make scale` 证明未手工摊开的 fleet 自己摊平且预算仍通过。更新相应文档描述。

**Blocked by:** 01

**Status:** ready-for-agent

- [ ] scale 测试不再手工摊开 fleet；一周期内各秒 pass 数摊开
- [ ] 小规模 `make scale` 通过，稳态预算不变
- [ ] 相关文档（`AGENTS.md`、spec 相关描述）与新行为一致
- [ ] `make test`、`crapper .`、`dryer .`、`make fmt vet lint` 通过
