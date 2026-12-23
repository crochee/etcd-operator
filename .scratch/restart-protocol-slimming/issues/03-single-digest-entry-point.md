# 03: 摘要入口收敛成一个纯函数

**What to build:** **Member Pod state** 的两个摘要只有一个权威入口：一个纯函数从生效模板 + 证书 Secret +
信任包同时给出 Pod hash 与 template hash，一个带 I/O 的入口读 Secret 与信任包后调它，cluster pass 只留一个
按成员取这个状态的访问函数，调用方（member controller、roll / never-ready 交接 / ready 记录）各取所需。
never-ready 的判读不能依赖证书已签发，所以不带 Secret 的纯 template hash 入口保留；其余只算其一的
包装入口（包装的包装）删除。
不加任何缓存：术语表把 hash cache 列为 _Avoid_，重复 render 的成本远小于缓存失效风险。

**Blocked by:** 02 ready 记忆进 status

**Status:** resolved

- [ ] 只有一个纯函数产出两个摘要；带 I/O 的入口只有一处；cluster pass 按成员取状态的访问函数只有一个
- [ ] 不带 Secret 的纯 template hash 入口保留且只有一处（never-ready 判读在证书未签发时不变）
- [ ] 单测：模板变 → 两个摘要都变；证书或信任包变 → 只有 Pod hash 变
- [ ] 单测：模板无法渲染（无 `etcd` 容器 / 命中 Protected etcd args）与证书未签发仍各自分类成原有错误
- [ ] cluster pass 与 member controller 行为不变；ready 记忆已存在时不读 Secret、不读信任包；收敛后的 pass 零写
- [ ] 没有任何缓存、memo 或 per-pass 摘要表
- [ ] `make fmt vet lint test`、`go mod tidy -diff`、`crapper .`、`dryer .` 通过
