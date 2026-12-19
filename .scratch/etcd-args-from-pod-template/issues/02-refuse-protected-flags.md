# 02: 禁止覆盖的 flag 被拒绝

**What to build:** 运维在模板 args 里写了算子必须掌握的 flag（身份、监听地址、初始集群、证书相关）时，算子拒绝并把原因报在集群上，不改成员、不删 Pod、不静默丢掉用户的参数。

**Blocked by:** 01 Pod 模板 args 与算子参数合并渲染

**Status:** ready-for-agent

- [ ] 禁止清单命中时算子判为 permanent error，集群报稳定 reason 的条件，message 点名是哪个 flag
- [ ] 命中时成员、Pod、claim 都不变，用户的参数不被静默丢弃
- [ ] 禁止清单是 API 包里一份显式导出的常量，带文档注释
- [ ] `--feature-gates`、`--experimental-*` 以及清单之外的 flag 一律放行
- [ ] 清单覆盖：name、data-dir、listen-peer-urls、listen-client-urls、initial-advertise-peer-urls、advertise-client-urls、initial-cluster、initial-cluster-token、initial-cluster-state、cert-file、key-file、trusted-ca-file、peer-cert-file、peer-key-file、peer-trusted-ca-file、client-cert-auth、peer-client-cert-auth
