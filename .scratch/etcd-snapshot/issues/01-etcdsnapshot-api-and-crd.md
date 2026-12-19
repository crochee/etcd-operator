# 01: EtcdSnapshot API 与 CRD

**What to build:** 运维能 `kubectl apply` 一个指向某成员、目标为 S3 或 PVC 的 `EtcdSnapshot`，API server 接受它并显示 Cluster、Member、Phase、Size、Age；目标创建后不可变，且必须恰好一个。

**Blocked by:** None (can start immediately)

**Status:** resolved

- [ ] `EtcdSnapshot` CRD 应用到 envtest；带 s3 目标的样本 CR 被接受，status 子资源可写
- [ ] `spec.destination` 同时缺 s3 与 pvc、或两者都给时被 API server 拒绝
- [ ] 创建后改 `spec.cluster`、`spec.member` 或 `spec.destination` 被拒绝
- [ ] `s3.region` 默认 `us-east-1`；printer columns 显示 Cluster、Member、Phase、Size、Age
- [ ] 标签、finalizer、prune annotation 常量在 API 包导出并有文档注释
- [ ] `make manifests` 无 diff
