# 02: snapshot-save agent 与 S3 PUT/DELETE

**What to build:** operator 二进制的 `snapshot-save` 子命令对给定成员端点做一次快照并流式上传到 S3（不落盘），结束时把结果写进 termination message；S3 对象可被 SigV4 DELETE 删除。

**Blocked by:** None (can start immediately)

**Status:** resolved

- [ ] `snapshot-save` 从端点流式读快照，以 `UNSIGNED-PAYLOAD` 的 SigV4 PUT 上传
- [ ] 结束时把 `{"sizeBytes":…,"revision":…}` 写到 termination message 路径（≤ 4KiB）
- [ ] `revision` 取自快照前的 Status；端点不可达或鉴权失败时非零退出并给出可读错误
- [ ] `internal/snapshot` 的 `Upload` 与 `Delete` 对 httptest 假 S3 的签名与行为正确（含错误码与 CA 校验）
- [ ] 单元测试覆盖 PUT/DELETE 的成功与失败路径
