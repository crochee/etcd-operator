---
status: accepted
---

# 独立模块，既独立运行也可内嵌进 kcm

etcd 控制器从 `kcm` 的 `api/v1alpha1` 与 `internal/etcd` 拆到独立模块
`github.com/crochee/etcd-operator`，使用自己的 API group `etcd.crochee.io/v1alpha1`。
模块同时交付：

- 公开包 `api/v1alpha1`（类型与常量）和 `controller`（`Options` + `SetupWithManager`）；
- 独立二进制 `cmd/etcd-operator` 与镜像；
- `kcm-operator` 默认通过 `replace`/依赖引入公开包，把控制器注册进自己的 manager（单进程）；
  `--etcd-operator=external` 时不注册，由独立 operator 接管。

## Considered Options

- **继续留在 `kcm`**：少一个仓库，但独立部署 etcd 必须部署整个 kcm 栈，API 命名绑定 kcm，单测与 kind e2e 也耦合。
- **只做独立 operator，kcm 用 HTTP/CRD 消费**：依赖最干净，但默认多一个进程、多一份部署，与「减少进程」目标相反。
- **独立模块 + 公开嵌入包（选定）**：一份代码两种部署，依赖方向 `kcm → etcd-operator` 保持单向；`replace` 在开发期指向本地仓库，发布后删掉即可。

## Consequences

- `kcm` 的 etcd CRD 生成物、RBAC 标记、e2e 清单改到新 group；`kcm.io` 下旧 etcd 对象不做迁移（未发布，重建）。
- `internal/certificate` 提升为公开 `certificate` 包由新模块拥有，`kcm` 改为 import 它，避免两份实现。
- 嵌入模式下 `kcm` 的 ClusterRole 必须包含 etcd 控制器所需的权限（`kcm` 自己的 markers + `rbac_test.go` 锁住）。
- 公开包的兼容性成为契约：`api/v1alpha1` 与 `controller.Options` 的改动要按 API 演化处理。
