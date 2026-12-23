---
status: accepted
---

# 归属看标签，owner 引用是更强的声明：丢了标签的受管成员被认领回来

## Problem

ADR 0007 让 `EtcdMember` 的归属只认 `etcd.crochee.io/cluster` 标签，operator 创建的成员同时带指向集群的
controller ownerRef，但 ownerRef 只用来区分 operator 建的与人工建的，不参与归属。于是一个带 ownerRef
的成员一旦标签被删（或改成别的集群），两个 controller 都不再管它：

- member controller 读不到标签就返回；cluster pass 按标签列不到它，把该 ordinal 当成缺失去建新成员，
  每轮都以 `AlreadyExists` 失败（envtest 实测）；
- 删除这个成员时它的 finalizer 没人释放，对象永远停在 Terminating；
- 删除集群时集群自己能走掉，留下一个带 finalizer 的孤儿成员和仍在运行的 Pod。

## Decision

- 标签仍是归属的唯一口径：列成员、watch 映射、`kubectl` 查询都只看它（ADR 0007 不变）。
- operator 创建的 `EtcdMember` 的 controller ownerRef 是更强的归属声明：member controller 发现一个
  成员的 controller owner 是 `EtcdCluster` 而它的标签缺失或指向别的集群时，把标签改回 owner 的集群名，
  然后照常处理（包括删除时的清理）。有了标签，cluster pass 下一轮就重新列出它。
- 没有 controller ownerRef 的成员（手工成员）规则不变：只凭标签归属，不带标签就不属于任何集群。
- controller owner 是别的 controller 的成员照旧按 `ObjectConflict` 拒绝，不认领、不改标签。

## Considered Options

- **cluster pass 也按 ownerRef 列成员**（给 informer cache 加 ownerRef 索引）：两处口径又回来了，
  而标签本身就该在——补上它只需要 member controller 一次 patch。
- **按名字撞上 `AlreadyExists` 时再去认领**：cluster pass 得读那个对象、判断 owner、改标签，
  比在成员自己的 controller 里做分散；而且删除时的 finalizer 释放仍没人管。
- **不处理，记为已知限制**：后果是集群卡死和删不掉的对象，代价远大于十行代码。

## Consequences

- 用户删掉或改错受管成员的标签，operator 会把它改回去；这是 operator 对自己创建对象 metadata 的
  写入，与 finalizer 同类。
- 带 ownerRef 但集群已不存在的成员：标签补上之后，与「带标签而集群已删」的成员走同一条路
  （member controller 读不到集群即返回，由集群的删除流程释放 finalizer）。
- `foreignOwner` 与 member controller 共用同一个「controller owner 是不是 EtcdCluster」的判断
  （`clusterOwnerOf`）。
