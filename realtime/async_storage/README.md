# 异步持久端口

AS2 提供真实 asyncpg/PostgreSQL 元数据端口。它暂未替换旧实时服务；L2、L1 和全入口切换分别属于 AS3、AS4、AS5。

## 调用与所有权

`Metadata.open` 只能在存储服务自己的 asyncio event loop 上执行，初始化完成后才能设置 SourceReady。管理建表期限与运行期请求期限分开。领域线程通过后续有界请求端口提交，不持有 PostgreSQL 凭据，不直接调用同步 SQL，也不能把 `Future.result()` 当成异步。

请求同时限制条数和编码字节，容量用尽立即抛出 `Backpressure`。所有 SQL 和连接等待都使用 asyncpg；事务等待不会阻塞 event loop。单部署目录行锁串行化短元数据事务，使快照、回收、revision 和发布键具有明确顺序。不同部署可并行。此阶段优先正确性，尚未声称数据库吞吐已优化到极限。

`ReceiptVerifier.pin(handle)` 由可信存储适配器实现：核对真实持久 ledger 的身份、范围、摘要、位置和持久等级，并在 PG 提交前固定载荷。业务方提供的 `durable=true` 或任意 JSON 不构成证据。单机允许本机 durable；集群拒绝仅本机 durable 的引用。对象及 CH 投影验证也由可信、保持引用的适配器在 PG 行锁外完成。AS2 测试使用受控上游证据提供器，真实文件及 CH 接入必须在 AS3 单独验收。

## 持久屏障与未知结果

- 每个修改使用稳定 `op_id` 和请求摘要，结果与修改在同一事务提交。同身份不同请求拒绝；未知结果必须用原身份核对。
- `reserve` 每次 1—5 个同交易日、无批内重复的业务键。已占用键始终失败，包括内容改变。重复操作和 `reconcile` 都不会重新返回发送许可。
- 会话状态保存精确 bytes、revision 和摘要。状态刷新与发布占位是两个操作，调用者必须保持原事务屏障顺序。
- outbox ACK 匹配 namespace/key/revision/hash；ACK 后保留版本水位，防止旧入队重新创建已确认任务。实际载荷留在 Journal，outbox 只存引用，保持原单条 1 MiB、8192 条、32 MiB 总预算。
- `CommitUnknown` 表示 COMMIT 已开始而确认丢失/超时，不能视为回滚。取消同步复制等待也可能已经本机提交，必须核对。
- PostgreSQL 要求 writable primary、fsync=on。单机每事务 synchronous_commit=on；集群要求准确 standby 配置及 remote_apply，没有自动降级。已有 `qmt_cluster.fences` 的字段和后端行锁继续生效；实际副作用必须在 `ClusterFence.deliver` 的锁范围内执行。

## 目录及回收

manifest 接受连续范围、不可变 stream metadata 和精确重试。Parquet 对象先验证再登记，CH 完成精确 readback 后才能 VERIFIED，并只提升连续前缀为 QUERYABLE。重建 generation 切换核对全部已归档范围；旧快照仍使用旧 generation。

快照固定 generation、publication、coverage、batch 集合和有限租期。后台导入不能扩大旧切面。retire 需要已封口、超过保留时间、已归档且没有有效快照/outbox/发布恢复引用；事务生成 PLANNED 删除任务后，外部 worker 才执行删除，按同一对象身份确认。已退役载荷不能重新获得恢复引用。物理删除与压缩尚待 AS3/AS5 实现，不能仅凭目录状态删除共享 Parquet pack。

AS0 schema 保持冻结；AS2 在生产 schema 增加 streams、snapshot_batches、outbox_heads、object_gc 及载荷大小/gap/创建时间字段。这些字段实现原有封口、版本水位、快照和保留语义，没有改变 L1/L2 领域规则。

## 开发验证

```powershell
.venv/Scripts/python.exe verification/native/async_storage/as2.py --output verification/native/reports/<新目录>
```

创建独立的 PostgreSQL 16 容器，使用缓存镜像、loopback 随机端口和随机凭据，最后删除自己的容器/卷。不会停止用户其他服务。真实数据库重启、锁竞争、连接断开、COMMIT 同步等待超时和精确目录状态都在数据库上执行。上游 proof Mock、物理断电、独立同步副本以及实时服务切换分别列出，不混为整个项目通过。
