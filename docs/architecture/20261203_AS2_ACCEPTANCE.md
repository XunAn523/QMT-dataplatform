# AS2 PostgreSQL 异步元数据开发验收

日期：2026-12-03。结论：**AS2 开发范围 PASS**。正式结果：[AS2.result.json](../../verification/native/reports/20261203_as2_accepted/AS2.result.json)。验收对象是新元数据与目录端口，现有实时服务的存储权威尚未切换。

## 实现与边界

实现位于 [realtime/async_storage](../../realtime/async_storage/README.md)，使用 asyncpg 真异步连接池。运行请求限制条数、字节和期限；上游载荷验证也先占额度。状态精确 bytes/revision、持久操作身份、一次性发布键、版本 outbox、任务状态、流封口、归档目录、generation、导入和查询切面均由 PostgreSQL 事务管理。

单机写事务确认 fsync=on、主库可写并设置 synchronous_commit=on。集群模式要求指定同步副本策略、remote_apply 和现有后端 fence，不自动回退为本机提交。实际同步副本及独立故障域仍待 AS7 验证。

Journal、Parquet 和 CH 的证据由服务拥有的验证适配器提供。验证在 PG 行锁外执行，引用固定到事务结束；业务调用方不能提交一个 durable 标记就绕过验证。AS2 使用受控上游证据模拟器，PG 是真实数据库；AS3 再接入真实原生 Journal、Parquet 和 CH。

COMMIT 已开始后确认丢失或同步等待被取消，返回 CommitUnknown。按原 op_id 核对或重试不会重新授予发送资格。批内重复键拒绝，已使用的业务键即使内容改变仍不能发送。旧 outbox ACK 匹配不到新 revision/hash；ACK 后保留版本水位，旧入队不能复活已完成任务。

目录按每条流的连续范围提升 QUERYABLE。快照固定 generation、publication、覆盖范围和批次集合；后台导入不能扩展旧查询切面。回收先确认流封口、保留期限和无有效引用，再在 PG 生成物理删除计划，实际文件删除由后续 worker 执行。禁止为已退役载荷添加新的恢复引用。

## 实际测试

命令：

```powershell
.venv/Scripts/python.exe verification/native/async_storage/as2.py --output verification/native/reports/20261203_as2_accepted
```

环境：当前 Windows 电脑、Python 3.12.8、asyncpg 0.32.0、隔离的 PostgreSQL 16.15 容器。使用缓存镜像、独立本机端口、随机凭据，容器内 fsync 开启；测试完成只删除本任务容器及其匿名卷。

**25 个用例全部通过，pytest 用时 25.77 秒。** 覆盖：

- 12 个并发请求竞争一个发布键，仅一个首次成功；1—5 键批次、批内重复、跨日和操作身份冲突。
- 精确 Decimal 文本/null bytes、状态 revision 回退与事务回滚；事实未确认不能占位，状态刷新保留独立屏障。
- 真连接被终止、提交成功后模拟响应丢失，以及真实 PostgreSQL SyncRep 等待超时。后者先观察到数据库确实进入同步等待，再注入超时，核对已提交的占位不会重新发送。
- 新旧 outbox 版本与摘要 ACK、ACK 后旧入队、未知/旧 epoch/内容冲突 receipt，以及提交全程固定引用。
- PG 行锁竞争时 event loop 继续执行；请求额度耗尽立即背压；慢验证有界、超时后没有虚假 receipt。
- 任务版本与状态转换、manifest 连续前缀和封口、乱序导入、对象/投影验证失败、QUARANTINED、旧查询切面、generation 切换。
- 查询快照与 GC 并发；outbox 恢复引用阻止删除；错对象 GC ACK 拒绝；退役后拒绝新增引用。
- PostgreSQL 容器真实重启后发布键、任务、outbox 和查询切面保留；旧 epoch 完成拒绝；集群配置及后端 fence 反例。

数据库目录 13 次采样中的最大值为 **49,094,656 bytes，约 46.8 MiB**，未触及 256 MiB 开发预算。容器内存限制 384 MiB，原始 docker stats 和目录采样见 [resources.json](../../verification/native/reports/20261203_as2_accepted/resources.json)。这是采样最大值，不能宣称覆盖两个采样点之间的瞬时峰值。

## 保留记录与后续

`20261203_as2_initial` 和 `20261203_as2_retry` 保留失败证据：包括初始化临时服务就绪误判、重启随机端口改变、管理/运行期超时边界，以及故障设置尚未生效就断言同步等待。修复后 `20261203_as2_verified` 的 23 例通过；随后补充慢验证准入和字节边界，正式以 `20261203_as2_accepted` 的 25 例与源码摘要为准。

本阶段没有执行全市场、长稳或真实 SDK 测试，也没有测新架构最终 Book 延时。AS3/AS4 负责 L2/L1 接入及规则差分；AS5 负责迁移和生产 SQLite 退出；AS6 测当前电脑百只股票最终链路。真实独立副本、跨机接管和物理断电仍为 UNVERIFIED。
