# QMT 异步存储重构方案：移除 SQLite，参考 Kungfu Journal

日期：2026-12-03，Asia/Shanghai。状态：**设计提案，尚未实施，尚未做新架构性能验收**。

核对的本项目代码基线：`97b2997f0744f01745df5bc1f43a5eb07bfd7f3d`。本方案调整存储实现与技术栈，保留已冻结的 L2 拟合、L1 回放与发布规则。本文件中的参数是开发起点，不是已经达到的性能指标。

配套：[分阶段开发及验收](20261203_ASYNC_STORAGE_IMPLEMENTATION_AND_ACCEPTANCE.md)；[功能图](diagrams/20261203/01_async_storage_functions.mmd)；[L2 数据链路图](diagrams/20261203/02_async_l2_data_flow.mmd)；[L1 持久化时序图](diagrams/20261203/03_async_l1_commit_flow.mmd)。

## 1. 推荐方案与适用范围

推荐采用 **C++20 内存状态机 + 有界异步存储端口 + 专用顺序 Journal + PostgreSQL 事务元数据 + ClickHouse 查询 + Parquet 历史归档**。集群模式继续使用已经选择的 Kafka、etcd 和 Ceph RGW。单机同样使用 PostgreSQL，不再采用 SQLite，也不以另一种嵌入式数据库替换它。

“全部异步存储”的准确含义是：SDK 回调、L1/L2 领域线程和消费者交付线程只提交有界请求，不直接读写文件、执行 SQL、刷盘或等待存储 Future；存储完成以带身份的事件返回。需要持久化前置条件的业务动作，仍要等确认事件才能继续。

这能同时保留两个不同的承诺：

- **L2 实时消费者**：C++ 生成可发布 Book 后，经既有进程内通道或共享内存接收，不逐条等待 PostgreSQL、SSD、Parquet 或 ClickHouse。
- **L1 一次性发布**：输入事实满足持久化条件，发布键登记完成后才允许一次发送尝试；异步改造让线程不阻塞，并不取消这个顺序。

单机是一个物理主机上的部署，可以包含 PostgreSQL、ClickHouse 服务；并不要求单个可执行文件。Windows 开发机可以沿用容器部署数据库服务，但同宿主机容器不构成独立故障域。本方案不要求首版加入 Flink、Spark、SPDK 或新的通用数据库产品。

与原[统一架构](20261130_UNIFIED_DEPLOYMENT_ARCHITECTURE.md)相比，本提案替换“单机 SQLite 事务/manifest”这一存储选型；业务合同、分片顺序、集群 fence 和历史查询一致性要求继续有效。旧验收报告仍描述旧实现，不能据此宣布本提案已通过。

## 2. Kungfu 核对结果：借鉴哪些部分

用户确认参考的是官方 Kungfu。核对入口为 [kungfu-systems/kungfu](https://github.com/kungfu-systems/kungfu)，区分以下两个代码快照，不混称为同一套已发布能力。

| 核对位置 | 可确认的事实 | 本项目采用方式 |
| --- | --- | --- |
| v2.7 分支，提交 `15adbe949bb68004413688913d31cadfcffb8ab1` 的 [writer.cpp](https://github.com/kungfu-systems/kungfu/blob/15adbe949bb68004413688913d31cadfcffb8ab1/framework/core/src/libkungfu/yijinjing/journal/writer.cpp) | 按 frame 组织消息，维护时间、来源、身份，写完再通知；`open_frame` 内有 `writer_mtx_.try_lock()` 循环 | 借鉴顺序消息记录与身份设计；不能称这段实现为完全无锁写入 |
| 同提交的 [page.cpp](https://github.com/kungfu-systems/kungfu/blob/15adbe949bb68004413688913d31cadfcffb8ab1/framework/core/src/libkungfu/yijinjing/journal/page.cpp) | Journal 分页，存在页头验证、预开页及不同角色的页尺寸 | 借鉴预分配、滚动分段；尺寸按本机实验选择，不照搬 |
| 同提交的 [mmap.cpp](https://github.com/kungfu-systems/kungfu/blob/15adbe949bb68004413688913d31cadfcffb8ab1/framework/core/src/libkungfu/yijinjing/util/mmap.cpp) | Windows 使用文件映射，刷新调用 `FlushViewOfFile`；Linux 使用 `MAP_SHARED`，刷新函数调用 `msync(MS_SYNC)` | mmap 可用于读取封存日志；不把业务线程写映射内存当作无阻塞 SSD 异步接口 |
| v4 开发分支，提交 `a025fe8fd3063175a263c481b42b0b34f63fa91c` 的[持久化合同](https://github.com/kungfu-systems/kungfu/blob/a025fe8fd3063175a263c481b42b0b34f63fa91c/docs/qualification/durability-and-crash-recovery.md) | 区分可见与持久化，仍有可重建 SQLite 投影；强持久化是默认关闭的候选能力，物理断电与独立故障域尚未完成资格验证 | 借鉴完成水位、未知结果核对与恢复证据；不引入其 SQLite 投影，也不继承其尚未证明的保证 |

因此参考对象是 Kungfu OMS/EMS 场景下的 Yijinjing Journal 与持久化设计，不把“omsems SSD 异步优化”当作一个已核实的独立库。采用设计思想不意味着移植整个交易框架、市场模型或文件格式。若后续复制源码，应逐文件核对许可证并保留声明；本次只提出 QMT 自身的接口与协议。

Microsoft 明确指出，`FlushViewOfFile` 不负责全部元数据与设备缓存的持久化。文件映射的可见性不能替代完整刷盘协议。[FlushViewOfFile 官方说明](https://learn.microsoft.com/en-us/windows/win32/api/memoryapi/nf-memoryapi-flushviewoffile)

## 3. 当前 SQLite 的职责及迁移目的地

当前代码不是“所有 L2 Book 都同步写 SQLite”。C++ 本地交付已经可以先完成；但归档、初始化、状态读写与排空仍涉及 SQLite。移除它必须迁移以下语义，而不是仅删除 import。

| 当前入口 | 当前承担的内容 | 新方案 |
| --- | --- | --- |
| `realtime/split_runtime/infra.py:SessionState` | 会话状态、revision、发布键、待写分钟 outbox、匹配摘要的 ACK | 内存工作状态；Journal 保存载荷及状态快照；PostgreSQL 保存事务决策、快照引用与任务状态 |
| `realtime/intraday_quote_bars/l1_minute_wal.py` | 两分钟原始 L1 事实、提交水位、竞价检查点、丢失回执 | 顺序 Journal 的 L1 原始事实与控制记录；保持原两分钟业务窗口，清理另受恢复和未完成任务约束 |
| `realtime/intraday_quote_bars/l1_loss_spool.py` | 异常的 planned/applied/synced 状态 | Journal 异常事实 + PostgreSQL 事务状态，不遗漏已产生但未同步的回执 |
| `realtime/fit_archive/local.py:LocalArchive` | `.fit` 实体日志；SQLite manifest、generation、导入状态、查询快照、回收目录 | C++ Journal 接管追加；PostgreSQL 接管目录、发布时钟与查询快照；Parquet 内容合同继续保留 |
| 同文件的 `history.lock.sqlite3` | 历史维护串行化 | 受控维护协调器 + PostgreSQL 锁与持久任务状态；长文件 I/O 不放在数据库事务内 |
| `realtime/split_runtime/storage.py:ExceptionLog` | 原始及聚合异常、审阅及同步状态 | 原始异常进 Journal；审阅/任务状态进 PostgreSQL；分析投影可进 ClickHouse |
| `realtime/runtime/ipc.py` | 旧入口的 SQLite 消息与消费进度 | 本机共享内存消息 + 持久 Journal 游标；若承诺消息恢复，不能只换成易失队列 |
| `one_shot_gate.py`、`slow_audit_budget.py`、`l2_audit_store.py`、`l2_audit_delivery.py`、`reliable_exception_io.py`、`auxiliary_worker.py` | 旧路径的发布占位、审计配额、异常交付与错误分类 | 统一接入上述事务/日志端口；退役入口须禁止运行，不能留成隐式 SQLite 回退 |
| `native/qmt/adapters/qmt/l1_sqlite.hpp`、`apps/l1_replay.cpp`、`p3.cmake`、`p3.dependencies.json` | 原生离线持久端口、构建依赖 | 新端口回放器 + 独立旧版 oracle；新生产目标不链接 SQLite |
| 日常清理、盘前重置、检查与备份脚本 | 文件发现、旧库清理、恢复入口 | 基于新 generation、目录快照与任务协议重新实现，不能沿用删除 `*.sqlite3` 的成功判定 |

表内短文件名由其现有包路径解析。实施 AS0 必须以运行入口、依赖图和全仓扫描形成最终清单；本表不是所有历史脚本已经完成清点的声明。旧库仅由隔离的一次性迁移工具读取，新生产发行包不得携带 SQLite 持久端口或自动创建 SQLite 数据库。

## 4. 功能分层与权威数据

```mermaid
flowchart TB
  S["Mock / QMT SDK"] --> N["规范化与有界接纳"]
  N --> L2["C++ L2 拟合分片"]
  N --> L1["C++ L1 全局顺序状态机"]
  L2 --> V["进程内 / SHM Book 交付"]
  V --> C["一个业务消费者"]
  L1 --> G["持久决策确认后的一次发布"]
  N --> Q["有界存储请求 / 完成事件"]
  L2 --> Q
  L1 --> Q
  Q --> ST["qmt-storage 存储服务"]
  ST --> J["分段 Journal / 二进制快照"]
  ST --> PG["PostgreSQL 决策 / 目录 / 任务"]
  J --> A["异步归档与导入服务"]
  A --> P["Parquet 本地文件 / Ceph RGW"]
  A --> CH["ClickHouse L1 / L2 查询投影"]
  A --> PG
  PG --> H["历史查询与快照服务"]
  CH --> H
  P --> H
  K["集群选配 Kafka + etcd"] -.-> N
  K -.-> ST
```

### 4.1 三类权威，避免双写竞态

| 内容 | 权威及确认条件 | 其他副本如何使用 |
| --- | --- | --- |
| 已接纳原始事实、L2 拟合记录、状态快照载荷 | 活跃期为验证过的 Journal 持久前缀；归档替换后为 PostgreSQL 目录绑定的不可变 Parquet/对象及摘要 | RAM 是计算视图；ClickHouse 是查询投影；不能因查询有结果就删除原始权威记录 |
| L1 已占用发布键、精确版本 outbox、导入发布状态、查询快照、控制配置 | PostgreSQL 的已提交事务；单机与集群共用语义 | Journal 可以记录操作意图和回执，但不得成为第二个独立发布决策权威 |
| 活动所有权 | 单机进程锁和服务 generation；集群 etcd 任期加 PostgreSQL/网关/对象端口的有效 fence | 只有本地内存或租约还活着不构成写入许可 |

Journal 只实现有界顺序追加、校验、持久前缀、重放和快照，不实现 SQL、多写者事务或通用键值数据库。跨会话唯一性、状态比较更新、查询目录等交给 PostgreSQL。这是对原方案的明确收敛，避免“去掉 SQLite 后自行重写一个数据库”。

原始 L1 两分钟窗口是业务接纳/失效窗口，不直接等同于物理文件的保留时间。即便记录已不再参与拟合，只要恢复、异常对账或已登记 outbox 仍引用其载荷，就不能回收。扩大原始行情长期保存范围属于另一个数据策略变更，不在本次默认开启。

### 4.2 PostgreSQL 在单机与集群中的位置

PostgreSQL 保存的是批次目录、事务决策和任务状态，不是每条 L2 Book 的在线必经路径。连接由存储/元数据服务拥有，计算 worker 不直接执行 SQL。单机也必须部署该服务并完成 schema 迁移、备份和恢复演练。

单机保持 `fsync=on`、`synchronous_commit=on`；集群保持现有 `remote_apply`、同步备库和旧主隔离合同，不因异步客户端而降级。采用 libpq 非阻塞接口或经验证的异步驱动，正确处理发送、可写事件、读取结果与连接未知结果。客户端异步不等于关闭服务端提交确认。[libpq 异步接口](https://www.postgresql.org/docs/current/libpq-async.html)、[异步提交的丢失窗口](https://www.postgresql.org/docs/current/wal-async-commit.html)

事务只登记已验证的持久载荷引用。顺序为“载荷达所需持久级别 → PostgreSQL 提交引用/决策 → 返回业务许可”。PG 失败时允许留下可核对的孤立日志/对象，不允许出现指向尚未持久载荷的有效决策。重试保持同一 `op_id` 和内容摘要；相同身份不同内容必须拒绝。

PG 不可用时，活动单机 L2 可在已有有效 generation、原配置及有界积压额度内继续本地交付与 Journal 追加；不能创建新历史查询快照、提交新 L1 发布决定或无限累积目录任务。集群失去有效协调/决策服务时遵循原有失效规则，不能降级成本地自主发布。

## 5. 全链路异步接口与线程模型

建议新增的职责边界如下，名称为待实现接口，不表示当前仓库已有：

| 模块 | 职责 |
| --- | --- |
| `native/qmt/storage/api/` | 请求、完成事件、能力和水位合同；无平台头文件泄漏到领域层 |
| `storage/journal/` | 编码、校验、分段、恢复、索引与保留引用 |
| `storage/io/windows/` | overlapped 文件 I/O、IOCP、专用 flush worker |
| `storage/io/linux/` | liburing 后端、显式写完成与 fsync 完成处理 |
| `storage/service/` | 准入、优先级、批次、所有权、超时与排空 |
| `storage/metadata/` | PostgreSQL 事务、操作结果核对与目录发布 |
| `storage/archive/` | Arrow/Parquet、ClickHouse、RGW 的异步任务 |
| `verification/native/async_storage/` | 协议反例、崩溃点、迁移与百只股票实验 |

外部应用边界使用本机共享内存请求/完成通道；同进程测试宿主可实现相同端口，但故障隔离结论单独记录。每个生产者具有自己的有界 SPSC，存储调度器多路复用；多个生产者不得同时写一条 rigtorp SPSC。

概念接口：

```cpp
// 仅表达合同；具体 ABI、错误码和编码在 AS0 冻结。
OfferResult try_append(BufferLease immutable_batch, RequestIdentity id);
OfferResult try_commit_decision(DecisionIntent intent);
OfferResult try_read(ReadRequest request);  // 结果也通过完成通道返回
bool try_poll(StorageCompletion& completion);
```

`try_*` 只能返回已接纳、背压或明确拒绝，不能以入队成功表示持久化成功。接口不得在队列满时自旋等待磁盘，也不能偷偷同步写入兜底。缓冲区在请求完成/取消确认前保持有效；跨进程传区域身份、偏移和 generation，禁止传裸指针。

完成事件至少包含 `op_id / stream_id / epoch / first_seq / last_seq / payload_digest / outcome / durability_level`。同一顺序流的业务继续执行按请求关系与连续前缀推进，不能按完成包到达顺序直接更新状态。超时表示结果待核对；取消请求不等于撤回已完成写入。

读取、快照加载、目录查询、文件清理、日志记录、异常审计和优雅关闭同样通过异步服务。启动前的 schema/文件准备可在管理线程等待，但 `source_ready` 必须保持 false；不得在交易日第一条行情触发 DDL、目录扫描或文件扩容。

## 6. L2 数据链路：消费者快，持久化有证据

```mermaid
flowchart LR
  I["已排序输入"] --> R["预留有界归档与结果容量"]
  R --> F["C++ 拟合 / 规则不变"]
  F --> B["不可变 BookFrame / Tready"]
  B --> M["release 发布 / acquire 接收"]
  M --> U["消费者可用 / Tusable"]
  F --> A["原始事实与拟合记录入队"]
  A --> W["存储服务顺序批写"]
  W --> D["刷盘与连续前缀确认"]
  D --> P["Parquet / 目录发布"]
  P --> H["ClickHouse 导入核对"]
  D -. "持久回执" .-> S["状态与积压监控"]
  H -. "queryable 覆盖" .-> S
  R -. "容量不足" .-> X["停止接纳 / 原有失效处理"]
```

一次输入可能生成多条审计或拟合记录，应在执行前按已冻结上界预留记录数和字节数。若事件没有可证明的上界，必须先以有界方式构造待提交结果，容量满足后再提交状态转移；不得“Book 已更新才发现必需归档无处可放”并悄悄丢弃历史。

实时帧继续按原交付合同提供完整的可用结果；消费者无需再按增量重建 Book。存储支路使用不可变记录引用或有界拷贝，拥有独立缓冲区生命周期。慢存储消费者不能扣住业务消费者的 ring slot，慢业务消费者也不能覆盖未写出的归档载荷。

这里承诺的是 `visible` 交付：Book 可以在 SSD 持久确认之前被使用。若机器故障，尚未持久的尾部可能丢失；通过 `visible` 与 `local_durable` 的差距报告风险，不能宣称“微秒交付且本地断电零丢失”。已发出的数据不能事后撤回；持久化失败时依旧关闭来源资格、记录缺口并按新 epoch 重建。

未来如果增加“只有持久记录才可消费”的订阅，应作为独立合同等待对应 ACK，会增加延时，不替换当前低延时消费者接口。L2 live-only 保持不变：持久历史用于查询/验证，不直接把旧展示 Book 恢复成实时可发布状态。

## 7. L1 数据链路：用继续执行事件替代同步等待

```mermaid
sequenceDiagram
  participant S as 输入顺序流
  participant L as L1 全局所有者
  participant J as Journal 服务
  participant P as PostgreSQL 元数据服务
  participant G as 发布端口
  participant H as 历史入库服务
  S->>L: 固定源序号和业务时间
  L->>J: 异步追加原始事实
  Note over L: 返回事件循环，依赖此前缀的动作暂挂
  J-->>L: LocalDurable 连续前缀
  L->>L: 按原顺序计算分钟与发布意图
  L->>J: 异步追加输出载荷和状态快照
  J-->>L: 载荷持久引用
  L->>P: 原子登记发布键、版本 outbox 和状态引用
  P-->>L: 已提交且本次取得发布资格
  L->>G: 一次发送尝试
  P-->>H: 可执行的 outbox 任务
  H->>H: 异步入库并核对精确版本
  H->>P: 仅确认匹配身份和摘要的任务
  Note over L,G: 决策已占用但发送失败或崩溃，不自动再次发布
```

该图是主路径，实际业务含无发布、拒绝、过期、竞价等分支，仍按现有 oracle 逐事件比较。状态机中等待的是特定请求完成，不是阻塞线程。首版可保守暂停 L1 此顺序前缀的继续处理，同时让其他独立工作与完成事件运行；不要为了吞吐改变全局 source frontier。

以下规则必须落实到代码：

1. 源时间、交易日、输入序号及被批准使用的时钟值在原边界捕获。不能以较晚的 I/O 完成时间替代事件时间，改变分钟关闭或两分钟淘汰结果。
2. 一个全局 L1 owner 管理跨股票源进度。允许预写多个输入的日志，但实际领域推进保持原顺序；不得擅自按股票并行封口。
3. PostgreSQL 用业务键唯一约束及条件更新实现一次性占位；保留原一次最多五个发布键的有界批次语义及每个键的赢得/已占用结果。原始键定义不因新增 request id 而变化。
4. outbox 按业务键保存精确 revision/hash，更新与 ACK 比较完整版本。旧 ACK 不能删除较新版本。重复请求内容相同可核对，内容不同必须冲突。
5. `COMMIT` 回应丢失时按 `op_id` 查询原结果。恢复看到已占用发布键时抑制再次发送；任务补写 ClickHouse 不产生新的 WS 发布。
6. 历史依赖读取异步化后，结果须绑定请求时的 generation、publication cut 和 revision。迟到结果不得覆盖更新的内存视图。
7. 停止/换日屏障区分已接纳、已计算、持久事实、决策、outbox；空队列不等于完成持久化。沿用既有截止、期限与来源失效规则，不能靠延长超时掩盖退化。
8. 图中的事务组合是目标接口，不允许随意合并原有持久屏障。AS0 逐一映射原状态/outbox 提交与发布键登记边界；若原合同要求分开，则执行多个有序事务，不以减少一次往返改变恢复结果。
9. 决策提交确认只证明业务键已登记。实际发送仍经可信发布端口验证当前 generation/fence；失去所有权的旧执行者不能凭迟到 ACK 继续发送。

集群模式须把图中的“载荷持久引用”提升为该部署合同要求的可接管引用：源事实有已确认的复制日志位置，输出/快照载荷在共享权威存储可核对。仅有旧节点本地路径不得支撑可接管的 PostgreSQL 决策。图中的本地 ACK 不能被直接当作跨机安全确认。

## 8. SSD I/O 实现与分段协议

### 8.1 平台后端

| 平台 | 第一实现 | 关键要求 |
| --- | --- | --- |
| 当前 Windows | overlapped `WriteFile` + IOCP 完成队列；单独 flush worker 调用 `FlushFileBuffers` | 写提交/完成/刷盘完成分开；IOCP 完成次序不作为业务顺序；同步完成也走同一状态机，防止重复计数 |
| 后续 Linux | liburing 提交 write/writev；显式等待该组写完成，再提交 fsync，检查对应 CQE | 不假设同一提交队列天然形成写后刷盘依赖；按目标内核与文件系统探测能力 |

IOCP 用于组织异步完成，不能保证所有文件 I/O 提交绝不进入内核等待；因此实际提交也放在存储线程。[Microsoft IOCP](https://learn.microsoft.com/en-us/windows/win32/fileio/i-o-completion-ports)、[同步与异步文件 I/O](https://learn.microsoft.com/en-us/windows/win32/fileio/synchronous-and-asynchronous-i-o)

`FlushFileBuffers` 是由专用线程执行的持久化屏障，业务侧仍异步。批量降低刷盘次数，不能把 write 完成当 flush 完成。[FlushFileBuffers](https://learn.microsoft.com/en-us/windows/win32/api/fileapi/nf-fileapi-flushfilebuffers)

Linux 使用 [liburing](https://github.com/axboe/liburing) 及其 [fsync 接口](https://github.com/axboe/liburing/blob/master/man/io_uring_prep_fsync.3)。初版不启用需要更多资源与平台资格的特殊轮询配置；Windows 验收不能替代 Linux 后端实测。

### 8.2 文件与记录

建议文件结构：

```text
storage-root/
  identity.bin                         # 格式、实例、配置摘要
  journal/<physical-log>/<epoch>/
    segment-000001.qjl                 # 固定上限的顺序日志
    checkpoint-a.bin
    checkpoint-b.bin
  snapshots/<content-hash>.qss         # 已提交前缀上的状态快照
  indexes/<segment-hash>.qix           # 可重建索引
  parquet/<generation>/<object-id>.parquet
  quarantine/<recovery-id>/           # 未知或损坏尾部证据
```

文件名是新格式草案，不兼容性承诺。每个物理日志只有一个追加所有者，逻辑流保留独立序号；不按 5,500 只股票创建 5,500 个写线程或刷盘器。先使用少量物理日志区分 L1 关键记录与 L2 批量记录，再按 SSD 与 NUMA 实测扩展。

记录头至少包含格式版本、记录类型、长度、流和 epoch、逻辑序号、源身份/时间、请求身份、载荷校验；批次尾含连续范围、总长度和摘要。数据采用明确端序与字段编码，不直接持久化含指针、padding 或编译器相关布局的 C++ 对象。Decimal 保留精确表示，不能转成 double 节省字节。

预分配下一段、建立文件身份、验证目录均在后台完成。短写、取消、越界长度、重复完成、部分批次和越过页/段边界必须有明确处理；只有字节区间完整、校验正确且被持久屏障覆盖，才可推进该流的确认前缀。

### 8.3 持久确认与恢复

首版采用易审计的保守协议：完成一组数据写入 → 对数据执行持久屏障 → 更新备用 checkpoint 槽并完成其屏障 → 返回该连续前缀的 durable ACK。新段及快照的目录/名称持久性还需平台协议覆盖。两个屏障增加成本，要实际测量，不能把简化协议宣称为最快方案。

恢复验证实例、epoch、段链、长度、校验、checkpoint 和被引用载荷，只开放有证据的前缀。更晚的未确认尾部保留供核对，不能根据“文件存在”自动推进业务水位；已确认前缀损坏则停止服务并报告，不通过跳过损坏记录修复成成功。

写入或刷盘结果未知时冻结对应物理日志，重新打开并按请求身份核对后再继续。PG 决策结果单独查询 PG；本地日志没有它就不能推导为“未发布”。索引和状态投影可重建，但已确认发布决策不能丢弃重建成空表。

Windows 的名称发布、文件刷新和 NTFS 恢复须单独故障验收；Linux 对应验证文件和目录持久顺序。进程崩溃测试不代表主机断电测试，硬件缓存是否履约也不由 IOCP/io_uring API 名称保证。

### 8.4 初始资源预算

以下只用于当前电脑的短样本，AS0 根据实际记录尺寸再冻结：

| 参数 | 候选起点 | 约束 |
| --- | --- | --- |
| 物理追加流 | 1 个 L1/控制流 + 1 个 L2 流 | 当前 C、D 同一物理盘，分区不提供 I/O 隔离 |
| 段上限 | 每段 32 MiB | AS0 修订：原请求上限 16 MiB 加记录头尾不能放入 16 MiB 段；预分配计入预算 |
| 存储请求总字节 | 32 MiB | 与 buffer pool 记账不重复；必须同时限制条数与字节 |
| 固定 I/O 缓冲池 | 64 MiB 以内 | 使用前触页；驻留失败有状态，不将桌面环境宣称为硬实时 |
| 控制和完成事件额度 | 独立预留，包含在上述总预算内 | 数据流不得耗尽 ACK、停止和故障通知容量 |
| group commit | 先比较 0.5/1/2 ms 合并窗口，最大批字节受限 | 是调度目标，不是 SSD 完成保证；L1 等待成本单独统计 |
| Parquet/CH 任务并发 | 各 1 起步 | 限制压缩、索引和查询对实时线程的资源竞争 |

容量估算按 `峰值记录速率 × 实测平均编码字节 × 可容忍停顿时间 × 余量`，并以实测最大记录限制单次接纳。持续写入能力不足不能靠加队列解决。归档滞后超过时间/字节/磁盘预算时停止接纳，不进行无限缓存。

优先验证缓冲 I/O 与显式 group flush；直接 I/O 作为后续 A/B 选项，必须处理设备对齐、尾段与短写，不把 `NO_BUFFERING/O_DIRECT` 当作持久性保证。业务通道继续沿用当前验证较好的不绑核配置作为对照，不能直接搬到 9995WX 后宣称最优。

## 9. Parquet、ClickHouse 与元数据的一致性

归档服务只读取已确认前缀，在临时文件构建 Parquet，校验记录数、业务身份、顺序、Decimal/空值和内容摘要，完成所需持久屏障后发布不可变文件。对象模式还要核对对象版本、摘要及现有 RGW 存储策略。随后以 PostgreSQL 短事务登记可查询批次。

不得在 PG 事务内做 Parquet 压缩、全文件哈希或网络上传。任务先以 `op_id` 登记执行资格，在事务外执行，再用版本/fence 条件提交结果；过期执行者的结果不能推进目录。

ClickHouse 有两种客户端均可异步的实现：

- 首选客户端已合批后发送普通 INSERT，由异步 I/O worker 等待响应；领域线程不等待。这样不会重复增加服务端合批等待。
- 确需服务端合批时使用 `async_insert=1, wait_for_async_insert=1`，完成响应后再对账；不采用收到内存缓冲就 ACK 的 `wait_for_async_insert=0`。[ClickHouse 异步插入文档](https://clickhouse.com/docs/concepts/features/operations/insert/asyncinserts)

无论选哪一种，CH 返回成功不直接证明所需副本与查询覆盖已经齐备。保留当前精确内容核对、generation、publication cut 和查询快照约束。不能仅依赖一个有限去重窗口，也不能假设后台 merge 已消除重复；重试需可定位完整批次及内容差异。

历史查询快照由 PG 固定 generation、已发布批次集合/切面、筛选条件、覆盖与有效期。只有对所需查询副本完成校验的批次才推进 `queryable`。旧快照继续绑定旧范围，GC 要等快照引用、未完成任务与恢复保留要求全部解除。

删除采用先登记回收任务、异步执行、核对结果再完成任务。删除失败可重试，不能仅把 PG 行删掉就宣称磁盘已回收；不能自动清理用户数据或未核对的孤立对象。

## 10. 水位、错误与排空合同

| 状态 | 仅能证明什么 |
| --- | --- |
| `accepted` | 已取得有界内存准入，进程/机器故障仍可能丢失 |
| `visible` | 消费者通道已发布合法完整帧，不证明持久化 |
| `write_completed` | 平台报告写操作完成，不代表设备持久化 |
| `local_durable` | 指定平台协议已确认本地连续前缀；报告故障模型资格 |
| `replicated_committed` | 指定复制协议满足配置的确认条件；不等于所有设备 fsync |
| `catalogued` | PG 事务已登记满足所需等级的引用/决策 |
| `archived` | 归档对象与目录引用验证完成 |
| `queryable` | 指定查询 generation/副本可读到所承诺的数据范围 |

这些不是一个全局整数：不同流、epoch 和分支各有范围与因果引用。禁止直接比较 L1 序号和 L2 Book 序号，也不能用某支路最大的序号覆盖另一支路的缺口。停止屏障要求各必需分支都覆盖冻结的接纳切点。

| 故障 | 必须采取的行为 |
| --- | --- |
| 请求队列/完成队列将满 | 准入受控；完成额度预留；不阻塞领域线程等待磁盘，不静默覆盖未持久记录 |
| ENOSPC、写入/flush 失败 | 停止推进持久前缀；受影响来源失效；保留首故障与上下文 |
| PG 提交超时 | 状态为 unknown，原身份核对；不能生成新身份绕开已占用键 |
| 旧 epoch/fence 的 ACK | 拒绝改变新状态，记录诊断；存储回收仍完成资源归还 |
| 单个完整批次摘要冲突 | 隔离，停止该流；不自动 last-write-wins |
| 磁盘/服务故障导致错误日志也写不了 | 内存状态和进程退出码报告失效；不谎称故障回执已持久化 |
| 关闭超时 | 返回明确失败和各水位，不把后台线程强杀后的空队列记成 drain 成功 |

日志、指标、trace 也走有界异步通道。可采样的性能 trace 与必须保存的业务审计分开配置；后者不得套用“满了丢日志”策略。

## 11. 单机和多机兼容

| 项目 | standalone | cluster |
| --- | --- | --- |
| 领域核心 | 同一 L2 分片与单 L1 全局 owner | 同一核心；分片映射到多机 |
| 原始流入口 | 本机 SPSC/SHM | Kafka 有序流，节点内部仍 SPSC/SHM |
| 高频本地日志 | Windows IOCP 或 Linux io_uring | 每计算节点相同日志端口；本地落盘不等于跨机可接管 |
| 决策与目录 | 单机 PostgreSQL 服务 | 带同步复制及隔离合同的 PostgreSQL 服务 |
| 历史对象 | 本地 Parquet | 独立 Ceph RGW 共享对象 |
| 查询 | 本机/同宿主机 ClickHouse | 已配置的 ClickHouse 副本及 Keeper |
| fence | OS 锁、实例 generation | etcd + 服务端 fence + 旧主隔离 |

本次不将 Kafka 自动替换为 Redpanda。此前选型仍有效；替换需要单独验证客户端、事务/重试、重放、配额与故障语义。异步存储 API 可隐藏运输实现差异，但不能隐藏持久化等级差异。

跨机恢复时，PG 决策引用的全部必要载荷必须能由共享归档或复制日志确定性重建。切换不能重新发布已经占用的 L1 键，L2 新任期仍需满足合法基线。旧主即使收到迟到 ACK，也不得绕过可信效果端口发送或登记目录。

## 12. 为什么推荐这条路线

| 路线 | 优点 | 代价或不符合之处 | 结论 |
| --- | --- | --- | --- |
| 保留 SQLite，仅丢进线程池 | 改动少，既有事务容易保留 | 不符合本次技术栈要求；旧路径易漏改，事务串行与启动等待仍存在 | 不采用 |
| 所有逐笔直接异步 INSERT PostgreSQL | 一个主要事务引擎，恢复工具成熟 | 把全市场高频事实与控制元数据争用同一入口；大量逐条事务没有必要 | PG 管理事务与目录，高频事实走 Journal |
| 直接整体移植 Kungfu Journal/状态栈 | 可复用其交易场景经验 | 市场规则和对象模型不相同；版本的 mmap/锁/投影/持久资格需重验 | 参考机制，不整体移植 |
| C++ Journal + PostgreSQL + 既有分析存储 | 热路径与存储分离；双部署统一；无 SQLite | 增加日志格式、恢复与异步状态机维护成本；PG 成为单机依赖 | 推荐，按阶段验证后切换 |

预期改进是减少业务线程 I/O 停顿、去除 SQLite 生命周期与多处锁依赖、通过合批降低写放大，并统一事务元数据。不是承诺 SSD 更快、更换数据库就消除系统调度尾延迟，或每个指标必然变好。特别是 L1 新增 PG 往返与分组等待后，必须单独验收发布延时。

## 13. 迁移与验收边界

实施顺序为：冻结合同与依赖清单 → 异步端口和 Windows Journal → PG 元数据端口 → L2 影子归档 → L1 继续执行状态机 → 迁移所有存储入口并移除 SQLite → 百只股票验收 → 后续 Linux/真实多机资格验证。具体门禁见[验收计划](20261203_ASYNC_STORAGE_IMPLEMENTATION_AND_ACCEPTANCE.md)。

现有电脑仅作 Mock 开发验收：100 只股票持续更新、一个业务消费者；存储消费者不计作额外业务订阅者。保持原有短样本与有限磁盘预算，不恢复已由用户取消的两小时/72 小时或全市场超量测试。

最近[本地延时与排空报告](20261203_LOCAL_TAIL_AND_DRAIN_ACCEPTANCE.md)中，不绑核并提高线程优先级的观测为：进程内 P99 约 13.6–15.4 微秒，SHM P99 约 25.6–31.2 微秒。该数字仅是既有实现从 Book ready 到消费者可用的历史样本，不是新存储方案性能，也不是 SDK 到消费、SSD durable 或硬实时上界。

当前电脑曾出现低可用内存、分页与磁盘压力，且 C、D 同属一块物理 SSD。异步存储隔离不了所有内核、缓存、CPU 和设备争用；测试必须一并记录这些环境信息。9995WX、280 GB、200 TB、5,500 只以上全市场 SDK、多机独立故障域与真实断电恢复继续保持 **UNVERIFIED**，不能从百只股票 Mock 外推。
