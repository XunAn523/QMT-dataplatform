# QMT 单机与分布式代码重构及验收方案

## 1 交付目标与冻结范围

本方案采用一套 C++20 业务核心，支持 standalone 单机部署和 cluster 多机协作部署，用户可按容量与运维需求选择。两种模式保持 L2 拟合规则、L1 回放及功能合同一致，通信、协调和持久化适配器可替换。版本为 2026 年 12 月 1 日实施修订；P0/P1 开发前置和 P2 独立 L2 核心已落地，具体证据见阶段记录，完整部署模式尚未签收。

上位设计：[QMT 单机与分布式统一架构](https://chatgpt.com/space/page_4c933a1a105081918170b082db7c397d)。仓库为 `git@github.com:XunAn523/QMT-dataplatform.git`，本地目录为 `D:/荨安/github/QMT-dataplatform`。行为参考固定为 `9c3c6548c51f20b4a4bb97e730b0687c313955b2`，版本 `0.2.1`。旧的 `docs/architecture/20261126_IMPLEMENTATION_PLAN.md` 保留为历史增量优化计划；本方案作为本轮全量重写的实施依据。

已知单机基准配置为 AMD Threadripper PRO 9995WX、用户申报内存 280 GB、磁盘容量 200 TB；SDK 后续覆盖 5,500 只以上股票，全部提供 L1 与 L2 快照、逐笔委托、逐笔成交。AMD 官方规格为 96 核 192 线程。内存实际可用字节、磁盘介质/阵列/同步写延迟、SDK 实际推送率须在 G0 实测，200 TB 容量不能作为 I/O 吞吐证明。[CPU 官方规格](https://www.amd.com/en/products/processors/workstations/ryzen-threadripper/9000-wx-series/amd-ryzen-threadripper-pro-9995wx.html)

C++20 承担完整 L2/L1 领域核心；Python 仅在 SDK 接入要求时作为薄桥接，并用于隔离参考程序和离线研究。standalone 不启动集群基础设施；cluster 将逻辑分片映射到多台计算节点，采用可重放日志、所有权协调与共享持久服务。Flink/Spark 是可选下游计算引擎，不是启用多机模式的先决条件。

“完成”必须同时满足：冻结模式的逐事件行为等价；全部保留功能有归属；拟合历史可追溯、可查询且明确完整性；所声明部署模式的全市场实测性能达标；跨机顺序、旧主隔离、重试及故障接管通过；故障与重启语义达标；真实交易日影子运行通过；切换与回退可执行。任一项缺证据均不得写成生产可用。

等价重写不得夹带因子公式、撮合假设、行情质量口径、单位规则或 L1 补数逻辑的修正。发现旧实现问题时登记独立业务变更，使用新的合同版本与独立金样。持久化是新增效果合同，默认不改变既有拟合结果与公开质量字段。

## 2 代码现状与重构落点

以下“当前入口”为旧服务路径；“新落点”为整体迁移规划。当前已落地的 P1 运行时和 P2 L2 库见各阶段验收记录，其他目录不能据此推定已实现。G0 需从实际启动配置确认调用链与启用模式，不能只按默认值推定生产行为。

| 当前入口 | 已确认职责或限制 | 新落点与迁移要求 |
| --- | --- | --- |
| `realtime/providers/qmt/normalizer.py`、`realtime/providers/qmt/split_callback_queue.py` | 规范化、冻结回调、接纳及缺口 | `native/qmt/adapters/qmt/`；冻结字节、序号和接纳边界，SDK 所有权唯一 |
| `realtime/split_runtime/service.py`、`l2.py` | 实际组装与 L2 生命周期；live-only | `native/qmt/apps/core/`、`runtime/`；显式启动、停止、重置与代际屏障 |
| `safe_l2_fitter.py`、`l2_book_policy.py`、`l2_increment_contract.py` | 基线、迟到 quote 回退/重放、增量资格 | `native/qmt/l2/`；完整状态机迁移，旧 Python 仅作参考 |
| `l2_quantity.py`、`l2_price_grid.py`、`l2_source_clock.py` | 单位、精度、源时间与边界 | `native/qmt/contracts/`、`l2/`；模式显式化，逐边界差分 |
| `realtime/streaming/public_book_projection.py` | GENERATION_ONLY 与 EVIDENCE 两种质量投影 | `native/qmt/projection/`；诊断和公开质量分开 |
| `l1.py`、`l1_pipeline.py`、`l1_source_clock.py` | L1 生命周期、全局源进度、分钟计算 | `native/qmt/l1/`；首版单状态所有者，保留全局进度 |
| `realtime/intraday_quote_bars/` | 单位、两分钟缓冲、竞价、高周期、WAL、一次性发布 | `native/qmt/l1/`、`storage/l1/`；保留 Decimal、事务及发布顺序 |
| `realtime/split_runtime/storage.py`、`l2_audit_store.py` | Bar/异常存储；异常审计不等于全量拟合归档 | `storage/l1/` 保持原语义；新增 `archive/` 完整记录 |
| `gateway.py`、`gateway_service.py`、`gateway_ipc.py`、`realtime/function_public_gateway.py` | 公共池、协议、慢消费者与进程隔离 | `native/qmt/gateway/`；按既有合同替换，不改客户端数据含义 |
| `native/compute.cpp` | 当前为依赖 Python 对象的无状态 pybind11 计算内核 | 保留为旧参考依赖；不把它误当完整原生状态机 |
| `quant/factor_platform/`、`quant/data_platform/`、`historical/` | 其他功能与研究接口 | G0 逐项盘点，先以兼容适配器保留；不得随主链重写删除 |

上表未写前缀的 Python 文件位于 `realtime/split_runtime/`。完整功能清单必须以 `contracts/realtime/legacy/legacy_contract_inventory.json`、`stable_front_contract.v1.json`、启动入口和消费者清单交叉核对，不以本表代替完整盘点。

公开兼容面包括既有地址/路径/帧与业务含义，以及 `/ws/raw`、`/ws/l2-book`、`/ws/bars`、`/api/v1/realtime/raw/replay`、`/api/v1/realtime/bars/history`。新增拟合历史查询使用独立、版本化接口，不挤占原有 Bar 查询。旧 HTTP/WS、历史读取、因子与研究接口各自登记“原生替换 / 保留适配 / 独立业务变更”，不能留下无实现归属的条目。

## 3 新代码结构与依赖边界

建议在原仓库增加 `native/qmt/`，避免与现有 `native/compute.cpp` 混用。以下文件名是首版任务落点；可以在实现时细化，职责与依赖方向不可含混。

```text
native/qmt/
  CMakeLists.txt
  contracts/     event.hpp profile.hpp decision.hpp ownership.hpp
  numeric/       decimal_compat.cpp legacy_history_cost.cpp
  runtime/       dispatcher.cpp shard_worker.cpp bounded_channel.hpp lifecycle.cpp
  transport/     event_transport.hpp local_bus.cpp kafka_bus.cpp
  coordination/  coordinator.hpp local_coordinator.cpp etcd_coordinator.cpp fencing.cpp
  adapters/qmt/  sdk_ingress.cpp bridge_protocol.cpp
  l2/            engine.cpp order_store.cpp price_levels.cpp quote_reconcile.cpp recent_history.cpp
  l1/            engine.cpp source_progress.cpp minute_buffer.cpp auction.cpp rollup.cpp
  storage/l1/    wal.cpp decision_store.cpp sqlite_decisions.cpp postgres_decisions.cpp
  archive/       record_codec.cpp journal_writer.cpp journal_recovery.cpp manifest_store.cpp clickhouse_ingest.cpp import_ledger.cpp
  storage/       local_objects.cpp s3_objects.cpp ceph_health.cpp sqlite_manifest.cpp postgres_manifest.cpp
  projection/    book_projection.cpp bar_projection.cpp
  query/         parquet_export.cpp historical_query.cpp clickhouse_query.cpp
  gateway/       public_codec.cpp public_routes.cpp publication_fence.cpp slow_consumer.cpp
  batch/         task_manifest.cpp partition_executor.cpp deterministic_reduce.cpp
  apps/          core/ source/ coordinator/ gateway/ archive/ replay/ verify/
verification/native/
  profiles/      business/ deployment/ performance/
  fixtures/      manifest.json goldens/
  oracle/        export_trace.py
  tests/         l2/ l1/ archive/ clickhouse/ ceph/ gateway/ cluster/ integration/
  schemas/       trace.schema.json report.schema.json
  reports/       README.md
deploy/
  standalone/    cluster/    two_node_lab/    ceph/    clickhouse/
docs/architecture/diagrams/20261130/
```

依赖方向为 apps → runtime/transport/coordination/adapters/storage/gateway → l2/l1/projection → contracts/numeric。领域状态机不依赖网络客户端、数据库连接、Python 对象、线程池或墙钟；I/O 结果以有序控制事件回送。L1 和 L2 共用只读合同与数值工具，不共享可变状态或统一业务恢复基类。

拟建程序为 qmt-core、qmt-source、qmt-coordinator、qmt-gateway、qmt-archive、qmt-replay、qmt-verify；同一领域库链接到单机与集群运行包。SDK 节点可保留 Windows，计算节点按 C++ 工具链支持 Windows/Linux；跨平台浮点、Decimal、序列化须差分验证。Kafka/etcd 等基础设施按其选定版本的平台要求部署，首选受支持的 Linux 服务环境，不假定它们与 QMT SDK 必须同 OS。CMakePresets、依赖锁、编译身份和迁移工具进入发布清单。

已确认公共依赖为 rigtorp SPSCQueue（Boost.Lockfree 对照）、libmpdec、Asio/Beast、Arrow/Parquet 及验证工具。standalone 使用 LocalBus、LocalCoordinator、本地 journal/SQLite/Parquet 与 ClickHouse；cluster 增加 Kafka/librdkafka、etcd、PostgreSQL 决策及 manifest 服务、独立 Ceph RGW 集群。通过接口选择实现，不在领域 step 内分支判断机器数；单机不承担 Kafka 复制和集群协调成本。[librdkafka 官方项目](https://github.com/confluentinc/librdkafka)

既有 L1 ClickHouse 路径保留，L2 使用独立历史表、导入任务与保留策略。DuckDB 降为可选离线工具，不要求部署两套正式查询入口。SQLite 只用于本机事务库，禁止多台机器同时打开 SMB/NFS 上的 WAL 数据库；cluster 通过事务服务访问 PostgreSQL。纯单机的 ClickHouse 可运行于同一物理主机的受支持 Linux 虚拟机，CPU/RAM/I/O 纳入单机总预算；这不构成主机级冗余。共享内存仅用于同机通道。[SQLite WAL 限制](https://www.sqlite.org/wal.html)

## 4 事件接口与所有权

统一输入需要同时保留原始身份和执行顺序。建议 Envelope 包含：source/session/generation、trading_day、symbol_id、feed_kind、schema_version、callback_seq、lane_seq、record_index、source_time、ingress_ordinal、origin_id、logical_shard、source_epoch、owner_epoch、route_epoch、payload_ref、profile_hash。不同来源的序号不可合成虚构的全市场业务序号；ingress_ordinal 仅代表被冻结接纳顺序。origin_id 跨重试保持稳定；source_epoch 表示源会话，owner_epoch 表示分片任期，route_epoch 表示路由版本，三者不能互相替代。

业务控制也是可回放输入：SourceProgress、Gap、GenerationChange、SessionBoundary、StorageAck/Failure、HistoryResult、PublishOutcome、StopBarrier、RouteBarrier、OwnerFence。每个控制携带它约束的源前缀或请求 ID，不能从高优先级旁路越过尚未处理的相关事实。

```cpp
// 拟建接口示意；不是现有头文件，也不是可直接编译的完整声明。
StepResult L2Engine::step(const InputEnvelope&, EffectBuffer&);
StepResult L1Engine::step(const InputEnvelope&, EffectBuffer&);
// StepResult: accepted/rejected/no_output、领域原因、状态摘要、零至多个输出。
// EffectBuffer: 拟合归档意图、L1 WAL/决策请求、公开投影与诊断。
// WriterAck: writer_id + durable_prefix + request_id + outcome。
```

Step 可更新当前线程独占状态，但不能直接同步写磁盘或等待网络。L1 需要持久确认时进入显式 pending 状态，由有序 ACK 驱动后续决策；异步化不得改变原有 WAL → 决策预留 → 尝试发布的前置关系。每个来源/标的的 pending 容量有上限，不能以无界任务掩盖慢盘。

同机状态线程之间使用有界 SPSC，明确生产者、消费者、容量及载荷所有权。SDK 并发回调先有序汇合；跨进程/跨机通过 IEventTransport 传递版本化二进制事件，禁止传播普通指针。LocalBus 可传只读 slab handle；KafkaBus 必须编码、校验、去重并验证前缀，网络重复或超时不能变成一次额外业务输入。

队列选型已确认 rigtorp 首选、Boost.Lockfree 对照。W04/T19 使用同样的批次句柄、容量、亲和性、预热、编译选项与饱和轨迹，覆盖单/跨 NUMA、控制消息保留、关闭唤醒、消费者停顿及载荷释放。只使用可失败的有界 try 接口，禁止 SDK 回调在满队列上无限自旋。先证明顺序和生命周期，再比较完整链路 p99/p99.9、CPU、排队年龄及拒绝比例；若 rigtorp 不达门禁，保留报告并按 ADR 重新评估，不通过改变业务容量制造优势。

载荷采用 slab/pool handle 管理：只读输入在最后一个消费者完成后回收；跨线程只传移动所有权或受控只读引用。每个分片的订单、价格层、前像和索引由其状态线程独占。内存池按上限分块增长，避免一次性为 5,500 只股票预分配每只最大订单容量。

业务逻辑容量和物理容量分开。旧实现的订单上限、recent_events 上限及基于 Python 表示的 recent_bytes 淘汰边界必须由兼容计量层复现；不能因 C++ 对象更小就保留更多历史而改变迟到 quote 接受范围。物理预算不足应产生可见的容量故障，不得静默缩减逻辑合同。

公开 L2 最新值合并发生在内部结果记录之后。等价验收先逐个比较内部结果，再在固定读取屏障比较公开最新值；不同操作系统调度下的网络包个数不作为逐包等价依据。

## 5 功能与数据链路图

功能核心在两种模式下相同：接入、确定性计算、L1 持久决策、L2 归档、公开服务和离线验证。standalone 将逻辑分片放到本机线程；cluster 将逻辑分片放到不同节点，节点内部仍用 SPSC。图中的协调线只管理所有权和切换，不承载逐笔市场数据。

```mermaid
flowchart TD
  SDK["唯一活动 SDK 源"] --> IN["冻结接纳与原始身份"]
  IN --> BUS["IEventTransport"]
  BUS --> LOCAL["standalone rigtorp 有界通道"]
  BUS --> LOG["cluster Kafka 与 librdkafka"]
  LOCAL --> CORE["相同 C++20 L2 与 L1 核心"]
  LOG --> CORE
  CO["本地协调或 etcd"] -.-> CORE
  CORE --> E["效果 归档意图 发布决定"]
  E --> ST["journal 与 Parquet"]
  ST --> FS["本地文件或独立 Ceph RGW"]
  FS --> M["SQLite 或 PostgreSQL manifest"]
  M --> CH["ClickHouse 导入校验与查询"]
  E --> D["L1 WAL 与持久决策"]
  D --> PUB["资格校验与发布入口"]
  E --> PUB
  PUB --> GW["HTTP 与 WebSocket"]
  CH --> GW
```

每个 L2 语义步骤产生零至多个输出，先记录完整步骤再做公开最新值合并。持久性按层区分本地落盘、复制确认、远端对象和 manifest 可见性，所有水位按逻辑分片给出；不能把本机写盘成功称为节点故障后仍可用。

```mermaid
flowchart TD
  E["已接纳事实与控制"] --> S["所属逻辑分片执行一步"]
  S --> R["稳定逻辑身份与完整记录包"]
  R --> J["有界队列与节点 journal"]
  R --> P["经 fencing 的公开投影"]
  J --> LD["同步成功 local_durable"]
  LD --> A["Parquet 生成与内容校验"]
  A --> LOCAL["standalone 本地持久文件"]
  A --> CEPH["cluster Ceph RGW 完整对象"]
  CEPH --> RD["所声明故障范围 remote_durable"]
  LOCAL --> M["事务提交 manifest archived"]
  RD --> M
  M --> I["稳定批次导入 ClickHouse"]
  I --> V["记录身份 内容与服务副本校验"]
  V --> Q["queryable 水位与固定快照查询"]
  J -->|"失败或未知尾部"| G["archive coverage 与缺口"]
  I -->|"积压或失败"| L["query coverage 与可见延迟"]
  G --> Q
  L --> Q
```

拟合归档默认保持 ASYNC_ARCHIVE：归档失败不直接改写业务质量。cluster 的输入复制日志是计算前置运输合同，日志不可用时不能假装输入已接纳并计算；SDK 无法背压造成的丢失须记录源 Gap。跨机增加等待和故障场景，因此冻结相同事实/业务控制后要求结果等价，不要求网络时延或故障期间输出数量与无故障单机相同。

### 5.1 两种部署模式与明确的能力等级

| 项目 | standalone | cluster |
| --- | --- | --- |
| 领域计算 | 本机 C++20 分片线程 | 多节点 C++20 分片，节点内仍是本机线程 |
| 通信 | LocalBus 与版本化本机 IPC | Kafka 复制日志与控制 RPC |
| 所有权 | 本机单实例监督器与固定路由 | etcd 协调任期、事务 fencing 与受控切换 |
| L1 | 一个全局进度所有者 | 首版一个活动所有者，可有待接管实例；水平分片另验收 |
| 决策与目录 | 本机 SQLite，保留原 L1 事务语义 | PostgreSQL 服务端事务、同步持久策略与主库隔离 |
| 历史文件 | 本地 journal、Parquet | 节点 journal、Ceph RGW 不可变对象、统一 manifest |
| L2 历史查询 | 本机 ClickHouse，独立 L2 表 | ClickHouse 分片/副本，独立查询资源 |
| 依赖与成本 | 不要求 Kafka/etcd/PostgreSQL 集群 | 增加网络、复制、协调、运维及故障验收 |
| 保证范围 | 单机性能与本机恢复 | 按配置区分多机算力与高可用，不能自动等同 |

cluster 可从两台计算机开始协作，但两台物理机器不足以单独构成容忍任意一台故障的三成员多数派。two_node_lab 可用单控制节点、固定归属和人工恢复；Kafka 两副本且 min ISR=2 时，一台故障会停止相应写入，不能宣传自动高可用。生产自动接管建议至少三个独立故障域部署控制多数派和复制日志；计算节点可按容量增加，PostgreSQL 和对象存储另按各自耐久拓扑配置。把三个容器放在同一物理机器上不增加主机故障容忍能力。[etcd 多数派与容错](https://etcd.io/docs/v3.6/faq/)

已知 9995WX 主机可独立运行，也可成为 SDK 接入加大部分计算的首个节点。新增机器的 CPU、内存、网卡、存储和 SDK 授权未给出，方案不假定所有节点同规格。Windows SDK 与 Linux 基础设施可混合部署；服务发现、传输和编码须跨 OS 验证。

### 5.2 跨机功能部署图

```mermaid
flowchart TD
  SDK["SDK 接入节点"] --> K["Kafka 复制事件日志"]
  K -->|"L2 分片 A"| W1["计算节点 A"]
  K -->|"L2 分片 B"| W2["计算节点 B"]
  K -->|"有序 L1 流"| L1["活动 L1 所有者"]
  C["etcd 所有权与 epoch"] -.-> W1
  C -.-> W2
  C -.-> L1
  W1 --> P["发布资格与路由"]
  W2 --> P
  L1 --> P
  L1 --> DB["PostgreSQL 决策与 manifest"]
  W1 --> AR["journal 与 Parquet 归档"]
  W2 --> AR
  subgraph STORAGE["独立存储故障域"]
    CEPH["Ceph RGW 与 RADOS"]
  end
  AR --> CEPH
  CEPH -->|"完成后登记"| DB
  DB -->|"已提交归档批次"| CI["ClickHouse 导入与校验"]
  CEPH -->|"不可变文件"| CI
  CI --> CH["ClickHouse L2 历史表"]
  CK["ClickHouse Keeper"] -.-> CH
  CH --> H["历史查询与离线任务"]
  DB --> P
  P --> G["客户端网关"]
  H --> G
```

只有一个活动 SDK 源拥有当前订阅 scope，其他节点接收其冻结输入。多机 worker 不能各自向 SDK 重订阅全市场后把结果随意混合。源节点仍可能是吞吐瓶颈和可用性边界；只有 SDK 授权、会话隔离及切换协议已验证后才能配置备用源，供应商未提供的数据无法靠集群补造。

### 5.3 逻辑分片与有序运输

稳定 logical_shard 由固定版本的 symbol→shard manifest 决定，物理映射为 logical_shard→node→worker。可以以 128 或 256 个逻辑分片作为测量起点，它们不是线程数；最终数量在 G0 按热点、日志分区和运维成本固定。扩容移动整个逻辑分片的归属，不直接修改 hash(symbol)%机器数。单只超热点股票仍受单状态所有者上限约束，不能通过拆开其 quote/order/trade 来增加并行度。

同股票的 L2 快照、委托、成交及影响它的控制事件，进入同一有序逻辑流。cluster 首版将一个逻辑分片固定映射到一个 Kafka 分区，接入层完成原规则的交错排序；不得三个 feed 各进一个独立 topic 后按到达时间重新合并。生产者按该流顺序发送，重试也保持顺序。Kafka 不提供跨分区业务总序，事件时间排序更不能取代原接纳顺序。

L1 首版使用独立的单一有序日志流，记录所有股票的 L1 事实、源进度及控制；日志中增加连续 delivery_index 仅用于完整前缀验证，不覆盖供应商原序号。需跨 L1/L2 原子提交的接纳批次用显式事务或可恢复路由清单表达；否则分别报告各 lane 的缺口，不假定多个 topic 写入天然原子。

各逻辑流设定最大帧长、批字节和在途数量，拒绝超限帧；跨机采用认证加密、角色 ACL 和版本协商，凭据不进入记录内容。字段整数宽度、字节序、Decimal/浮点表示及未知字段兼容规则纳入跨平台金样。

复制日志采用固定版本和经验证配置：生产者显式幂等、acks=all；生产 HA 起点 replication.factor=3、min.insync.replicas=2；禁止通过不洁 leader 选举或静默降低副本要求换取“成功”。事务消费者使用 read_committed。配置还需结合所选 Kafka 版本的实际选举/复制行为进行故障验证。[Kafka 生产者配置](https://kafka.apache.org/41/configuration/producer-configs/)、[Topic 配置](https://kafka.apache.org/41/configuration/topic-configs/)

日志复制确认不等同于每台磁盘均已 fsync，也不覆盖所有副本同时断电；报告分别写 replicated_committed 与 local_durable。SDK callback_received、frozen、log_committed、worker_accepted 是四个边界：集群状态机仅处理承诺位置以内的输入；源到日志之间仍可能丢失。重试采用稳定 origin_id 加内容哈希，应用跨会话重发不能只依赖 Kafka 生产者幂等。[Kafka 消息与外部输出语义](https://kafka.apache.org/41/design/design/)

分区消费归属以协调 manifest 为准；首版使用显式分区分配，Kafka group rebalance 不能自行授予业务所有权。接入生产者也必须被 source_epoch/资格屏障约束，旧源重新出现的记录不能仅因进入了日志就获得有效接纳资格。

消费位置的提交不是状态完成证明。L1 需绑定可恢复 WAL/决策前缀，L2 需绑定当前 engine_run 与 live-only 起点；不得自动提交 offset 后尚未处理就故障退出。暂停分区接纳必须保留控制上报能力，队列、日志保留期与重放落后量都设上限。

### 5.4 所有权 任期与旧主隔离

etcd 维护小规模控制元数据：deployment_id、route_epoch、logical_shard、owner_id、owner_epoch、lease 和配置哈希；不存逐笔行情。任期通过条件事务单调递增，不能用客户端墙钟生成。Watch 只作更新通知，激活与接管使用线性一致读/事务，不能凭缓存 watch 判断旧主已失权。[etcd API 保证](https://etcd.io/docs/v3.6/learning/api_guarantees/)

租约过期并不会自动停止旧进程。每次外部效果必须携带 owner_epoch；PostgreSQL 决策/manifest 写入在同一事务中锁定并核验当前 owner 行，旧 epoch 不能写入。发布入口先安装新 fence，拒绝旧 owner 的新结果；认证、ACL 约束 worker 不得绕过入口直接发布或提交 manifest。

接管使用 PREPARING → FENCED → ACTIVE：协调者提出新任期，事务存储、路由及所有对外发布入口完成隔离屏障后，才激活新 owner。跨 etcd、数据库、网关并无免费原子事务，中途失败必须停在未激活状态并幂等续作。无法确认旧发布者已隔离时，不激活第二个发布者；必要时使用运维级主机/网络隔离。etcd 多数派丢失时不产生新 owner，资格无法确认的入口停止发布。

对已发送进网络的旧数据无法撤回，不能承诺跨连接收包严格瞬时切换。新接口携带可识别的代际/水位；既有接口按原稳定前端合同断连重建或排空，不能偷偷增加必填字段破坏旧客户端。

### 5.5 L1 全局进度与可选水平分片

首版 global_owner 按单一有序 L1 流执行，避免跨机调度改变 09:30、11:30、15:00、15:00:03 和清理边界。L1 核心可独立迁移部署位置，但任一时刻只有一个有资格推进全局进度的 owner。

后续 sharded_barrier 模式先证明每股票状态和必要跨股票依赖的分解成立。协调者把源前缀 P 映射为每个相关分片的 target_offset 向量，分片处理完对应事实并报告 processed_prefix 后，才能授权该前缀的封口与持久决策。不能比较各股票本地最大时间取最小值来代替原有源进度，更不能让 idle、超时或空队列伪装成 no-update 证据。

```mermaid
sequenceDiagram
  participant I as 接入与L1有序流
  participant C as L1进度协调者
  participant A as 可选计算分片A
  participant B as 可选计算分片B
  participant D as 持久WAL与决策服务
  I->>D: 提交相关L1事实WAL前缀
  D-->>I: 持久确认前缀
  I->>C: 已确认事实与候选源进度P
  C->>A: 相关事实及Barrier(P)
  C->>B: 相关事实及Barrier(P)
  A-->>C: processed_prefix覆盖P
  Note over B,C: B积压时不得把空闲当作无更新
  B-->>C: processed_prefix覆盖P
  C->>D: 核验fence并预留一次性键
  D-->>C: 持久决定结果
  C->>C: 按原规则授权一次发布
```

慢分片导致等待，缺失分片进入明确的错误/恢复流程；不得由其他节点代填零量 Bar。15:00:03 收尾需排空 cutoff 前已接纳事实，15:40 清理按该源代际及完整屏障执行。若原合同对跨股票发布顺序有要求，由单独发布序列器按原决策顺序输出；分片完成得快不代表可以越过前序决定。

cluster 必须先确认相关 L1 事实/WAL 前缀在声明的故障域内可恢复，再允许决策 reserve。PostgreSQL 采用同步副本落盘确认，故障时不得自动降为异步以保持“成功”；接管只提升已验证覆盖确认前缀的副本。

L1 一次性业务键沿用原合同，不加入 node_id、owner_epoch 或新 deployment_id 来绕过去重。WAL 持久确认后，在共享决策事务中核验 fence 并 reserve；随后至多尝试原合同允许的发送。发送后崩溃而结果未知仍视为键已使用，不因故障接管自动重发。数据库不可用则等待/停止相关发布，不能退回各节点独立 SQLite 预留键。

### 5.6 迁移 接管与恢复边界

```mermaid
flowchart TD
  D["发现故障或请求迁移"] --> F["冻结路由并隔离旧 owner"]
  F --> Q{"有效多数派与写入屏障齐备"}
  Q -->|"否"| STOP["停止接管与不具资格的发布"]
  Q -->|"是"| E["登记新 owner_epoch 与输入切点"]
  E --> T{"状态类型"}
  T -->|"L2 兼容模式"| L2["新实例等待合法基线"]
  T -->|"L1"| L1["恢复 WAL 决策与完整源前缀"]
  L2 --> V["核验资格与就绪状态"]
  L1 --> V
  V --> A["激活新路由与发布"]
  A --> B["旧 epoch 的迟到写入被拒绝"]
```

默认恢复策略为 legacy_live_only：L2 新 worker/新 engine_run 按原重启合同从合法新基线开始，不把 Parquet 十档或旧显示结果加载成实时 Book。跨机模式因此支持并行计算和安全接管，但不承诺 L2 故障期间无间断输出。控制任期变化不伪装成供应商 source_generation 变化，二者独立记录。

自动接管可以为新 owner 选择安全输入切点、记录缺口并等待基线；历史积压可在隔离 replay namespace 重算，不能迟到灌入当前 live 通道。首版扩缩容优先交易日外重新分配；盘中移动使用受控暂停与重启。任意热迁移、完整状态 checkpoint 或热备接续若改变 live-only 恢复合同，须作为独立 recovery_profile 通过完整状态、前像、逻辑历史容量和控制轨迹验证，默认关闭。

L1 接管必须恢复已持久事实、源前缀、决策键和历史引用，只有与已确认发布前缀兼容的状态才可恢复服务。同步复制不能替代数据库主库隔离；不能提升落后副本后丢掉已使用的发布键。[PostgreSQL 同步复制](https://www.postgresql.org/docs/current/warm-standby.html)、[故障切换](https://www.postgresql.org/docs/current/warm-standby-failover.html)

### 5.7 拟合历史与分布式离线计算

实时分片的历史采用共享逻辑记录身份，重试/迁移的 node_id 和 attempt_id 只记诊断。相同 engine_run 的重试不创建新业务记录；因 live-only 重启开始的新 engine_run 则形成独立且可解释的历史区段。L1 发布键与归档 record_id 是不同用途，不能混用。

离线回放/单标的因子可按 symbol×日期窗口分区，任务输入绑定不可变 manifest、Profile、算法版本与预热区间。任务重试写临时产物，协调者按任务 ID/内容哈希一次提交可见结果；热路径无逐任务数据库交互。跨日指标需携带足够前史或已验证状态，不能把每天独立计算后直接拼接。

横截面排名、市场代理及全市场聚合必须经过统一 universe、交易时点/日期与数据质量屏障后再归并，固定排序和数值归约顺序；不能把各节点局部排名拼成全市场排名。首版使用原生分区任务执行器，不引入 Spark/Flink；为后续 ETL、SQL/训练或持续跨流聚合保留稳定日志/Parquet 接口，不直接改写 L2/L1 核心规则。

### 5.8 配置与模式切换

以下为拟建配置接口示意，不是当前可用启动配置。业务 Profile 与 DeploymentProfile 分离：前者固定数值/时间/质量规则，后者选择节点、通道和故障能力；测试必须用同一业务 Profile 对比两种模式。

```yaml
# standalone.yaml
mode: standalone
business_profile: qmt-production-v1
transport: local
coordinator: local
metadata_store: sqlite
object_store: filesystem
history_query: clickhouse
queue_impl: rigtorp_spsc
optional_compute_engines: []
l1_execution: global_owner
l2_recovery: legacy_live_only
archive_policy: ASYNC_ARCHIVE
```

```yaml
# cluster.yaml
mode: cluster
business_profile: qmt-production-v1
transport: kafka
coordinator: etcd
metadata_store: postgres
object_store: ceph_rgw
history_query: clickhouse
queue_impl: rigtorp_spsc
optional_compute_engines: []
l1_execution: global_owner
l2_recovery: legacy_live_only
archive_policy: ASYNC_ARCHIVE
automatic_failover: true
# 开启前必须通过多数派、源隔离、数据库与存储故障门禁
```

启动验证器拒绝能力不符的配置，例如两故障域却声明容忍任意单主机故障、共享网络 SQLite、日志保留短于最大恢复窗口、混用 Profile、无 fence 的自动接管。节点地址、证书和凭据通过部署配置与密钥管理提供，不写入业务输入或测试 fixture。

单机与多机不是在运行中仅翻转 mode 字符串：需冻结输入切点、排空在途事件、迁移已确认 L1 决策和历史清单、校验内容哈希、隔离旧源与发布者，再激活新布局。默认交易日外切换；回到单机先证明容量装得下，保留原一次性键与数据覆盖信息。

## 6 L2 重构任务与逐事件验收

先迁移单位/时间/资格，再迁移订单与价格层，再实现 quote 校准和迟到重放，最后接入质量投影。每一步都输出可比的状态摘要、订单/价位变化、原因集合和输出列表；不能只比较收盘十档。

| 规则 ID | 必须保持的边界 | 代表性现有测试入口 |
| --- | --- | --- |
| L2-01 | source/session/generation、字段版本冲突、重复和序号回退的接受/拒绝及清理结果 | `test_l2_safe_lane.py`、`test_l2_input_projection.py` |
| L2-02 | 交易日、盘中/收盘边界只由源时间决定；触发时间与实际应用时间分别保留 | `test_l2_source_time_only.py`、`test_l2_source_close.py` |
| L2-03 | v1/v2 数量及 working 模式不混用；ID 不经 double；精度与数量上限边界一致 | `test_l2_quantity_contract.py`、`test_l2_working_increment.py` |
| L2-04 | PROOF_GATED 与 USER_APPROVED_WORKING 的增量资格不同；无批准 tick 时不猜价格网格 | `test_l2_price_grid.py`、`test_l2_working_increment.py` |
| L2-05 | 无合法 quote 的等待基线；等于 quote cut 的事件在 working 模式下 quote 优先 | `test_l2_book_policy.py`、`test_safe_l2_fitter.py` |
| L2-06 | 迟到 quote 先回退前像、校准，再按原规则只重放 cut 之后的增量一次 | `test_l2_book_reference_goldens.py`、`test_safe_l2_fitter.py` |
| L2-07 | cut 早于历史下界、前像缺失、逻辑 recent_bytes 淘汰及顺序歧义保持原拒绝/降级 | `test_safe_l2_fitter.py`、`test_l2_book_reference_goldens.py` |
| L2-08 | 订单身份复用、零价、方向错误、未知撤单、容量边界不能被新容器“顺手修正” | `test_safe_l2_fitter.py`、`test_l2_quantity_contract.py` |
| L2-09 | 成交部分引用缺失时，仍可能扣减通过全部检查的已知侧；下溢先检查再变更 | `test_safe_l2_fitter.py`、`test_l2_working_increment.py` |
| L2-10 | 深圳撤单标志及引用组合、缺口后引用有效性、重复事实处理一致 | `test_l2_quantity_contract.py`、`test_safe_l2_fitter.py` |
| L2-11 | GENERATION_ONLY 与 EVIDENCE 分别比较；COMPLETE 不得错误吞掉 diagnostic_reasons | `tests/test_public_book_projection.py`、`test_l2_quality_assessment.py` |
| L2-12 | 输出/无输出、book_sequence、档位顺序、空档、交叉簿、源时间及原因集合一致 | `test_l2_book_reference_goldens.py`、`test_l2_encoded_output.py` |
| L2-13 | live-only 重启等待新合法基线；历史展示数据不得激活实时订单簿 | `test_l2_memory_only.py`、`test_l2_memory_lifecycle.py` |

除显式带 `tests/` 前缀外，本表测试位于 `realtime/tests/runtime/`。这些文件是提取行为的入口，不能据文件名假定已完整覆盖本行全部边界；G0 要补齐用例映射和独立金样。

每个规则至少覆盖正常、恰好等于边界、边界两侧、重复、乱序、重启/代际变化六类适用场景。容量用小上限构造 limit−1 / limit / limit+1，避免测试必须分配数亿订单。组合用例重点覆盖“迟到 quote + 历史刚淘汰”“成交双侧一侧缺失、一侧下溢”“相同 book_sequence 诊断变化”“源进度与控制屏障交错”。

性能实现顺序为：先保留原规则直译通过差分；再替换订单索引/价格层；再减少复制、分配和全表扫描；最后调批次与线程亲和性。每次优化重跑相关金样、差分和热点基准。容器更快但改变遍历顺序、相等价格归并、错误优先级或淘汰时点，均不通过。

## 7 L1 重构任务与持久决策验收

两种模式首版均保留一个活动 L1 所有者和全局源进度流；cluster 可将它独立部署到专用节点，同时 L2 和离线任务分布在其他节点。这已提供实际分布式计算，无需先冒险拆散 L1。L1 水平分片作为显式能力开关，必须实现第 5.5 节的处理前缀屏障并通过差分后才能启用。

| 规则 ID | 必须保持的边界 | 代表性现有测试入口 |
| --- | --- | --- |
| L1-01 | v1 native lots/cny 与 v2 pvolume lots/cny 单位合同；v2 缺失/非法 pvolume 不回退 volume | `test_qmt_l1_native_units.py`、`test_qmt_l1_precise_units.py` |
| L1-02 | Decimal 精确换算与上下文、舍入、指数/null/序列化一致；不得全改 double 或 int128 | `test_l1_precise_pipeline.py`、`tests/test_l1_zero_volume_contract.py` |
| L1-03 | 单个股票无新报价时，其他股票仍可推进合法全局源进度；墙钟不得提前封口 | `test_l1_source_clock.py`、`test_l1_source_sealing.py` |
| L1-04 | OHLC 使用原源时间规则，累计量检查保留原序号规则；分钟窗与边界点归属一致 | `tests/test_l1_snapshot_minute.py`、`tests/test_l1_two_minute_buffer.py` |
| L1-05 | 09:30 竞价标签及零量证据；竞价进入高周期恰好一次 | `tests/test_l1_opening_auction.py`、`test_l1_zero_auction_replay.py` |
| L1-06 | 两分钟缓冲、允许迟到范围、越界隔离和已提交分钟的处理一致 | `tests/test_l1_two_minute_buffer.py`、`test_l1_minute_commit.py` |
| L1-07 | carry-forward 价格与相邻序号 no-update 证据不能互换；scope/units/generation 必须覆盖 | `test_l1_carry_forward_contract.py`、`test_l1_no_update_recovery.py` |
| L1-08 | 11:30 条件尾部、午休、下午零桥接和重启恢复一致 | `test_l1_lunch_resume.py`、`test_l1_pm_zero_continuity.py` |
| L1-09 | WAL group 持久确认在决策之前；写失败、缺口和历史读取失败保留原语义 | `test_l1_wal_minute_commit.py`、`test_l1_io_failure_evidence.py` |
| L1-10 | 一次性决策键先持久预留再发送；发送失败后不能重发已消费键；历史补写不产生新 WS | `tests/test_l1_one_shot_gate.py`、`test_l1_close_delivery.py` |
| L1-11 | 5/15/30/60 分钟使用已提交历史与当前分钟，保留 revision/质量/单位且不跨午休拼窗 | `tests/test_l1_intraday_rollup.py`、`test_l1_committed_history.py` |
| L1-12 | 15:00 边界与 15:00:03 源进度收尾；先排空 cutoff 前已接纳事实，cutoff 后不改 Bar | `test_l1_closing_finalization.py`、`test_l1_close_delivery.py` |
| L1-13 | 15:40 清理及重启决策恢复；不能连带删除 L2 拟合历史或重新发布已用键 | `test_l1_cleanup_recovery.py`、`test_l1_source_recovery.py` |

默认测试前缀同上。数值兼容层先对原实现使用的 Decimal 上下文逐分支冻结，包括精度 128 的计算段、舍入/异常标志、运算顺序及输出表示；不能只验证“误差很小”。L2 中原合同使用的浮点字段也须保留其合法性及比较语义，不一律替换成另一套数制。

L1 回放输入必须包含行情、源进度、Gap、生命周期、历史返回、WAL/决策 ACK 与失败、发送结果，以及所用配置/日历。只保存 quote 无法证明故障路径等价。参考程序与新程序先使用同一确定性 I/O 脚本比较；真实磁盘压力再单独验证实际控制轨迹及其合同。

这里的一次性发布决策不等于客户端恰好一次收包。网络发送后断线可能无法判断对方是否收到；保持原有不重发决策，查询修复与客户端恢复走已有或新增的显式合同，不能通过自动重试改变旧语义。

## 8 拟合数据持久化实现规格

### 8.1 记录、标识与持久边界

拟建 L2FitRecord.v1、L2FitArchiveGap.v1、ArchiveManifest.v1。逻辑 record_id=(engine_run_id, logical_shard, record_seq)，子输出增加 output_ordinal；内容包含业务 Profile/引擎版本、origin_id、输入/控制、接纳与原因、状态摘要、输出及内容哈希。node_id、attempt_id、owner_epoch 是执行诊断，不单独作为重试去重键。engine_run_id 是兼容重启边界，不是每次网络重连都生成新值。

record_seq 在生成语义记录时分配，不在成功写盘后才分配；同 engine_run 的重试保持身份与内容。新进程无法恢复该序列尾部时必须开始显式新 engine_run，不能复用旧键写不同内容。一个无输出决策也有记录。每个 shard 内严格有序，跨 shard 不虚构业务总序；需要全局关联时使用原始身份和已记录的 ingress 顺序。输入引用必须绑定不可变内容哈希、范围及保留策略；上游原始文件删除后仍须满足该记录声明的回放等级。

把历史等级明确分为“仅结果可展示”“输入与控制齐全可重新计算”“存在缺口/未知尾部”。只有十档快照的历史不能声明可重新计算完整订单簿。

### 8.2 journal 与恢复

节点 journal 使用带版本、长度、record_id、校验和的帧；按时间或字节组提交。只有真实同步写成功才推进 local_durable；集群日志复制确认推进 replicated_committed，满足远端存储服务承诺后推进 remote_durable。水位附带故障范围，队列入队、网络发送、复制 ACK 与磁盘同步不能混称 durable。

writer 按逻辑分片/磁盘组分配；ACK 携带 shard→prefix 向量和 owner_epoch。同 shard 的写入归属变更须先封存旧任期前缀、安装共享存储 fence、再激活新 writer。未接管节点上的文件只证明本机保留，不能被其他节点从路径名推定已复制。

异常恢复只截断最后一个未完成尾帧；中部 CRC 错误、缺失 segment、同 ID 异内容必须隔离并报告覆盖缺口，不能跳过后宣布完整。同步 ACK 的耐久承诺以文件系统、设备缓存及断电保护实际保证为边界，需目标机故障测试。

默认 ASYNC_ARCHIVE 不阻塞既有业务发布。队列满时记录可恢复的缺失区间，健康转 DEGRADED，恢复后先补交缺口标记再继续正常记录；控制/缺口计数本身采用固定有界空间，连续区间合并。进程突然崩溃可能丢失内存中的 generated 高水位和缺口计数，因此必须允许“最后确认前缀之后尾部未知”，不能伪造精确丢失条数。

DURABLE_BEFORE_PUBLISH 是独立发布策略：standalone 明确等待 local_durable；cluster 要指定 replicated_committed 或满足所声明主机故障范围的 remote_durable，不能只等待 worker 本地盘。它不保证 SDK 尚未进入输入日志的数据可恢复。默认 ASYNC_ARCHIVE 仍保留未确认尾部的 RPO，并在节点损坏时报告可能扩大到尚未复制区间。

### 8.3 Parquet 与 manifest

归档流程为：读取已确认记录范围 → 写 Parquet 并 close footer → 校验行数与哈希 → 发布不可变文件/对象 → 事务提交 manifest。standalone 使用本地文件持久流程和 SQLite；cluster 使用对象存储加 PostgreSQL manifest，先确认完整对象可读及服务耐久承诺再登记。对象存储不依赖本地 rename，也不从 LIST 结果推断提交状态；上传成功而 manifest 未提交的孤儿对象通过对账回收。[Parquet C++](https://arrow.apache.org/docs/cpp/parquet.html)

默认按交易日、feed/record kind 和有限 shard bucket 分区，不能每个股票、每次 flush 都写一个小文件。文件目标大小、row group、压缩算法在全量样本上测定。合并产生新文件并事务切换 manifest generation，旧文件待活跃读者退出后删除；同一逻辑记录不可因新旧文件同时可见而重复。

record_id 与内容哈希实现同键同内容幂等、同键异内容隔离。单机 SQLite 和集群 PostgreSQL 使用同一逻辑 manifest 合同，事务核验 owner_epoch、范围重叠与 generation；只登记文件范围，不必为每条 tick 建数据库行。历史文件键唯一且不可变，事务切换 active generation。ClickHouse 后台合并不能替代即时唯一性检查。

查询返回 coverage、缺口/未知尾部及 generated、local_durable、replicated_committed、remote_durable、archived、queryable 各层分片水位；queryable 专指所服务 ClickHouse 副本通过校验的可查询前缀。不适用的层明确为 N/A。分页绑定业务 Profile、数据集和 manifest snapshot，跨节点也不得跳行/重复。source_time、logical_shard、record_seq、output_ordinal 可作为稳定展示排序，但不声称是全市场业务总序。

保留策略独立管理 raw、journal、Parquet、manifest 与 L1 日内清理。journal 只有在归档校验、manifest 提交及所需恢复窗口满足后才能清理；集群还须覆盖复制滞后、最慢合法消费者与节点重建窗口，不能删除唯一可恢复副本；删除输入材料前更新可重算等级。磁盘水位不足优先限制查询和压缩临时空间，所有不可恢复丢失均进入 coverage。

### 8.4 故障验收表

| 故障点 | 预期结果及判定 |
| --- | --- |
| 入队前/后、同步前进程终止 | 未确认尾部可丢失；durable 不前进；未知尾部不能标完整 |
| 同步成功后、ACK 送达前终止 | 恢复扫描找回有效已持久数据；重试不重复，确认不越过缺口 |
| 半帧、末尾 CRC 错、中部损坏 | 区分可截断尾部与中部隔离；不把坏数据作为有效结果 |
| 磁盘满、同步失败、writer 卡顿、队列溢出 | archive_health 与缺口可见；默认模式不直接改变数值/业务质量 |
| Parquet 未 close、文件已发布但 manifest 未提交 | 查询不可见；恢复清理或幂等续作，不虚增 archived 水位 |
| manifest 已提交但文件丢失/哈希不符 | 查询显式报不完整/错误；禁止返回伪完整区间 |
| 合并期间查询和重试 | 固定快照分页无重复、无漏项；旧读者仍可读其快照 |
| 同 record_id 不同内容 | 隔离并告警；不做 last-write-wins |
| L1 清理、重启、L2 新源代际 | 归档历史按自身 TTL 保留；旧历史不激活 live Book |
| 主机掉电/存储设备故障 | 在隔离验收盘上测试；报告实际耐久边界，不能由 kill-process 替代掉电测试 |

### 8.5 ClickHouse L2 入库与精确查询

L2 历史使用独立数据库/表族：fit_runs、fit_records、book_outputs、input_controls 和归档批次映射。L1 原有表及清理规则保持兼容；L2 TTL 不复用日内清空逻辑。规范载荷与原数值表示完整保留，Decimal 查询列超过范围时不能静默截断或转为 double。分区采用受控交易日/月粒度，排序与去重键包含完整逻辑身份，禁止按 symbol 加时间覆盖历史。

导入任务只读取已提交 manifest 的不可变记录范围；ingest_batch_id 由数据集、run、分片、逻辑范围和 schema/Profile 确定，并登记预期内容哈希。归档物理合并不产生新的业务批次。一个逻辑范围只能有一个有效内容版本；导入台账通过事务约束范围重叠、身份及 owner_epoch，避免为每条 tick 写一行 PostgreSQL。

台账状态为 PENDING → INGESTING → VERIFIED → QUERYABLE，冲突转 QUARANTINED。每个表/目标分片的子批次保持固定切分、内容和重试身份。使用同步确认的批写；若采用 async_insert，必须等待完成确认。不能把 Distributed 表的后台排队成功当作全部目标已写入。写入成功但回执未知、或台账更新前进程崩溃，均按相同身份核验并重试；不声明跨库 exactly-once。[ClickHouse 事务边界](https://clickhouse.com/docs/concepts/features/operations/insert/transactions)

数据库内允许存在相同内容的重试副本，正式 API 必须通过 FINAL 或已验证的等价逻辑按完整 record_id/output_ordinal 去重。入库前核验规范归档内容；写入后按批次校验逻辑记录数、缺失身份及规范内容摘要，同键异内容不得标为 VERIFIED。使用 ReplacingMergeTree 只是候选物理实现，后台 merge 不能充当即时唯一约束。[ReplacingMergeTree](https://clickhouse.com/docs/concepts/features/operations/update/replacing-merge-tree)

查询服务固定 manifest generation、QUERYABLE 批次集合和每分片前缀。分页采用稳定键游标，不能靠 OFFSET 跨变化数据翻页；先筛已提交批次再精确去重。查询副本必须满足所需前缀，掉线或回滚后重新验证；落后、缺片或校验错误要等待、换合格副本或显式失败，不报伪完整结果。归档覆盖与查询覆盖分别返回，ClickHouse 故障不回退 archived，但可以降低当前可查询能力。

提供从 Parquet 重建隔离 ClickHouse 表集的工具：按记录身份/哈希核验、补齐全部必需表、校验覆盖，然后受控切换查询 generation；原快照读者完成后再回收旧表集。ClickHouse TTL 不先于承诺查询期限，归档保留也要覆盖重建窗口。历史新鲜度统计从结果生成到 VERIFIED/QUERYABLE，包含文件成批、上传、导入、校验和副本等待全过程。

单机服务纳入整机预算。集群复制表配套 ClickHouse Keeper、多副本布局及读写确认策略；Keeper 与 etcd 各管自己的状态，不互相替代。分片、批大小、导入并发、merge、查询和副本恢复均设限额，与核心拟合资源隔离。[复制表配置](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/replication)

### 8.6 Ceph RGW 部署与验收

cluster 使用独立 Ceph RGW 存储集群，standalone 使用本地 Parquet。部署手册交付 MON/MGR/OSD/RGW 角色图、CRUSH 故障域、池副本与 min_size、RGW 入口、权限、配额、告警、备份及恢复步骤。生产初测以三个存储主机、三成员 MON、多 RGW、跨主机三副本和 min_size=2 为起点；容量和故障域不足时不得以该配置声明生产高可用。

S3ObjectStore 适配必须验证单次/分片上传、回执丢失后重试、完整对象读回与应用哈希、对象缺失、超时、权限及生命周期行为。上传完整并满足声明耐久边界后才允许 PostgreSQL 登记 manifest。存储上传不能与目录事务假装原子；孤儿对象和未完成 multipart 由对账任务清理，清理前排除有效 manifest 与活动读者引用。[Ceph RGW API](https://docs.ceph.com/en/latest/radosgw/s3/)

容量表分列原始/可用容量、三副本或 EC 放大、RGW/元数据、预留重建空间、journal 与 ClickHouse 副本、合并临时空间和备份。当前用户提供的 200 TB 不能直接当作 Ceph 可用容量。按真实盘型、网络和设备断电能力测稳定写入、远端确认 p99、恢复读写及 N−1 情况；恢复限流不能导致已承诺对象被提前回收。

T21 至少覆盖 RGW 退出、OSD/整台存储主机故障、MON 少数派、网络隔离、nearfull/full、恢复回填及恢复中继续归档。每个场景记录已确认/未确认边界、可读完整性、RPO/RTO、manifest 对账、查询水位和实时核心尾延迟。主机故障证明不能用同主机杀容器替代。[Ceph 故障域放置](https://docs.ceph.com/en/latest/rados/operations/crush-map/)

## 9 单机与集群资源规划

### 9.1 线程与数据规模

以实际订阅 manifest 中的股票数 N 为准，N 不少于 5,500；SDK 回调数、回调内记录数、规范化事件数和编码字节分别计量。不得把“一次含多只股票的回调”当成“一条事件”，也不得把 5,500 个事件误读成 5,500 只股票。

9995WX 单机测 L2 16/32/48/64 状态线程及单分片基线；集群按每台机器实际资源选择线程数，以固定逻辑分片做加权放置。热点可独占分片，但单股票状态不并发修改。L1 global_owner 单独预算，跨机日志、writer、查询与压缩增加网络和 CPU 开销。节点数增加不保证线性提速，源接入、L1 所有者、日志分区、共享存储均可能形成上限。

测试记录 Windows 版本、processor group、NUMA 拓扑、内存条通道和亲和性策略。Windows 高线程数调度需遵守 processor group 的 API 语义，不能用单个 64 位掩码默认覆盖全部逻辑处理器。[Microsoft 处理器组文档](https://learn.microsoft.com/en-us/windows/win32/procthread/processor-groups)

队列容量由真实到达曲线减去服务曲线的最大积压量加余量确定，同时限制条数、字节和最老年龄。对热点 shard 单独测，不用全市场平均吞吐掩盖单股票堵塞。控制事件与其依赖前缀保持顺序，保留停止和故障上报能力。

### 9.2 内存预算

现有默认每股票 max_orders=100,000，5,500 只对应 550,000,000 个潜在订单槽。假设订单本体 64/128 B，仅本体就是 35.2/70.4 GB，尚未包含哈希索引、价位、前像、Decimal、队列、输入载荷和副本。这只是容量敏感性计算，不是当前实际占用。

现有每股票 recent_bytes 默认 262,144，5,500 只约 1.343 GiB 的“逻辑表示配额”；该值不等于物理 RAM。物理上限要对所有状态、缓存和进程求和，同时保留系统与文件缓存余量。

建议初测总进程内存上限取实测可用物理内存 M 的 75%，另留 25% 给操作系统、文件缓存和突发余量；这是待 G0 固定的起点，不能用超过该预算的等价状态偷偷降采样。若真实状态无法装入，先优化表示和配置证据，再调整目标，不将删订单或缩历史当性能收益。

### 9.3 磁盘计算

估算公式：日增量 = N × 每股票各 feed 合计平均事件率 × 每事件输入/决策/输出实际平均字节 × 活跃秒数。以下假定 N=5,500、平均每事件总计 1,500 B、每日 14,400 秒，使用十进制 GB/TB，均为未压缩敏感性示例，不是市场实测。

| 合计平均事件/股票/秒 | 全市场事件/秒 | 连续写入 MB/s | 单日 TB |
| --- | --- | --- | --- |
| 10 | 55,000 | 82.5 | 1.188 |
| 50 | 275,000 | 412.5 | 5.940 |
| 100 | 550,000 | 825.0 | 11.880 |
| 300 | 1,650,000 | 2,475.0 | 35.640 |

不能拿峰值率乘全天得到实际日增量，也不能预设压缩比。最终预算分开计原始数据、journal、Parquet、临时合并副本、manifest/索引、L1 旧存储与备份，并使用磁盘实际可用空间。热 journal 优先使用实测同步写稳定的存储卷；冷历史按容量组织。若 200 TB 是同一慢阵列，目录分开并不会产生 I/O 隔离。

容量报告同时给单机基线、相同总核心数分布部署、增加总资源后的扩容结果，分开说明收益来源。估算每节点网络时计入口、broker 副本、worker 消费、输出、归档上传、查询和重建流量。例如某链路实测载荷 825 MB/s 已相当于 6.6 Gbit/s，尚未计协议与复制开销；不能只看网卡标称速率。允许单 worker 故障的集群还要预留接管容量与重建带宽，正常态满载不等于 N−1 可用。实时资源优先，历史/批任务按节点与集群双层限额。

## 10 可直接拆分的实施工作包

每个工作包必须带设计说明、实现、对应测试、可重现报告和回退边界。先通过行为差分再做性能优化；切换前旧服务继续作为独立参考与可回退实现。表中状态均为待实施，文档完成不代表任一代码工作包完成。 具体执行顺序、每阶段进入/退出条件和签收模板见第 17 节 P0—P10；工作包和测试编号继续沿用。

| 工作包 | 前置 | 具体交付物 | 合入/阶段门禁 |
| --- | --- | --- | --- |
| W01 基线与功能合同 | 无 | supported_profiles、功能路由清单、SDK/硬件清单、输入与配置哈希、G0 性能目标 | 每个保留功能有归属；全部未知项登记；参考提交可复现 |
| W02 原生工程骨架 | W01 | CMakePresets、依赖锁、核心及服务程序骨架、错误/日志/构建身份 | 目标 Windows/Linux Release 可构建；业务库无 Python/数据库依赖 |
| W03 轨迹与差分工具 | W01、W02 | oracle export、canonical trace、golden fixtures、diff/report schema | 已知错例能失败；首个差异定位到事件、状态字段和规则 ID |
| W04 事件接入与运行时 | W02、W03 | Envelope、SDK 适配、bridge、dispatcher、rigtorp/Boost 对照、屏障、关闭协议 | 单源所有权、无悬空载荷、无静默丢失、顺序与缺口合同通过 |
| W05 L2 完整状态机 | W03、W04 | 单位/资格、订单/价位、前像、quote 回退重放、输出投影 | L2-01 至 13 全通过；全部支持 Profile 零未解释差异 |
| W06 L1 数值与窗口 | W03、W04 | Decimal、源进度、竞价、两分钟缓冲、午休、高周期 | L1-01 至 08、11/12 的计算轨迹与金样通过 |
| W07 L1 持久与发布 | W06 | WAL、ACK、决策键、历史读写、失败恢复、清理 | L1-09/10/13 及全链路通过；重启不重复发布 |
| W08 L2 journal | W04、W05 | record/gap 合同、writer、组提交、恢复扫描、水位与健康 | 所有输出/无输出可对账；损坏和慢盘故障表通过 |
| W09 归档与历史查询 | W08 | Parquet、事务 manifest、ClickHouse 导入台账/水位/精确分页、coverage、TTL | 幂等/冲突/合并/文件缺失及 T20 通过；历史不激活 live Book |
| W10 网关与功能适配 | W05、W07；历史接口另依赖 W09 | 原有 HTTP/WS、raw、Bar、Book、历史与研究功能适配 | legacy inventory 全项验证，慢消费者不阻塞核心 |
| W11 全市场性能优化 | W05 至 W10 的相关链路就绪 | 索引/池/批次/线程对照、全市场混合负载报告、资源配额 | G5 绝对指标达标；质量和输出量不因优化减少 |
| W12 故障与稳定性 | W07 至 W11 | 崩溃/存储/源代际/慢客户端矩阵、内存与竞态报告 | 无未解释状态差异；明确 RPO/恢复边界；长稳无持续泄漏 |
| W13 影子与切换工具 | W10、W12 | 单源旁路影子、隔离决策库、切换/回退脚本、运行手册 | 真实交易日通过；切换演练可回退；未满足条件不得放量 |
| W14 发布证据与收尾 | W13；cluster 另需 W21 | 版本清单、验收总表、风险与已知限制、最终功能归属 | 所有必选门禁 PASS，证据可追溯，未完成项不藏在备注中 |
| W15 双模式传输与输入日志 | W01 至 W04 | LocalBus/KafkaBus、稳定身份、同股票多 feed 有序流、复制确认与重试 | 运输乱序/重复不改变业务；单机启动不需要集群依赖 |
| W16 协调与 fencing | W15 | etcd/local coordinator、epoch、路由屏障、源及发布资格 | 旧 owner 暂停恢复后不能继续有效写入；少数派不接管 |
| W17 共享决策与归档 | W07 至 W09、W16 | PostgreSQL 事务适配、同步耐久、Ceph RGW 部署/适配、共享 manifest | 迁移保留原一次性键；同键幂等、对象缺失和主库切换正确；T21 存储故障通过 |
| W18 跨机 L2 执行 | W05、W15 至 W17 | 逻辑分片放置、节点接纳、受控重启/迁移、负载指标 | 双模式同输入差分；live-only 边界与故障缺口不被掩盖 |
| W19 L1 集群运行 | W07、W15 至 W17 | 有序 L1 日志、单活动 owner、持久前缀恢复、备用接管 | 全局源进度与已用发布键不回退；可选分片需另过 barrier 门禁 |
| W20 分布式离线任务 | W09、W15 至 W17 | 输入 manifest、任务幂等、预热与全局归并 | 分区结果与单机等价；横截面排名不能局部拼接 |
| W21 集群验收与运维 | W18 至 W20 | 多机性能、网络分区、故障域、升级和双向模式迁移 | T11 至 T21 相关负载通过；所声明高可用范围有故障证据 |

建议每个 W 拆成若干可审阅 PR：合同与金样 → 直接迁移 → 接入 → 优化。不得提交一个无法定位差异的整库替换。W05 和 W06 可在共同合同稳定后由不同实现者并行开发，但各自独立状态与验收，合入仍须分别通过门禁。

阶段映射：G0=W01，G1=W02/03/04，G2=W05，G3=W06/07，G4=W08/09/10；G5S=W11/12，G5C=W15 至 W21 的集群验证；G6=W13/14。单机可先按 standalone 范围签收，cluster 必须完成相应新增工作包，不能把“接口兼容”当作已实现分布式。此前 104—185 有效人日只覆盖原单机粗估，双模式新增开发与运维成本在 G0 重新估算。

```mermaid
flowchart TD
  G0["G0 合同与双模式接口冻结"] --> G1["G1 原生核心与差分工具"]
  G1 --> L2["G2 L2 等价"]
  G1 --> L1["G3 L1 等价"]
  L2 --> G4["G4 持久化 网关 功能兼容"]
  L1 --> G4
  G4 --> S["G5S 单机性能与故障"]
  G1 --> C["W15 至 W17 日志 协调 共享存储"]
  C --> D["W18 至 W20 跨机计算 L1屏障 离线任务"]
  G4 --> D
  D --> T["G5C 多机差分 分区 故障与容量"]
  S --> R["G6 所选模式影子与切换"]
  T --> R
  R --> A["按能力范围独立签收"]
```

## 11 验收环境与负载矩阵

验收分为离线确定性、目标机性能、故障恢复和真实交易日四类。参考程序与候选程序必须绑定各自提交/构建哈希，使用相同业务配置和输入。不能把候选读一份数据、参考读另一份 SDK 实时数据称为差分。

| 负载 ID | 输入与运行方式 | 核心验收目的 |
| --- | --- | --- |
| T01 独立金样 | 人工可推导的边界轨迹，覆盖全部规则 ID | 防止把旧代码错误或 oracle 提取错误直接复制为真理 |
| T02 固定历史差分 | 完整行情、控制、I/O 结果与配置；逐步执行 | 接纳、状态、输出、持久和发布决定零未解释差异 |
| T03 真实全市场全天 | N≥5,500，所有声明 feed；覆盖开盘/午休/收盘 | 实际吞吐、热点、深簿、内存峰值、存储日增量 |
| T04 突发开环 | 原始到达计划 1×、2×；保留 source_time，不改业务时钟 | 排队、尾延迟、恢复速度；报告实际接纳/拒绝/缺口 |
| T05 偏斜与深簿 | 实测热点分布加明确标为合成的极端热点/订单集 | 检验单 shard 上限、迟到重放和逻辑容量 |
| T06 全链并发 | 拟合+L1 WAL+L2 归档/ClickHouse 导入合并+慢客户端+限额查询；cluster 叠加 Ceph 恢复 | 防止仅计算内核快、真实链路被 I/O 拖垮 |
| T07 故障矩阵 | 指定帧/事务/ACK 边界终止、慢盘、满盘、损坏、源重置 | 耐久、水位、恢复、一次性发布、错误隔离 |
| T08 连续运行 | 离线多日重放至少 72 小时；包含跨日清理 | 对相同稳态窗口比较活跃对象与内存，不只看最大 RSS |
| T09 真实影子 | 至少 3 个完整交易日，且包含实际高负载时段 | 真实 SDK 行为与完整功能；3 天只是首版最低门槛 |
| T10 增长余量 | N_test=max(6,000, ceil(1.2×N)) 的显式合成扩容集 | 容量余量，不冒充真实市场覆盖或生产吞吐证据 |
| T11 部署等价 | 同一业务 Profile/轨迹在单机、单节点 cluster、2/3+节点运行 | 零未解释领域差异；配置切换不改变算法 |
| T12 运输故障 | 重复、乱序、丢包、重连、ACK 丢失、日志截断/过期 | 原身份去重、前缀不越洞、不可恢复缺口可见 |
| T13 所有权故障 | 旧 worker 长暂停后恢复、etcd 少数派、路由 watch 延迟 | 旧 epoch 写入被拒绝；无双主有效发布 |
| T14 分片迁移与接管 | 杀 worker/主机、盘中受控重启、扩缩容 | 默认 L2 等新基线；L1 已用决策键保留；无假恢复 |
| T15 L1 全局屏障 | 一个股票停更、一个分片积压/掉线、收盘 cutoff | 不把 idle 当零量证据；全局进度不能超前 |
| T16 共享存储故障 | PG 同步副本失败/主库切换、对象上传与 manifest 半完成 | 不丢已确认决策；无双主库写入；coverage 正确 |
| T17 分布式批计算 | 窗口跨日、分区重试、缺少 universe 成员、归约顺序变化 | 与单机任务一致，预热/横截面/幂等正确 |
| T18 双向迁移与 N−1 | standalone↔cluster、节点数变更、升级/回退、单故障域丢失 | 格式/键/容量可衔接；高可用能力按实际故障域签收 |
| T19 队列对照 | 相同载荷/容量/编译器下 rigtorp 与 Boost；满队列、空闲唤醒、关闭和 NUMA | 顺序/生命周期无误；比较端到端尾延迟、CPU 和拒绝，rigtorp 为首选而非预定性能赢家 |
| T20 ClickHouse 历史 | 重复及未知 ACK、超去重窗口重试、半批写入、副本落后、冲突、合并和重建 | 精确查询无重复/漏项；水位不虚进；Parquet 重建可对账；L1 清理不删 L2 |
| T21 Ceph 故障域 | RGW/OSD/主机故障、网络分区、容量告警、恢复流量、上传与目录半完成 | 声明故障范围内已确认对象可恢复；缺失/损坏可见；资源与恢复预算达标 |

T04 的加速回放会改变实际存储 ACK 到达与压力；固定脚本差分和真实压力分别报告，不能因调度不同就随意豁免业务差异。必须先检查已接纳事实及控制轨迹是否相同，再判断状态机不一致还是压力导致的合法缺口。

开环测量包括源到日志、复制、消费、队列、计算、持久与发布；单机与集群分别报告。单调时钟只可在同一主机内直接做差，跨主机不能直接相减各自 monotonic 值；使用同机闭环探针或经验证的 PTP/NTP 时钟并报告误差上界。外部客户端另报网络与消费时间，不能把分布式额外耗时从总延迟中剔除。

先跑 W03 的差分自检，再跑 T01/T02，随后 T03/T04/T06，最后故障和长稳。语义失败立即阻断性能“通过”；性能不达标可以继续调优，但不得通过降质量、采样、少记录或扩大历史淘汰来达标。

## 12 验收指标与判定规则

### 12.1 必须达成的硬门禁

| 指标 | PASS 条件 |
| --- | --- |
| 领域等价 | 所有必选 Profile、规则与负载中，零未解释差异；差异报告能定位首个不同输入及状态 |
| 功能完整 | legacy inventory 与实际消费者清单的必选项全部有实现、有验证 |
| 数值与序列化 | Decimal、单位、ID、null、时间、数组顺序及公开字段按合同比较；不得统一套浮点 epsilon |
| 输入与输出对账 | 接纳事实均已处理或明确在途/失败；预期内部输出、无输出决策和归档记录逐项对应 |
| 默认存档隔离 | 相同事实与业务控制下，开关存档不改变拟合数值、业务质量和原发布决策 |
| 持久与查询 | durable 只在同步后前进；coverage 不越过缺口；查询重试/合并无逻辑重复 |
| 生命周期 | L1 决策恢复不重发；L2 重启不从旧展示簿恢复实时状态；源所有权不重叠 |
| 资源 | 无无限增长队列；达到容量时行为可解释；无未修复内存错误/竞态及持续泄漏 |
| 发布准备 | 影子、切换、回退、数据格式兼容、运行手册与告警均有实测证据 |

可忽略字段仅限预先登记的 telemetry、进程 ID，以及有一一映射的运行实例标识。业务原因若本来是集合可按合同规范化；若本来是有序列表必须比较顺序。不得在看到差异后新增忽略规则来消除失败。

### 12.2 性能预算的初始提案

下表为 standalone 的初始预算；cluster 单独登记源回调至复制日志、worker 处理、跨机发布、同步事务与恢复预算，不沿用单机毫秒目标。可先以 cluster L2 接纳至网关可见 p99≤25 ms、p99.9≤100 ms 作为试验目标，最终由真实网络/磁盘和业务时限冻结。下列数值仅用于启动 G0 讨论和首轮测量，不是用户已经批准的 SLA，更不是 9995WX 已实测能力。G0 必须把最终值、统计窗口、样本数、负载与冷/热状态写入 `performance_targets.json` 并冻结；目标缺失时结果是 UNVERIFIED，不能 PASS。若既有合同要求更严格，采用更严格值或显式业务版本变更。

| 项目 | 首轮建议目标 | 测量边界 |
| --- | --- | --- |
| L2 状态延迟 | p99≤1 ms，p99.9≤5 ms | 冻结接纳完成至该事件状态/输出就绪，包含分发排队 |
| L2 网关可见延迟 | p99≤10 ms，p99.9≤30 ms | 接纳至对应最新值可供网关读取；另测远端消费 |
| L1 决策延迟 | p99≤200 ms，p99.9≤1 s | 触发合法源进度的输入被接纳至对应持久决策完成，包含相关前缀排空和 WAL 确认 |
| 正常负载完整性 | 1×完整日无非预期接纳丢失、无归档缺口 | SDK、规范化、状态、归档、公开投影全链对账 |
| 峰值余量 | 实测最忙连续 60 s 的到达轨迹按 2×持续 60 s；停止增压后积压在 60 s 内排空 | 分别报告是否达到无缺口目标，不能只给平均 events/s |
| L2 journal 组提交 | 以 5 ms 或 4 MiB 先到者作为测试起点 | writer 队列+写入+同步全部计时，不把 5 ms 当 RPO |
| 未确认归档年龄 | 正常负载 p99≤100 ms；1 s 进入告警/DEGRADED 候选阈值 | 同时报条数/字节及最大值；异常可超阈值但不得隐藏 |
| 历史查询新鲜度 | 正常负载 p99≤60 s | 内部结果生成至 ClickHouse 校验后 queryable；另报 manifest archived 延迟 |
| 内存 | 全部应用进程合计≤0.75×实测可用物理内存 M | 同时报 commit/working set、池高水位和系统余量 |
| 恢复 | 恢复耗时必须测出并在 G0 固定目标 | 分开报告 L1 可恢复状态、归档恢复及 L2 等新基线 |

归档“正常负载无缺口”是上线目标，默认 ASYNC_ARCHIVE 在过载/崩溃时允许的明确缺口是故障合同，两者不矛盾。若实测不能同时满足实时延迟与无缺口，应先改进队列、批写、布局和磁盘，不将故障退化状态描述为正常通过。

集群还报告每节点/分片事件率、复制落后、网络吞吐、broker 水位、barrier 等待、owner 变化、接管 RTO、各层 RPO 和单点瓶颈。每个性能报告必须同时给 accepted/processed/rejected/gap、输出数、质量分布、有效 events/s、编码 MB/s、p50/p95/p99/p99.9、最老队列年龄、CPU、内存、分配次数、I/O 确认、压缩率和查询滞后。比较关闭/开启归档、不同 shard 数和后台负载，保持相同输入与业务容量。

### 12.3 失败与未验证状态

状态使用 NOT_STARTED、RUNNING、PASS、FAIL、UNVERIFIED；离线 PASS 与真实交易日 PASS 分列。缺输入、目标未冻结、SDK 未覆盖全市场或硬件不符均为 UNVERIFIED，不是跳过即通过。必选用例 FAIL 或 UNVERIFIED 阻断发布；非必选项需明确范围和原因。

验收器建议退出码：0=所请求范围全部 PASS，1=FAIL，2=UNVERIFIED/前提缺失。报告不得默认只展示成功项。

## 13 验收证据与命令约定

### 13.1 统一报告包

每次验收输出独立目录，至少包含 run_manifest.json、summary.json、rule_coverage.csv、trace_diff.jsonl、latency_histogram、resource_samples、storage_watermarks、fault_timeline、queue_ab_report、clickhouse_batch_audit、ceph_fault_report 和可重跑命令。报告记录 baseline_sha、candidate_sha、二进制/依赖哈希、编译器/选项、每节点 OS/CPU/内存/磁盘/网卡、故障域、日志/协调/数据库版本、业务与部署 Profile 与输入哈希、订阅 scope、实际测试时段及随机种子。

差分行至少包含 rule_id、输入 origin_id、前一步摘要、本次控制、字段路径、expected、actual 和重现片段。性能报告同时存原始分布/直方图，不能只保留平均值或一张截图。全部证据绑定同一构建；换编译选项或依赖后，受影响门禁重新验证。

对账按层分开：SDK callback/record → frozen/admitted/gap → processed/rejected/pending → 内部输出与无输出决策 → archive enqueued/dropped → durable → manifest archived → ClickHouse 校验后 queryable。L2 最新值合并和慢客户端跳过旧值按其合同单独统计，不能算成拟合丢失，也不能用它掩盖归档缺失。

### 13.2 已有验证与证据限制

前序检查已在旧实现上执行 15 个测试文件，209 项通过；另执行 L2 live-only、证据健康及 ClickHouse schema 的 3 个测试文件，12 项通过。这是旧基线回归证据，不是新 C++ 核心、新归档或全市场性能验收。当前文档编写没有修改业务代码，也没有宣称所有旧测试已全量运行。

`docs/realtime/acceptance/20260914_qmt_ws_full_capacity_fault_acceptance.json` 的 6,000-symbol 确定性模拟明确不覆盖 SDK、磁盘、公开 WS 和生产网络，不能当作当前全市场链路验收。`docs/realtime/acceptance/20261023_book_capacity_execution.json` 中的 5,500 workload facts 是单股票输入事件数量，不能解读为 5,500 只股票；该证据也不是本次新实现的吞吐证明。

以下是已存在测试的复跑命令，在仓库根目录执行；旧实现处于固定参考提交时才可与前序结果直接对应。

```powershell
$baselineTests = @(
  'realtime/tests/runtime/test_safe_l2_fitter.py'
  'realtime/tests/runtime/test_l2_working_increment.py'
  'realtime/tests/runtime/test_l2_quantity_contract.py'
  'realtime/tests/runtime/test_l2_source_time_only.py'
  'realtime/tests/runtime/test_l2_book_reference_goldens.py'
  'tests/test_l1_opening_auction.py'
  'tests/test_l1_two_minute_buffer.py'
  'tests/test_l1_zero_volume_contract.py'
  'tests/test_l1_intraday_rollup.py'
  'tests/test_l1_one_shot_gate.py'
  'realtime/tests/runtime/test_l1_no_update_recovery.py'
  'realtime/tests/runtime/test_l1_source_recovery.py'
  'realtime/tests/runtime/test_l1_closing_finalization.py'
  'realtime/tests/runtime/test_l1_pm_zero_continuity.py'
  'realtime/tests/runtime/test_l1_precise_pipeline.py'
)
& .\.venv\Scripts\python.exe -m pytest @baselineTests -q --import-mode=importlib -p no:cacheprovider
& .\.venv\Scripts\python.exe -m pytest realtime/tests/runtime/test_l2_memory_only.py realtime/tests/runtime/test_l2_evidence_health.py realtime/tests/runtime/test_realtime_clickhouse_schema.py -q --import-mode=importlib -p no:cacheprovider
```

### 13.3 拟建命令接口

下面是 W02/W03/W11/W21 应实现的 CLI 合同示例，当前仓库尚不存在这些可执行程序、配置文件或 preset，不能现在直接当作完成验证。路径中的 fixture/profile/targets 由 G0 提供真实内容及校验和。

```powershell
cmake --preset native-windows-release
cmake --build --preset native-windows-release
ctest --preset native-windows-release
qmt-verify differential --profile profiles/production.json --input fixtures/full_session.json --oracle traces/reference --candidate traces/native --report reports/differential
qmt-verify archive --manifest fixtures/archive_faults.json --report reports/archive
qmt-replay benchmark --profile profiles/production.json --input fixtures/full_session.json --arrival-scale 1 --targets profiles/performance_targets.json --report reports/full_market
qmt-verify deployment-parity --standalone deploy/standalone.yaml --cluster deploy/cluster.yaml --input fixtures/full_session.json --report reports/deployment_parity
qmt-verify cluster-faults --deployment deploy/cluster.yaml --matrix fixtures/cluster_faults.json --report reports/cluster_faults
qmt-verify release --deployment-mode cluster --evidence reports/release_manifest.json --require live-shadow --report reports/release
```

W03 需实现工具自检：故意修改一个数量、一个原因、一个序号和一个持久 ACK 位置时，验收器必须分别报错；缺少文件、目标或 live-shadow 证据必须返回 UNVERIFIED。微基准使用 Google Benchmark；应用差分、归档故障和全链路测量不能由微基准替代。

内存检查在支持的平台执行 ASan；竞态检查在工具链支持时执行 TSan 或等价分析，并以高并发故障测试补充。不能声称 MSVC 原生支持所有 sanitizer，也不能把没有检测工具输出当作无竞态证据。

## 14 影子运行、切换与回退

影子模式从同一活动 SDK 源的冻结输入分发到旧参考、standalone 与 cluster 候选，不启动多个冲突订阅者。候选使用隔离端口、业务决定库和历史 namespace；影子不可消耗生产发布键。各节点记录原始身份、输入前缀、Profile 与控制结果；旁路缺口使对应区间失去完整性资格。

真实影子至少完成 T09，同时核对全市场 feed 覆盖、源进度、公开功能及新增查询。纯实时并跑可能具有不同 I/O ACK 时间，先记录双方完整控制轨迹，再用固定脚本重放解释差异；不得把所有差异统一归为“线程调度”。

切换前冻结运行包、Profile、依赖、格式兼容和目标。按照稳定前端合同盘点已有连接：有预存续连接的 front 才能保留 socket；直接替换 listener 时，只能承诺有界自动重连，不能承诺零连接损失。

优先在交易日外切换。若必须盘中，需单独通过跨节点所有权 fence、路由及全局源进度屏障、L1 WAL/决策移交、已接纳事实排空及公开消费者验证；不把任意一分钟边界视为天然安全点。L2 新源代际仍按 live-only 规则等待新合法基线。

切换顺序为：验证目标容量与 Profile → 固定输入/决定前缀 → 停止受影响接纳并排空 → 复制并核验 L1 WAL、已用键及历史 manifest → 隔离旧 source/worker/publisher → 安装新 owner/route epoch → 激活目标模式 → 验证基线与源进度 → 恢复发布。集群到单机同样走该流程，不能新建空决策库后重新发布。旧主无法隔离、数据校验不一致或目标容量不足时中止。

回退保留前进期间已确认的 L1 决策和历史覆盖，兼容旧格式或执行经验证的转换；不能直接回滚到旧数据库快照而忘记已消费的键。L2 按默认 live-only 重新等待合法基线，集群归档不被删除。新源/新发布者先释放资格，旧服务才重新取得所有权；集群模式不能因回退短暂形成两个有效 owner。

回退触发包括业务差分、无法解释的质量下降、持续超预算、源/发布合同破坏、持久水位错误。自动化脚本可以检查并生成回退建议；生产切换和回退按已授权运维流程执行。本轮文档编写不执行生产动作。

```mermaid
flowchart TD
  B["固定业务 Profile 与部署 Profile"] --> C["旧参考与新核心逐事件差分"]
  C --> M["单机与多机同输入比对"]
  M --> F["顺序 去重 fencing 持久化门禁"]
  F --> P["所选模式性能与故障验收"]
  P --> S["真实影子与切换回退"]
  S --> A["按 standalone 或 cluster 范围发布"]
  C -->|"失败"| X["阻断并定位"]
  M -->|"失败"| X
  F -->|"失败或未知"| X
  P -->|"未达目标"| X
  S -->|"未通过"| X
```

## 15 选型记录与开源参考

以下组件与采用范围已由项目负责人于 2026 年 11 月 30 日确认；具体版本、工具链及许可记录在 G0 锁定。实现与性能仍待验证，参考交易系统只采用指定架构和验证方法。

| 项目 | 本轮参考或采用部分 | 需要检查的取舍 |
| --- | --- | --- |
| [rigtorp/SPSCQueue](https://github.com/rigtorp/SPSCQueue) | 已选有界 SPSC 首选 | API、容量/对象生命周期、目标编译器与实际尾延迟 |
| [Boost.Lockfree](https://www.boost.org/doc/libs/latest/doc/html/lockfree.html) | 已选 SPSC 对照 | 依赖体积、固定容量及类型约束；按同负载选择 |
| [libmpdec](https://www.bytereef.org/mpdecimal/index.html) | Python Decimal 行为兼容基础 | C++ 包装、上下文、序列化及边界差分；不是自动等价 |
| [Asio](https://www.boost.org/doc/libs/latest/doc/html/boost_asio/overview/core/threads.html) 与 [Beast](https://www.boost.org/doc/libs/latest/libs/beast/doc/html/index.html) | 本机及公开 I/O | handler 并发归属、取消/断连、慢消费者；不拥有业务状态 |
| [Arrow/Parquet](https://arrow.apache.org/docs/cpp/parquet.html) | 列式归档 | 批大小、内存峰值、小文件及 close/manifest 提交 |
| [DuckDB](https://duckdb.org/docs/2.0/data/parquet/overview) | 可选离线工具，非正式 L2 查询依赖 | 版本适配、查询并发与内存限制；与实时核隔离 |
| [ClickHouse](https://clickhouse.com/docs/get-started/about/intro) | 已选 L2 历史查询，保留 L1 | 导入台账、重复/冲突、可查询水位与副本落后；Parquet 可重建 |
| [SQLite WAL](https://sqlite.org/wal.html) | 决策/manifest 事务与恢复 | 明确同步等级、checkpoint 与目标文件系统支持 |
| [Google Benchmark](https://github.com/google/benchmark) | 容器/数值/队列微基准 | 防止只报 microbenchmark、忽略真实排队和持久成本 |
| [NautilusTrader](https://github.com/nautechsystems/nautilus_trader) | 领域类型、原生引擎与 Python 边界的组织方式 | 不替换本项目 QMT 业务合同 |
| [HftBacktest](https://github.com/nkaz001/hftbacktest) | 回放组织与订单簿验证方法 | 市场和成交模型不同，只借鉴验证方法 |
| [Seastar](https://seastar.io/) | 每核独占状态与消息交接原则 | 首版不引入整套运行时，需考虑目标 Windows 平台 |
| [Apache Kafka](https://kafka.apache.org/41/design/design/) 与 [librdkafka](https://github.com/confluentinc/librdkafka) | cluster 有序复制输入日志及 C++ 客户端 | 分区顺序、幂等/事务、复制与磁盘耐久区别、运维成本 |
| [etcd](https://etcd.io/docs/v3.6/learning/api_guarantees/) | owner/route epoch 和租约协调 | 需多数派；租约必须配合 sink fencing |
| [PostgreSQL](https://www.postgresql.org/docs/current/warm-standby.html) | cluster 一次性决策与 manifest 事务服务 | 同步提交、主库隔离、唯一键、故障接管及延迟 |
| [Ceph RGW S3 API](https://docs.ceph.com/en/latest/radosgw/s3/) | 已选独立共享对象存储集群 | 固定受支持版本，核查 API/一致性/耐久合同；自行运维成本较高 |
| [Flink](https://nightlies.apache.org/flink/flink-docs-stable/docs/learn-flink/fault_tolerance/) | 首版不引入，仅保留后续持续分析接口 | checkpoint 依赖可回放源和输出合同；不默认接管拟合 |
| [Spark](https://spark.apache.org/docs/latest/streaming/real-time-mode.html) | 首版不引入，仅保留后续批任务接口 | 已有实时模式，仍需匹配算子及状态合同，不以名称判断延迟 |

每项 ADR 记录版本/许可、采用范围、替代方案、故障合同、实测结果和退出成本。当前基线为 Kafka/librdkafka、etcd、PostgreSQL、独立 Ceph RGW 和 ClickHouse；NATS JetStream、SeaweedFS 不进入首版，Flink/Spark 均暂不部署。NautilusTrader 与 HftBacktest 同时参考对应部分，保留冻结 QMT 规则作为等价依据。

## 16 文档交付与实施启动清单

本方案包含双模式模块与接口、21 个工作包、保留的 26 项 L2/L1 规则、21 类验收负载、跨机故障与存储矩阵、切换回退步骤和 8 份 Mermaid 图。规则条目需展开为边界及组合测试；standalone、cluster 与可选高可用/水平 L1 分片能力分别签收。 第 17 节进一步给出 11 个阶段的开发、验收、依赖和交接要求。

实施第一步为 W01，产物应包括：

- 实际生产 ReferenceProfile 与所有启用模式，尤其单位、working/proof、质量投影、容量、日历和源订阅范围。

- 完整功能 inventory 与每项迁移归属，冻结旧源码、环境、依赖和参考运行方式。

- 全市场真实输入样本及控制轨迹，记录回调/记录/字节、热点、深簿、延迟和缺口。

- 各节点 OS/SDK 接口、节点数量与故障域、网络 RTT/带宽/时钟误差、SDK 单源/备用源权限、CPU 组/NUMA、实际可用内存、磁盘卷和同步写实测。

- 已填写并冻结的绝对性能目标、RPO/覆盖要求、查询新鲜度和各层保留天数。

- 可执行金样、差分自检及第一份未验证项清单。

签收范围分别记录：文档、旧基线、新 L2、新 L1、功能兼容、归档、standalone 性能、cluster 顺序与计算、共享存储、分区与故障接管、离线归并、真实影子及双向模式迁移。默认 L2 live-only 不变；L1 水平分片和更强恢复能力未启用前不能列为已实现。本次交付重构后的文档与源图，代码和集群实测均待实施。

## 17 分阶段开发与验收计划

### 17.1 范围与交付原则

本计划于 2026 年 12 月 1 日制定，承接已确认的双模式架构与开源选型。目标是用同一套 C++20 核心完成单机性能重写，并可在多机部署时扩展计算；L2 Book 拟合规则和边界、L1 回放及一次性发布决策保持一致。阶段编号 P0—P10 用于执行排期，原工作包 W01—W21、规则 L2-01—13/L1-01—13 和负载 T01—T21 继续用于追溯。

行为参考固定为提交 `9c3c6548c51f20b4a4bb97e730b0687c313955b2`，不随开发分支变化。已知目标为 9995WX、280 GB 内存、200 TB 磁盘及 5,500 只以上股票全量 L1/L2；实际可用资源、SDK 速率、集群节点和网络在 P0 登记。P0/P1 已完成仓库配置的开发前置验收，见 [P0—P1 验收记录](20261201_P0_P1_DEVELOPMENT_ACCEPTANCE.md)。P2 已实现独立 C++ L2 核心，开发差分、内存与性能证据见 [P2 验收记录](20261201_P2_DEVELOPMENT_ACCEPTANCE.md)；P3—P10 仍为 NOT_STARTED。旧实现回归不替代原生差分，开发通过不替代实际 SDK、目标机与生产签收。

已选组件为 rigtorp SPSCQueue（Boost.Lockfree 对照）、libmpdec、Asio/Beast、Arrow/Parquet、SQLite、Kafka/librdkafka、etcd、PostgreSQL、Ceph RGW 和 ClickHouse。Ceph 建设独立存储集群，L2 历史查询正式使用 ClickHouse；NautilusTrader 与 HftBacktest 仅参考指定架构和验证方法。首版不引入 Flink/Spark，保留后续接口。

单机交付包含本地 journal、Parquet、SQLite、ClickHouse、业务功能和验收工具；单机启动不依赖 Kafka、etcd、PostgreSQL 或 Ceph 集群。集群交付增加复制日志、所有权隔离、共享事务和存储、多机计算及故障验证。默认 L2 仍为 live-only 重启，历史十档不能激活 live Book；L1 首版保留单活动全局进度所有者。L1 水平分片、L2 无缝热备和通用计算引擎不是首版必选交付。

### 17.2 阶段总览与依赖

| 阶段 | 开发目标 | 工作包及原阶段 | 进入条件 | 退出成果 |
| --- | --- | --- | --- | --- |
| P0 | 冻结业务、样本与验收目标 | W01 / G0 | 当前设计与选型已确认 | 可复现基线、规则及目标清单 |
| P1 | 工程骨架、差分工具和有界运行时 | W02—W04 / G1 | P0 的开发前置项通过 | 可构建核心、可靠验收器与事件通道 |
| P2 | L2 完整等价重写 | W05 / G2 | P1 通过 | 13 类 L2 规则逐事件等价 |
| P3 | L1 数值、回放与持久决策 | W06—W07 / G3 | P1 通过 | 13 类 L1 规则及恢复等价 |
| P4 | 拟合持久化和 ClickHouse 历史查询 | W08—W09 / G4 的存储部分 | P2 通过 | 合并前完整归档与精确查询 |
| P5 | 网关和全部保留功能集成 | W10 / G4 的功能部分 | P2、P3、P4 通过 | 可演示的完整单机应用 |
| P6 | 单机性能、故障和长稳 | W11—W12 / G5S | P5 通过，单机目标已冻结 | standalone 离线验收包 |
| P7 | 集群传输、协调和共享存储 | W15—W17 / G5C 的基础部分 | 分项前置见 P7；整体退出须 P3、P4 通过 | 可复用集群适配器及基础故障证据 |
| P8 | 跨机 L2、L1 和离线任务 | W18—W20 / G5C 的计算部分 | P5、P7 通过 | 多机业务等价与任务正确性 |
| P9 | 集群性能、故障域和模式迁移 | W21 / G5C 的集成部分 | P6、P8 通过，集群目标已冻结 | 指定拓扑的 cluster 离线验收包 |
| P10 | 真实影子、切换、回退和发布 | W13—W14 / G6，按模式执行 | 单机需 P6；集群需 P9 | 该部署模式的正式交付证据 |

P2 与 P3 可在 P1 后并行实施；P4 可在 P2 后启动，不必等待 L1 重写完成。P7 的传输开发可在 P1 后开始，协调依赖传输，完整共享事务/归档集成依赖 P3、P4 和已实现的 fencing。基础设施搭建和接口设计可以提前进行，不能将提前启动当作阶段验收通过。

单机路径为 P0→P1→P2/P3→P4→P5→P6→P10；集群路径在公共成果上增加 P7→P8→P9→P10。P10 分别产生 standalone 和 cluster 报告，单机可先交付，不等待集群完成；一次模式的通过不能自动覆盖另一模式。

```mermaid
flowchart TD
  P0["P0 基线 合同 与目标"] --> P1["P1 工程 差分 与运行时"]
  P1 --> P2["P2 L2 等价"]
  P1 --> P3["P3 L1 等价"]
  P2 --> P4["P4 归档 与 ClickHouse"]
  P2 --> P5["P5 功能集成"]
  P3 --> P5
  P4 --> P5
  P5 --> P6["P6 单机性能 故障 与长稳"]
  P1 --> P7A["P7a Kafka 传输"]
  P7A --> P7B["P7b 协调 与旧主隔离"]
  P7B --> P7C["P7c PostgreSQL 与 Ceph"]
  P3 --> P7C
  P4 --> P7C
  P7C --> P8["P8 多机计算 与离线任务"]
  P5 --> P8
  P8 --> P9["P9 集群容量 故障 与迁移"]
  P6 --> P9
  P6 --> S["P10 单机影子 切换 与签收"]
  P9 --> C["P10 集群影子 切换 与签收"]
```

### 17.3 各阶段开发与验收规格

#### P0 基线与合同冻结

**开发任务。** 冻结旧源码、环境、依赖、配置和参考运行方式；从实际路由、消费者和任务入口建立完整功能清单。逐项展开 26 类 L2/L1 规则的正常、边界、异常和恢复用例。建立 ReferenceProfile，明确单位、working/proof、质量投影、订单/历史逻辑容量、交易日历、源订阅范围及实时初始化规则。采集全量事实与控制轨迹，记录回调顺序、原始标量、源进度、Gap、WAL/决策 ACK、历史返回和发送结果。

**交付物。** P0 资产位于 `verification/native/` 下的 `profiles/business/`、`fixtures/manifest.json`、`legacy_inventory.csv`、`rule_matrix.csv`、`environment_manifest.json`、`profiles/performance_targets.json` 和 `adr/`。已落地的开发资产及待补证据见 P0—P1 验收记录；每份样本记录来源、时间、股票/feed 覆盖、哈希和可重算等级。记录依赖版本/许可、编译器、Windows/Linux 平台以及 SDK 原生入口是否可用。

**验收步骤。** 在隔离环境复跑旧基线；独立手算最小金样，并核对其与参考程序的差异。核查全市场样本包含开盘、午休、尾盘及所有声明 feed；只有十档输出的文件不能作为完整重算输入。登记单机与集群各自的绝对延迟、峰值、内存、RPO/RTO、保留期、历史新鲜度、查询并发及扫描范围。

**通过条件。** 开发前置项要求行为合同、最小金样、功能归属和基线可复现；这些通过后可进入 P1。全市场数据和性能目标允许继续收集，但对应项保持 UNVERIFIED，必须在 P6/P9 前分别冻结，P0 整体不能提前记为 PASS。每个未知项有责任角色、所需证据和阻断的阶段；目标不得留空后默认通过。

**失败处理。** 参考程序与金样不一致时先定位规则或样本问题，不修改新实现来掩盖。发现旧业务缺陷单独登记，修改业务规则须使用独立合同版本；本轮仍按冻结行为验收。

#### P1 原生工程与验收工具

**开发任务。** 建立 `native/qmt/`、CMakePresets、依赖锁和构建身份；领域库只依赖合同与数值模块。实现 Envelope、统一效果/ACK、LocalBus、受控 SDK 桥、单源序列器、dispatcher、载荷池、有界队列、停止屏障和运行指标。引入 rigtorp，保留 Boost SPSC 的同接口对照实现。完成 oracle 导出、规范轨迹、逐事件 diff 和首处分歧最小复现工具。

**交付物。** 可构建的核心及工具骨架、接口合同、运行时生命周期图、CLI 自检结果、队列对照报告、目标平台构建日志。配置、schema 与二进制均带摘要，缺少必需依赖或 Profile 时启动失败，不回退到另一套业务口径。

**验收步骤。** 在声明支持的平台构建 Release；Linux 的工具检测不能替代目标 Windows 测试。对工具故意注入数量、原因、序号及 ACK 位置四类错误，必须定位失败。对运行时注入消费者暂停、满队列、缺口控制拥塞、关闭与复用载荷；运行 T19，固定容量、批次、编译参数和亲和性，测试单/跨 NUMA。

**通过条件。** 相同已接纳轨迹在不同批次切分、线程调度下顺序一致；载荷释放和停止排空正确；无静默覆盖、无无限队列、无 SDK 满队列无限自旋。四类工具错例全部被发现；缺输入/目标/报告返回 UNVERIFIED。rigtorp 优先身份不构成性能通过证据，最终依据完整链路测量。

**失败处理。** 先修复 oracle、通道或生命周期，再进入业务差分；不允许在验收器里新增忽略字段绕过失败。

#### P2 L2 完整状态机

**开发任务。** 依次实现输入接纳和单位、基线与增量资格、订单/价位、前像历史、quote 回退与重放、质量诊断、公开投影及 live-only 生命周期。通过兼容计量保持原 recent_bytes、事件数与订单逻辑上限；C++ 对象更小不能改变历史可接纳范围。

**交付物。** `l2/engine`、订单/价位及历史模块、L2-01—13 的规则到代码映射、最小金样、固定历史逐事件轨迹、崩溃/代际清理结果和首处分歧工具输出。

**验收步骤。** T01/T02 比较接受/拒绝、原因、每步状态摘要、输入引用、零至多个输出；T05 覆盖热点、深簿和历史边界。必须包含 cut 相等、cut 恰处历史下界及越界、前像缺失、部分成交仅一侧引用有效、零价/未知撤单、ID 复用、数量上下限，以及不同 working/proof 和质量 Profile。重启后必须等待合法新基线。

**通过条件。** 全部已声明 Profile 的 13 类规则均覆盖，逐事件零未解释差异；输出为空也是被比较的决定。同业务序号诊断变化不能省略，最终十档相等不能代替内部引用和拒绝边界等价。

**失败处理。** 用最小轨迹定位到规则 ID，先修等价再调优。替换容器、改变索引和池布局后，重跑受影响规则及完整固定历史差分。

#### P3 L1 数值与持久发布

**开发任务。** 先实现 libmpdec 兼容层，再实现源进度、竞价、分钟/两分钟窗口、no-update/carry-forward、午休、高周期和收盘；最后接入 WAL、一次性决策、outbox、历史读取、清理和恢复。将等待持久 ACK 建模为 pending 状态，保留 WAL→决策 reserve→尝试发布的顺序。

**交付物。** `numeric/decimal_compat`、`l1/`、本地 SQLite 决策适配、可回放 I/O 控制脚本、L1-01—13 规则报告与崩溃点矩阵。业务键不加入机器/任期，供后续集群迁移保留已用键。

**验收步骤。** T01/T02 对输入转换、精度 128 相关分支、运算顺序、舍入/异常及序列化作精确比较，不统一使用 epsilon。T07 覆盖 WAL 前后、reserve 前后、发送前后和关闭中崩溃。必须验证其他股票推进全局源进度、同股停更但无合法零量证据、午休衔接、15:00/15:00:03 收尾、15:40 清理和高周期竞价只计一次。

**通过条件。** 13 类规则逐步一致；未确认事实不能越过发布屏障；reserve 成功但发送失败后不自动重发；历史补写不产生新 WS。恢复保留一次性键，不能承诺网络客户端恰好收到一次。

**失败处理。** 数值、业务时钟或已用键不一致均阻断 P5。损坏数据与非法输入按原规则隔离，不用猜单位或回退非法 pvolume“修复”。

#### P4 拟合归档与 ClickHouse 查询

**开发任务。** 建立 FitRecord/DecisionRecord/Gap、稳定 record_id 和不可变内容摘要；在公开最新值合并前记录所有结果与无输出决定。实现 journal 帧、组提交、恢复扫描、水位、Parquet、SQLite manifest、导入台账和 ClickHouse L2 独立表族。实现快照分页、coverage、导出、重建、TTL 及空间管理。

**交付物。** journal/manifest/schema 版本、DDL 与迁移脚本、查询 API 合同、样本导出、逐层对账报告、ClickHouse 重建工具和磁盘预算。generated、local_durable、archived、queryable 分开记录；单机不适用的复制/远端水位标 N/A。

**验收步骤。** T07 注入半帧、中部损坏、同步失败、满盘、成品未登记和已登记对象缺失；T20 覆盖 ACK 未知、超去重窗口重试、相同/冲突 record_id、半批写入、分页时合并、ClickHouse 停机与从 Parquet 重建。cluster 副本落后场景在 P7/P9 补齐，不能以本阶段单服务测试替代。

**通过条件。** 输入、控制、无输出决定和全部内部输出均可对账；保留规范数值/null/时间/诊断。查询按完整身份消除逻辑重复，同键异内容隔离；archived 不能冒充 queryable。查询只读通过批次校验的范围，过期/缺失/未知尾部明确返回。L1 日内清理不得删除 L2 历史，归档恢复不激活 live Book。

**失败处理。** 默认 ASYNC_ARCHIVE 下归档失败进入独立健康/coverage，不篡改拟合质量。停止受影响批次的可查询水位，保留可恢复 journal/Parquet 并核验后重建；不能删除失败数据后把报告改为完整。

#### P5 网关与功能闭环

**开发任务。** 将 Asio/Beast 网关与领域线程隔离；迁移订阅、退订、HTTP/WS、raw、Book、Bar、历史和研究任务入口。按 P0 inventory 逐项指定保留实现、新适配或明确停用决定，保留字段、单位、错误码和消费者依赖。限制慢客户端积压，L2 只在完整归档之后做公开最新值合并。

**交付物。** 完整单机启动包、配置校验器、API/WS 契约样本、兼容矩阵、消费者回归报告、运维指标与查询配额。启动包可关闭全部 cluster 服务；本机 ClickHouse 若使用 Linux 虚拟机，其资源计入同台预算。

**验收步骤。** 使用真实消费者或录制的协议交互测试连接、订阅变更、重连、空结果、非法参数、鉴权和背压。T06 同时运行拟合、L1 持久写入、L2 归档/导入、历史查询及慢客户端。按固定读取屏障比较公开投影，不把操作系统调度造成的包数差异当作逐包等价要求。

**通过条件。** inventory 必选功能全部有实现与报告；网关不能直接修改业务状态；慢查询/客户端不能产生无界积压。L1 一次性发布保持原合同，L2 合并不掩盖内部归档缺失。

**失败处理。** 未迁移的必选功能阻断整体验收；不能用“核心已完成”替代产品完整。对接口或存储做不可逆切换前，先交付兼容读取与回退工具。

#### P6 单机性能与稳定性

**开发任务。** 以剖析结果优化索引、分配、批次、缓存与线程放置；保持逻辑容量和完整输出。制定 CPU、内存、journal、ClickHouse 导入/合并/查询和系统余量配额。完整测量 SDK/薄桥上限，避免把回放内核吞吐当实盘吞吐。

**交付物。** T03—T08、T10、T19、T20 的 standalone 报告，旧基线/新单 shard/多 shard 对照、火焰图或等价热点证据、参数选择 ADR、故障手册。T08 至少 72 小时，跨日清理与历史保留都在运行中验证。

**验收步骤。** 全量真实完整日按原到达计划回放，测开盘/尾盘和热点；将最忙连续 60 秒的输入按既定方法加压，保留原源时间与全部排队。分别测 16/32/48/64 状态线程及单分片基线，报告处理器组、NUMA 和亲和性。叠加归档压缩、ClickHouse merge/查询、慢盘与客户端。合成增长集按 T10 定义，仅用于余量。

**通过条件。** P0 冻结的绝对目标和完整性同时通过；1×完整日无非预期接纳丢失或归档缺口，压力失败区间按真实轨迹报告。没有未解释业务差异、未修复内存/竞态错误或持续泄漏。缺少真实全市场样本时只能签收局部能力，P6 整体为 UNVERIFIED。

**失败处理。** 先归因接入、计算、WAL、归档或查询瓶颈再调整；不降采样、不缩逻辑历史、不删必需输出。基准变化重跑受影响的等价/功能/性能项目，不能悄悄放宽目标。

#### P7 集群基础设施与适配器

**开发任务。** P7a/W15 在 P1 后实现 KafkaBus、稳定原始身份、分区映射、重试和复制确认；同股票全部 L2 feed 与相关控制进入同一有序流。P7b/W16 在 P7a 后实现 etcd owner/route/source epoch、租约、准备/隔离/激活协议及网关和存储端 fencing。P7c/W17 在 P3/P4 与 P7b 后实现 PostgreSQL 决策/manifest、同步持久策略、Ceph RGW 适配和 ClickHouse 集群服务。基础设施预部署不计为上述代码完成。

**交付物。** `deploy/cluster/`、`deploy/ceph/`、`deploy/clickhouse/`、故障域图、复制/保留/限额配置、权限和密钥注入模板、数据迁移及备份恢复手册。ClickHouse 复制表配套 Keeper，与业务 etcd 各自独立；PostgreSQL 和 Ceph 不共用未经验证的“一键 HA”假设。

**验收步骤。** T12 验运输重复、乱序、ACK 丢失和日志过期；T13 验旧 owner 暂停后恢复、少数派、延迟 watch 和旧 epoch 写入。T16 验主库切换、同步副本失败、对象上传/manifest 半完成；T21 验 RGW、OSD、MON、整机及容量故障，并检查应用内容哈希。T20 补测 ClickHouse 副本落后、重建及查询切换。

**通过条件。** 幂等运输不改变业务输入轨迹；复制 ACK、本机同步和远端耐久分别成立。无法隔离旧主时不激活新主，不能凭租约过期宣称旧进程已停止。共享决策保留已用键；对象可读且满足声明承诺后才登记 manifest。只能在独立故障域演练后声称对应主机容错。

**失败处理。** 复制不足、少数派或耐久未知时进入已定义的停止/退化状态；不静默降副本或改用本机私有决策库。两节点实验可验证多机算力，但不能签收生产自动高可用；全套基础设施故障证据在 P9 再整体验证。

#### P8 跨机业务与离线任务

**开发任务。** W18 将稳定逻辑分片放置到多节点，并支持受控迁移；不以机器数量变化直接重算 hash。W19 接入有序 L1 日志和单活动全局所有者，恢复 WAL、源前缀与决策键后才 ready。W20 实现基于固定 manifest 的任务分区、预热、幂等产物及横截面确定性归并。

**交付物。** 逻辑路由表、迁移/恢复工具、多机运行包、离线任务清单、输入与输出哈希、单机对多机差分报告。资源限额同时约束单节点和整个集群，研究任务不占用实时状态线程。

**验收步骤。** T11 用同一事实和业务控制轨迹运行 standalone、单节点 cluster 与多计算节点；T14 注入 worker/主机退出和扩缩容；T15 验 L1 全局进度、缺口及收盘 cutoff。首版不开 L1 水平分片，其分片 barrier 子用例明确为可选未启用；启用后必须补齐各分片 processed_prefix 屏障。T17 覆盖跨日预热、重复任务、缺少 universe 成员和归约顺序变化。

**通过条件。** 同轨迹零未解释领域差异；L2 故障后新 engine_run 等待合法基线；L1 接管不回退已确认进度或重复使用发布键。离线任务重试不生成重复可见产物，市场横截面不能由局部排名直接拼接。

**失败处理。** 先比较实际接纳与控制轨迹，区分运输/接纳缺口与状态机错误；任一未解释差异阻断 P9。不得用“分布式天然不确定”豁免业务错误。

#### P9 集群容量与故障验收

**开发任务。** 完成集群运行指标、部署验证器、容量与 N−1 预算、恢复和升级工具；将 PostgreSQL、Ceph、ClickHouse、Kafka 的恢复限流与实时配额联动。实现 standalone↔cluster 的输入切点、决策/目录迁移与校验流程。

**交付物。** 指定拓扑的 T03—T08、T10—T21 集成报告，故障时间线、耐久边界、每节点资源/网络、RPO/RTO、模式迁移、升级/回退和备份恢复证据。分别列“多机计算”和“自动接管”的能力范围。

**验收步骤。** 比较相同总资源的单机/多机，以及增加资源后的扩容收益。分别测正常、一个计算节点失效、一个所声明存储/控制故障域失效及恢复回填；只有目标要求的组合故障才纳入相应承诺。T18 演练双向模式迁移，核验一次性键、内容哈希、coverage 和回到单机的容量。跨机耗时使用同机闭环或校验后的同步时钟，报告误差。

**通过条件。** 指定拓扑、数据量和查询负载下，P0 集群绝对目标通过；故障范围内已确认数据与决策满足承诺，旧主无有效重复写入。达到声明 N−1 目标且恢复不会造成无界积压；完整日、72 小时长稳和迁移均有证据。更多节点或更多副本不能单独作为通过理由。

**失败处理。** 降级能力范围必须在报告和部署配置中一致体现；目标自动接管尚未通过时不得发布为 HA。保留失败轨迹、日志和水位，修复后重跑受影响故障及完整链路。

#### P10 真实影子与交付

**开发任务。** 为每种待交付模式建立独立影子 namespace、端口、决策库和归档目录；同一活动 SDK 源的冻结输入同时送旧参考和新实现。实现唯一发布者切换、旧主隔离、回退的数据/键兼容转换、现场运行手册和发布清单。

**交付物。** 每种模式至少 3 个完整真实交易日的 T09 报告，含实际高负载时段；切换演练和回退演练各一套证据；`release_manifest.json`、运行包、配置/schema 迁移、依赖摘要、已知限制与签收记录。观察天数是最低门槛，不能用 3 天低负载替代缺少的峰值覆盖。

**验收步骤。** 影子不消耗生产发布键，不重复写生产历史；必须记录并解释旁路缺口。默认交易日外切换，先冻结切点、排空、迁移已确认决定、隔离旧发布者，再核验新状态并开放。盘中 L2 切换仍须遵守新基线等待，不能承诺无缝。随后演练回退二进制及决策/目录兼容，不重复发布已用键。

**通过条件。** 所选模式全部必选阶段和证据 PASS，真实影子无未解释业务差异；故障恢复、查询完整性、运行指标及值守流程均可执行。standalone 和 cluster 分别签收，发布包中未验证能力保持关闭。

**失败处理。** 出现行为差异、已确认决定丢失、双主效果、数据冲突、静默丢失或性能超限时停止放量。先隔离当前发布者，保全决策与数据，再执行已演练的回退；不能直接启动旧程序造成双主或重复发布。

### 17.4 验收数据与判定

#### 4.1 三类测试路径

固定事实加固定业务控制的确定性差分用于证明规则等价；真实磁盘/网络驱动的压力与故障用于验证实际接纳、控制和持久合同；真实 SDK 影子用于验证供应商边界与端到端功能。三类报告分别保存，不能用其中一类替代另外两类。物理故障导致实际轨迹改变时，应按记录重放核验，不要求它与无故障运行产生同样的输出数量。

| 负载 | 主要验收阶段 | 重跑触发 |
| --- | --- | --- |
| T01—T02 金样与逐事件差分 | P1 工具自检；P2/P3；P4/P5 集成回归；P8 部署等价 | 规则、数值、序列化、容器、调度或 Profile 变化 |
| T03—T06 全市场、突发、热点及全链并发 | P6；P9 | 线程/队列/硬件/部署/归档或查询配额变化 |
| T07—T08 故障与长稳 | P3/P4 局部；P6/P9 整体 | 持久合同、生命周期、依赖或恢复路径变化 |
| T09 真实影子 | P10，按模式分别执行 | 影响业务或接纳/发布语义的版本变化 |
| T10 增长余量 | P6/P9 | 股票覆盖、feed 或容量目标变化 |
| T11—T14 部署、运输、所有权与迁移 | P7/P8 局部；P9 整体 | 协议、路由、任期、复制或故障拓扑变化 |
| T15 L1 全局进度 | P3 单 owner；P8/P9 集群 | 源进度、恢复、cutoff；启用分片另补 barrier |
| T16—T18 共享存储、批任务和模式迁移 | P7/P8 局部；P9 整体 | 事务、对象、任务分区、归并或迁移工具变化 |
| T19 队列对照 | P1；P6/P9 采用配置复验 | 队列版本、容量、载荷、等待或 NUMA 策略变化 |
| T20 ClickHouse | P4；P7/P9 副本与恢复 | DDL、导入批次、去重、分页、TTL 或副本设置变化 |
| T21 Ceph | P7；P9 带业务负载复验 | 池、RGW/OSD、故障域、版本或恢复配额变化 |

每个规则用例至少记录输入/控制、期望决定与状态、实际结果和证据位置；覆盖正常、边界两侧、拒绝及适用恢复路径。26 个规则 ID 是分类，不是总共只写 26 个样例。组合用例优先覆盖迟到与容量、Gap 与重启、源进度与 WAL、迁移与旧主、归档与重试等相互影响。

#### 4.2 性能目标冻结

下表沿用当前设计的首轮建议值，供 P0 测量和冻结；这些数值尚不是已验收成绩或已批准 SLA。最终采用值、样本数、统计窗口、query 并发/范围及故障能力写入 performance_targets.json。任一必选目标缺失则对应阶段为 UNVERIFIED。

| 指标 | 单机起测值 | 集群要求 |
| --- | --- | --- |
| L2 状态处理 | p99≤1 ms，p99.9≤5 ms，包含分发排队 | 单列复制/消费后状态预算与源到输出总预算 |
| L2 网关可见 | p99≤10 ms，p99.9≤30 ms | 源接纳至网关 p99≤25 ms、p99.9≤100 ms 为试验起点，含跨机成本 |
| L1 决策 | p99≤200 ms，p99.9≤1 s，含相关 WAL/前缀确认 | 重新冻结，不能删掉同步事务和屏障等待 |
| 正常完整性 | 1×完整日无非预期接纳丢失、无归档缺口 | 同要求，分节点与全局对账 |
| 峰值余量 | 最忙 60 s 轨迹按 2×持续 60 s，增压结束后 60 s 内排空 | 单列正常及声明 N−1 情况 |
| 内存 | 应用进程合计≤0.75×实测可用内存 M | 每节点独立预算并计服务/容器/虚拟机及在途副本 |
| 查询新鲜度 | 结果生成至 ClickHouse queryable p99≤60 s | 包含上传、manifest、导入、校验和服务副本等待 |
| 未确认归档年龄 | 正常负载 p99≤100 ms，另报最大值和缺口 | 分别报告本地、复制与远端尾部 |
| 查询响应与并发 | P0 按点查、区间扫描、导出和并发数冻结 | 叠加写入、merge、恢复后的独立预算 |
| 恢复与保留 | 分层 RPO/RTO、最低保留天数和磁盘安全线在 P0 冻结 | 明确故障域，不承诺未复制的单机尾部可恢复 |

跨机测量起点必须明确区分 callback_received、frozen、log_committed 和 worker_accepted；不能把不同起点混在一列相互比较。5 ms/4 MiB 的 journal 组提交仅为起测配置，排队和设备延迟也计入未确认尾部，不能把 5 ms 写成固定 RPO。

#### 4.3 通过与阻断

状态使用 NOT_STARTED、RUNNING、PASS、FAIL、UNVERIFIED；开发完成、离线验收和真实影子分列。选定范围中任一必选项 FAIL 或 UNVERIFIED 均阻断该范围签收。非选定能力列入 excluded_capabilities 并注明依据，不以减少实际失败用例的方式缩小范围。

业务差异、精度损失、源顺序改变、一次性键丢失/复用、旧主任意有效写入、静默归档丢失、同键异内容、伪完整查询均为硬阻断。性能或资源不达标同样阻断相应发布；允许调优后重测，不允许把失败从报告删除。

所有验证使用同一发布候选构建和冻结输入。修复后保留失败历史，重新生成报告并建立 supersedes 关系；构建、依赖、Profile 或部署改变后按影响范围重跑，既有证据不能换标签复用。

### 17.5 阶段交接与执行方式

每阶段由实施负责人提交制品和证据，测试/业务复核角色检查规则覆盖与结果，平台角色确认涉及的存储、网络和恢复边界，项目负责人签收能力范围。姓名在 P0 填写；同一人可兼任，但必须保留独立的复核记录和可重跑材料。

建议每阶段按合同与样本、实现、集成、优化的顺序拆 PR。P2/P3 可分工，P7 的基础设施准备可提前；一个 PR 不同时修改参考规则和候选实现而缺少独立金样。提交代码不等于阶段验收，进入下一阶段集成前须检查其直接依赖证据。

排期以阶段依赖和真实测量为依据。P0 后按工作包估算开发、环境、自动测试、目标机压测、交易日观察和返工；先前 104—185 有效人日仅是原单机范围粗估，不用作本双模式计划总工期。团队人数、节点到位时间和样本可用日未固定前，不承诺日历完工日。单机交付里程碑优先完成 P6/P10，集群按 P7—P9/P10 独立跟踪。

| 里程碑 | 可交付能力 | 尚不能据此宣称 |
| --- | --- | --- |
| P1 通过 | 工程与验证基础可用 | L2/L1 已兼容 |
| P2、P3 通过 | 领域内核等价 | 全功能、归档和全市场性能通过 |
| P5 通过 | 单机完整功能闭环 | 生产容量或真实 SDK 已通过 |
| P6 通过 | 单机离线性能与故障通过 | 已完成真实交易日签收 |
| P7 通过 | 集群基础适配和局部故障通过 | 多机业务已通过 |
| P9 通过 | 指定拓扑集群离线通过 | 其他拓扑或真实生产已经通过 |
| P10 按模式通过 | 该模式完成影子、切换与回退验收 | 未选能力、更多故障域或任意规模均已支持 |

### 17.6 验收包与记录模板

#### 6.1 证据目录

以下为待实现的统一产物结构。qmt-verify、qmt-replay 和配置文件仍需按工作包实现；此目录示例不是当前已经生成的验收证据。

```text
verification/native/reports/<build>/<mode>/<stage>/<run>/
  run_manifest.json
  stage_result.json
  case_results.jsonl
  rule_coverage.csv
  trace_diff.jsonl
  latency_histogram/
  resource_samples/
  storage_watermarks.json
  fault_timeline.jsonl
  queue_ab_report.json
  clickhouse_batch_audit.json
  ceph_fault_report.json
  reproduction.md
  review_record.md
```

与阶段无关的专项报告可以省略，但 stage_result 必须声明 required_evidence，缺必需文件即 UNVERIFIED。run_manifest 记录 baseline/candidate SHA、制品/依赖/输入/配置哈希、每节点 OS/CPU/内存/盘/网卡、故障域、订阅 scope、测试时段、时钟误差和随机种子。禁止将凭据或生产密钥放入报告。

#### 6.2 阶段结果示例

```json
{
  "stage_id": "P4",
  "deployment_mode": "standalone",
  "status": "NOT_STARTED",
  "candidate_build": null,
  "business_profile_hash": null,
  "input_manifest_hash": null,
  "targets_hash": null,
  "required_cases": [],
  "required_evidence": [
    "rule_coverage.csv",
    "storage_watermarks.json",
    "clickhouse_batch_audit.json"
  ],
  "case_counts": {
    "required": 0,
    "pass": 0,
    "fail": 0,
    "unverified": 0
  },
  "unexplained_differences": null,
  "excluded_capabilities": ["cluster_replica_failover"],
  "evidence": [],
  "review": {
    "implementation_owner": null,
    "verification_reviewer": null,
    "accepted_scope": null
  }
}
```

空用例、null 构建/输入/目标、零执行数不能产生 PASS。required_cases 必须来自冻结用例清单；每例要有唯一 ID、规则/负载映射、环境、前置、执行步骤、预期、实际和证据哈希。适用的离线与真实影子结果分别记录，报告聚合不得把跳过项计为成功。

#### 6.3 拟建验收命令

既有文档第 13 节的构建、差分、archive、benchmark、deployment-parity、cluster-faults 和 release 命令继续有效，均属于拟建 CLI 合同。增加阶段聚合入口，用显式必选清单汇总证据；它不应靠扫描文件名猜测是否通过。

```powershell
# 需在 W02/W03/W11/W21 实现后使用，目前不是可运行验收命令。
qmt-verify stage --stage P4 --mode standalone --plan verification/native/profiles/stage_plan.json --evidence reports/p4/run_manifest.json --report reports/p4/result
qmt-verify stage --stage P9 --mode cluster --plan verification/native/profiles/stage_plan.json --evidence reports/p9/run_manifest.json --report reports/p9/result
qmt-verify release --deployment-mode standalone --evidence reports/standalone/release_manifest.json --require live-shadow --report reports/standalone/release
```

退出码约定为 0=请求范围全部通过、1=失败、2=证据或前提缺失。stage_plan 冻结阶段依赖、必选用例、能力范围、目标与证据要求；工具自检必须证明缺报告、构建混用、空用例、忽略失败或旧报告复用会被拒绝。

#### 6.4 交接与签收表

| 字段 | 填写要求 |
| --- | --- |
| 阶段及模式 | 例如 P6 / standalone，或 P10 / cluster |
| 版本范围 | 基线、候选构建、依赖、业务 Profile、部署与输入摘要 |
| 交付物 | 文件位置、schema/配置版本及校验和 |
| 必选用例 | 总数、PASS/FAIL/UNVERIFIED 数，失败不可隐藏 |
| 规则与功能 | 所覆盖规则、inventory 条目及排除能力 |
| 性能与恢复 | 冻结目标、实际分布、RPO/RTO 和故障域 |
| 存储与查询 | 归档/查询覆盖、缺口及水位，重建和保留证据 |
| 回退条件 | 触发器、隔离顺序、兼容工具、已用键与历史保存方式 |
| 复核记录 | 实施、测试/业务、平台复核及项目签收角色 |
| 结论 | 通过范围、阻断项、证据链接、日期和后续阶段 |

### 17.7 当前启动清单

先启动 P0：冻结实际生产 ReferenceProfile 与 inventory，导出真实样本，登记目标机/新增节点、SDK 能力和磁盘/网络测量，形成逐规则金样和绝对目标。随后 P1 建立工具和工程；P2/P3 分线实现，P4/P5 汇合形成完整单机，再进入 P6。P7 可按分项前置同步推进，集群业务和故障验收按 P8/P9 独立完成。

本文件定义阶段计划、验收规则、证据模板与流程图；已完成代码及实测结果以对应阶段验收记录为准，不能把仍待实现的目标或示例登记为已有测试结果。
