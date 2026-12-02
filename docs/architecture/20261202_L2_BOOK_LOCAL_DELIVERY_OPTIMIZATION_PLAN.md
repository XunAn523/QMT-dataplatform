# L2 Book 本机微秒级交付代码优化方案

日期：2026-12-02。状态：**LD0—LD5 代码与百量 Mock 开发验收完成；微秒级尾延时目标未通过**。

执行范围修订（2026-12-02）：用户要求本轮仅做百量并发的当前延时样本，暂不做超量验收。当前按 100 只股票、一个 C++ 消费者执行，代码仍按 LD0—LD5 推进；下文的全市场高负载和两小时长稳移至后续验收。本轮必须保留规则、故障、归档完整性及实际延时证据，不能据此宣称全市场或生产性能通过。冻结参数见 [targets.json](../../verification/native/local_delivery/targets.json)。

配套文档：[验收方案](20261202_L2_BOOK_LOCAL_DELIVERY_ACCEPTANCE_PLAN.md) · [阶段总计划](20261201_PHASED_DEVELOPMENT_AND_ACCEPTANCE_PLAN.md) · [统一重构方案](20261130_UNIFIED_DEPLOYMENT_REWRITE_AND_ACCEPTANCE_PLAN.md)。本方案补充 P5/P6 的本机交付能力，采用 LD0—LD5 编号，不改变已有 P0—P10 编号或验收结果。

## 1 目标与范围

在 C++ 每次生成符合现有对外发布规则的 L2 Book 后，立即通过本机内存通道向消费者交付完整盘口。消费者取得的数据已经包含买卖档位、数量、版本和质量信息，不需要维护增量本地 Book，也不需要解析 JSON 才能获得这些字段。

首版提供两个后端，按顺序开发。

| 后端 | 使用方式 | 实现方向 |
| --- | --- | --- |
| `inproc_spsc` | 拟合线程和消费者线程位于同一 C++ 进程 | rigtorp SPSCQueue、预分配载荷、只读借用或复制接口 |
| `win_shm_spsc` | 两个独立的 Windows x64 本机进程 | 命名共享内存、固定 ABI、单生产者单消费者环、跨进程原子同步 |

第一版在当前 Intel Core Ultra 7 265K、20 核/20 线程、约 32 GiB 内存、Windows 环境，用可复现 Mock 行情验收，至少覆盖 5,600 只股票，并扩展到 6,000 只验证可配置容量。当前机器配置与后续 9995WX 目标机分别记录。

主延时指标为“C++ 确认可发布 Book → 消费者取得完整 Book”。网络传输、消费者策略执行和消费者本地 Book 更新不进入该指标。源数据进入到拟合完成的耗时另列，不能把较短的交付指标表述成完整源到消费者延时。

现有 L2 拟合规则、L1 回放规则、单位口径和质量投影继续使用冻结行为。历史归档与查询继续提供。首版本通道只在 `standalone` 启用；集群保持既有 P7/P8 发布屏障，接口预留后续接入。未完成集群 fencing 等价测试前，配置 `cluster + local_delivery.enabled` 应明确拒绝，不能提前从 C++ 出口绕过集群提交和旧主隔离。

## 2 已核对的代码与已有测量

核对时分支为 `dev`，HEAD 为 `c5cb0a37c2221605f297e7eb1023b86301e2d8bc`，工作区包含此前 P8、Mock 和容量改动。以下结论针对当时实际文件，不把 HEAD 当作包含全部工作区代码的构建身份。实施验收需冻结完整候选文件摘要。

| 当前代码 | 现有行为 | 优化落点 |
| --- | --- | --- |
| [lane.hpp](../../native/qmt/l2/lane.hpp) | `finish_fit` 执行 live baseline 门控、公开投影、epoch/单位/策略信息填充；`gap` 也可能输出 Book | 在公共输出成立的位置添加可选类型化观察接口，覆盖拟合和状态更新 |
| [l2_replay.cpp](../../native/qmt/apps/l2_replay.cpp) | 单步结果转换为 JSON，批处理累积响应后整体输出；声明 `offline_only` | 保留离线差分入口，新增原生本机交付应用，抽出可共享的类型化调用层 |
| [runtime.py](../../realtime/standalone/runtime.py) | `call_many` 返回后逐条归档提交、处理输出，再在 `source_ready` 检查下写公开池 | 数据面逐事件交付；生命周期和来源可用性门控必须迁移或同步到原生层 |
| [bounded_channel.hpp](../../native/qmt/runtime/bounded_channel.hpp) | 已有 rigtorp/Boost 封装，复制式 `poll`、阻塞式 `wait`、关闭和控制预留 | 增加 Book 只读借用和忙轮询适配，保留既有通道合同 |
| [model.hpp](../../native/qmt/l2/model.hpp)、[number.hpp](../../native/qmt/l2/number.hpp) | Snapshot 包含 STL 容器、字符串和带大整数的 Number；Sequence 使用宽整数 | 定义独立 BookFrame 与无损访问器，不能直接 memcpy 领域对象跨进程 |
| [l2_json.hpp](../../native/qmt/adapters/qmt/l2_json.hpp) | `public_book` 是现有对外字段映射 | 建立 BookFrame 与完整 PublicBook 的双向测试映射 |
| [latest_book_slots.py](../../realtime/split_runtime/latest_book_slots.py) | Python 最新值槽位、Linux tmpfs 生产约束、按股票合并 | 可借鉴生命周期，不能直接充当 Windows 逐次无锁交付实现 |
| [queue_benchmark.cpp](../../native/qmt/tests/queue_benchmark.cpp) | 测试小载荷与亲和性，当前消费侧使用等待 | 复用环境记录方法，另测实际 BookFrame 与真实 Lane 出口 |

2026-12-02 既有报告包含两种不同边界。

| 旧测量 | 已记录结果 | 本次用途 |
| --- | --- | --- |
| 已解码输入进入 `Engine::apply` → 十档输出 | 快照、委托、成交 P99 分别为 61.8、18.5、23.4 µs | 核心拟合背景数据，不是交付延时 |
| Mock 源入口 → 独立 WebSocket `recv()` 返回 | 背景输入 160/350 条每秒时 P99 为 305.04 ms/1.821 s | 旧完整链路背景数据，不用于推算新通道速度提升倍数 |

旧接收测试的计时已经终止于 JSON 解析之前。旧接收测试后台归档存在丢失，不能用其接收成功证明归档完整；另一轮拟合链路测试的归档为零丢失，两次运行需分别追溯。[拟合报告](../../build/l2book-latency-20261202/REPORT.md) · [接收报告](../../build/l2book-consumer-latency-20261202/REPORT.md)。这些 `build/` 链接是本机历史证据，干净 checkout 可能不包含它们。

## 3 功能和数据链路

```mermaid
flowchart LR
    A["Mock 或 SDK 适配输入"] --> B["原生顺序处理与来源门控"]
    B --> C["原有 Lane 拟合与发布规则"]
    C --> D["T0 完整 PublicBook 可发布"]
    D --> E["BookFrame 无损物化"]
    E --> F["同进程 SPSC"]
    E --> G["Windows 共享内存 SPSC"]
    F --> H["T1 消费者取得完整只读 Book"]
    G --> H
    C --> I["完整拟合轨迹与控制的有界归档通道"]
    I --> J["Journal Parquet ClickHouse"]
    E --> K["兼容网关消费者"]
    K --> L["既有 HTTP 与 WebSocket"]
```

独立图源：[功能链路](diagrams/20261202/11_l2_local_delivery.mmd) · [数据生命周期](diagrams/20261202/12_l2_delivery_lifecycle.mmd) · [验收流程](diagrams/20261202/13_l2_delivery_acceptance.mmd)。

输入一旦进入原生 Lane，所有 feed 和来源控制按已接纳顺序处理。每个可发布输出立即物化并提交，不等待后续事件、批次返回或定时 flush。批输入可继续存在，但输出提交不能被批边界推迟。

后台网关、监控和归档作为各自有容量限制的消费者运行。其 JSON 序列化、数据库写入和日志格式化在各自工作线程进行。输入仍使用 Python 桥时，其解码、调度和 IPC 耗时保留在源到拟合指标中；仅增加 C++ 出口不能消除这部分积压。

## 4 发布时机与业务等价

### 4.1 公共输出观察点

拟在 `Lane` 增加可选 `PublicOutputObserver`。在 `finish_fit` 完成现有公开字段和缓存更新后，以及 `gap` 按既有 `publish` 条件形成每条输出时，调用同一观察接口。离线差分模式仍收集 `LaneResult.outputs`。实时模式可以关闭重复收集，但观察流必须与完整 `LaneResult.outputs` 的字段和顺序相等。

观察接口在输出形成点记录候选值和时间，不能同时在 `ingest` 合并结果处再次记录。单条输入先触发 Gap 再产生拟合输出时，两条按原顺序交付。观察到候选不等于允许立即发送：同一次调用后续若抛错，必须与旧 runner 对该步的输出/错误行为一致，不能把旧路径不会发布的中间结果提前发出。首版在本次领域调用成功返回、外层来源门控允许后提交候选，不等待批次中下一条输入。后续若缩短这个边界，必须有独立异常等价证明。

全市场 Gap 每条候选记录形成时间，另在整次调用成功时记录可发布时间。两种时间都保留，形成到可用的等待不能消失在计时之外。暂存大小受股票范围与单事件输出上界约束；实施时明确资源预算，不能把无界容器搬进快通道。

候选观察回调不得把新引入的内存或通道异常抛回领域状态机。调用前规划足够的候选暂存资源，运行时用显式状态承接交付失败。验证“观察开启/关闭”下的领域错误和最终状态一致，防止仅添加通知接口就改变拟合事务边界。

`Engine::apply` 内部 Snapshot、归档专用 `fitted` 输出和对外 PublicBook 是不同对象。只有经过 Lane 门控和来源可用性检查的 PublicBook 进入快速 Book 通道。`valid_no_output`、重复或被规则排除的输入不能人为生成 Book 来增加样本量。

### 4.2 来源可用性和生命周期

当前 Python 的 `source_ready` 与故障清理是对外发布条件之一。原生应用必须接收来源 ready/unavailable、交易日切换、restart、clear 和 shutdown 的有序控制；开始接纳新来源事实前完成来源代际握手。逐事件快通道不能绕过这个外层条件。

正常控制与 Book 使用同一有序通道，控制预留槽只保证接纳空间，不允许越过已发布数据。来源撤销和运行时故障另设原子终止状态与通道代数，消费者发现终止后不能把残留槽位当作当前有效实时 Book。已交付记录属于历史事实，失效通知属于后续状态变化，二者都进入对账。

控制事件至少包含 `StreamStart`、`SourceUnavailable`、`EpochChanged`、`Clear`、`End`。初始化先提供字典、策略摘要和订阅范围，再开放数据流。订阅重建使用新的 `delivery_epoch`，返回明确的起始序号；首版从新实时更新开始，不承诺补齐断开期间记录。若需启动时的当前快照，单独标记 `BaselineImage`，不能把它计成新增拟合更新。

观察器出错或容量不足后，已经执行的拟合操作不能再次调用 `Engine::apply`。运行时必须保存原输出待提交，或终止该流并记录断点；不能用重放同一输入的方式重试发布。

## 5 BookFrame、序号和内存所有权

### 5.1 完整数据合同

建议逻辑 schema 为 `qmt.book-frame.v1`。下表的逻辑字段已由 LD0 冻结为 BookFrame ABI，最终字节偏移、padding、对齐和大小见 verification/native/local_delivery/contract.json，不把 C++ 自动布局当作跨进程 ABI。

| 字段组 | 内容与约束 |
| --- | --- |
| 帧头 | magic、schema 版本、头长度、总长度、帧类型、字节序、字典版本、载荷边界 |
| 交付身份 | `delivery_epoch`、`shard_id`、`channel_id`、`delivery_seq`；每个消费者通道独立连续编号 |
| 业务身份 | symbol、`book_epoch`、source_session、source_generation、原 `book_sequence`；字典 ID 可替代重复字符串，原值可无损取回 |
| 盘口 | bid_count、ask_count、最多十档买卖价量；不足十档的长度与现有零占位裁剪一致 |
| 来源时间 | source/trigger_source、sdk_received/trigger_sdk_received，含显式 null 标记 |
| 质量与单位 | quality、quality_scope、quality_reasons、diagnostic_reasons、可选 quantity_unit 和 policy_sha256；缺省与空值分别保留 |
| 交付观测 | T0 的 QPC ticks、计时域 ID、input ordinal、output ordinal，便于关联因果与多个输出 |
| 扩展 | 有界载荷中的偏移、长度、类型；支持完整诊断文本和宽数值，不存进程虚拟地址 |

只给股票代码、最高价或版本号不能算收到完整 Book。固定字典存稳定元数据；新出现的 Gap 原因使用受控字典更新或帧内扩展，不能删掉未知原因。依赖的字典/策略版本必须先于该帧可见。

Gap 可能改变质量或诊断而不增加 `book_sequence`，不能只按业务序号去重。`delivery_seq` 包含该通道的 Book 与控制记录；多个分片由不同通道交付，保持每股顺序，不承诺跨分片全局交付顺序。订阅过滤发生在分配通道序号之前，避免把过滤结果误报成漏收。源业务序号沿用现有宽度，不截断到 uint64；新的 uint64 交付计数在溢出前切换流代数或明确终止。

### 5.2 数值编码

首版采用带类型标记的无损数值编码。常见整数使用 int64，float64 保存原始 IEEE 位模式，较大整数使用预分配扩展区的符号和整数 limbs。保留 Number 的类型区别、有限性和精度合同。新增只读访问器可以减少临时大整数复制，但不能改变拟合计算或历史逻辑容量计算。

将所有价格改成 tick 或把所有数量改成整数，只有在对应业务 Profile 已证明逐值等价时才作为后续优化。当前默认单位未核验时继续保留原有诊断，不为了性能用例改变生产策略。

常见载荷和扩展载荷分别统计延时。扩展池也要预分配并纳入内存预算。容量按现有已接纳字段上界推导；若不能覆盖当前合法输出，功能等价验收不能通过。资源临时不足进入背压，无法表达的字段显式报错并停止该流，不能舍入、截断或静默改变订阅语义。

### 5.3 只读借用与复制

同进程提供 `try_acquire()` 返回 `BookView` 与租约，`release()` 后推进消费游标。借用期间槽位及扩展块不可复用。长期保留使用 `try_copy()`，完整复制到消费者缓冲后再释放。复制式验收的 T1 在复制完成后记录。

`BookView` 直接提供档位、版本和质量访问器，取得租约即能安全访问完整内容。消费者不必转换 JSON 或维护订单簿。Python 后续单独绑定；C++ 接收完成、Python 获取视图、Python 对象物化是三种终点，不共享一个延时承诺。

首版多消费者采用独立队列与独立载荷所有权。共享不可变载荷池与多消费者引用计数只在复制成本成为瓶颈后引入，届时增加崩溃回收和引用计数测试。

## 6 两种后端的实现要求

### 6.1 同进程 SPSC

使用[依赖锁](../../native/qmt/dependencies.lock.json)中冻结的 rigtorp 版本，Boost 作为相同载荷和调度模式的对照。新增 Book 专用适配器，提供 `try_push/front/pop` 对应生命周期，不改变现有 `Channel` 的关闭、控制顺序和 owner 检查。

低延时运行档持续 `poll` 并执行 CPU pause 指令，生产者和消费者位于不同物理核心；记录性能核/能效核、处理器组、NUMA 和实际亲和性。不能假定逻辑核 0、2 必然合适。预分配并触碰所有槽位，冷启动另报。每条队列严格一个生产者和一个消费者，不能把多个 shard 直接写进一个 SPSC。

阻塞等待与混合自旋是节能档，独立报告尾延时和 CPU 成本。首版不使用实时优先级。忙轮询线程可能持续占用一个逻辑处理器，扩展分片时将消费者、归档和系统线程一同纳入 CPU 预算。

### 6.2 Windows x64 共享内存

用 `CreateFileMapping(INVALID_HANDLE_VALUE, ...)` 创建命名映射，消费者通过名称打开和映射。名称包含运行实例与流代数，旧消费者仍持有句柄时不能原地重新初始化旧映射。映射关闭需各方释放句柄。[Windows 文件与内存共享](https://learn.microsoft.com/en-us/windows/win32/memory/sharing-files-and-memory)

共享头记录版本、映射长度、槽位大小、容量、创建实例、状态及字典摘要。游标独立对齐，payload 仅使用固定宽度字段及相对偏移。首版采用经封装和测试的 Windows Interlocked 64 位操作建立发布和回收屏障；普通读写的原子性不足以构成发布协议。该平台合同独立于标准 C++ 的进程内原子假设。[Windows Interlocked 同步](https://learn.microsoft.com/en-us/windows/win32/sync/interlocked-variable-access)

顺序必须成立：

1. 生产者确认空闲槽位与扩展块归自己所有，再写完整帧。
2. 写完后以具备 release 或更强屏障的操作发布写游标。
3. 消费者以 acquire 或更强屏障观察写游标，获得只读租约。
4. 消费者读取完成后发布读游标，生产者观察后才能复用内存。

初始化 ready、终止和故障状态也使用同一同步封装。仅检测 `std::atomic::is_lock_free` 不能证明跨进程正确。禁止在消费者读写重叠时覆盖非原子 payload；简单双缓冲或只比较两次版本号不能替代槽位所有权。

控制面可用命名事件完成握手和关闭，稳态数据面持续轮询。独立进程心跳和退出检测发现崩溃；超时只撤销流，不覆盖旧读者持有的槽位。先停止旧映射，再以新代数创建新通道。Linux 后端单独实现和验收。

## 7 背压、归档和兼容网关

默认语义为 `every_update`。每个已接纳、符合发布条件的输出都进入订阅消费者顺序流。首版不启用 `latest_only` 合并。

必需消费者容量不足时，停止处理下一条输入并保留当前待发布记录。多输出事件和全市场 Gap 采用有界逐条提交，或执行前预留足够资源；不能仅预留一个槽位就假定一条输入只产生一个输出。先已提交给部分消费者时记录每个目标的提交位置，重试不重复投递。

不能同时无限满足“消费者任意慢、每次都保留、生产者永不等待、内存固定”。第一版选择有界内存与必需消费者背压。可选网关允许显式断开慢订阅并携带原因，恢复建立新流；不能自动把必需消费者改成可丢弃消费者。SDK 回调不在满队列上无限自旋，入口继续执行既有有界接纳和可见 Gap 合同。

归档通道保留原始输入、完整 `fitted` 轨迹、决定和控制，不能只保存公开 Book。公开过滤前的拟合结果也可能是 P4 所需内容。归档序号与交付序号通过 input/output ordinal 关联，不要求记录数量相同。

正常验收档 `archive_required=true`。入队资源不足时施加可观测背压，稳态要求归档无丢失、正常退出完全对账。消费者收到 Book 表示实时内存交付完成，持久化成功由独立 durable watermark 表示。进程崩溃时，消费者可能已收到尚未落盘的 Book；不得声称 RPO=0。若以后要求先持久化再可见，启用独立合同并重新计时。

HTTP/WS 网关从独立通道消费完整 Book，再更新既有公开池和序列化。保留原接口合同，禁止原 Python 发布和新桥接同时发送同一输出。持久化、网关转换和逐条日志格式化不在拟合发布线程运行；其资源背压必须在指标中体现。

## 8 文件级开发清单

下表的新路径均为拟建，未在本轮文档工作中实现。

| 文件或目录 | 变更 | 核心验收 |
| --- | --- | --- |
| `native/qmt/l2/lane.hpp` | 可选公共输出观察器，拟合及 Gap 共用，不重复观察 | 原输出、状态和快通道逐步一致 |
| `native/qmt/l2/number.hpp` | 必要的只读类型/数值访问器 | 宽整数和 float 位模式保持 |
| `native/qmt/contracts/book_frame.hpp`（新增） | 布局、字段标记、控制类型、视图、租约 | ABI、长度、版本、字段等价 |
| `native/qmt/delivery/book_encoder.hpp`（新增） | PublicBook 物化、字典、扩展池 | 双向比对与资源边界 |
| `native/qmt/delivery/inproc_spsc.hpp`（新增） | rigtorp 适配、借用、复制、关闭排空 | 顺序、生命周期、满队列 |
| `native/qmt/delivery/win_shm_spsc.hpp`（新增） | 映射、Interlocked、独立进程所有权 | 撕裂、崩溃、ABA、版本 |
| `native/qmt/delivery/publisher.hpp`（新增） | 多目标提交、背压、发布及控制顺序 | 无重复、无静默丢失、控制完整 |
| `native/qmt/runtime/l2_service.hpp`（新增） | 类型化 Lane 组装、来源门控、停止状态机 | 同步 source_ready 和清理语义 |
| `native/qmt/apps/l2_local_service.cpp`（新增） | 本机运行入口、后端选择、构建身份 | 不借用离线程序的生产能力声明 |
| `native/qmt/apps/l2_replay.cpp` | 复用规则实现，保留 oracle/trace 协议 | P2/P8 既有协议回归 |
| `realtime/standalone/config.py`、`native.py`、`runtime.py` | 严格新配置、生命周期桥、独立网关/归档接收 | 启用、禁用、故障和退出 |
| `native/qmt/CMakeLists.txt` | 新应用、合同测试、实际 Book 基准目标 | Release/ASan 构建与 CTest |
| `native/qmt/tests/book_delivery_*`（新增） | 编码、队列、共享内存、故障与计时测试 | 验收项 D01—D15 |
| `verification/native/local_delivery/`（新增） | 生成、差分、性能计划、证据聚合 | 空证据及错误证据拒绝 |

现已实现严格的 local_delivery 配置：关闭时仅含 enabled=false；开启时支持 enabled/backend/channel/capacity/archive_required/timing_profile/archive_group_seconds。默认关闭，默认调度 normal；必需归档不能关闭。现有根级 queue_capacity 控制接入和 Journal，本轮性能配置为 4096 槽并保留字节预算，Book 通道为 1024 槽、归档分组窗口 1 秒。其他原建议参数没有作为任意可用配置开放。可运行配置、C++ 接收、关闭与回退见 [运行说明](20261202_L2_BOOK_LOCAL_DELIVERY_RUNBOOK.md)。

容量按峰值输出率、允许暂停时间和突发余量计算，控制和扩展区另计。内存预算至少包含 `每通道槽位数 × 槽位字节数 × 通道数量 + 扩展池 + 字典 + 采样缓存`。启动前校验乘法溢出和可用内存。5,600 只股票不等于 5,600 个专属轮询线程。

## 9 分阶段实施与退出成果

| 阶段 | 工作 | 退出成果 | 当前开发范围结果 |
| --- | --- | --- | --- |
| LD0 合同与输入 | 冻结字段、来源门控、ABI、CPU 布局、Mock、目标及必需用例 | 可执行计划和编码原型差分 | 开发范围 PASS |
| LD1 单进程交付 | 原生观察点、BookFrame、SPSC、借用/复制、计时 | 同进程功能与微秒指标证据 | 开发范围 PASS |
| LD2 独立进程交付 | Windows 映射、原子协议、握手、崩溃和版本隔离 | 独立进程功能与性能证据 | 开发范围 PASS |
| LD3 单机集成 | 来源门控、SDK/Mock 桥、网关、完整归档、背压 | 实际新入口完整本机 Mock 对账 | 开发范围 PASS |
| LD4 容量与稳定性 | 100 股票、1 业务消费者、两后端重复样本与有界故障；全市场和长稳后置 | 具备环境和负载边界的验收包 | 开发范围 PASS |
| LD5 回退与交付 | 开关、停止排空、消费者代际切换、验收聚合 | 代码、运行说明、证据与回退记录 | 开发范围 PASS |

每阶段执行[验收方案](20261202_L2_BOOK_LOCAL_DELIVERY_ACCEPTANCE_PLAN.md)的硬断言。正常退回旧通道时，停止新输入、排空必需队列和归档、关闭流，再切换配置，以新 epoch 恢复。异常终止时记录未完成区间并将旧流失效。历史十档仍不能激活实时 Book。

LD1/LD2 微基准通过只证明组件范围；LD3/LD4 未通过时不能声明整体单机服务达标。真实 SDK、Linux、多物理节点及 9995WX 分别保留独立验收状态。

当前实施边界与阶段证据以 [验收记录](20261202_LD_DEVELOPMENT_ACCEPTANCE.md) 和 [运行说明](20261202_L2_BOOK_LOCAL_DELIVERY_RUNBOOK.md) 为准：固定范围、单 Lane、一个业务消费者及内部兼容通道已接通；动态业务订阅、多 Lane 全负荷、Linux 与 cluster 本机交付接口尚未验收。所有字符串随帧携带，未实现外部共享字典。异常撤销以独立 SourceGate/进程存活检查保障，不保证异常时 FIFO Unavailable 帧还能送达。
