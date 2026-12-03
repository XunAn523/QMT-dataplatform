# L2 Book 本机交付运行与接入说明

本轮交付面向 Windows x64、本机 100 只股票同时持续更新、一个 C++ 业务消费者。SDK 使用 Mock；网络不计入 Book 交付延时。阶段结论、原始数据与未验证项见 [阶段验收记录](20261202_LD_DEVELOPMENT_ACCEPTANCE.md)。原全市场、目标机和长稳要求仍是后续验收范围。

## 1 实际链路与边界

Python 负责来源验证、原始事实无损归一化和有界输入。C++ 顺序调用原 Lane，保留原 L2 拟合、质量、来源代际、Gap 和错误边界；一条调用成功后立即把完整公开 Book 编成 BookFrame。不会等同一批中的下一条输入。内部拟合轨迹也保留归档，但不混入公开消费者通道。

一个必需业务消费者选择同进程 SPSC 或 Windows 共享内存 SPSC。它拿到的每条 Book 都是完整订单簿视图（最多十档）及完整元数据，不需要消费增量重建本地订单簿，也不需要 JSON 解析才能读取。需要自有内存时使用完整复制接口；数据类型保持 int64、float64 位模式和宽整数，不将宽整数偷偷转成 double。

运行时另有内部兼容网关消费者和归档后台，不算第二个业务订阅者。网关队列及 typed reply 队列在 C++ 后台转换为 JSON，再由 Python 更新旧 HTTP/WS 池和必需 Journal。Parquet 转换、ClickHouse 导入在独立 Python 进程执行，避免与接入/Journal 共用 GIL。归档进程从已有目录读取已持久化批次，不通过 IPC 再复制每条 Book。Parquet 每次只解码一个 Journal 组，避免整包 Python 对象占用过大内存。Parquet 构建、校验和文件持久化在 Journal 的 SQLite 写事务之外完成，注册时重新核对批次身份并短事务提交；归档/保留期使用独立维护锁。手工压实仍属于维护操作，不应在未验证的负载下当作无干扰任务执行。

[功能和数据链路图](diagrams/20261202/11_l2_local_delivery.mmd) · [生命周期图](diagrams/20261202/12_l2_delivery_lifecycle.mmd) · [验收流程图](diagrams/20261202/13_l2_delivery_acceptance.mmd)。

## 2 开关与启动

旧配置不写 local_delivery 时仍走原入口。显式关闭只接受：

```json
{"local_delivery":{"enabled":false}}
```

在现有 standalone 配置中增加以下配置段。每次重新建立流都用新的 channel 名称；仅 ASCII 字母、数字、点、下划线及短横线，长度 1–120。

```json
{
  "queue_capacity": 4096,
  "local_delivery": {
    "enabled": true,
    "backend": "win_shm_spsc",
    "channel": "qmt.book.RUN_UNIQUE_ID",
    "capacity": 1024,
    "archive_required": true,
    "timing_profile": "normal",
    "archive_group_seconds": 1.0
  }
}
```

性能配置同时将现有根级 queue_capacity 设为 4096，用于接入和 Journal 有界暂停吸收；本机 Book 通道 capacity 仍为 1024。接入按 16 MiB、Journal 按 32 MiB 序列化字节预算约束，不能把槽位数等同于可用物理内存。报告记录队列峰值及持久水位之外的序号跨度，且要求供数结束后 5 秒内处理完积压。

backend 也可以是 inproc_spsc；当前可执行程序内置接收线程用于嵌入示范和采样，接入业务逻辑需在该线程使用 BookAccess 并重新编译，外部进程不能附着此队列。独立业务程序选择 win_shm_spsc。capacity 为 1–4096；归档必须开启。timing_profile 默认 normal，由操作系统调度；unbound_above_normal 只提高线程优先级而不固定 CPU；pinned_above_normal 同时固定拟合、业务接收和兼容转换的性能核与 ABOVE_NORMAL 优先级。固定绑核不是低尾延时保证，当前电脑先采用 normal，其他配置用于显式对照。没有实时优先级，也没有硬实时保证。忙轮询会持续消耗 CPU；配置的固定核记录在 cpu_roles 中，不绑核时此列表为空。

archive_group_seconds 默认 0.02，范围 0.001–1。样本采用 1.0，表示 Journal 分组等待上限配置，不表示每条记录的持久化 SLA；磁盘或下游阻塞会延长实际完成时间。未经重新验收不把调大窗口当成免费优化。

凭据继续使用 QMT_STANDALONE_CH_USER、QMT_STANDALONE_CH_PASSWORD 和 QMT_STANDALONE_BEARER；不要把密码写进配置示例或日志。独立归档进程通过私有 stdin 接收连接参数。Windows venv 启动遵循 CPython multiprocessing 的基础解释器方式，所持 Popen PID 就是实际工作进程，故障关闭能够终止本次创建的工作进程。

从仓库根目录执行：

```powershell
.\.venv\Scripts\python.exe -m realtime.standalone check --config PATH_TO_PROFILE.json
.\.venv\Scripts\python.exe -m realtime.standalone serve --config PATH_TO_PROFILE.json
```

使用现有配置的 source=replay 和经 SHA256 校验的 Mock 原始事实文件。不要把 synthetic_verified 测试策略当成已核验的真实交易所策略。真实 SDK 恢复后需要重新验证来源、字段、单位和时序。

共享内存模式启动后及时连接消费者；默认必需队列阻塞期限 5 秒，缺少消费者会撤销流，而不是丢弃 Book。可用参考接收程序：

```powershell
.\build\native-windows-release\Release\qmt-book-local-consumer.exe --channel qmt.book.RUN_UNIQUE_ID --gate qmt.book.RUN_UNIQUE_ID.gate --output C:/Temp/book-receipts.jsonl
```

该程序用于诊断/示范，默认在 T1 之后把完整 Book 转为 JSON 写文件。业务程序可直接使用下面的只读接口；无需执行示范程序的 JSON 转换。--copy true 验证完整复制路径；--samples-only true 用于有界 QPC 采样，最多一百万 Book，不能作为无限期运行的生产日志程序。

## 3 C++ 接收接口

头文件：native/qmt/delivery/win_shm_spsc.hpp、source_gate.hpp、book_access.hpp。应用采用 C++20；BookAccess 本身只依赖标准库和 BookFrame 合同，不依赖领域引擎/JSON。

```cpp
// queue 是消费者端 WinShmSpsc；peer 是生产者的 SYNCHRONIZE 句柄。
// 创建映射、附着超时、来源/进程检查和关闭的完整示例见 book_local_consumer.cpp。
if (gate.state() == 2 || !gate.owner_alive())
    throw std::runtime_error("source invalidated");
if (WaitForSingleObject(peer, 0) != WAIT_TIMEOUT)
    throw std::runtime_error("producer exited");

if (auto lease = queue.try_acquire()) {
    auto frame = lease->view();     // 完整、已校验的借用视图
    auto received = qmt::delivery::ticks(); // T1_view
    if (gate.state() == 2 || !gate.owner_alive())
        throw std::runtime_error("source invalidated during receive");
    if (frame.kind() != qmt::delivery::Kind::End &&
        WaitForSingleObject(peer, 0) != WAIT_TIMEOUT)
        throw std::runtime_error("producer exited during receive");
    if (frame.kind() == qmt::delivery::Kind::Book) {
        if (gate.state() != 1) throw std::runtime_error("source not ready");
        qmt::delivery::BookAccess book(frame);
        // on_book(book) 直接访问完整 Book；按 NumberView::type() 读取数值。
        // 不在这里等待网络、磁盘或重建一个增量 book。
    }
    // 租约析构后推进读游标；book/string_view/span 均不得逃逸到此作用域外。
}
```

应用还必须按完整参考接收程序校验交付序号、处理 Start/Epoch/Clear/End、在异常后使已缓存状态失效。上面的片段只展示一次接收，不是完整运行循环。需要跨回调持有数据时，使用 try_copy(destination, size) 复制整个帧，或在租约内完成业务处理；缓冲不足抛错且不消费记录，不截断十档或扩展字段。

BookAccess 提供 symbol、source_session、book_epoch、quality、policy_hash、来源代数、业务序号、四个业务时间字段、reason/diagnostics 及各档价格/数量。128 位身份以 high/low 表示；宽整数返回带符号类型和小端 magnitude 字节，不损失精度。来源时间的 null 通过 optional 表示；质量和诊断保持原规则。BookFrame 的 delivery sequence 与业务 book_sequence 分离，Gap 可能重发同一个业务序号的不同质量 Book。

原始固定布局详见 verification/native/local_delivery/contract.json。首版所有字符串/诊断随帧携带，无外部字典、外部进程指针或消费者侧差分状态。

## 4 生命周期、故障和回退

正常停止：停止接入新事实 → 排空已接纳输入 → 原生发布 End → 必需消费者释放最后租约 → 归档 End → Journal 封口 → Parquet/ClickHouse 进程排空 → 关闭句柄。NativeProcess.close 也会排空 EOF 触发的控制；未收到 End、异常退出、格式错误、回调失败均不得被报告为正常关闭。

SourceGate 是独立原子门控，0 等待、1 可用、2 永久撤销。状态 2 优先于队列内旧 Book；不能通过消费旧帧恢复可用。原生服务和消费者监视来源宿主；消费者还检查生产者退出。异常时不保证有机会把 Unavailable FIFO 帧送到接收端，实际保证来自门控撤销/进程存活检查。消费者应立即撤销缓存可用性。

Start/Epoch/Clear/End 与 Book 按通道顺序交付。发生重启/重连时关闭旧租约和句柄，换新的 channel/gate 名称重新握手；仍被持有的旧映射不能重置。首版流身份同时依赖新映射名称和帧内启动标识，不能跨机器/重启仅凭一个数值序号合并历史流。历史十档不用于激活实时状态。

必需消费者过慢时有界背压，期限内等待同一份结果，不重复执行已经生效的拟合。部分目标已提交时不重复发送；超时或消费者退出使流失效。Journal 必需入队失败不会伪造已持久化水位，也不会静默生成一个丢失 Gap 来冒充成功。

回退步骤：

1. 停止当前服务，确认 End、消费者退出及归档排空；异常停止时记录 durable 水位之外的未知尾部。
2. 将整个 local_delivery 段改为 {"enabled":false}，重新校验配置并重启。
3. 确认状态中 local_delivery.sequence=0、gate_state=null，只有原 RPC → 兼容池发布路径。
4. 再启用时使用新 channel；不得同时启动两个发布相同来源的单机实例。

## 5 持久化与计时含义

收到 Book 代表内存交付完成，**不代表该记录已经落盘或可在 ClickHouse 查询**。generated、local_durable、Parquet 注册和 complete_queryable_prefix 是不同水位。源进程/机器故障可能留下已接收但尚未持久化的尾部；本实现不承诺 RPO=0。失败时保留证据、恢复校验已有 Journal，未确认区间不能凭数量补造。

主样本 delivery_us = T1_view − T_ready：成功完成原领域调用后可发布，到消费者取得完整视图。包含编码、队列复制/发布、排队及调度时间；不包含网络，不包含消费者后续 JSON、策略计算或归档落盘。formed_to_view_us 另保留候选形成到接收的时间。该数值不是“SDK 回调到消费者”的整条链路延时，也不是原生拟合执行时间。

完整复制路径通过内容一致性和短缓冲反例验收；当前正式分位数为借用视图路径。LD4 包含实际原生入口、完整归档、内部兼容转换，但持续样本器没有同时驱动 L1 和外部 WebSocket 订阅；HTTP/WS 与 L1 另有功能回归。不要把组件、集成短样本与全负载服务性能混用。

## 6 复现与范围

```powershell
.\.venv\Scripts\python.exe verification/native/local_delivery/accept.py --stage LD4 --output build/ld4-NEW_RUN
.\.venv\Scripts\python.exe verification/native/local_delivery/accept.py --stage LD5 --output build/ld5-NEW_RUN
```

输出目录必须不存在。LD4 冻结 100 股票、1 业务消费者、100/350 条每秒总输入（不是每只股票各 350 条）、两种业务策略、两后端，每档预热 3 秒、正式 30 秒、3 轮，共 24 轮、162,000 条正式样本。每轮核对原始 CSV、完整 Journal/Parquet/ClickHouse 内容和各阶段数量。LD5 重新验证生命周期、回退、L1/L2 差分与此前证据，并对最终候选单独采集 4 组短样本；不把先前版本的数据改称最终二进制数据。

容量、慢消费者、进程故障及多目标部分提交使用有界功能用例。standalone 当前暴露一个业务消费者加内部网关，固定股票范围、单个原生 Lane；队列/Publisher 的多目标能力不能当成动态订阅、多 Lane 部署或分布式交付已经通过。cluster 配置会拒绝启用此本机入口；原 P8 功能不因此自动获得新通道验收。

全市场、多 Lane 全负荷、动态业务订阅、Linux 共享内存、真实 SDK、9995WX、多物理机及两小时长稳未在本轮验收。当前桌面已有毫秒级尾延时观测；P50 微秒级不等于 P99/P99.9 微秒目标通过。计划中的扩容建议和目标仍保留，后续须在相应环境单独执行。

