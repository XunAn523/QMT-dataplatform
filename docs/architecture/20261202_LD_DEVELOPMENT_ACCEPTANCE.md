# 本机 Book 交付开发与阶段验收记录

本轮按用户 2026-12-02 的最新要求，采用百量并发采集当前电脑延时样本。实现范围沿用 [代码方案](20261202_L2_BOOK_LOCAL_DELIVERY_OPTIMIZATION_PLAN.md)，测试范围采用 [验收方案的执行修订](20261202_L2_BOOK_LOCAL_DELIVERY_ACCEPTANCE_PLAN.md)。每阶段验收后单独提交并推送 `dev`。全市场性能、长稳、真实 SDK 与目标机保持 UNVERIFIED。

| 阶段 | 结果 | 证据与范围 |
| --- | --- | --- |
| LD0 | PASS | 冻结 Book ABI、无损编码参考、百量样本目标；20 项测试通过，其中 14 项验证正常/错误证据判定。[最终结果](../../verification/native/reports/20261202_ld0_final/LD0.result.json) |
| LD1 | 功能 PASS，样本完成 | 同进程 SPSC、完整视图与逐事件观测；12 轮、81,000 条计时样本。[结果](../../verification/native/reports/20261202_ld1/LD1.result.json)。P99 建议目标未达到，详见下文。 |
| LD2 | 功能 PASS，样本完成 | Windows 独立进程共享内存、7 项进程故障用例和 12 轮样本。[结果](../../verification/native/reports/20261202_ld2/LD2.result.json)。P99 建议目标未达到。 |
| LD3 | 功能 PASS | 新原生入口、跨进程来源门控、后台兼容转换与必需归档；两后端各 100 股票完整对账。[结果](../../verification/native/reports/20261202_ld3_final/LD3.result.json) |
| LD4 | 功能 PASS，完整样本完成 | 实际原生入口、两后端 24 轮、162,000 条正式样本及逐轮三层归档对账。[结果](../../verification/native/reports/20261202_ld4_complete/LD4.result.json) |
| LD5 | 开发范围 PASS | 关闭/故障/回退、最终候选短样本、全部阶段证据复核。[结果](../../verification/native/reports/20261202_ld5_final/LD5.result.json) |

LD0 实际执行 `verification/native/local_delivery/accept.py --stage LD0 --output verification/native/reports/20261202_ld0`。参考二进制明确包含大于 uint64 的业务序号、float64 和超过 int64 的数量、中文诊断及 null 时间；schema 将数值类型和实际字节布局固定。判定器覆盖空计划、漏例、重复例、未执行、失败/跳过、构建/目标变更、证据篡改、负延时、非有限值和丢样本。此结果不包含新 C++ 通道性能。

## LD1 同进程开发验收

新增二进制 BookFrame、无损编码/读取、可借用的 SPSC 载荷区和只记录候选的 Lane 观察点。固定数值区之外的宽整数、长诊断使用有界字节区，消费者持有租约时不能复用。关闭后继续排空；短复制缓冲返回错误而不消费记录。CMake 对源码/头文件内容建立重新配置依赖，避免旧构建摘要混入新二进制。

4 项 CTest 通过。新合同测试包含 45 项断言和 50,000 次有序传递；Python/C++ 独立编码逐字节相同。既有 L2 209 组、7,572 步及 L1 40 组、3,659 步严格差分通过。提交同时保留工作区已有的原生 P8 调用助手与 L1 容量修改，P8 外部基础设施另按其原验收范围追溯。

本机 100 只股票、一个消费者，两种业务策略，在 100/350 输入每秒下各 3 轮，每轮预热 3 秒、测量 30 秒。共 81,000 条正式计时样本，交付缺失和正常队列满均为 0；CSV 逐行重算的分位数与原生报告一致。每轮 P50 为 1.7—3.2 µs，P99 为 4,084.2—6,340.8 µs，全部样本最大值为 28,632.0 µs。**P99 ≤10 µs 的建议目标未达到**，常态微秒交付不能替代尾延时达标。

采用物理核心对应的逻辑核 0、1、6，普通线程优先级。在当前桌面环境观测到长尾；尚未完成调度归因，不能把长尾全部归因于操作系统。归档和实际单机服务接入属于 LD3，本阶段样本不包含这两项。本阶段 PASS 仅代表用户修订后的组件功能和样本采集范围。

复现：`verification/native/local_delivery/accept.py --stage LD1 --output <新目录>`。[逐轮统计](../../verification/native/reports/20261202_ld1/latency.json) · [原始数据与证据索引](../../verification/native/reports/20261202_ld1/evidence.json)

## LD2 独立进程共享内存开发验收

新增 Windows x64 命名映射、Interlocked 游标屏障、进程独占端点与可借用载荷区。只发布完整描述符；消费者持有租约时载荷不可复用。名称被旧进程持有时拒绝重新初始化，重建必须使用新流名称。

4 项 CTest、20 项证据校验测试、Python/C++ 编码比对以及 7 项实际进程测试通过。进程测试覆盖不同虚拟地址、5,000 条变长载荷和回绕、慢消费者、重复端点、发布前后崩溃、消费者死亡、损坏帧和旧映射防复用。崩溃测试仅终止测试创建的子进程。

100 只股票、一个独立 C++ 消费者，两种策略、100/350 输入每秒，各 3 轮；每轮预热 3 秒并测量 30 秒。81,000 条正式计时样本，正常运行丢失、重排、队列满均为 0。Python 从 CSV 重算全部分位数，和原生报告一致。逐轮 P50 为 2.0—4.4 µs，P99 为 1,772.6—6,872.4 µs，全部样本最大值 26,685.1 µs。**P99 ≤20 µs、P99.9 ≤200 µs 的建议目标均未达到**；验收仅覆盖组件功能和当前电脑样本。

本次沿用 LD1 的核心布局和普通优先级，不把两个不同桌面运行时段的差异解释为后端性能优势。完整归档与真实服务入口尚属 LD3。

复现：`verification/native/local_delivery/accept.py --stage LD2 --output <新目录>`。[逐轮统计](../../verification/native/reports/20261202_ld2/latency.json) · [原始数据校验](../../verification/native/reports/20261202_ld2/raw_validation.json) · [证据索引](../../verification/native/reports/20261202_ld2/evidence.json)

## LD3 实际单机入口与完整归档

新增 `qmt-l2-local-service`，与离线入口复用原 Lane 规则，成功完成每条调用后发布完整 Book；归档响应和兼容网关 JSON 在后台生成。批处理中的 Book 不等待整批响应。`Publisher` 对必需目标逐个提交，后续目标背压时不重复发送给前面已成功的目标。

来源 ready/revoke 使用独立 Windows Interlocked 共享门控；撤销不可在原代数恢复。原生服务监视来源进程退出，独立消费者同时检查来源与生产者存活。Start、Epoch、Clear、End 与 Book 共用有序通道，异常失效另以原子状态优先通知。新流名称不能覆盖仍被持有的旧映射。

严格配置默认关闭；启用后，Python 兼容池只从新的网关消费通道发布 Book，旧 RPC 输出不再重复发布。必需归档入队等待容量，超时显式失败且不推进已生成游标；正常结束先排空消费者，记录 End，再完成 Journal 封口。收到内存 Book 与本地持久化、可查询水位仍是不同承诺。

正式验收包括 4 项 CTest、23 项服务测试（含 19 组原 Lane 边界）、9 项配置测试、L2 209 组/7,572 步、L1 40 组/3,659 步、原 P8 的本机分片规划比较、20 项归档回归及 4 项旧单机入口回归。两个后端各运行 100 只股票的快照/委托/成交 300 条输入；300 个公开 Book 和 300 个内部拟合输出逐值对账，302 条配置/事实/结束记录在 Journal、Parquet、ClickHouse 一致。共享内存消费者实际独立进程收到 303 条 Book/控制帧，其中 Book 300 条；同进程接收游标亦独立核对。HTTP/WS 输出与历史记录一致。

本阶段保留并纳入构建依赖的工作区已有 P8 Python 模块、L1 容量适配和 Windows 长路径归档适配；只重验 P8 本机分片规划与新开关拒绝行为，**没有重跑集群基础设施验收或全市场容量测试**。其余未涉及的历史文档和报告仍保留在工作区。首次正式回归发现新增监控字段改变旧 `health()` 字典合同，已恢复旧默认字段并通过最终全套验收；失败报告保留用于追溯。

复现：`verification/native/local_delivery/accept.py --stage LD3 --output <新目录>`。[最终证据](../../verification/native/reports/20261202_ld3_final/evidence.json) · [同进程对账](../../verification/native/reports/20261202_ld3_final/inproc_spsc-integration.json) · [独立进程对账](../../verification/native/reports/20261202_ld3_final/win_shm_spsc-integration.json)。本阶段为功能集成验收，不能用这 300 条功能数据替代 LD4 的正式延时分布。


## LD4 背压、故障与实际入口延时样本

增加完整复制、短缓冲不消费、100 股票 Gap 扇出、慢消费者、部分目标提交不重复、必需消费者缺席、来源宿主死亡和样本校验反例。采样采用可选 pinned_above_normal 布局，原默认 normal 保持不变；不是实时调度，也不能由单次桌面运行推出绑核的因果收益。

三次正式运行暴露 Mock 入口溢出，失败记录分别保留在 [首次报告](../../verification/native/reports/20261202_ld4/LD4.result.json) 、[进程隔离后报告](../../verification/native/reports/20261202_ld4_final/LD4.result.json) 和 [缩短事务后报告](../../verification/native/reports/20261202_ld4_accepted/LD4.result.json)。先将 Parquet/ClickHouse 导入移至独立进程，再将 Parquet 构建、完整校验和文件持久化移出 Journal 的 SQLite 写事务；注册时重核批次身份并短事务提交，保留原孤儿文件恢复和保留期互斥。新的定向测试在暂停 Parquet 发布时，确认新 Journal 记录仍可提交。后续诊断还观测到数秒 fsync 等待；Parquet 改为逐组解码和写入，避免整包 Python 对象常驻。最终冻结的运行配置将接入与 Journal 槽位设为 4096，分别保持 16 MiB 与 32 MiB 序列化字节预算，原生 Book 队列仍为 1024。归档分组窗口为 1 秒（默认仍 0.02 秒），减少刷盘次数，代价是可能延后持久化确认。新增供数结束后 5 秒内处理完积压的硬门槛，避免仅靠缓冲推迟失败；逐轮同时报告实际供数时间、排空延迟及未持久化序号跨度峰值。这是当前电脑的有界暂停吸收配置，不是长期 350 条/秒吞吐保证。

Windows venv 后台工作进程采用 CPython multiprocessing 同款启动方式绕过解释器转发器，握手核对实际 PID，确保故障测试和超时清理终止的是本次工作进程。

正式功能组通过：5 项 CTest、41 项服务/配置/来源与归档并发测试、7 项共享内存进程故障、20 项证据校验、3 项集成（含导入进程死亡与恢复）、20 项既有归档回归。归档回归覆盖崩溃、孤儿文件接管、压实、保留期和历史查询。

持续采样为 100 只股票、一个业务消费者，100/350 条每秒总输入（不是每只股票各 350 条），两种策略、两后端、各 3 轮；按计划供数预热 3 秒、测量 30 秒，并收集这些输入对应的全部接收（包括排空尾部）。共 24 轮、162,000 条正式样本；包括预热的 178,200 条输入全部处理，178,248 条配置/事实/结束归档在 Journal、Parquet、ClickHouse 逐值一致。正常交付缺失、重复、乱序、队列满、采样丢失及归档丢失均为 0。归档入队等待与入口峰值单独报告，不冒充没有任何背压。

以下为各轮观测分位数的范围，最大值取该后端所有样本；单位均为微秒，不是将多轮混合后的分位数。

| 后端 | 每轮 P50 | 每轮 P99 | 每轮 P99.9 | 最大值 |
| --- | --- | --- | --- | --- |
| inproc_spsc | 1.1–4.6 | 6,538.8–9,262.0 | 11,917.4–32,513.1 | 48,433.7 |
| win_shm_spsc | 1.9–7.8 | 6,618.9–14,432.1 | 11,888.9–227,234.4 | 247,200.4 |

全矩阵入口队列峰值 97/4096；归档等待循环计数合计 0；供数结束后的处理排空最大 0.0627 秒；未持久化序号跨度峰值 3329。
**两个后端的微秒级 P99/P99.9 建议目标未达到。** 本阶段 PASS 是用户修订后的功能、完整性与样本采集结论。正式持续样本包含真实原生入口、内部兼容转换、必需 Journal、Parquet 和 ClickHouse；L1 与外部 WS 的并发持续压力不在这组样本中，HTTP/WS/L1 另有功能回归。两小时长稳、全市场和目标机后置。

复现：verification/native/local_delivery/accept.py --stage LD4 --output <新目录>。[逐轮统计](../../verification/native/reports/20261202_ld4_complete/latency.json) · [原始数据复算](../../verification/native/reports/20261202_ld4_complete/raw_validation.json) · [证据](../../verification/native/reports/20261202_ld4_complete/evidence.json)。


## LD5 生命周期、接入与最终交付

首次正式运行在新增回退用例出现 source:RuntimeError，[失败报告](../../verification/native/reports/20261202_ld5/LD5.result.json) 保留。原报告没有完整状态，不能将原因断定为磁盘或 CPU。随后为真实排空屏障增加耗时、原始异常和状态证据，保持原 12 秒期限，独立复测、三轮定向复测和最终正式复验通过；[定向诊断](../../verification/native/reports/20261202_ld5_diagnostics/summary.json) 不替代正式门槛。第一次失败的根因尚未确认，后续未复现，不能据此宣称长稳已验证。

提供只读 BookAccess：直接读取完整订单簿视图（最多十档）、质量/诊断、可空时间、128 位身份、float64 位模式和宽整数，不要求消费者解析 JSON 或更新本地 book。借用字段受租约约束；完整复制仍由独立缓冲持有。

正常 EOF 关闭必须排空完整 Book 与 End；异常退出、格式错误、回调失败和无 End 的已开始流均返回明确失败。独立消费者在获取前和取得帧后检查生产者存活，拒绝已死亡生产者残留的排队 Book。关闭方法幂等，但第一次异常关闭不会被当成成功。失效通知实际由 SourceGate/存活检查保障，不保证异常时还有可消费的 Unavailable FIFO 帧。

验收重新执行 CTest、服务等价与故障、归档并发、共享内存故障、证据校验、L2 209 组/7,572 步和 L1 40 组/3,659 步严格差分。完整入口与归档、20 项归档回归及旧入口回退通过；显式 enabled=false 后只保留原发布路径，交付序号为 0，不出现新通道的重复发布。

聚合器重新校验 LD0—LD4 的计划、候选身份、必选用例和每项证据 SHA256，并确认已提交结果的 Git 字节一致。最终候选另外执行两策略 × 两后端共 4 轮短样本：100 股票、350 条每秒总输入、预热 3 秒、测量 3 秒，4,200 条正式样本及每轮 2,102 条归档完整对账。LD4 的 24 轮数据保留 LD4 候选身份；不将其改称最终二进制的数据。

运行、C++ 接入、持久化边界与回退步骤见 [运行说明](20261202_L2_BOOK_LOCAL_DELIVERY_RUNBOOK.md)。[最终证据](../../verification/native/reports/20261202_ld5_final/evidence.json) · [最终短样本](../../verification/native/reports/20261202_ld5_final/latency.json) · [阶段提交链](../../verification/native/reports/20261202_ld5_final/prior_stages.json)。

本轮交付结论为当前 Windows 电脑的百量 Mock 开发范围通过。真实 SDK、9995WX、Linux 共享内存、全市场/多 Lane 全负荷、动态订阅、集群本机交付和两小时长稳未验收。微秒级尾延时目标没有因完成代码交付而自动达成。

最终候选四轮短样本如下，单位为微秒；每轮仅 3 秒正式窗口，不替代 LD4 的重复持续采样。

| 后端 | 策略 | P50 | P99 | P99.9 | 最大值 |
| --- | --- | --- | --- | --- | --- |
| inproc_spsc | repository_defaults | 1.2 | 10,690.1 | 13,608.0 | 13,633.0 |
| win_shm_spsc | repository_defaults | 2.6 | 7,509.5 | 8,889.8 | 8,919.7 |
| inproc_spsc | synthetic_verified | 1.2 | 9,437.2 | 9,915.8 | 9,948.1 |
| win_shm_spsc | synthetic_verified | 2.3 | 6,486.2 | 8,531.7 | 8,559.8 |
