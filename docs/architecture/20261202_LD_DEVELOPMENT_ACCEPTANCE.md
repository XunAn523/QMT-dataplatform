# 本机 Book 交付开发与阶段验收记录

本轮按用户 2026-12-02 的最新要求，采用百量并发采集当前电脑延时样本。实现范围沿用 [代码方案](20261202_L2_BOOK_LOCAL_DELIVERY_OPTIMIZATION_PLAN.md)，测试范围采用 [验收方案的执行修订](20261202_L2_BOOK_LOCAL_DELIVERY_ACCEPTANCE_PLAN.md)。每阶段验收后单独提交并推送 `dev`。全市场性能、长稳、真实 SDK 与目标机保持 UNVERIFIED。

| 阶段 | 结果 | 证据与范围 |
| --- | --- | --- |
| LD0 | PASS | 冻结 Book ABI、无损编码参考、百量样本目标；20 项测试通过，其中 14 项验证正常/错误证据判定。[最终结果](../../verification/native/reports/20261202_ld0_final/LD0.result.json) |
| LD1 | 功能 PASS，样本完成 | 同进程 SPSC、完整视图与逐事件观测；12 轮、81,000 条计时样本。[结果](../../verification/native/reports/20261202_ld1/LD1.result.json)。P99 建议目标未达到，详见下文。 |
| LD2 | 功能 PASS，样本完成 | Windows 独立进程共享内存、7 项进程故障用例和 12 轮样本。[结果](../../verification/native/reports/20261202_ld2/LD2.result.json)。P99 建议目标未达到。 |
| LD3 | 功能 PASS | 新原生入口、跨进程来源门控、后台兼容转换与必需归档；两后端各 100 股票完整对账。[结果](../../verification/native/reports/20261202_ld3_final/LD3.result.json) |
| LD4 | NOT_STARTED | 百量样本、有限突发和多消费者功能；大容量长稳后置 |
| LD5 | NOT_STARTED | 关闭、回退与完整交付汇总 |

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
