# 本机 Book 交付开发与阶段验收记录

本轮按用户 2026-12-02 的最新要求，采用百量并发采集当前电脑延时样本。实现范围沿用 [代码方案](20261202_L2_BOOK_LOCAL_DELIVERY_OPTIMIZATION_PLAN.md)，测试范围采用 [验收方案的执行修订](20261202_L2_BOOK_LOCAL_DELIVERY_ACCEPTANCE_PLAN.md)。每阶段验收后单独提交并推送 `dev`。全市场性能、长稳、真实 SDK 与目标机保持 UNVERIFIED。

| 阶段 | 结果 | 证据与范围 |
| --- | --- | --- |
| LD0 | PASS | 冻结 Book ABI、无损编码参考、百量样本目标；20 项测试通过，其中 14 项验证正常/错误证据判定。[最终结果](../../verification/native/reports/20261202_ld0_final/LD0.result.json) |
| LD1 | 功能 PASS，样本完成 | 同进程 SPSC、完整视图与逐事件观测；12 轮、81,000 条计时样本。[结果](../../verification/native/reports/20261202_ld1/LD1.result.json)。P99 建议目标未达到，详见下文。 |
| LD2 | NOT_STARTED | Windows 独立进程共享内存与故障合同 |
| LD3 | NOT_STARTED | 来源门控、归档、网关与单机入口集成 |
| LD4 | NOT_STARTED | 百量样本、有限突发和多消费者功能；大容量长稳后置 |
| LD5 | NOT_STARTED | 关闭、回退与完整交付汇总 |

LD0 实际执行 `verification/native/local_delivery/accept.py --stage LD0 --output verification/native/reports/20261202_ld0`。参考二进制明确包含大于 uint64 的业务序号、float64 和超过 int64 的数量、中文诊断及 null 时间；schema 将数值类型和实际字节布局固定。判定器覆盖空计划、漏例、重复例、未执行、失败/跳过、构建/目标变更、证据篡改、负延时、非有限值和丢样本。此结果不包含新 C++ 通道性能。

## LD1 同进程开发验收

新增二进制 BookFrame、无损编码/读取、可借用的 SPSC 载荷区和只记录候选的 Lane 观察点。固定数值区之外的宽整数、长诊断使用有界字节区，消费者持有租约时不能复用。关闭后继续排空；短复制缓冲返回错误而不消费记录。CMake 对源码/头文件内容建立重新配置依赖，避免旧构建摘要混入新二进制。

4 项 CTest 通过。新合同测试包含 45 项断言和 50,000 次有序传递；Python/C++ 独立编码逐字节相同。既有 L2 209 组、7,572 步及 L1 40 组、3,659 步严格差分通过。提交同时保留工作区已有的原生 P8 调用助手与 L1 容量修改，P8 外部基础设施另按其原验收范围追溯。

本机 100 只股票、一个消费者，两种业务策略，在 100/350 输入每秒下各 3 轮，每轮预热 3 秒、测量 30 秒。共 81,000 条正式计时样本，交付缺失和正常队列满均为 0；CSV 逐行重算的分位数与原生报告一致。每轮 P50 为 1.7—3.2 µs，P99 为 4,084.2—6,340.8 µs，全部样本最大值为 28,632.0 µs。**P99 ≤10 µs 的建议目标未达到**，常态微秒交付不能替代尾延时达标。

采用物理核心对应的逻辑核 0、1、6，普通线程优先级。在当前桌面环境观测到长尾；尚未完成调度归因，不能把长尾全部归因于操作系统。归档和实际单机服务接入属于 LD3，本阶段样本不包含这两项。本阶段 PASS 仅代表用户修订后的组件功能和样本采集范围。

复现：`verification/native/local_delivery/accept.py --stage LD1 --output <新目录>`。[逐轮统计](../../verification/native/reports/20261202_ld1/latency.json) · [原始数据与证据索引](../../verification/native/reports/20261202_ld1/evidence.json)
