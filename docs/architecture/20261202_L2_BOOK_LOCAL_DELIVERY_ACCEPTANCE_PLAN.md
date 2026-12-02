# L2 Book 本机微秒级交付验收方案

日期：2026-12-02。状态：**LD0—LD5 百量开发验收已执行；结果与候选身份见阶段记录**。

本轮执行范围修订（2026-12-02 用户指令）：仅采集百量并发样本。当前冻结为 100 只股票、一个 C++ 消费者、100/350 条每秒、预热 3 秒、每档 30 秒、各 3 轮。保留同进程与独立进程、业务规则、故障和归档对账。下文 5,600/6,000 只性能、5,000 条每秒、两小时长稳和 100,000 条分位数样本门槛为后续范围，本轮不执行。样本量随报告公开，P99/P99.9 是本次观测分位数；原建议延时目标单列比较，不把样本采集通过冒充完整性能签收。参见 [targets.json](../../verification/native/local_delivery/targets.json)。

实施依据：[代码优化方案](20261202_L2_BOOK_LOCAL_DELIVERY_OPTIMIZATION_PLAN.md)。本文件定义 LD0—LD5 的测试、指标、证据和判定，不能作为新通道性能已通过的报告。现有[第一版 Mock 记录](20261202_V1_MOCK_ACCEPTANCE.md)及 P0—P8 报告保留原范围和原结果。

## 1 验收声明与环境

验收对象是本机 C++ 拟合后的完整 Book 交付。两个后端分别出具 `inproc_spsc` 与 `win_shm_spsc` 结论。第一版使用当前 Windows 电脑与合成数据，接收端为 C++，网络不参与被测数据路径。

| 项目 | 必须记录的内容 |
| --- | --- |
| 候选身份 | Git HEAD、dirty patch 摘要、相关未跟踪源码摘要、依赖锁、编译器、CMake、二进制和测试脚本 SHA256 |
| 硬件与系统 | 本机实测 CPU/核心拓扑、内存、Windows 版本、电源计划、虚拟化、进程优先级 |
| 线程布局 | 处理器组、物理/逻辑核心、NUMA、性能核/能效核、绑定结果 |
| 通道参数 | 后端、ABI、槽位数/字节数、控制预留、扩展池、订阅数、忙轮询或等待 |
| 业务 Profile | 仓库默认策略、合成已核验增量策略分别记录，附单位与质量策略摘要 |
| 输入 | 种子、生成参数、股票全集、行情/控制轨迹、输入 manifest 摘要 |
| 外部负载 | 归档、ClickHouse、网关与 L1 是否开启，其他 CPU/磁盘负载 |
| 计划 | 用例清单、目标文件及摘要、重复次数、预热/计时区间、判定范围 |

当前已知机器为 Intel Core Ultra 7 265K，20 核/20 线程，物理内存 33,663,094,784 字节。每轮开始重新采集环境。正式计时使用 Release；ASan 等正确性工具单独运行，其延时不能填入性能结果。

测试开始和结束核对候选源码、配置与二进制。中途改代码、改目标、替换输入或复用其他构建结果，当前运行不得 PASS。性能通过只适用于报告声明的股票数、输入率、输出率、消费者数和启用服务。

## 2 精确的计时边界

### 2.1 主指标

```text
T_input    已解码事实进入原生顺序处理器
T_formed   一条完整 PublicBook 候选在 Lane 中形成
T0         一条完整 PublicBook 已通过业务与来源门控，准备对外交付
T_enqueue  帧已物化，紧接发布游标操作之前
T1_view    消费者取得完整只读视图及有效租约
T1_copy    消费者完整复制到自有缓冲完成
T_done     消费者释放租约

delivery_view_us = (T1_view - T0) × 1,000,000 / QPC_frequency
delivery_copy_us = (T1_copy - T0) × 1,000,000 / QPC_frequency
materialize_and_wait_us = (T_enqueue - T0) × 1,000,000 / QPC_frequency
publish_to_view_us = (T1_view - T_enqueue) × 1,000,000 / QPC_frequency
native_input_to_view_us = (T1_view - T_input) × 1,000,000 / QPC_frequency
formed_to_view_us = (T1_view - T_formed) × 1,000,000 / QPC_frequency
```

T_formed 在各条 PublicBook 候选形成处记录。T0 在本次领域调用成功、对应来源门控允许时记录，必须早于 BookFrame 构造、扩展分配和等待槽位；不得在入队成功后补记。普通单输出事件同时报告 T_formed→T0 和 T0→T1，且 formed_to_view 也须满足第 3 节同一门槛，避免靠延后发布确认隐藏耗时。全市场 Gap 作为控制类单独统计每条候选、可发布时刻、控制进入时间与整次完成时间，不与普通行情样本混合。后续抛错的调用按旧语义核对，不能把中间候选提前交付。

T_enqueue 在发布操作之前，避免消费者比生产者“发布后打点”更早拿到帧造成负区间。它包含随后发布操作本身的成本，不声称是可见性的精确瞬间。辅助打点和详细样本记录的扰动需要单列对照。

T1_view 在接收 API 已验证必要的帧身份、范围和租约、可以读取完整盘口时记录。只读到 head、通知、指针或序号但尚无有效完整视图不能记录 T1。全字段内容校验可在 T1 后执行，但仍是同一测试的正确性要求，并会影响后续排队。计时后不得从另一数据源补齐 Book。

默认主验收为只读视图模式；复制 API 单独统计，不能用视图延时冒充复制完成。消费者策略、JSON 转换和 Python 对象构造不在主指标内。Python 接口若后续实现，另列到 Python 可见的终点。

### 2.2 时钟与样本

Windows 使用 `QueryPerformanceCounter/QueryPerformanceFrequency`，帧与样本保存原始 ticks，最终统一换算。QPC 适合同一系统内跨线程/进程的间隔计量，不能与 UTC 行情时间相减；接近一 tick 的跨线程次序存在测量分辨率限制。[Microsoft QPC 指南](https://learn.microsoft.com/en-us/windows/win32/sysinfo/acquiring-high-resolution-time-stamps)

测量双读时钟成本、频率、计时线程和记录开销，不从主结果减去估计开销来制造更低数字。±1 tick 的不确定样本单列，更大的反向时间或计时域不匹配使该轮计时失败。不能对负值取绝对值或静默删除异常。

采用 nearest-rank 分位数。分别保存每轮 P50/P95/P99/P99.9/max、完整样本数、预热排除数及直方图或原始样本。三轮分别判定，不能只选最快轮或平均三个 P99。P99.9 正式报告至少包含 100,000 条符合该分组口径的输出，样本不足时延长测试；不混合不同类型样本来掩盖不足。

采样缓存预分配。缓存满、指标线程丢样或只抽取部分订阅时必须可见；正式主指标样本不得缺失。高负载容量探索可以抽样，但单列为探索结果。数据校验摘要关联完整身份；性能低扰动用例与逐字段功能用例均保留。

## 3 初始性能目标与判定方法

以下是本方案建议的第一版工程目标，**尚未实测，不是当前性能结果或 Windows 硬实时承诺**。LD0 将其写入拟建的 `verification/native/local_delivery/targets.json`，连同固定负载、核心布局和必需消费者数冻结后正式测试。若调整，保留旧计划和失败结果，重新运行，不事后修改同一运行的门槛。

| 正常持续负载下的指标 | 同进程 SPSC | Windows 独立进程共享内存 |
| --- | ---: | ---: |
| 完整视图交付 P99 | ≤ 10 µs | ≤ 20 µs |
| 完整视图交付 P99.9 | ≤ 100 µs | ≤ 200 µs |
| 交付缺失、重复、乱序、撕裂 | 0 | 0 |
| 数据或计时样本静默丢失 | 0 | 0 |
| 正常负载输入拒绝、必需队列满、归档丢失 | 0 | 0 |

正式稳态档使用每秒 1,000 和 5,000 条混合行情输入，两档均需通过。输入率不等于 Book 输出率，报告列明每类输入、无输出、单输出和多输出数量。第一轮建议冻结 5,600 只、一个逻辑 Lane、一个必需本机消费者、忙轮询，记录实际业务 Profile。LD3 集成档开启完整归档和兼容网关后继续使用同一目标；纯通道通过不能覆盖集成档。

每档预热至少 30 秒，再测至少 180 秒，且需满足样本数要求；三轮分别启动全新实例。适配启动、字典分配、首次缺页另设冷启动记录。较慢负载覆盖旧测量场景，不用降低正式负载替代未通过的 5,000 条每秒。

最大延时必须报告，初始方案不声明有限硬截止时间；额外统计超过 1 ms 的条数与对应调度/积压证据。复制模式、宽数值扩展路径、多消费者和突发档的目标在 LD0 各自冻结；未定义目标只可给出测量结果，不能标记该性能项 PASS。

正式输入采用开环计划，独立生成器按固定时间表投递；记录 offered、admitted、processed、produced、published、received、archived 与调度迟到。背压不能悄悄降低 offered rate 后仍宣称达到原负载。生成器无法达到计划时容量结果无效/UNVERIFIED；系统按计划收到输入后拒绝或积压超界，按对应条件 FAIL。

## 4 数据来源与负载矩阵

数据从仓库现有 P2/L1 金样与 Mock 生成方法扩展，使用固定种子、固定交易日、沪深股票清单和可手算订单变化。每股先建立有效快照，再交错委托、成交和后续快照，保存完整输入轨迹。均匀轮转与热点分别测试，不用“一股一条”证明持续全市场容量。

仓库默认策略与专门的 synthetic-verified 增量策略分别运行。后者证明算法增量和通道行为，不代表真实 SDK 单位和增量语义已核验。不能把关闭增量计算的结果写成全量逐笔拟合性能。

| 负载 | 内容 | 结论用途 |
| --- | --- | --- |
| W0 编码与最小金样 | 手算 Book、不同数字类型、质量、空值和控制 | 完整字段合同 |
| W1 纯交付 | 预构造完整 BookFrame，至少 1,000,000 次传递 | 队列载荷成本，不计为真实拟合链路通过 |
| W2 原生拟合出口 | 5,600 只，1,000/5,000 输入每秒，快照/委托/成交交错 | 两后端正式原生持续性能 |
| W3 完整应用 | 新 standalone 入口、同样 W2 输入、完整归档和网关后台 | 集成持续性能与完整性 |
| W4 历史对照 | 5,600 只，160/350 条每秒，保留同源输入 | 旧链路分段对照，网络不混入主门槛 |
| W5 扩容与热点 | 6,000 只、20% 股票承载 80% 输入；至少一个多 Lane 配置 | 容量与路由；每股顺序保持 |
| W6 突发与饱和 | 基础 5,000 条每秒，周期性 100 ms 的 5 倍突发；另逐级加压到饱和 | 暴露队列和容量边界，保留满队列样本 |
| W7 多消费者与暂停 | 两个必需消费者、独立可选网关；暂停 1/10/100 ms，再暂停到队列满 | 背压与隔离；每消费者独立计时 |
| W8 本机长稳 | 两后端分别连续 2 小时，5,600 只、5,000 输入每秒、归档开启 | 本机稳定性，不替代原生产 72 小时目标 |

W8 记录常驻/提交内存、扩展池、线程/句柄、共享映射、队列水位、归档落后量和每分钟分位数。预热后不得出现与事件数线性增长的保留对象；RSS 上限、句柄容差、退出时间及背压解除后的恢复时间在 LD0 冻结。全部数据写入独立测试目录，不复用生产库或历史归档前缀。

长稳前按输入率、实际记录大小、样本缓存和归档副本计算内存/磁盘预算，确认测试目录剩余空间满足整轮与安全余量。空间不足作为前置条件缺失，不在运行中静默删样本或减少归档来完成测试。

## 5 功能、并发和故障用例

每例必须有 ID、后端、输入、步骤、预期、实际、数量和证据摘要。共用用例在两后端各执行一次。

| ID | 执行重点 | 必须成立的断言 | 阶段 |
| --- | --- | --- | --- |
| D01 | 完整 Book 编码/读取往返 | 全部公开字段、档位长度、原值和 null/缺省一致，整数和 float 类型不混同 | LD0/LD1 |
| D02 | P2 差分与观察流 | 原输出、状态、决定一致；同一步 Gap 与拟合输出顺序一致且各出现一次；候选形成后注入异常，无提前发布 | LD1 |
| D03 | L1/P4/P5/P6/P8 回归 | L1 回放和持久决定不变；历史查询、离线 runner 和接口合同不回归 | LD3 |
| D04 | 策略与边界 | 无基线、重复、乱序、迟到快照、来源代际、清理、时段、单位未核验按原金样 | LD1/LD3 |
| D05 | 帧和身份 | 超长、坏版本/偏移、未知字典、源宽序号、交付计数临界点处理正确，无越界/截断 | LD1/LD2 |
| D06 | 借用与槽位环回 | 持有旧视图并尝试绕环至少两次，旧槽位不能重写，释放前内容恒定，复制后独立有效 | LD1/LD2 |
| D07 | 独立进程共享内存 | 两真实进程故意采用不同映射地址，持续逐字段校验，无撕裂和进程指针依赖 | LD2 |
| D08 | 任一端崩溃/重启 | 写一半、发布前后、持租约时终止进程，旧映射不复用，新代数握手，旧 Book 不冒充当前值 | LD2 |
| D09 | 队列满及多输出 | 小容量触发全股票 Gap 和慢消费者，必需输出有序送达或明确失败，无覆盖或重复拟合 | LD1/LD2 |
| D10 | 来源 ready/失效与批次 | 来源撤销后不发布为当前有效值；阻塞批次后续事件时，前面 Book 已可见；不延后 T0 | LD1/LD3 |
| D11 | 多订阅与多 Lane | 每股路由稳定、每通道序号连续；过滤不造缺口，多目标部分提交重试不重复 | LD3/LD4 |
| D12 | 归档与网关干扰 | 归档阻塞、ClickHouse 慢、网关停读可观测；正常档完整对账，故障档明确持久水位与未完成范围 | LD3 |
| D13 | 正常停止与回退 | 排空必需记录、控制和归档；消费者收到 End，释放旧租约后销毁；回退只走一个发布路径 | LD5 |
| D14 | 计时/汇总器反例 | 缺样本、空结果、负值、构建混用、改目标、漏必选例、只选最佳轮均拒绝 PASS | LD0/LD4 |
| D15 | 扩展值、CPU 和资源 | 宽整数/长原因精确保留；扩展池耗尽可见，绑核失败明确，长稳资源受控 | LD1/LD2/LD4 |

D06 不要求生产者在租约未释放时强行绕环成功，正确行为可以是背压，用计数和状态证明未覆盖。D08 对崩溃时未知的交付/落盘区间明确记录，不要求内存通道保证持久化 RPO=0。

故障例预期出现队列满或拒绝时按故障合同判定，样本和计数保留在故障分组。正常负载的满队列不能按“预期背压”豁免，长尾不能静默删除。

## 6 对账与规则覆盖

使用参考提交 `9c3c6548c51f20b4a4bb97e730b0687c313955b2` 的独立 oracle，覆盖 L2-01—13 和 L1-01—13。P2/P3 用例和种子继续作为基础；实际数量由本轮计划决定并完整记录，不能复制旧报告的 209/40 个 PASS 数字代替执行。

同一输入驱动 oracle、原生离线 trace、新实时观察流。新流去掉纯交付元数据后与 PublicBook 逐字段一致。业务 epoch 仅允许按冻结计划做部署身份映射，不能顺带忽略源代际、业务序号、状态、质量或时间差异。新控制帧另按生命周期合同验证。

每通道至少记录如下守恒关系：

```text
expected_frames = expected_books + expected_controls + explicitly_requested_baselines
expected_frames = received_frames + explicitly_failed_undelivered_frames
duplicate_frames = 0
unexpected_frames = 0
normal_run_explicitly_failed_undelivered_frames = 0
```

`expected_books` 来自 oracle 可发布输出及冻结来源门控，不是输入条数。多股票 Gap 可一条输入对应多条输出。分片、过滤和重连按该次订阅合同生成期望集合。

归档按完整输入/拟合/决定合同独立对账，包括未公开的拟合、配置和控制。正常 W3/W8 排空后核对 journal、Parquet 与 ClickHouse 约定查询范围，数量、内容、manifest 和缺口一致。交付帧数量不能直接替代归档记录数量。归档失败使集成验收 FAIL，即使接收延时达标。

## 7 执行顺序与命令合同

环境冻结 → 编码与规则差分 → SPSC 正确性 → 独立进程与故障 → 实际入口集成 → 性能三轮 → 长稳 → 回退 → 汇总。测试入口先通过 D14 反例，避免空报告误判。

### 7.1 当前已有回归命令

以下为已有入口，先按 [native 构建说明](../../native/qmt/README.md)准备依赖并构建当前 Release。输出目录每轮新建，实际运行与结果见阶段记录，本节保留回归命令。

```powershell
.\.venv\Scripts\python.exe verification/native/p2/check.py --exe build/native-windows-release/Release/qmt-l2-replay.exe --output build/local-delivery-p2-RUN_ID --seeds 16 --steps 400
.\.venv\Scripts\python.exe verification/native/p3/check.py --exe build/native-windows-release/Release/qmt-l1-replay.exe --output build/local-delivery-p3-RUN_ID
ctest --test-dir build/native-windows-release -C Release --output-on-failure
```

P4/P5/P6/P8 与 Mock 集成复用各阶段入口和配置，不复用旧结果。新应用、配置和 C++ 接入命令已在运行说明补齐。

### 7.2 已实现的验收入口

从仓库根目录运行，输出目录必须是新目录：

```powershell
.\.venv\Scripts\python.exe verification/native/local_delivery/accept.py --stage LD4 --output build/local-delivery-ld4-RUN_ID
.\.venv\Scripts\python.exe verification/native/local_delivery/accept.py --stage LD5 --output build/local-delivery-ld5-RUN_ID
```

--stage 支持 LD0—LD5，各阶段必选用例和参数写入输出 plan.json。LD4 为 100 股票、1 业务消费者、两策略、100/350 条每秒总输入、两后端各 3 轮；本机配置采用接入/Journal 4096 槽和 16/32 MiB 序列化字节预算、Book 1024 槽、Journal 1 秒分组。所有输入必须处理和完整归档，供数结束后处理积压不得超过 5 秒；增长缓冲不能替代该门槛。记录实际供数时间、积压排空时间、峰值待持久化跨度，RPO=0 不在承诺内。

LD5 重新验收最终候选、复核 LD0—LD4 的已提交证据，并另取 4 组短样本，不能用新构建摘要重新标注旧样本。独立进程测试启动实际可执行文件，线程回显不能替代进程隔离。复制模式有完整性测试，当前正式延时分布为借用视图模式。完整应用的 L1/HTTP/WS 为功能回归，持续延时样本包含内部兼容转换与完整归档，但不代表同时满载所有服务。

## 8 证据包与机器可读判定

每次运行输出独立目录。

| 文件 | 必须包含 |
| --- | --- |
| `plan.json`、`targets.json` | 冻结用例、负载、目标、版本与摘要 |
| `environment.json`、`build_identity.json` | 系统、拓扑、源码与二进制身份、dirty patch 清单 |
| `input_manifest.json`、`inputs/` | 可重建或直接重放的完整输入与控制 |
| `contract.json`、`differential.json` | 差分、规则覆盖、首处分歧及因果前缀 |
| `samples/`、`latency.json` | ticks、计时域、交付身份、逐轮/消费者/事件类型统计 |
| `counters.json` | offered/admitted/processed/expected/received、队列满、背压、缺失、重复、乱序 |
| `archive_audit.json` | 归档对账、缺口、水位及未完成区间 |
| `faults.json`、`resources.json` | 故障时刻、退出/恢复、映射与资源时间序列 |
| `junit.xml`、`logs/` | 每例退出码与执行日志 |
| `result.json`、`REPORT.md` | 结论、边界、失败项、未验证项和证据哈希 |

建议结果模板如下，空字段不能自动通过。

```json
{
  "schema": "qmt.local-delivery.acceptance.v1",
  "status": "NOT_STARTED",
  "backend": "win_shm_spsc",
  "scope": "windows_local_cpp_mock",
  "candidate_hash": null,
  "plan_hash": null,
  "targets_hash": null,
  "input_manifest_hash": null,
  "case_counts": {"required": 0, "pass": 0, "fail": 0, "unverified": 0},
  "contracts": "NOT_STARTED",
  "latency": "NOT_STARTED",
  "integrated_archive": "NOT_STARTED",
  "stability": "NOT_STARTED",
  "rollback": "NOT_STARTED",
  "actual_metrics": null,
  "real_sdk": "UNVERIFIED",
  "target_9995wx": "UNVERIFIED",
  "cluster_local_delivery": "UNVERIFIED",
  "evidence": []
}
```

该 scope 的全部必选项、三轮性能和正常对账通过才允许 `status=PASS`。已执行断言不满足为 FAIL；未执行、缺证据或缺环境为 UNVERIFIED/NOT_STARTED，不能把 SKIP 计成功。一个后端通过不覆盖另一个后端。已有 Mock 总结果、P9/P10 和生产状态不被本报告自动改写。

## 9 本次文档交付状态

| 项目 | 当前状态 |
| --- | --- |
| 代码优化方案、字段/生命周期合同、文件级清单 | 已编写 |
| 本机 Mock 验收计划、初始目标、用例及证据模板 | 已编写 |
| 功能、生命周期与验收流程 `.mmd` 图源 | 已编写 |
| LD0—LD5 代码与新测试入口 | 百量开发范围 PASS，见阶段记录 |
| 同进程和独立进程延时实测 | 已采集，微秒级 P99/P99.9 目标未通过 |
| 真实 QMT SDK、9995WX、Linux 和多物理节点 | UNVERIFIED |

已新增带运行编号的验收记录，保留实测值和失败证据。本文件继续作为规范，不覆盖原始失败记录或把建议阈值改写为实测结果。

实际结果：[阶段验收记录](20261202_LD_DEVELOPMENT_ACCEPTANCE.md)；运行与回退：[运行说明](20261202_L2_BOOK_LOCAL_DELIVERY_RUNBOOK.md)。本轮 PASS 依照开头用户修订的百量样本范围，不覆盖原计划的全市场/长稳/多 Lane 性能要求。
