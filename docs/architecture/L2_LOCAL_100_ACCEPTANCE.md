# 本机百股 L2 优化分阶段验收

**执行记录见 [OPT0](OPT0_ACCEPTANCE.md) 和后续各阶段验收报告。** 本机 Mock 成绩不承诺硬实时延时。

经用户确认，OPT0–3 的回执、可查询、全量读回和 L1 持久化延时保留原阈值与超线标记，仅作观察。业务、完整性、恢复、队列边界、交付延时和资源保护线继续生效。OPT4–5 执行原表全部门槛。

[代码优化方案](L2_LOCAL_100_OPTIMIZATION.md) · [原始基线摘要](L2_LOCAL_100_BASELINE.json) · [逐阶段 A/B 填报表](L2_LOCAL_100_COMPARISON.csv) · [Windows 交付清单](AS7_WINDOWS_RELEASE.json) · [安装与恢复手册](WINDOWS_MOCK_V1.md)

## 1. 验收如何判定

1. 先通过业务差分、消息完整性和归档恢复，再判断性能。出现一个不可解释的字段差异、重复发布、序号缺口、错误确认或恢复冲突，该阶段直接 FAIL。
2. 固定本机、100 只股票、4 个分片、1 个独立 C++ 读者、每秒合计 350 条。前后相同的输入、拓扑、投喂、读者、编译选项、测点及存储语义。只改变当阶段登记的变量。
3. 有效的性能判断来自同期 3 对运行。历史单轮仅用于确定优先级。候选未实现、缺少环境或有效样本不足记 UNVERIFIED。功能通过但指定收益不能复现记 NO_GAIN，默认不合入该优化。功能或保护线失败记 FAIL。
4. 各阶段只保留通过项。被撤回的方案仍保留记录。若阻塞在某个优化点，可先从上一通过版本继续独立工作，最终报告明确标出未通过或未执行项，不能将它计入已完成范围。

### 已有数据和勘误

本次核对 Windows v1 的 64 个文件、证据包的 36 个清单项。用已有 C++ 工具从两轮生产端和消费端原始时钟重新计算，6 份统计文件与留存版本逐字节一致。历史样本均为 2026-12-26 单轮，不构成新的 A/B。

本次还在同一台电脑上用交付版实跑了第 6 节的短验收，现有 CTest 5/5、原生存储 9 组及新增关停与损坏回归、冻结 249 个场景和短回放 18/18 全部通过。本机独立结果目录为 `H:\CodeX\.qmt-local\cpp\as7\opt-69af2273dede43e4b7954edb19ff1ef0`。这只验证原版及命令可复现，未运行尚不存在的候选，也未签收新增的测量驱动。

**冻结场景数以校验程序为准。** [AS7B 历史报告](AS7B_STORAGE_ACCEPTANCE.md) 和 [Windows 历史报告](AS7_WINDOWS_ACCEPTANCE.md) 的 L1、L2 分项计数写反。[frozen_check.cpp](../../native/qmt/apps/frozen_check.cpp) 明确 p2 对应 L2 209 场景、7,572 步，p3 对应 L1 40 场景、3,659 步。合计 249 场景、11,231 步。历史包与报告原样保留。

| 路径 / 历史指标（µs） | P50 | P95 | P99 | P99.9 | 最大 |
|---|---:|---:|---:|---:|---:|
| 原版，标准化输入至视图 | 75.3 | 113.9 | 158.5 | 286.1 | 1,437.5 |
| 原版，计划投喂至视图 | 75.6 | 116.8 | 166.9 | 301.3 | 1,437.5 |
| 原版，分片开始至就绪 | 61.0 | 91.6 | 129.0 | 187.5 | 272.2 |
| 原版，Book 形成至视图 | 13.4 | 23.9 | 44.9 | 133.7 | 252.9 |
| 原版，分片就绪至视图 | 7.4 | 15.0 | 31.0 | 120.9 | 246.9 |
| 原版，分片就绪至接收校验完成 | 8.2 | 16.2 | 31.9 | 128.8 | 252.8 |
| 诊断，接收至完成标准化 | 102.2 | 149.3 | 209.4 | 290.7 | 1,015.6 |
| 诊断，原始帧接收至视图 | 174.2 | 245.1 | 324.2 | 500.6 | 1,357.8 |
| 诊断，缓存写回至视图 | 9.3 | 17.9 | 40.6 | 124.0 | 157.4 |

| 原版异步路径（ms） | P50 | P99 | 必须解释的边界 |
|---|---:|---:|---|
| 分片就绪至结果日志准入 | 350.49 | 1,935.31 | 含投影与等待，不是磁盘写耗时 |
| 结果日志准入至取回持久 ACK | 280.81 | 1,058.54 | 含等待提交、合批、写入、持久屏障和取回执 |
| 分片就绪至取回持久 ACK | 938.99 | 2,277.03 | 主存储指标，避免把等待移到准入前 |
| 分片就绪至 PG 可查 | 7,945.11 | 12,845.13 | 整轮共享终点 |
| 分片就绪至全量回读结束 | 11,811.61 | 16,711.63 | 当前内置名 fit_queryable 指向 verified |
| L1 意图至 PG 确认 / CH 尝试 | 14,358.74 / 14,360.07 | 14,359.47 / 14,360.80 | 300 根分钟线共享组级终点，未测实际网络送达 |

原版正式段超过 1 ms 的标准化输入至视图有 1 条。诊断轮原始帧至视图有 2 条，预热另有连续 10 条，预热峰值 24.77 ms。不得根据结果更换预热边界。

## 2. 固定两条测试路径

| 项目 | release 路径 | raw 路径 |
|---|---|---|
| 初始 A | Windows v1 交付程序，使用 peer | 上次逐帧诊断实现，或通过 OPT0 的同测点参考实现 |
| 起点 | admitted，已标准化并完成容量等待、即将全局准入 | received，内存中的一行原始 Mock 字节交给解析器 |
| 终点 | view，取得借用 BookView | 同左 |
| 用途 | 计算、分片、发布、消费及异步存储 | 原始帧解析和真正的逐帧全链路 |
| 原始输入 | 固定 703 帧，由入口预读并扩展 | 同一份 703 帧及完全相同的扩展字节，逐帧重新解析 |
| 不计入 | 预读、解码、网络及 SDK | 文件预读、生成测试字节、网络及 SDK |

两条路径都另报 planned→view、view→usable、ready→usable、实际速率及收尾。原版不能用于声称原始解析已优化，也不能把两轮的 P50 或 P99 相加。关键交付目标是 `view`。消费者无需解析 JSON、复制整本、更新本地 Book 或等待历史写入。

### 样本清单

- 机器为同一台 i9-13900KF、Windows 11、24 核 32 线程。记录系统构建、电源配置、拓扑、CPU 负载、可用内存和磁盘、QPC 频率、数据库版本与端口、连接方式及角色落核。普通优先级、不绑核为初始状态。OPT3 及之后只允许按登记的生效配置改变。
- 703 帧为正式输入。扩展后 4,950 条事实，含 400 条 L1、4,550 条 L2，另有 3 个屏障。前 300 条 L2 依次为 100 快照、100 委托、100 成交，随后轮转快照。预热索引 0–1049，正式索引 1050–4549。正式全部 3,500 条为快照，100 个代码每个恰好 35 次。
- 每轮同一生产者与同一构建的独立读者，PID 不同，`external=true`、`copy=false`、`win_shm_spsc`。不得把 bench、进程内接收、第二个测试订阅者或 HTTP 服务启动时间混进成绩。SHM、实时源门禁、持久化和结果校验全部开启。
- 合批窗口固定为 1,000 µs，只有 OPT4 的独立参数试验可改。每轮新 run、新通道、新目录；严禁重用上次收包文件或 report.json。每轮保留实际投喂速率和每秒分桶，达到 349–351 条/秒，计划时长覆盖 4,549 个间隔。记录计划迟发，不能通过降低速率缩短队列。
- 原始字节、扩展输入、配置、清单、冻结集和输出摘要见 [JSON](L2_LOCAL_100_BASELINE.json)。记录完整二进制哈希及源码构建摘要。若重新编译了参考驱动，先验证业务身份和 A/A，不能沿用旧可执行文件身份。

## 3. 共用功能门禁

| 编号 | 每阶段必验 | 必须满足 |
|---|---|---|
| G1 | 同构建 Release 全量构建与 CTest，运行原生存储契约 | 当前 5 个既有 CTest 全绿，新增测试也全绿。存储原 9 组及关停末次入队、损坏前缀不再追加、扩容配额通过 |
| G2 | 固定参考 9c3c6548… 两套冻结差分 | p2 / L2 为 209、7,572。p3 / L1 为 40、3,659。原始输入、每例步数、输出规范化 SHA-256 均完全相同。失败保留首个不同步骤和字段 |
| G3 | 703 / 705 / 708 三份输入分别用 1 / 2 / 4 分片和 inproc / shm | 18/18，供功能验证。每组 L1 400、L2 300、100 末价、300 分钟、302 拟合记录、600 条内部及公开输出，黄金内容一致 |
| G4 | 一名独立消费者的标准 703 帧完整收包 | 303 个连续帧，Start、Epoch、300 个 Book、End。逐条比公开内容、身份、顺序和质量。另验错来源、慢读者、撤权、控制保留和提前退出 |
| G5 | 正式 peer 轮及重开 | 4,550 个公开 Book、4,550 个内部结果、4,553 帧、4,552 条拟合记录、300 根分钟、100 末价、14,052 个逻辑行。整轮 input 与 storage.digest 命中冻结值。无未处理分钟或未知状态 |
| G6 | 约束与持久性 | 正常轮丢失、重复发布、拒绝、未知、失败、超时均为 0。无未解释的控制或序号缺口。源、结果 Journal、PG、CH、Parquet 及读回摘要一致。故障轮需要按用例得到明确预期结果 |

G3 为短输入回归矩阵，保持一个读者，不作为独立进程的延时成绩。G4 全内容检查与 G5 的 samples-only 零拷贝计时分开。G5 仍按原 `Peer::collect` 假定这套固定输入每条只有一个公开 Book。异常输入的零输出与多输出由独立用例验证，不能修改业务规则凑齐固定数量。

### 边界反例必须覆盖

| 领域 | 输入或扰动 | 对照方法 |
|---|---|---|
| 源完整性 | 源会话变化、代际回退、序号重复且内容相同或不同、断档、空映射、坏 Base64、错误摘要、深度超限、未知标的 | 比较首个拒绝位置、原因、后续状态、源时钟及 gap，不只检查进程退出码 |
| L2 交易时段 | 09:30:00、11:30:00、13:00:00、14:57:00、15:00:03 各自前 1 ns、边界、后 1 ns，跨日与晚到 | 比对 admission、outcome、max_source、是否公开、清理与失效。超出供应商时间精度的反例放入原生规则级测试 |
| L2 状态 | 同时刻快照与增量、迟到快照、已有增量重放、历史不足、无基线、撤单、成交引用、余量不足、错误单位和价格网格 | 原冻结策略逐步比 bids/asks 每档、内部零填充、公开裁剪、状态、质量、原因、派生标识、前像、序号、时间和输出数量。受限 Mock 不开放未经证明的增量 |
| L1 固定样本 | 竞价、分钟切换、未封口尾窗、乱序与缺分钟 | 每股三根已完成分钟收盘 10 / 10 / 11，量 100 / 1.35 / 0.65，最新价 12。再按黄金逐字段核对 OHLC、量额、单位、交易日、质量与标签 |
| L1 冻结规则 | 竞价、午休前后、收盘、源时推进、断档、累计量回退、无效时间、等待中的确认 | 复用全日规则差分及专门反例。普通分钟的自股末端、全局末端加 3 秒、午尾和收盘额外条件分开验。不把 703 帧宣称为全日运行 |
| 生命周期 | 缓存连续覆盖、多个分片乱序完成、发布或归档落后、消费者持有 Lease、输入取消和关闭并发 | 历史对象不变，输出有序，段和槽不提前复用，无死锁、越界、错误 ACK 或重复发送 |

验证失败时，现有 `qmt-frozen-check` 会保留用例名和实际摘要，工作目录里的单个 in/out 文件可能被下一例覆盖。OPT0 补充 C++ 失败样本保存，按名称解压输入并复放，保存第一处差异，绝不覆盖原 oracle。

## 4. A/B 运行和判分

### 顺序和统计

1. 对每个要判定的路径建立独立配对矩阵。阶段 A 为上一通过的同路径版本，B 为仅启用该阶段改动的候选。OPT5 的 A 回到最初交付版或原始帧参考版，B 为最终集成版。持久化与 CPU 配置随记录保存。
2. 正式运行前冻结候选、阈值、模式及核对脚本。不带 ETW、分析器、调试器或额外日志。每路径顺序固定为 A1、B1、B2、A2、A3、B3，各进程串行运行，开始下一轮前完成本轮核验并回到相同空闲条件。不在 A、B 中途变更策略。
3. 每轮先逐条相减，再用最近秩法取排序后第 `ceil(q × n)` 个值。QPC 差值乘 1,000,000 再除以实际频率。各轮保留 n、平均、P50/P95/P99/P99.9/max、超过 100/200/500/1,000 µs 的条数及最慢 10 个序号。预热、正式、含预热全轮分开出表。
4. 对同一指标定义 `R = median(B1,B2,B3) / median(A1,A2,A3)`，改善率 `100 × (1 − R)%`。每个要求改善的主指标除达到 R 门槛外，至少两对 B 严格低于对应 A。对不退化项至少两对满足相应上限。分母为 0 时不得算比率，双方为 0 只判未退化，不签改善。
5. 三轮不能证明长期稳定性。P99.9 是单轮第 4 慢，最大值必须留证。缺轮或证据损坏记 UNVERIFIED。业务异常直接 FAIL。外部中断保留全组记录，查明后用新批次重跑完整矩阵，禁止删除最慢轮、用好轮替换、合并 A/B 样本或事后放宽阈值。

### 每阶段保护线

下列相对阈值均为本次建议值，在跑候选前登记。原 AS6 的 1.20 倍保护线适用于 ready→usable，本次保留同指标作为独立进程的参考保护线，并追加更严格的开发条件。这些成绩不替代原 AS6 同进程矩阵。

| 保护项 | 本次通过条件 |
|---|---|
| 业务、身份、恢复 | G1–G6 全通过，两个进程同一来源构建，发布重试、原因和控制帧有证据 |
| 用户可见延时 | 同路径主起点至 view、planned→view、ready→view 的 P99 各 R ≤ 1.10。ready→usable P99 的 R ≤ 1.20 |
| 长尾 | 同路径主起点至 view 的 P99.9 的 R ≤ 1.20。汇总三轮正式超 1 ms 次数 B ≤ A+1，预热另列。若任何窗口出现新增连续 3 条以上超 1 ms 或单条超 5 ms，暂停签收，记录最慢消息和线程证据再判因 |
| 存储不转移成本 | ready→durable_ack、journal_admit→durable_ack、ready→queryable、ready→verified、L1 意图至 PG 和 CH 尝试的 P99 各 R ≤ 1.20，完整排空和全量重新打开均成功 |
| 有界性 | 结果逻辑在途 ≤ 512、输入至投影差 ≤ 1,024，队列字节及控制保留符合配置，首块列存及首条拟合确认均早于最后接纳。报告两进程峰值工作集和 CPU 秒，峰值工作集合计与每千条 CPU 秒各 R ≤ 1.15 |

除以上确认的存储延时观察项外，阶段主目标和通用保护线同时生效，取严格者。任何字段缺失，先从原始记录和外部观察补证。无法证明则不判通过。预热异常若在 A 中同样存在，也须记录和解释，不能作为新候选忽略异常的理由。

## 5. 分阶段任务与验收清单

表内 R 均按第 4 节计算。每个性能阶段跑主路径 3 对，未变路径做功能复验，最终两条路径分别 3 对。A/A 仅校验测量方法，不冒充优化。诊断和故障注入另列，不替换正式轮次。

| 阶段 | 前置与开发交付 | 主要测试与通过条件 | 未通过时 |
|---|---|---|---|
| OPT0 基线 | 确认源码、输入、DLL、参考程序、实际拓扑及容量。新增 C++ 逐帧入口和记录关联工具 | 两路径分别做 A/A，G1–G6，三个相邻同配置对照的主 P99 两组中位数较大值 / 较小值 ≤ 1.20。逐条跨进程匹配，旧内置统计复算一致 | 测量不稳定或端点不等价时先修试验，不进入调优 |
| OPT1 解析 | 分步提交适配器抽取、缓冲复用、重复解析消除 | raw。received→normal P50 的 R ≤ 0.80，received→view P99 的 R ≤ 0.95。单独重放 300 条混合输入和坏帧集，原始、规范化和最终归档身份全部一致 | 恢复参考解析器，定位首个字段或拒绝行为差异 |
| OPT2 对象 | 首选临时对象原地转换及内部快照移动。共享存储与迟到增量改动单独验证 | release。dequeued→ready P50 的 R ≤ 0.90，admitted→view P99 的 R ≤ 1.00。配套诊断中每输入深拷贝逻辑字节均值 R ≤ 0.80 | 保留独立值对象，逐项撤销复用。发现生命周期错误直接 FAIL |
| OPT3 调度 | 短时诊断，固定唯一候选拓扑，记录实际生效情况 | release。admitted→view P99.9 的 R ≤ 0.85，planned→view P99 的 R ≤ 1.00。正式超 1 ms 总数不增加。比较预热、迁核与 CPU 代价 | 无稳定改善保留 normal。异常打点不能证明因果时标注归因未定 |
| OPT4 存储 | 先补测点，再拆线程，最后单独筛合批。期间同步跑故障矩阵 | release。ready→durable_ack P99 的 R ≤ 0.70，journal_admit→durable_ack P99 的 R ≤ 0.80，archive_lag_peak 三轮峰值的中位数 R ≤ 1.00。不得增大旧容量，核对列存、PG 与重开 | 恢复旧提交循环和窗口。未知结果隔离、对账，不自动重发 |
| OPT5 集成 | 仅集成已验收改动，冻结二进制、配置与开关，重做干净安装 | raw 对最初原始帧参考，received→view P50 的 R ≤ 0.85、P99 ≤ 0.90。release 对 ed4075e，admitted→view P99 的 R ≤ 0.95、P99.9 ≤ 1.00，ready→durable_ack P99 的 R ≤ 0.80。全部通用门禁通过 | 保留上一可恢复包。按反向逐项关闭改动，重新锁定候选并完整重验 |

### 需要单独保存的证据

- **OPT0**　原版直接使用冻结可执行文件。诊断对照可保留旧诊断二进制，或以相同测点重建参考分支。若重建，需比对原始字节、事件身份与归档结果，并证明参考程序与旧程序测点一致。新字段用旁表追加，避免打破旧工具。额外监控对两侧对称。
- **OPT1**　解析前后逐帧比对交易日、原始 payload 哈希、source/feed 序号、价格数量表示、方向、订单 / 成交引用、event_id 和失败顺序。每条验证成功后才由实际新解析结果驱动拟合。禁止复用预加载对象绕过解析。
- **OPT2**　独立计数版本在 A、B 用同一计算公式。统计 Event、Snapshot、PublicBook 和 Delta 的深拷贝次数，按实际复制的动态字段长度、元素有效字节与嵌套有效载荷计数。相同字节只在同一次复制中计一次，移动不计为深拷贝。另测分配次数、分配字节与峰值，避免逻辑字节下降而实际分配增加。内存安全构建只做功能反例。
- **OPT3**　输出最慢 10 条关联记录，含 symbol、全局序、分片、CPU、重试和各段 QPC。记录 100 µs、1 ms 和 5 ms 超限条数与最长连续序列。ETW 诊断另跑，比较同一线程就绪到执行的等待，单独区分排队和发布阻塞。无证据时不使用“已确认系统抢占”表述。
- **OPT4**　列出新旧逻辑在途、物理在途、字节、最老未确认年龄、完成队列等待、首块与末块时间。单列最后一次接纳至最后一次结果 ACK、PG 可查和整轮核验的时差，确认没有把积压移到另一队列。进程退出后用同构建 verify，确认存储摘要与历史查询均完整。
- **OPT5**　在新目录核验 ZIP 与清单，使用 703 帧标准 `run` 回放后在 18767 审计 100 末价、300 分钟线、302 拟合记录、600 个内外结果及两类 WS。按 1 / 32 / 100 分页结果一致，正常停机，同 run 重启后两表规范化摘要一致。固定 302 行的审计工具只用于短回放，不套用到 4,552 条正式记录。验证旧包仍可重开原快照。

### 故障矩阵

在独立测试目录和自有测试连接中注入。不得停止共用 PG/CH、清空表、填满物理磁盘或破坏原服务目录。使用受限临时卷、假实现或 C++ 注入点模拟错误，报告注明哪些是真实 I/O、哪些是注入。

| 场景 | 必须观察到的结果 |
|---|---|
| 读者长时间持有槽、掉线、来源撤权、慢分片 | 不覆盖借用中的帧，无越序或静默丢弃。取消时唤醒等待，不能形成成功的完整回放 |
| 归档队列满、CH 延迟或 Parquet 写入变慢 | 水位受限，日志线程仍能取回执。达到限制才反压接纳，迟发可见，恢复后连续排空 |
| 短写、取消、配额拒绝、检查点失败 | 短写续传或明确失败。数据与检查点屏障完成前不产生 Durable。取消后缓冲区等所有在途 I/O 完成才回收 |
| 回执乱序、重复、哈希错、缺一个中间请求 | 不跨缺口推进。重复与冲突可识别，不二次发布或假确认 |
| PG 锁等待、提交后丢响应、CH 写入后断开 | 结果未知先查 run、状态、行数和摘要。未核实前不开 QUERYABLE，不能盲重试产生重复行 |
| 源或结果日志截短、Parquet 损坏、摘要或前缀被改 | 仅对自有副本执行，全部拒绝打开。原轮次重新核对通过 |
| PG DURABLE 后已写 CH、终态报告前退出 | 原有 interrupt 专例预期 86，未完成轮次不可见。证据完整时同版 resume 两次，CH 行数、内容和公开发送次数不增加 |
| PG DURABLE 后 CH 分钟尚未写、或归档未齐 | 仅能保持未完成或隔离。当前 resume 不补发缺失的 CH 行，不能要求无证据恢复成功 |
| 关停与最后一次接纳交错、已提交记录损坏同时有待写批次 | 已接纳工作全部有可解释结果，损坏后不能再推进检查点。无死锁，保留未知尾部 |
| 改动共用 Journal 或格式时 | 追加 Windows IOCP 与 Linux io_uring 共用契约、9 个退出点、跨平台样例互读。只改 Windows 调度时不重复声明 Linux 性能结论 |

## 6. 执行手册

### 6.1 现有可运行命令

下列为 PowerShell 7 模板，使用受限配置文件路径。执行前完成容量和环境检查。每次只运行当前阶段所需部分。新驱动 `peer-raw` 与分配计数器须在 OPT0 / OPT2 开发，不包含在现有交付包。

```powershell
$ErrorActionPreference = 'Stop'
$repo = 'H:\CodeX\data-platform'
$local = 'H:\CodeX\.qmt-local'
$as7 = Join-Path $local 'cpp\as7'
$install = (Get-Content "$as7\install-path" -Raw).Trim()
$refBin = Join-Path $install 'bin'
$sourceFile = Join-Path $install 'fixtures\replay.jsonl'
$config = Join-Path $install 'fixtures\mock-config.json'
$golden = Join-Path $install 'fixtures\golden'
$privateFile = Join-Path $local 'protected\native.json'
$frozen = Get-Content "$repo\docs\architecture\L2_LOCAL_100_BASELINE.json" -Raw | ConvertFrom-Json
$proof = Get-Content "$repo\docs\architecture\AS7_WINDOWS_RELEASE.json" -Raw | ConvertFrom-Json
if ((Get-FileHash "$install\MANIFEST.json").Hash -ne $proof.manifest_sha256) { throw 'Manifest mismatch' }
$items = (Get-Content "$install\MANIFEST.json" -Raw | ConvertFrom-Json).files
if ($items.Count -ne 64) { throw 'Unexpected package' }
foreach ($item in $items) {
    $path = [IO.Path]::GetFullPath((Join-Path $install $item.file))
    if (-not $path.StartsWith("$install\",[StringComparison]::OrdinalIgnoreCase)) { throw 'Unsafe path' }
    if ((Get-FileHash -LiteralPath $path).Hash -ne $item.Hash) { throw "Changed file $path" }
}
if ((Get-FileHash $sourceFile).Hash -ne $frozen.sha256.replay_703 -or
    (Get-FileHash $config).Hash -ne $frozen.sha256.mock_config) { throw 'Input mismatch' }
$experiment = Join-Path $as7 ('opt-' + [guid]::NewGuid().ToString('N'))
$cases = Join-Path $experiment 'cases'
New-Item -ItemType Directory -Path $cases | Out-Null
$bin = $refBin
```

`cpp\bin-path` 仍可能指向 AS6 常驻服务，禁止用它推断 A 版本。B 和诊断 A 都应指定各自的已核验 bin 路径，在独立工作目录运行并实际检查所加载 DLL。下列短验收示例使用当前 `$bin`。完整 18 组需分别使用清单中摘要对应的三份原始输入。

```powershell
foreach ($k in 'p2','p3') {
    $expected = if ($k -eq 'p2') { $frozen.sha256.p2_l2_manifest } else { $frozen.sha256.p3_l1_manifest }
    if ((Get-FileHash "$local\$k\differential.json").Hash -ne $expected) { throw 'Oracle mismatch' }
    & "$bin\qmt-frozen-check.exe" $k "$local\$k" "$experiment\$k"
    if ($LASTEXITCODE) { throw "Frozen check failed $k" }
}
& "$bin\qmt-storage-tests.exe" "$experiment\storage"
if ($LASTEXITCODE) { throw 'Storage check failed' }
$inputs = @(
    $sourceFile
    "$local\runs\2aab3a3869b745408e015d0f84aa27fa\replay.jsonl"
    "$local\runs\2ab873f741a24fb6bee7031a9cfce1ba\replay.jsonl"
)
$hashes = @($frozen.sha256.replay_703,$frozen.sha256.replay_705,$frozen.sha256.replay_708)
for ($i=0; $i -lt $inputs.Count; $i++) {
    if ((Get-FileHash $inputs[$i]).Hash -ne $hashes[$i]) { throw 'Replay changed' }
    foreach ($shards in 1,2,4) {
        foreach ($channel in 'inproc','shm') {
            & "$bin\qmt-mock-check.exe" $inputs[$i] $config $golden $shards $channel
            if ($LASTEXITCODE) { throw 'Functional matrix failed' }
        }
    }
}
```

正式单轮示例。默认使用 release A。为旧诊断参考运行时，改为经清单校验的 `$as7\latency-ed4075e\adapter\bin`，旧诊断程序仍叫 peer。未来的逐帧驱动需显式标记 raw 和源适配器版本，并按同一来源验证。不得在正式 peer 参数后附加 golden 文件夹或另起第二个消费者。

```powershell
$tag = 'OPT0-release-A1'
$result = Join-Path $experiment "$tag.json"
if (Test-Path $result) { throw 'Existing evidence' }
& "$bin\qmt-native-run.exe" peer $cases $privateFile $sourceFile $config 4 shm --group=1000 1> $result 2> "$experiment\$tag.err"
if ($LASTEXITCODE) { throw 'Peer failed' }
$r = Get-Content $result -Raw | ConvertFrom-Json
if (-not $r.external -or $r.owner_pid -eq $r.peer_pid -or -not $r.replay_complete -or
    $r.run -notmatch '^[a-f0-9]{32}$' -or $r.backend -ne 'win_shm_spsc' -or
    $r.tape_sha256 -ne $frozen.sha256.expanded_facts -or
    $r.storage.digest -ne $frozen.sha256.logical_archive -or
    $r.actual_hz -lt 349 -or $r.actual_hz -gt 351) { throw 'Run identity or rate mismatch' }
& "$bin\qmt-native-run.exe" verify $cases $privateFile $r.run
if ($LASTEXITCODE) { throw 'Reopen failed' }
```

上述是单轮启动与初筛。仍需执行 G1–G6、时钟关联、资源核对和同路径配对。交付包未含开发 CTest 构建树，G1 在同一源码的构建目录执行 `ctest --test-dir BUILD_DIR -C Release --output-on-failure`。G4 的独立进程接入及 OPT5 的正常停机操作复用[交付手册](WINDOWS_MOCK_V1.md)。

### 6.2 容量、环境与清理

- 沿用单用例新增持久数据 ≤ 256 MiB、阶段保留新增产物 ≤ 512 MiB 的开发预算。历史用例约 145 MB 仅为预估，开跑前复核预分配、原始时钟、两端日志、PG/WAL、CH parts 和合并临时空间。所有服务仅用现有本机测试端点，禁止恢复历史 Docker 组合、重启旧服务或清库。
- 先算每轮最坏增量与累计留存，再按次序运行。每轮先做 verify、存原始证据并复验复制件。仅限专属 cases 子目录，且 `as6-scratch` 内容等于 run ID、数据库状态和摘要匹配时，才用生成该轮的同版 `qmt-native-run.exe retire` 注销。它只更新 PG 状态，不能据此认为 CH 空间已释放。
- 核实 RETIRED 后，只能在留足复核证据的前提下精确回收该隔离轮次的本地测试归档。保留失败材料。历史样本、正式包、原服务、其他开发者数据一律不清理。剩余预算不足时记 UNVERIFIED，写清缺口，不扩大到全市场或长稳。

### 6.3 每轮证据和独立复算

本机历史证据根目录为 `H:\CodeX\.qmt-local\cpp\as7\latency-ed4075e\report`，内含原始时钟、`analyse.cpp` 和诊断变化文件。其上级目录保存 `L2-100-Mock-ed4075e.zip`。现有离线统计工具用于复算冻结的两轮样本。新验收器须按运行清单分组，加入 A/B、异常样本与资源校验，不能将两个不同实现误当作前后配对。

在 `阶段 / 路径 / 配对号 / A或B / run` 保留运行清单、完整命令（不含凭据内容）、版本摘要、线程配置、资源观测、report.json、ticks.csv、l1-ticks.csv、peer/summary.json、peer/books.csv、peer/trace.receiver.csv、可用的 source.csv、存储旁表、恢复输出与异常记录。归档后按文件名与 SHA-256 复核。

- 当前固定样本用 ticks.index=i 关联 books.sequence=i+3、input_ordinal=i+2 和接收轨迹相同 sequence。验证 4,553 个连续帧，控制帧不计 Book 延时。所有关联必须唯一，缺行直接失败。核对 formed、ready、view、usable 在两侧相等的对应字段，并核对 QPC 频率、PID、源码摘要及 EOF。
- 同一条消息满足 planned ≤ admitted ≤ dequeued ≤ formed ≤ ready ≤ released ≤ observed ≤ view ≤ usable。逐帧模式还要求 planned ≤ received ≤ normal ≤ admitted，且 formed ≤ cached ≤ ready。存储只要求其自身因果顺序，不能强制 ACK 早于视图。对跨线程写后打点不得假设 commit_end ≤ observed。
- 复算分位数与内置指标逐项对照。不要拿 `fit_queryable` 当第一条可查的时刻。分开计算 ready→queryable 与 ready→verified，L1 用 300 个意图时钟单独核对。出现倒序、身份不一致、证据缺失，禁止补零。
- [填报表](L2_LOCAL_100_COMPARISON.csv) 的 historic_single_run 只显示单次历史值，任何当前 A 值都不得预填。每行填 3 对统计量、两组中位数、改善率、比值、方向符合对数、判定与证据路径。另附每阶段保护线及故障结果。历史缺失的拷贝指标留空，必须补测。

## 7. 阶段签收页

| 记录项 | 待填内容 |
|---|---|
| 阶段与候选 | 阶段、源码提交、构建摘要、开关、配对计划和时间 |
| 规则 | L2 209 / 7,572，L1 40 / 3,659，18 组矩阵，独立收包，首次差异或零差异证明 |
| 性能 | A、B 每轮样本数、各分位、改善率、主指标、通用保护线、超限条数和最慢输入 |
| 存储与资源 | 持久回执、可查询、全量读回、队列水位及年龄、排空、内存、CPU、磁盘与清理清单 |
| 恢复与交付 | 故障预期与实测、复核摘要、原版回退、保留或关闭的改动 |
| 结论 | PASS / NO_GAIN / FAIL / UNVERIFIED，签收人、证据根目录和仍未验证范围 |

当前只形成方案、历史基线与模板。后续每阶段先验收记录，再按项目流程提交已通过的改动。真实 SDK、完整市场、目标主机长稳、独立节点和物理断电均不在本轮验收范围。
