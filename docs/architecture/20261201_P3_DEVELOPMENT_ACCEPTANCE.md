# P3 L1 原生组件重构与开发范围验收

日期：2026-12-01。工作分支：`dev`。参考行为固定为 `9c3c6548c51f20b4a4bb97e730b0687c313955b2`。

## 1. 范围与结论口径

本轮实现独立 C++20 L1 数值、规则和状态组件，以及 SQLite 持久化端口和可回放的离线控制入口。**组件开发范围验收 PASS，9 类必需证据齐全，零失败、零缺项。** 验收结果见 [P3.result.json](../../verification/native/reports/20261201_p3_verified/P3.result.json)，能力状态见 [summary.json](../../verification/native/reports/20261201_p3_verified/summary.json)。

| 检查 | 最终结果 |
| --- | --- |
| 基线与构建身份 | PASS；冻结 Git blob、依赖源文件、候选源码与二进制均核验 |
| L1 精确差分 | PASS；40 场景、3,659 步，覆盖 L1-01—13 的组件规则 |
| SQLite 崩溃/I/O | PASS；25 项，其中 17 个真实进程强退点 |
| 原生合同 | PASS；3 组，含 pending ACK、跨股源进度和非法尾记录收盘回归 |
| 适配器与验收工具 | PASS；87 项，零失败、零跳过 |
| 冻结旧逻辑回归 | PASS；413 项，零失败、零跳过 |
| P2 L2 防回归 | PASS；209 场景、7,572 步 |
| AddressSanitizer | PASS；原生合同、L1 全差分、SQLite 恢复及 22 项 P3 适配测试 |
| 内核性能测量 | PASS；三次重复，精确校验和相同，吞吐比约 2.94× |

候选构建身份：`8e78276ff509568b62a98e1b75ba3ac3479c35e26a8228f8264441513da7d929`。验收计划摘要：`4e662f6e30ef1b52a1c237cb115f82c3f1214275235e6c58843aabf35edf360f`。独立重新聚合证据亦为 PASS。旧逻辑回归包含一条既有 Starlette 弃用提示，不影响通过；未将任何失败测试标记为跳过。

**P3 整体与生产能力仍为 UNVERIFIED。** 本轮不是完整原生 L1 Lane 与真实 SDK 的端到端影子验收，不能据此切换生产或签收 5,500+ 股票性能。P5 需要把这些组件装配到 source/dispatcher/I/O worker/gateway，并验证完整业务与消费者轨迹。`qmt-core --version` 继续报告 `domain_engines_ready=false`，既有 Python 服务没有被替换。

第一次验收因 pytest 同名模块收集冲突而中止，原证据保留在 [首次记录](../../verification/native/reports/20261201_p3/attempt_status.json)。第二次各测试套件通过，但测试 oracle 临时恢复 Windows 环境中的空值时导致最后的 Git 校验失败，保留为 [未签收记录](../../verification/native/reports/20261201_p3_final/attempt_status.json)。修复临时环境隔离并增加专门回归后，再使用独立目录完整重跑；不覆盖旧结果。

修复后的首轮完整 PASS 保留在 `20261201_p3_accepted/`。最终复核又修复了非法源时间阻塞收盘排空的边界，并补入原生回归；本次交付以 `20261201_p3_verified/` 对最终源码重新完整验收的证据为准，不混用前一构建的报告。

## 2. 实现清单

| 模块 | 本轮实现 |
| --- | --- |
| `native/qmt/numeric/decimal_compat.hpp` | libmpdec 精确数值；区分精度 28 与 128；保留指数、尾零、负零；HALF_EVEN 与异常语义 |
| `native/qmt/l1/minute.cpp` | 分钟 OHLC/累计量校验、收盘瞬时点、午间尾部、no-update/carry-forward、5/15/30/60 分钟聚合 |
| `native/qmt/l1/auction.hpp` | legacy/observed 竞价、零计数证明、同日价格参考、增量摘要、检查点恢复与损坏数据拒绝 |
| `native/qmt/l1/source_clock.hpp` | 跨股票全局源进度、各股源进度、源阶段、恢复一致性 |
| `native/qmt/l1/session_boundaries.hpp` | 午后基线、分钟游标、源时间封口、已接纳前缀排空后收盘；保留配置股票顺序 |
| `native/qmt/l1/publication.hpp` | pending WAL/reserve completion token、一次性发布决策、高周期抑制原因 |
| `native/qmt/adapters/qmt/l1_projection.hpp` | 原始数字词法无损读取、严格单位选择、稳定原始事件身份 |
| `native/qmt/adapters/qmt/l1_public_document.hpp` | 公开 Bar 的整数/浮点值及 `exact_decimal`；验收使用大整数文本与 float64 位串观察真实数值 |
| `native/qmt/adapters/qmt/l1_session_json.hpp` | 午休恢复证明、零计数桥和规范摘要适配 |
| `native/qmt/adapters/qmt/l1_sqlite.hpp` | WAL、pending、decisions、outbox、history、元数据校验、历史版本 ACK、一次性午休恢复、清理 |
| `native/qmt/apps/l1_replay.cpp` | 独立 JSONL 验收程序；显式故障点、重启和 I/O 控制 |

领域组件不依赖 JSON、SQLite、Python、SDK 或网络。外部数据编码、数据库和测试端口位于 adapter。当前同步 SQLite 调用用于离线验证；P5 应由 I/O worker 执行，领域线程通过 completion token 接收结果。

## 3. 数据与发布顺序

源数据进入适配器时保留原始数字词法。v1 使用原生 volume；v2 只使用非负整数 pvolume，再按十进制除以 100。amount 保持原单位和精度，非法 pvolume 不借用 volume。

分钟/竞价组件计算价格、数量、质量和原因。源时钟与游标组件决定业务窗口是否可封口，墙上时间不产生源进度。空分钟只能按明确的 carry-forward 策略或相邻源事实的 no-update 证明处理。

已接纳记录的消费进度与合法源时间进度分开维护。非法或跨日时间不推进源时钟，但消费该记录仍会排空已接纳前缀；未接纳的序号不能更新消费进度。这样最后一条无效消息不会阻塞已由合法源时间触发的收盘。

SQLite 端口先确认 WAL 事务，再保存带输入摘要的 pending 结果。全部到期的 1m 和高周期键在同一 reserve 事务中占用；事务完成前不得尝试发送。发送失败也消耗名额。历史补写使用 `publish=false`，只进入 outbox，不获得新的 WS 机会。

```mermaid
flowchart LR
    Input["离线事实与控制轨迹"] --> Decode["QMT 无损解析 / 精确 Decimal"]
    Decode --> WAL["SQLite WAL durable completion"]
    WAL --> Rules["竞价、分钟、午休、聚合组件"]
    Input --> Clock["源时钟与游标组件"]
    Clock -. "P5 完整 Lane 装配" .-> Rules
    Rules --> Pending["带输入摘要的 pending 结果"]
    Pending --> Reserve["全部到期业务键 durable reserve"]
    Reserve --> Send["尝试发送一次"]
    Send --> Outbox["可恢复 outbox"]
    Outbox --> History["历史提交与版本摘要确认"]
    History --> Ack["精确 key + digest ACK"]
    Ack --> Confirm["匹配当前输入版本才确认 WAL"]
```

该图描述已实现组件的端口合同；虚线表示尚待完整服务装配的调度连接。并非已完成 SDK 到客户端的在线数据链路。可独立使用的图表源文件见 [P3_L1_DEVELOPMENT_FLOW.mmd](diagrams/P3_L1_DEVELOPMENT_FLOW.mmd)。

业务键仅为 `trading_date + symbol + period + label_ns`，不加入 source generation、机器、进程或任期。内部输入、元数据、outbox 和历史使用各自的内容摘要；它们不代替业务幂等键。

## 4. 规则与证据对应

机器可读映射见 [rule_coverage.json](../../verification/native/reports/20261201_p3_verified/rule_coverage.json)。每个映射只说明该组件场景被执行，不扩大为完整服务路径覆盖。

| 规则 | 对应验证 |
| --- | --- |
| L1-01 单位 | 无损源投影、v1/v2、非法 pvolume、公开单位字段 |
| L1-02 Decimal | 精度 28/128、算术/比较/异常、指数和精确公开序列化 |
| L1-03 源时间 | SourceClock 状态及恢复差分、跨股票封口原生合同、损坏元数据隔离 |
| L1-04 分钟 | 时间/序列顺序、重复与冲突、累计回退、不完整质量、OHLC |
| L1-05 竞价 | legacy/observed、零证明、检查点重启、损坏检查点、高周期首窗只纳入一次 |
| L1-06 两分钟窗口 | SQLite 窗口边界、容量丢失、过期、重复、冲突与修订 |
| L1-07 空分钟 | no-update 的逐项失败原因与 carry-forward 的独立策略和质量范围 |
| L1-08 午休 | 午后累计边界、零计数桥、清洁恢复证明与事务性单次消费 |
| L1-09 持久屏障 | 部分组提交、失败回滚、pending completion、历史未确认拒绝 ACK |
| L1-10 一次性发布 | reserve/send/persist 差分、发送失败后重启不重发、补写不新增 WS |
| L1-11 高周期 | 已提交历史、代数/单位/质量、当前修订、缺失历史、旧 ACK 不删新 outbox |
| L1-12 收盘 | 15:00 包含边界、源 15:00:03、排空已接纳前缀（含非法/跨日时间）、最终状态禁止再改变 |
| L1-13 清理 | 15:40 显式清理、关闭状态重启、已用键保留、L2 哨兵数据保留 |

## 5. 崩溃与恢复验收

离线适配器在故障点直接 `_Exit(86)`，随后以新进程重开同一数据库，并用独立 SQLite 连接核验持久状态和 `integrity_check`。

| 故障点 | 检查内容 |
| --- | --- |
| WAL commit 前/后 | 未提交事实不可见；已提交事实可恢复；没有未落盘发布 |
| pending stage commit 前/后 | 暂存结果的原子可见性 |
| reserve commit 前/后 | 未提交键可再次决策；已提交键禁止再次发送 |
| send 记录 commit 前/后、发送后 | 不因发送结果未知而重新获得名额 |
| outbox commit 前/后 | 保留可恢复结果，重启不重复 live 发布 |
| history commit 前/后 | 未确认历史不冒充已提交结果 |
| ACK commit 前/后 | 删除与保留原子化；旧摘要不能误删新版本 |
| cleanup commit 前/后 | 清理原子化；关闭与已占用键恢复一致 |

这里的 send 是离线发送端口，证明“至多一次尝试”的决策语义，不证明真实网络客户端恰好收到一次。ClickHouse 网络 ACK 未知、重试/退避和进程间调度仍需要集成环境证据。

## 6. 复现与证据冻结

```powershell
.\.venv\Scripts\python.exe verification/native/tools/bootstrap.py
.\.venv\Scripts\python.exe verification/native/p3/dependencies.py --download
.\.venv\Scripts\python.exe verification/native/p3/accept.py --output verification/native/reports/my_p3_run
```

输出目录必须为空。构建身份包含源文件、测试程序、依赖文件与候选二进制摘要；运行前后复核，不允许混用不同构建证据。参考 Python 和配置逐文件比对冻结 Git blob。差分输入保留 gzip 资产，出现差异时保存首次分歧的因果前缀。

依赖固定为 mpdecimal 4.0.1 与 SQLite 3.54.1；归档及逐文件校验见 [p3.dependencies.json](../../native/qmt/p3.dependencies.json)。官方来源与许可说明见 [验收工具说明](../../verification/native/p3/README.md)。

## 7. 性能和未覆盖能力

微基准以相同 10 条事实计算一个分钟，并校验精确金额累计结果。原生与冻结 Python 各重复三次；实际结果见 [performance.json](../../verification/native/reports/20261201_p3_verified/performance.json)。这个数字只衡量当前开发机上的分钟内核，不包含 JSON、SDK、磁盘和网络，不换算成可承诺的全市场吞吐。

实测开发机为 Intel Core Ultra 7 265K（20 核/20 线程，约 32 GB 物理内存），Windows x64、MSVC 19.44.35228、Python 3.12.8。每次计算 10,000 个分钟，C++ 为约 10.16—10.71 万分钟/秒，冻结 Python 为约 3.50—3.63 万分钟/秒；中位数比为 2.9351×。该短内核基准未冻结处理器亲和性和系统噪声，不作硬件容量或延迟 SLA。

目标 9995WX、280 GB、200 TB 与全量 5,500+ 股票仍需 P6 实测。单源时钟暂保留旧代码 4,096 股票上限，不能把该组件上限写成已支持全市场；后续需结合分片与全局源进度广播验证。Linux、NUMA、多机、Kafka、Ceph、ClickHouse 服务接入均未由本次报告签收。

新 SQLite 数据库专用于新原生端口，存储精确规范化 Fact；不宣称与旧原始帧 WAL 二进制兼容。完整服务切换必须制定检查点/已用键迁移或新会话切换方案，不能直接覆盖生产库。P3 组件 PASS 仅作为后续集成的开发证据。
