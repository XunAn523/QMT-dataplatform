# P6 单机性能与稳定性开发验收

日期 2026-12-01，分支 `dev`。本轮在 Intel Core Ultra 7 265K、20 核/20 线程、约 32 GB 内存的 Windows 开发机上验收。用户确认开发范围通过即可推送。7 组开发验收均为 **PASS**，P6 整体保持 **UNVERIFIED**，待补目标机、全市场和长稳证据。[机器可读报告](../../verification/native/reports/20261201_p6_development/P6.result.json)

## 优化与参数选择

用 P5 已验收构建建立同机基线。CPU 剖析在 L2 看到逐事实管道唤醒与序列化开销，在历史查询看到为单页生成整个 ClickHouse 五表写入模型的重复序列化。改动集中在这两个边界。

- L2 只合并 FIFO 中已到达、相邻、同源代际和同交易日的普通事实。默认最多 16 条，源记录及元数据预算为 1 MiB。单条首事件、Gap、代际切换和日期切换各自保留处理边界。C++ 按原序返回每步决策、全部输出和进度，归档仍逐步给出身份。IPC 响应未知时停下并保留未知尾部。
- SDK owner 断线时在同一次状态切换中撤销就绪、清除订阅证据与公开缓存，并阻止已排队的 L2 结果重新发布实时数据。已接收事实的归档仍会完成。
- ClickHouse 历史分页只构造请求表需要的期望行。仍校验 Parquet 文件内容、批次范围、ClickHouse 端精确行与内容摘要。导入、合并和重建仍核对全部五张表。
- 单机入口可显式扩大沪深 L2 策略股票范围，入口最多 10,000 只，旧服务的策略默认上限仍为 100。数值、单位和证据规则沿用原合同。配置能接收某一范围与全市场链路容量是不同验收项。
- 回放事实可附带 `arrival_offset_ns`。同一回放文件的定时事实从偏移 0 开始，偏移按原顺序递增或相等。该时间表只安排本机投递，业务仍使用原始源事件时间。记录真实调度迟到、L2 往返、队列到效果交付、队列拒绝和归档缺口。统计以固定容量直方图记录上界，Windows 使用高分辨率计数器。

默认在队列空时立即执行单条，不等待攒批。配置可用 `"tuning": {"l2_batch_rows": 1}` 回到逐条 RPC；回放可另设 `replay_drain_seconds`，默认仍为 12 秒。开发开环实验显式给历史写入 40 秒收尾窗口，请求延迟和真实等待另行记录。

## 开发机实测

| 测量 | 基线与 P6 对照 |
| --- | --- |
| 单分片 L2 原生 RPC 合成基准 | 2,304 条相同十档快照，三次中位数从 P5 的 2,559 条/秒到 P6 的 3,604 条/秒，约增加 41%。同版本逐条为 2,567 条/秒。两种单分片模式的完整决策摘要一致。 |
| 历史分页期望行构造 | 同一批次 120 条输出行，100 次中位数从 4.12 ms 到 1.33 ms，约减少 68%。测量范围为 Python 构造与摘要开销。 |
| 1,600 条/秒计划的开环对照 | 两次各交付 384 条 L2 事件和相同的 4 条 L1 事实。L2 RPC 从 384 次到 29 次，队列到效果交付的 p99 上界从 381.8 ms 到 103.1 ms。两个实验均无输入拒绝和归档缺口，约定的 385 条 L2 档案记录都通过历史读取。 |

开环计划还单独记录了线程实际投递迟到。2× 实验中批量为 18.8 ms、逐条为 15.7 ms 的 p99 上界，包含 Windows 调度差异。上述数字来自小型合成试验，正式吞吐和容量须在目标负载上测量。[性能剖析](../../verification/native/reports/20261201_p6_development/profile/profile.json) · [开环原始结果](../../verification/native/reports/20261201_p6_development/trials)

## 验收矩阵

L2 金样 209 组、7,572 步，L1 金样 40 组、3,659 步，逐步比较全部一致。另通过 3 项原生合同测试、9 项 P6 用例、44 项消费者和 L2 策略回归、20 项 P4 历史归档用例、25 项 P3 存储故障用例，以及 8 项 AddressSanitizer 用例。

| 计划 | 本机证据 | 目标验收余项 |
| --- | --- | --- |
| T03 真实全市场全天 | 未运行，仓库资料缺完整盘中数据 | 5,500+ 含 L1、L2 快照、委托、成交及同日控制/确认记录 |
| T04 突发开环 | 同一 388 条合成记录，800/1,600 条每秒计划速率，含逐条对照、实际迟到和归档对账 | 真实到达计划、最忙连续 60 秒、1×/2× 与恢复速度 |
| T05 偏斜与深簿 | P2 固定金样中的热点、深簿、迟到与容量边界继续逐步比较；另有同机合成计算剖析 | 根据实盘热点分布进行目标节点偏斜测试 |
| T06 全链并发 | 实际 L1 WAL、L2 拟合、Parquet、ClickHouse 导入和历史查询。P5 HTTP/WS、慢客户端和 owner 对端用例复验 | 叠加真实负载、慢盘、实际归档压缩与 ClickHouse 合并的持续压力 |
| T07 故障 | P3 SQLite 强退与 I/O 矩阵、P4 journal/Parquet/ClickHouse 故障、批处理协议错误拒绝 | 目标磁盘与主机掉电，实际 SDK 来源重置与连续服务恢复 |
| T08 连续运行 | 已接通 Windows 在线进程/RSS/私有内存/CPU/队列/水位采样，并用短采样验证 | 目标机至少 72 小时连续多日回放，跨日清理和历史保留联合对账 |
| T10 增长 | 6,600 只沪深合成 L2 股票，每股一条十档快照。单引擎与四个独立引擎都验证了投影 | 全链路混合 feed 增长、L1 范围与实际 CPU/内存/存储余量 |
| T19 队列 | rigtorp 与 Boost 在同机固定 CPU 放置下各 3 次、每次 100,000 项，检查顺序和尾延迟 | 9995WX 的处理器组、跨 NUMA、目标事件载荷下测量 |
| T20 历史 | 真实隔离 ClickHouse 重复、半批、冲突、分页期间合并、不可用、重建和保留期 | 目标数据量、查询并发与查询绝对 SLA |

单分片逐条和批量模式要求完整决策与投影摘要相同。多分片剖析只用于量化多个独立引擎的吞吐和 Book 投影，包含启动诊断在所属事件上的实际差异。生产服务继续用一个 L2 活动引擎，16/32/48/64 个状态线程及共享控制等价仍待目标方案验证。单源 L1 当前上限 4,096，L2 批量策略当前只验收沪深，整体 5,500+ 能力仍需补齐。

## 单机资源与故障处置

| 部分 | 当前开发配置及观察量 |
| --- | --- |
| 计算 | Windows 原生 C++20 的 L1/L2 子进程和独立 Asio/Beast 连接进程；Python 负责有界调度。记录主机、处理器组、实际 NUMA 和测量范围。 |
| 队列与内存 | L2 FIFO 默认项目由配置指定、上限 4,096 条且 16 MiB；压力配置使用 1,024 条。归档队列有项目和字节限制。网关最新值 64 MiB，Bar 顺序缓存 4 MiB。 |
| 磁盘 | P6 构建及高频测试临时目录放在有空间的卷。归档层默认保留 256 MiB 可用空间，L1 WAL 有 5 GiB 空间前置。日归档增长、压缩暂存、重建与最慢读者余量以目标机实测为准。 |
| ClickHouse | 验收实例限制为 2 vCPU、2 GiB 内存。正式查询限制沿用 P5 的并发、分页、连接和响应大小边界。 |
| 读写与源故障 | 先按来源状态、队列拒绝、journal durable、archived、queryable 查找停在哪一层。保留损坏文件和 Gap 状态，确认 Parquet 后才能重建历史或回收 journal。 |

看 `/api/v1/realtime/status` 的 `l2_queue.rejected_total`、`archive.dropped`、`archive.local_durable`、`archive_error` 与 `l1.pending_minutes`。输入拒绝时先停止压测或重建来源会话，核对档案覆盖和发布键，再重新放量。磁盘告警时减少大范围查询，检查 CH 合并与暂存空间，按 P4 释放历史租约后回收已验证的旧文件。普通金样通过不能替代主机断电、实盘流量和目标机长稳。

## 复现

P5 源码与已验收的 P5 原生二进制用于复测基线，P6 代码提供同一合成负载的基准脚本。在不同源码目录测基线时，由 `QMT_P6_IMPL_ROOT` 指定 P5 实现，然后执行下列命令。验收器校验 P5 二进制源码身份和合成输出摘要。

```powershell
$env:QMT_P6_IMPL_ROOT = 'D:/path/to/P5-checkout'
.\.venv\Scripts\python.exe verification/native/p6/benchmark.py --exe 'D:/path/to/P5/qmt-l2-replay.exe' --out build/p6-baseline --baseline-only
Remove-Item Env:QMT_P6_IMPL_ROOT
docker pull clickhouse/clickhouse-server:24.8
.\.venv\Scripts\python.exe verification/native/p6/accept.py --build-root 'C:/path/to/p6-build' --baseline-profile build/p6-baseline --output verification/native/reports/my_p6_run
```

长稳记录器对单机启动入口开放，只读取回环 HTTP 与指定进程。环境使用与服务一致的 `QMT_STANDALONE_BEARER`。每次运行使用新文件，在 72 小时期间同步保留来源轨迹、跨日清理和历史查询证据。

```powershell
.\.venv\Scripts\python.exe verification/native/p6/observe.py --url 'http://127.0.0.1:26011' --pid 1234 --pid 1235 --disk 'D:/' --output build/p6-soak.jsonl
```

目标验收需要实际 9995WX、280 GB、200 TB 环境，完整盘中事实与控制轨迹，及 P0 冻结的绝对延迟、吞吐、内存和查询指标。[目标条件状态](../../verification/native/reports/20261201_p6_development/production_eligibility.json)
