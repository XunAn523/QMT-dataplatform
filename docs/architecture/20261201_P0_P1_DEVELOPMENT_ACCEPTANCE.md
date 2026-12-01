# P0—P1 开发实现与验收记录

日期：2026-12-01。授权范围：按仓库配置完成开发前置验收。本文承接[分阶段计划](20261201_PHASED_DEVELOPMENT_AND_ACCEPTANCE_PLAN.md)，不扩大为生产切换或全市场性能签收。

## 1 版本与验收范围

旧行为参考固定为 `9c3c6548c51f20b4a4bb97e730b0687c313955b2`。当前开发基于 `dev` 的文档提交 `6f20af5ceb1cba1f2babdf392fc3e169fa27053d`；新增源码由报告中的源码摘要和二进制摘要绑定，不能只用这个父提交标识新实现。

| 项目 | 本轮边界 |
| --- | --- |
| P0 开发前置 | **PASS**：冻结仓库默认 Profile、旧源码、测试规则、功能候选清单与最小金样 |
| P1 Windows 开发范围 | **PASS**：C++20 工程、受控离线桥、运行时、差分工具、队列对照与内存检查 |
| P0 整阶段 | UNVERIFIED：缺实际生产配置、完整全市场事实/控制轨迹及最终绝对性能目标 |
| P1 整阶段 | UNVERIFIED：缺 9995WX 单/跨 NUMA 的 T19 正式结果及所声明部署环境验证 |
| P2 / P3 | NOT_STARTED：L2/L1 原生业务引擎没有在本轮实现，不能宣称业务等价通过 |
| 真实 SDK / Linux / 多机 | UNVERIFIED：预设或合同声明不等于已运行与验收 |

最终开发结论由 [summary.json](../../verification/native/reports/20261201_p0_p1_final/summary.json) 和 P0/P1 的 result 文件给出。阶段报告与目录内日志、JUnit、源码摘要绑定。

本轮开发验收构建 ID 为 `c3f090073eca948d6c7af165577b6db18236126150107975972b308a7480c950`，Profile hash 为 `401e6c31601e4a1399ce1ad959ba757ef7b4aabd3dd37540bba3537673aacc03`。完整旧基线 **413/413** 通过，新桥接与验收工具 **48/48** 通过，C++ 运行时 **1/1** 测试组通过；ASan 下运行时 **1/1** 和原生桥 **23/23** 通过，均无跳过项。最小手算金样和 3 轮队列对照通过。这里的“通过”仅指表中的开发范围。

## 2 已实现的代码与资产

### P0

- `prepare_baseline.py` 从固定 Git 提交生成隔离参考树；对 1998 个 `.py/.toml/.txt/.json` 文件核对 Git blob 身份，冻结归档和文件 SHA256。整个 Git 提交及归档仍是其他文件的来源依据。
- `rule_matrix.csv` 将 13 类 L2 和 13 类 L1 规则映射到 39 个旧测试文件，保留后续 P2/P3 的未迁移状态。
- `legacy_inventory.csv` 记录静态发现的 879 个候选路由/入口及归属。它包含脚本入口和显式动态入口补项；挂载前缀、消费者及动态工厂仍需在 P5 复核，879 不是已迁移功能数。
- 仓库默认 Profile 保持原有未验证边界，`live_authorized=false`。L2Lane 的 `max_orders=100000` 与底层 L2Fitter 的默认 65536 分开记录；生产单位、tick、切面及日历不以测试值冒充。
- 最小手算金样覆盖 L2 快照、增单、迟到快照回放与撤单，以及 L1 Decimal 数量/金额。对应 oracle 从隔离旧实现导出状态、决定与输出。
- `open_items.json` 与性能目标文件为未知项记录责任角色、所需证据及阻断阶段。

### P1

| 模块 | 实现与边界 |
| --- | --- |
| 工程 | C++20、Windows Release/ASan、Linux 待验预设、依赖锁、编译器/源码/二进制身份 |
| 合同 | 固定大小 Envelope、来源与任期字段、载荷句柄、效果请求、Confirmed/Rejected/Unknown ACK |
| 载荷生命周期 | 固定槽池、代数防止旧句柄误释放、共享引用、最后一个读者释放后才能复用 |
| 队列 | rigtorp 优先、Boost 同接口；SPSC 端点所有权检查；事实/控制同一 FIFO；控制保留空间 |
| LocalBus | 单入口序列器、固定股票分片、明确拒绝、尽力 Gap、关闭全部通道并排空 |
| 桥协议 | 长度帧、容量/深度限制、Profile 和 source epoch、连续 sequence、前缀检查；拒绝重复字段与有损原始浮点 |
| 标量冻结 | float64 位模式、Decimal 原文本、大整数文本；先脱离 SDK 对象所有权再入队 |
| 差分工具 | 精确类型/字段比较、首个差异、保留因果前缀的复现文件；缺输入不能 PASS |
| 阶段聚合 | 计划、构建、Profile、报告状态和附件 SHA256 一致才可通过；运行中改源码会失效 |

Python SDK 边缘桥本身使用有界 Queue，不宣称其是无锁实现。C++ SPSC 是本轮无锁通道；消费者允许阻塞等待。`qmt-core` 输出 `qmt.runtime-observation.v1`，且 `domain_engines_ready=false`。它没有拟合、生成 Bar 或写入持久存储。

## 3 生命周期与数据链路

```mermaid
flowchart TD
  A[离线样本或受控回调] --> B[冻结原始标量和对象所有权]
  B --> C[Python 有界入口]
  C --> D[长度帧与身份顺序校验]
  D --> E[单源序列器与股票分片]
  E --> P[预分配载荷池]
  P --> Q[同一 SPSC FIFO 中的事实和控制]
  Q --> W[唯一消费者输出传输观测]
  W --> O[释放载荷引用]
  P -->|池满| F[明确失败并停止接纳]
  Q -->|队列满| F
  F --> S[尽力 Gap 与关闭全部通道]
  D -->|EOF 或输入错误| S
  S --> R[排空已接纳记录并等待退出]
  R --> Z[核对无残留载荷并返回退出码]
```

独立 Mermaid 文件：[09_p1_runtime_lifecycle.mmd](diagrams/20261130/09_p1_runtime_lifecycle.mmd)。相同股票保持顺序；不同股票可以并行完成，审计以原始 sequence/ordinal 为准。控制保留空间也满时 Gap 不保证成功，但接纳失败、拒绝计数和非零退出不会被隐藏。

## 4 验收方法与证据

本机为 Intel Core Ultra 7 265K、20 核/20 线程，内存 33,663,094,784 字节，Windows 11 build 26200，Python 3.12.8、MSVC 19.44.35228.0。它不是目标 9995WX/280 GB/200 TB 环境。

| 检查 | 方法 | 证据 |
| --- | --- | --- |
| 固定旧基线 | 隔离树运行 39 个测试文件，无修改旧规则 | `baseline_tests.txt` / `baseline.junit.xml` |
| 独立最小金样 | L2 数量 100→120→100→95；L1 数量 0.35、金额 500 | `oracle.trace.jsonl` / `hand_goldens.json` |
| C++ 运行时 | 两种队列共 200000 次顺序传输；满队列、控制拥塞、池耗尽、旧句柄、共享引用、关闭与唤醒 | `runtime_tests.txt` / `runtime.junit.xml` |
| 桥与验收器 | 数量/原因/序号/ACK 四类错例；缺文件、混构建、篡改摘要、重复字段、非法帧、批次切片和多分片顺序 | `tools_tests.txt` / `tools.junit.xml` |
| 内存检测 | 相同源码的 MSVC AddressSanitizer 构建，运行运行时与原生桥测试 | `asan_*.txt` / `asan_*.xml` |
| 队列对照 | 每种 100000 条、容量 1024、批量 1、固定 group 0 / CPU 0 与 2，重复 3 次 | `queue_1.json`—`queue_3.json` |
| 报告自洽 | 冻结计划后运行，校验全部身份和附件，检查运行中源码未变 | `P0.result.json` / `P1.result.json` |

AddressSanitizer 通过只说明本轮执行未发现其可检测的内存错误，不替代竞态检测。队列短测的分位数包含合成等待，不是业务端到端延迟；当前负载和硬件下不选择“最终性能赢家”。

队列短测实测如下，延迟单位为微秒；全部在本机 NUMA node 0，所有 100000 条/轮都保持顺序。

| 轮次 | 队列 | 耗时 ms | p50 μs | p99 μs | p99.9 μs | 满队列重试次数 |
| --- | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | rigtorp | 21.253 | 7.9 | 250.9 | 314.6 | 8981 |
| 1 | Boost | 32.844 | 0.5 | 98.5 | 302.7 | 0 |
| 2 | rigtorp | 23.087 | 0.5 | 1551.2 | 1597.9 | 21844 |
| 2 | Boost | 26.459 | 0.6 | 346.8 | 510.0 | 3696 |
| 3 | rigtorp | 12.197 | 120.1 | 153.3 | 185.0 | 11343 |
| 3 | Boost | 35.632 | 3.1 | 3742.2 | 3862.8 | 47319 |

尾延迟波动明显，且进程 CPU 时间受 Windows 统计分辨率影响，短轮次可能显示 0。该结果证明对照工具可运行、容量和顺序检查生效，不证明全市场吞吐或稳定延迟达标。继续保留“rigtorp 优先、Boost 对照”的已选策略。

### 首轮失败调查

首轮旧基线为 412 通过、1 失败：`test_real_worker_fence_drains_preaccepted_fifo_without_a_control_queue_slot` 在等待输出的 3 秒窗口内超时。保留[初次失败日志](../../verification/native/reports/20261201_p0_p1/baseline_tests.txt)。随后同组 23 项通过，追加原测试连续 10 次观察复核全部通过，见 [fence_investigation.json](../../verification/native/reports/20261201_p0_p1_final/fence_investigation.json)，最终完整回归 413 项通过。观察只在 worker 关闭前读取状态，没有修改业务规则或放宽断言；超时根因尚未证实，作为旧基线测试稳定性风险保留。

首次开发运行还出现过新测试与尚未重编译二进制不匹配；最终验收增加源码/二进制结束时复核，并重新从构建开始执行。首轮材料保留为调查记录，不用于最终 PASS。

## 5 复跑与下一阶段准入

```powershell
# 仓库根目录；只还原本地缓存依赖，不安装系统服务
.\.venv\Scripts\python.exe verification/native/tools/bootstrap.py
.\.venv\Scripts\python.exe verification/native/tools/run_acceptance.py --output verification/native/reports/new_run --asan
```

完整说明：[原生运行时](../../native/qmt/README.md)、[验收工具](../../verification/native/README.md)。依赖为锁定的 rigtorp commit、Boost 1.87.0、nlohmann/json 3.11.3；没有引入 Flink/Spark 或启动 Kafka/Ceph/ClickHouse 等服务。

进入 P2/P3 时复用这里的基线与工具，分别完成 26 类规则的原生状态转换、完整效果/ACK 轨迹、数值和序列化等价。真实 SDK 接入、公开功能迁移、持久化、Linux、目标机 NUMA/全市场负载以及多机故障分别按 P4—P10 的前置条件执行。最终性能目标为空时，对应阶段仍返回 UNVERIFIED。
