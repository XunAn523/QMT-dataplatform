# P2 L2 原生核心开发与验收

日期：2026-12-01。行为参考固定为 `9c3c6548c51f20b4a4bb97e730b0687c313955b2`。本轮在用户已授权的仓库配置开发范围内重写 L2；L1 业务实现未修改。最终机器可读状态见 [P2.result.json](../../verification/native/reports/20261201_p2/P2.result.json) 与 [summary.json](../../verification/native/reports/20261201_p2/summary.json)。

**结论：P2 仓库开发范围 PASS，8 项必选检查全部通过。** 209 个场景、7,572 个逐事件步骤在 Release 和 ASan 下均零差异；13,509 个数值样本、413 项冻结 L1/L2 回归、65 项适配器/工具检查全部通过。ASan 还单独通过 17 项 P2 适配器检查及 2 个原生测试程序。实际生产 Profile、真实 SDK、全市场和 9995WX 验收仍为 `UNVERIFIED`。

## 1 交付与边界

交付独立 C++20 `qmt_l2` 库、会话 Lane、公开 Book 投影、离线驱动及完整验证工具。拟合路径不调用 Python，领域代码不依赖 JSON、SDK、网络或数据库。股票状态由单一线程拥有，可复用到单机 worker 与未来集群分片。订单查询使用哈希索引，价位使用有序树，历史保存订单前像，价格投影有界缓存。

当前生产入口仍使用原服务。P1 `qmt-core` 是离线传输运行时，P2 `qmt-l2-replay` 是独立领域验收入口；实际 SDK、队列与领域组装、网关接管属于 P5。P3 的 L1、P4 的持久化、P7/P8 的分布式接入没有被本次结果提前签收。历史 Book 不激活实时状态，重启仍等待新合法 quote。

原始回调字段规范化与审批配置加载继续使用冻结边界，分别把规范化事实、能力声明交给 C++。候选进程只接收输入，不读取 Python 预期状态。旧审批器每份配置最多 100 股，5,501 股测试使用明确的合成容量 Profile；P5 必须处理全市场审批/分发入口，并继续保留逐股票 tick、单位和证据限制。

## 2 已实现的规则

| 规则 | 代码与验收重点 |
| --- | --- |
| L2-01 | `Engine::apply/create`、`Lane::ingest`：身份/字段冲突、序号、去重、代际、Gap；uint64 序号不经过 double，多 feed 求和不溢出 |
| L2-02 | `Lane::ingest`、`market_phase`：交易日、午休、14:57、15:00:03 由源时间驱动，主机时间不能提前封口 |
| L2-03 | `Number/shares`：v1 保持原数量；v2 精确股数、类型、2^53 上限、宽整数 ID；L1 Decimal 未改 |
| L2-04 | `Policy/PriceGrid`：working/proof 增量资格，批准网格、四 ULP 容差和无网格分支 |
| L2-05 | `Engine::apply/calibrate`：无 quote 等待、working 的 quote 优先、cut 相等诊断 |
| L2-06 | `Engine::calibrate`：按前像回退、校准、仅重放 cut 后事件，保留订单引用一致性 |
| L2-07 | `Engine::append`：事件数、UTF-8 逻辑字节、时间窗、历史下界和顺序歧义；容量边界不能因 C++ 对象更小而变化 |
| L2-08 | `Engine::delta`：ID 复用、零价市价单、未知撤单、方向、订单/价位容量 |
| L2-09 | `can_consume/consume`：全部已知引用检查成功后才扣减；缺一侧仍按旧逻辑处理已知侧 |
| L2-10 | `delta/gap`：深圳撤单、引用组合、Gap 清理、已知独立 L1 缺口不污染 L2 |
| L2-11 | `project/diagnose`：EVIDENCE 和 GENERATION_ONLY 分开，诊断变化不因序号相同而丢失 |
| L2-12 | `snapshot/project`：档位、空档、交叉簿、输入引用、源/应用/触发时间、序号底线和无输出 |
| L2-13 | `Lane::clear`、离线 `restart/recover`：清空状态、重新等待基线、历史展示数据不恢复 live 引用 |

代码入口：[engine.hpp](../../native/qmt/l2/engine.hpp)、[engine.cpp](../../native/qmt/l2/engine.cpp)、[lane.hpp](../../native/qmt/l2/lane.hpp)、[数值兼容层](../../native/qmt/l2/number.hpp)。完整场景与规则映射保存在验收包 `case_plan.json` 和 `full_state_differential.json`，P0 的历史规则清单不覆盖改写。

## 3 数据链路与处理流程

```mermaid
flowchart LR
  A[冻结原始事实与控制] --> N[保留的 QMT 字段规范化边界]
  N --> F[强类型事实与不可变能力声明]
  F --> L[C++ Lane 源时间与代际接纳]
  L --> E[C++ L2 Engine]
  E --> S[领域快照与内部状态]
  S --> P[公开 Book 投影及诊断]
  P --> O[离线观测 / P5 发布接口]
  A --> R[隔离的固定提交 Python oracle]
  R --> D[逐事件精确差分]
  S --> D
  P --> D
  D --> V[证据摘要 / 首处分歧因果前缀]
```

事实先经过旧规范化边界，再由 C++ Lane 判断源身份、源时钟和会话有效性。Engine 独占股票状态；新 quote 先验证，再回退前像并重放；增量先检查资格与引用，再变更状态。输出与内部状态分别比较，不能用最终十档相同掩盖中间拒绝或引用差异。

```mermaid
flowchart TD
  I[输入事实] --> G{身份与会话接纳}
  G -->|重复或拒绝| X[保留拒绝 / 无输出 / 诊断决定]
  G -->|接纳| U[数量与价格合同检查]
  U --> Q{合法 quote?}
  Q -->|是| H{cut 与历史是否可重算}
  H -->|否| X
  H -->|是| B[恢复前像并安装 quote]
  B --> R[按原规则重放 cut 后增量一次]
  Q -->|否| A{具备基线及增量资格?}
  A -->|否| X
  A -->|是| C[记录前像并执行引用 / 容量检查]
  C --> M[通过检查的部分执行变更]
  R --> S[快照、应用时间、触发引用与质量原因]
  M --> S
  X --> S
  S --> P[公开投影或保持无输出]
```

可直接导入 Mermaid 的独立文件：[P2_L2_DATAFLOW.mmd](diagrams/P2_L2_DATAFLOW.mmd)。

## 4 验收方法与结果入口

验收器首先冻结源码、二进制、Profile、样本摘要和必选检查，再执行 Release 与 Windows ASan。全部输入和每一步结果均进入精确比较；浮点保存 IEEE-754 位串，整数保留类型，不使用 epsilon，也不忽略诊断字段。七种 Profile 均执行共享规则边界，另有固定随机种子历史。失败保存首处分歧之前的完整因果前缀，通过场景保留可重放压缩输入和双方轨迹摘要。

| 检查 | 证据 |
| --- | --- |
| 固定参考树与构建一致性 | `baseline_integrity.json`、`build_identity.json` |
| 冻结 L1/L2 回归 | `legacy_regression.json`、`legacy.junit.xml` |
| C++ 手算金样、重放、部分引用、下溢、重启与 5,501 股隔离 | `native_contracts.json` |
| 输入越界、离线配置、帧/深度上限、差分错误注入及 P1 桥回归 | `adapter_and_tool_controls.json` |
| 13,509 个精确数值样本 | `numeric_exactness.json`、`numeric_result.json` |
| 规则覆盖和逐事件完整状态差分 | `full_state_differential.json`、`differential/` |
| ASan 原生、适配器、数值及相同差分场景 | `address_sanitizer.json`、`asan_*` |
| 相同事实、相同计算边界的性能对照 | `performance.json`、`benchmark/performance.json` |

运行与观测说明见 [P2 验收工具](../../verification/native/p2/README.md)。开发范围通过不签收真实 SDK、全市场日样本、目标机 NUMA、生产延迟与吞吐、归档和网络；这些仍为 `UNVERIFIED`。ASan 验证已执行路径的内存错误，不替代线程竞争验证；领域状态当前要求单线程独占。

## 5 性能口径

本轮设备是 Intel Core Ultra 7 265K、约 32 GB 内存、Windows 11；并非目标 9995WX。四个负载分别是热点单股、4,096 档深簿、5,501 股合成容量以及迟到 quote 重放。双方预先解码相同事实，计时范围为 apply＋snapshot，运行三次取中位数，并验证完整最终状态、输出次数与数量校验和。

JSON、进程启动、原始规范化、最终状态序列化均在双方计时区间外；队列、SDK、归档、ClickHouse、网络也不在本次微基准内。具体耗时、事件数与倍率以验收包性能报告为准，不将其外推为整机全链路 SLA。

| 合成负载 | 事件数 | Python 中位耗时 | C++ 中位耗时 | 倍率 |
| --- | ---: | ---: | ---: | ---: |
| 热点单股 | 20,001 | 0.7038 s | 0.0575 s | 12.23× |
| 4,096 档深簿 | 20,001 | 0.8170 s | 0.0530 s | 15.41× |
| 5,501 股容量 | 25,501 | 1.3124 s | 0.1678 s | 7.82× |
| 迟到 quote 重放 | 30,001 | 1.3554 s | 0.0811 s | 16.71× |

上述每轮均验证完整最终状态一致。5,501 股测试包含初始基线构建，不能视为 5,501 股同时满速输入测试。性能 PASS 表示微基准完成且对照状态一致；没有为 P6 尚未冻结的绝对指标签收。

## 6 后续接入条件

P3 实现 libmpdec 兼容层和 L1 原生重写；P4 增加拟合数据持久化与 ClickHouse 查询；P5 组装真实 SDK、队列、领域模型、发布与全市场配置。P6 在 9995WX、实际磁盘和全量原始事实/控制轨迹上完成性能与长稳验收。P2 库不绑定 Kafka 或本地传输，后续由 P7/P8 的所有权、顺序和 fencing 合同负责多机部署。
