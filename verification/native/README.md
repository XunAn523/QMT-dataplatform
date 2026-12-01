# P0—P7 验收资产

P2 的独立 L2 原生验证入口见 [p2/README.md](p2/README.md)，最新开发验收见 [P2.result.json](reports/20261201_p2/P2.result.json)。下文保留 P0/P1 的复现流程与冻结资产说明；`rule_matrix.csv` 的原始状态是 P0 历史记录，P2 当前覆盖和状态以新验收包为准。

P3 新增 L1 原生组件及本地持久端口，入口见 [p3/README.md](p3/README.md)，开发范围以 [P3.result.json](reports/20261201_p3_verified/P3.result.json) 和 [能力状态](reports/20261201_p3_verified/summary.json) 为准。完整原生 Lane、实际 SDK/ClickHouse/网关、目标机与全市场性能仍需后续集成和压力证据。

P4 实现单机 L2 journal、Parquet 与 ClickHouse 历史查询，使用真实隔离服务器完成 T07/T20 开发验收。复现命令和范围见 [P4 验收文档](../../docs/architecture/20261201_P4_DEVELOPMENT_ACCEPTANCE.md)。验收证据见 [P4.result.json](reports/20261201_p4_verified/P4.result.json)。

P5 连接原生计算、L1 历史确认、L2 归档和单机 HTTP/WS，验收使用固定回放与 SDK owner 测试对端。复现见 [P5 验收文档](../../docs/architecture/20261201_P5_DEVELOPMENT_ACCEPTANCE.md)。验收证据见 [P5.result.json](reports/20261201_p5_accepted/P5.result.json)。

P6 开发范围覆盖 L2 批量往返、历史分页、合成开环压力、故障与队列复验。真实全市场和目标机持续运行单独签收。见 [P6 验收文档](../../docs/architecture/20261201_P6_DEVELOPMENT_ACCEPTANCE.md)与 [P6.result.json](reports/20261201_p6_development/P6.result.json)。

P7 用隔离的真实 Kafka、etcd、PostgreSQL、Ceph 和 ClickHouse 测试集群端口。复现与故障域见 [P7 验收文档](../../docs/architecture/20261201_P7_DEVELOPMENT_ACCEPTANCE.md)。验收证据见 [P7.result.json](reports/20261201_p7_development/P7.result.json)。

按用户授权，本轮采用仓库默认配置完成开发前置验收。生产配置、全市场事实及控制轨迹、绝对性能目标和目标机实测缺失时，P0/P1 整阶段仍为 `UNVERIFIED`，不会自动签收生产能力。

## 复现

从仓库根目录执行：

```powershell
.\.venv\Scripts\python.exe verification/native/tools/bootstrap.py
.\.venv\Scripts\python.exe verification/native/p3/dependencies.py --download
.\.venv\Scripts\python.exe verification/native/tools/run_acceptance.py --output verification/native/reports/my_run --asan
```

当前源码统一构建包含 P3，因此在新环境运行 P0/P1/P2 验收入口前，也需要准备上述 P3 依赖。旧阶段冻结报告和参考源码保持原样。

不要在同一轮验收中编辑代码。工具冻结测试计划及构建身份，并在结束前再次校验源码和二进制。退出码：`0` 表示该命令声明的开发范围通过，`1` 表示失败，`2` 表示缺前提或身份不一致。`summary.json` 分开记录 developer、overall 和 production_release，开发通过不覆盖整体未知项。

## 资产与追溯

| 资产 | 用途 |
| --- | --- |
| `baseline_manifest.json` | 旧提交、归档和源码摘要；解包文件逐一比对 Git blob ID |
| `baseline_tests.json` / `rule_matrix.csv` | 26 类规则与 39 个冻结测试文件的追溯关系 |
| `legacy_inventory.csv` | 源码扫描得到的路由、脚本/服务和动态入口候选清单；P5 仍需展开路由前缀与消费者验证 |
| `profiles/business/repository_defaults.json` | 默认业务口径，生产单位/tick/日历等未验证项显式保留 |
| `profiles/performance_targets.json` / `open_items.json` | 待冻结指标、所需证据、责任角色与阻断阶段 |
| `fixtures/` | 人工可推导最小金样；没有全市场覆盖声明 |
| `oracle/export_trace.py` | 从隔离旧实现导出最小金样逐事件完整状态与输出 |
| `schemas/` | 规范轨迹与 P1 离线配置 schema |
| `tools/verify.py` | 严格逐字段差分、首个分歧、因果前缀复现、报告聚合 |
| `reports/` | 构建、回归、队列对照、sanitizer 与阶段报告 |

`legacy_inventory.csv` 是按语法静态发现的候选入口，不把条目数当作已迁移功能数。所有条目明确保留原合同或待适配复核；接口挂载前缀、动态工厂和真实消费者仍在 P5 完成签收。

规范轨迹必须包含 `input/decision/state/outputs/effects/control`，无输出的步骤仍写入；不允许跳过失败事件。浮点使用 `$float64` 位串，Decimal 使用 `$decimal` 原文，不统一 epsilon。参考与候选都为空、缺报告、报告摘要改变、不同构建/Profile 混用均不能通过。

```powershell
.\.venv\Scripts\python.exe verification/native/tools/verify.py differential --oracle oracle.jsonl --candidate candidate.jsonl --report diff.json
.\.venv\Scripts\python.exe verification/native/tools/verify.py stage --plan run/P1.plan.json --evidence run/P1.evidence.json --report run/P1.result.json
```

差分失败时生成 `diff.json.repro.json`，包含首次差异及双方从起点到分歧的因果前缀。它是可保持初始状态的前缀复现，不声称已经完成任意事件删除的 delta-debugging。P1 最小 oracle 不等于完整生产 WAL/ACK 录制器；后续 P2/P3/P5 必须补齐真实事件和效果轨迹。

同一输出目录用于一次验收；复跑建议换目录，保留失败证据。原生核心的传输观测与业务轨迹使用不同 schema，不能拿传输回显当作 L2/L1 等价证明。
