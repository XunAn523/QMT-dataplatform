# QMT K线下游ClickHouse逻辑接口与候选设计（DDL未冻结）

## 1. 文档状态

- 编制日期：2026-08-29
- 适用数据源：Windows 大 QMT 内置 Python 采集的股票 K 线
- 目标环境：Linux 服务器 ClickHouse
- 标的范围：QMT“沪深A股”与“京市A股”板块合并、去重并封口后的版本化股票清单
- 当前规模基线：2026-08-28 实测 5555 只，其中沪深 A 股 5216 只、京市 A 股 339 只
- 路线范围：8 个周期 × 3 种复权方式，共 24 路
- 当前状态：loader与发布逻辑接口已冻结；5555只DAILY 18路字段画像和目标ClickHouse 26.4.2.10只读画像已完成；用户已人工创建并验证`qmt_history_dev`及首批8张`cold_hdd`物理表。它们是development/benchmark baseline，current View延后；最终Serving Engine、排序键、projection、granularity、codec和生产DDL仍未冻结
- 当前项目进度：人工端到端和正常增量性能优化均已通过；首个无人值守真实交易日批次`daily_20260903_20260903T153000_6074d69111`以5293746行完成零差异精确对账，并在759秒内到达Windows `DELIVERY_CONFIRMED`。当前进入限定canary连续交易日验收；连续第2日及剩余恢复/资源门禁通过后本项目结案
- DAILY六周期开发基线DDL：见[《20260829_QMT_DAILY_ClickHouse候选DDL》](20260829_QMT_DAILY_ClickHouse候选DDL.md)；配套SQL中的数据库和8张物理表已实际执行验证，但仍不是最终生产DDL
- DAILY真实导入状态：Delivery v3 sealed coverage、universe、ledger、reconcile、轻量audit和ACK合同已在真实批次闭环验证，Windows终态为`DELIVERY_CONFIRMED`。首次真实导入和性能优化不再是待审批任务；下一步主线仅为`FULL_AUTOMATION_DESIGN → CANARY_AUTOMATION → TWO_CONSECUTIVE_TRADING_DAYS → PROJECT_COMPLETED`

唯一冻结的ClickHouse接口合同是：`run_id`可追踪；`symbol/period/adjustment/qmt_index`及行情字段完整入库；整批幂等；支持业务键重复检查；支持按`run_id`做入库后核对；状态为`RECEIVED → VALIDATED → LOADING → LOADED → PUBLISHED/FAILED`；只有`PUBLISHED`后才生成ACK。本文后续表拆分、排序、分区和Serving方案全部留待独立DDL任务重新审批。

## 2. 设计目标

1. 5555 个标的作为同一套表中的 `symbol` 字段值，不按标的建表或分区；
2. Raw/Audit 层原样保留全部合法采集版本，能够追溯到 `revision`、`run_id`、manifest 和来源文件；
3. Current/Serving 层面向普通 API、研究程序和策略，避免每次查询都扫描 Raw 全版本并重新完成发布过滤和 latest 聚合；
4. latest/current 计算尽量从 query-time 前移到受发布门禁控制的 publish-time；
5. 用户能够高效执行单只或少量股票时间序列查询，并为全市场截面查询提供独立物理排序候选；
6. 支持同一批次安全重放、同一 K 线后续修订及最新有效版本查询；
7. 分钟、日、周、月数据采用适合各自体量的分区、granularity、字段类型和压缩策略；
8. 不由 ClickHouse 重新合成周期、计算复权、填充缺失 Bar 或修改 QMT 返回的行情值；
9. 查询性能优化不得破坏 Raw 全版本保留、确定性 revision 和整批 PUBLISHED 发布合同；
10. Engine、ORDER BY、projection、granularity、字段宽度和 codec 均由服务器版本、真实数据画像及基准测试冻结，不凭理论直接定稿。

## 3. 数据规模与查询假设

### 3.1 路线

| 合同周期 | QMT `period` | 每个正常完整交易日单标的预期 Bar 数 | 复权路线 |
|---|---|---:|---|
| `1m` | `1m` | 241（2026-08-28 全量实测，包含 09:30 标签） | `none/front/back` |
| `5m` | `5m` | 48 | `none/front/back` |
| `15m` | `15m` | 16 | `none/front/back` |
| `30m` | `30m` | 8 | `none/front/back` |
| `1h` | `1h` | 4 | `none/front/back` |
| `1d` | `1d` | 1 | `none/front/back` |
| `1w` | `1w` | 每个完整交易周 1 | `none/front/back` |
| `1M` | `1mon` | 每个完整交易月 1 | `none/front/back` |

按 5555 只股票、正常完整交易日和三种复权粗算，日线及以下 18 路每天约产生：

```text
5555 × (241 + 48 + 16 + 8 + 4 + 1) × 3
= 5,299,470 行/交易日
```

该数字只用于容量设计。2026-08-28 实际有 5547 只返回非空，18路合计 5,291,838 行；8只 empty 未构造伪 K 线。停牌、新上市、退市、半日市、空结果和明确异常必须单独登记，不能用固定行数替代逐标的覆盖核验。按每年 250 个交易日粗估，日线及以下约为 13.25 亿行/年；重跑和历史修订会增加原始层物理行数。

### 3.2 查询模式 A：单标的或少量标的时间序列

这是消费者第一优先级查询：

```sql
SELECT <明确列>
FROM <某周期的 current 查询对象>
WHERE symbol = '600000.SH'
  AND adjustment = 'none'
  AND bar_time >= <开始时间>
  AND bar_time < <结束时间>
ORDER BY bar_time;
```

这是本计划的第一优先级性能目标。核心手段依次是 Serving 物理层、主排序键、按周期独立优化的 granularity、经真实画像收窄的字段类型，以及 API 强制有界时间范围；不通过按股票或按复权拆表实现。只要 `symbol` 位于主排序键前部，ClickHouse 稀疏主键和 granule 裁剪即可定位指定标的的数据范围，不意味着“所有股票同表就必须全表扫描”。

### 3.3 查询模式 B：全市场截面

分钟截面典型条件：

```sql
WHERE adjustment = <复权方式>
  AND bar_time = <某一分钟>
```

日线截面典型条件：

```sql
WHERE adjustment = <复权方式>
  AND trade_date = <某交易日>
```

单标的时间序列和全市场截面天然需要不同的物理排序，不能期待一个 `ORDER BY` 同时达到最优。如果全市场截面属于正式消费者需求，第二种物理排序和 projection 必须进入首轮性能验收，而不是上线后才考虑。

## 4. 建表数量

### 4.1 K 线数据对象

第一阶段推荐按周期拆分，不按标的、交易所或复权方式拆分：

| 对象 | 数量 | 说明 |
|---|---:|---|
| Raw/Audit K 线原始版本物理表 | 8 | `1m/5m/15m/30m/1h/1d/1w/1M`各一张，保存全部合法 revision |
| Current/Serving 消费者查询对象 | 8 | 每个周期一个；普通 View 是基线，物理 Serving 是首轮重点候选 |
| 入库批次账本物理表 | 1 | 保存批次状态、manifest、核验与发布结果 |
| 标的池快照物理表 | 1 | 保存每次封口的版本化标的清单成员 |

已确定的物理职责是 **8 张 Raw 表 + 1 张批次账本 + 1 张标的池快照，至少10张**。消费者侧固定有8个周期查询职责，但其最终是8个普通 View、8张物理 Serving 表，还是由物理表加受控 View 组成，必须通过首轮 benchmark 和发布协议验证后冻结。因此当前只能冻结“至少10张已确定物理职责”，不得把最终总物理表数量写死为10或18。

### 4.2 不采用其他拆分方式的原因

- 不建 5555 张股票表：标的是查询维度，不是物理表边界；`symbol` 位于主排序键前部时，指定股票查询可通过稀疏主键/granule裁剪有效定位；大量表反而会放大 DDL、权限、迁移、监控和查询路由成本。
- 不按股票分区：会产生至少 5555 个活跃分区，并随着股票池变化继续增长。
- 不把按复权拆成24张路线表列为正常候选：复权只有 `none/qfq/hfq` 三个固定值，使用 `adjustment` 字段和主排序键即可有效过滤；只有真实 benchmark 证明收益足以抵消三倍运维和路由成本时才允许重新立项评估。
- 不把 8 个周期放进一张大表：`1m/5m/15m/30m/1h/1d/1w/1M` 的数据量、查询范围、分区粒度、index granularity、parts行为和生命周期差异明显，全部混合会使查询和容量治理相互牵制，因此按周期形成独立物理职责。

## 5. QMT 原始采集数据格式

本节记录QMT接口返回、QMT本地原始封存和正式传输格式三层合同。三者不能混为一谈：QMT DataFrame是源事实，当前completed批次的CSV是不可变本地源证据，Parquet + ZSTD才是正式传输格式。实机已确认QMT内置Python缺少`pyarrow`，`QMT_DIRECT_PARQUET = UNSUPPORTED_CURRENT_ENVIRONMENT`；Windows外部Python从completed原始批次转换Parquet，这是正式默认路径，不代表Parquet方案失败。

### 5.1 QMT 接口调用与内存返回结构

当前采集使用：

```python
ContextInfo.get_market_data_ex(
    [],
    symbols,
    period=qmt_period,
    start_time=target_start_date,
    end_time=target_end_date,
    count=-1,
    dividend_type=qmt_adjustment,
    fill_data=False,
    subscribe=False,
)
```

其中：

| 参数 | 当前合同 |
|---|---|
| `symbols` | 一个有界批次的 QMT 标准证券代码列表 |
| `period` | `1m/5m/15m/30m/1h/1d/1w/1mon` |
| `dividend_type` | `none/front/back` |
| `count` | `-1` |
| `fill_data` | `False`，禁止 QMT 自动填充缺失 Bar |
| `subscribe` | `False`，只读取已下载历史数据 |

返回对象的外层结构为：

```text
dict[qmt_symbol, pandas.DataFrame]
```

例如：

```text
{
  "688449.SH": <DataFrame>,
  "600000.SH": <DataFrame>,
  ...
}
```

每个 DataFrame 的索引是 QMT Bar 标签。采集程序把索引无损转为字符串列 `qmt_index`，并增加外层字典键 `qmt_symbol`；除此之外不得修改、重采样、重新聚合或重新计算 QMT 行情字段和值。

以下三种情况必须分别记录，不能合并成普通空表：

- 外层字典中不存在请求的 `qmt_symbol`：`missing`；
- 外层字典包含标的，但 DataFrame 为零行：`empty`；
- DataFrame 非空：`nonempty`，进入原始文件。

### 5.2 QMT DataFrame 原始字段

现有单标的样本和旧版标准化合同已观察到以下 DataFrame 字段：

```text
amount
close
high
low
open
openInterest
preClose
settelementPrice
stime
suspendFlag
time
volume
```

采集程序另外增加两列，因此当前全市场批次 CSV 的期望逻辑列集合为：

```text
qmt_symbol
qmt_index
amount
close
high
low
open
openInterest
preClose
settelementPrice
stime
suspendFlag
time
volume
```

字段顺序以新版5555只实测运行写入 `summary.json.routes[].columns` 和每批 `fields` 的结果为最终证据。当前全市场探针不会把上述旧字段列表硬编码成成功条件，但会执行以下保护：

1. 同一个证券批次内所有非空 DataFrame 的导出列必须完全一致；
2. 同一路线的所有批次列必须完全一致；
3. QMT 若自行返回 `qmt_symbol`，采集立即失败，避免覆盖溯源列；
4. QMT 若已经返回 `qmt_index`，其逐行文本必须与 DataFrame 原索引一致；
5. QMT 未返回 `qmt_index` 时，由采集程序将原索引无损插入该列。

### 5.3 原始字段含义

| 原始字段 | 来源位置 | 当前理解 | 入库前要求 |
|---|---|---|---|
| `qmt_symbol` | 采集程序增加 | QMT 外层字典中的证券代码 | 必须属于本批输入标的集合 |
| `qmt_index` | DataFrame 索引序列化 | 原始 Bar 标签 | 必须与原索引逐行一致 |
| `amount` | QMT DataFrame | 成交额 | 原值保留；单位待实机冻结 |
| `close` | QMT DataFrame | 收盘价 | 原值保留 |
| `high` | QMT DataFrame | 最高价 | 原值保留 |
| `low` | QMT DataFrame | 最低价 | 原值保留 |
| `open` | QMT DataFrame | 开盘价 | 原值保留 |
| `openInterest` | QMT DataFrame | 持仓量字段 | 股票路线的实际语义和值域待冻结 |
| `preClose` | QMT DataFrame | 前收盘价 | 原值保留 |
| `settelementPrice` | QMT DataFrame | QMT 原拼写的结算价字段 | 原始层保留拼写；标准列映射为 `settlement_price` |
| `stime` | QMT DataFrame | QMT 文本时间标签 | 与 `qmt_index/time` 的关系分周期核验 |
| `suspendFlag` | QMT DataFrame | 停牌标志 | 原值保留并映射质量状态 |
| `time` | QMT DataFrame | QMT 数值时间戳 | 当前样本表现为 Unix 毫秒，必须实测确认 |
| `volume` | QMT DataFrame | 成交量 | 原值保留；股/手单位待实机冻结 |

`settelementPrice` 的拼写不能在原始 CSV、Parquet 或原始字段清单中静默修正。只有进入 ClickHouse 标准列时才映射为 `settlement_price`。

### 5.4 时间格式

现有合同样本表现为：

```text
qmt_index = 20260821150000
stime     = 20260821150000
time      = 1787295600000
```

当前解释为：

- `qmt_index`、`stime`：`yyyyMMddHHmmss` 文本；
- `time`：Unix epoch 毫秒；
- 标准 `bar_time`：由 `time` 转为 `Asia/Shanghai` 的 `DateTime64(3)`；
- `trade_date`：依据标准 Bar 时间和周期业务语义生成。

上述示例只说明现有格式，不代表8个周期已经全部完成时间语义验收。正式入库前必须分别验证分钟、日、周、月数据，尤其是：

- `qmt_index` 是否始终等于 `stime`；
- 周线标签是周开始、周结束还是实际最后交易日；
- 月线标签是自然月末还是实际最后交易日；
- `1h` Bar 的午间边界和标签方式；
- 是否出现 `19700101`、未来时间或未结束周期标签。

### 5.5 当前全市场探针 CSV 格式

当前 DAILY、WEEKLY、MONTHLY 三份全市场可行性探针使用相同的批量 CSV 规则：

| 项目 | 当前格式 |
|---|---|
| 编码 | UTF-8 |
| 分隔符 | 英文逗号 |
| 首行 | 列名 |
| pandas 导出 | `to_csv(index=False, encoding="utf-8")` |
| 文件内容 | 同一路线、同一输入批次中多个标的的非空 DataFrame 纵向拼接 |
| 溯源列 | 第一列 `qmt_symbol`，第二列 `qmt_index` |
| 文件名 | `<period>_<adjustment>_batch_<五位序号>.csv` |
| 空批次 | 不生成 CSV，文件名和哈希记录为 `null` |
| 完整性 | 每个非空文件记录字节数和 SHA-256 |

示例文件名：

```text
1m_none_batch_00001.csv
1m_qfq_batch_00001.csv
1m_hfq_batch_00001.csv
1w_none_batch_00001.csv
1mon_hfq_batch_00001.csv
```

示例表头：

```csv
qmt_symbol,qmt_index,amount,close,high,low,open,openInterest,preClose,settelementPrice,stime,suspendFlag,time,volume
```

基于现有合同样本补充 `qmt_symbol` 后的结构示例：

```csv
688449.SH,20260821150000,6256783,68.10,68.20,67.90,68.00,0,67.80,0,20260821150000,0,1787295600000,919
```

该示例用于说明字段顺序与映射，不作为5555只新版实测行情证据。真实值、dtype、精度和单位只能以封口运行产物及其哈希为准。

### 5.6 当前原型运行目录

当前可行性探针正常结束后的目录为：

```text
<OUTPUT_ROOT>/<RUN_LABEL>/
├── summary.json
├── universe.json
├── calls.jsonl
├── resources.jsonl
├── <period>_<adjustment>_batch_<n>.csv
├── ...
└── PROTOTYPE_COMPLETE
```

各文件职责：

| 文件 | 职责 |
|---|---|
| `summary.json` | 当前原型唯一权威运行清单；记录任务、范围、路线、批次、字段、行数、字节数、SHA-256、调用与计时 |
| `universe.json` | 实际封口标的列表、板块数量、去重数量、生成时间和有序清单 SHA-256 |
| `calls.jsonl` | 每次下载或读取 attempt 的参数摘要、批次身份、耗时、成功、错误和重试 |
| `resources.jsonl` | 运行阶段、路线和批次的内存、工作集、句柄数及磁盘余量证据 |
| 路线 CSV | QMT 原始 DataFrame 索引、字段和值，加 `qmt_symbol` 溯源列 |
| `PROTOTYPE_COMPLETE` | 只表示探针运行结束，不表示离线验证通过或生产发布成功 |

当前原型目录**不存在** `manifest.json` 和生产 `SUCCESS` 标志。`summary.json` 承担原型清单职责，验证器另行生成 `validation.json`。不得把 `PROTOTYPE_COMPLETE` 当作生产可消费门禁。

`summary.json` 中与行情文件直接相关的层次为：

```text
summary
└── routes[]
    ├── period
    ├── qmt_period
    ├── adjustment
    ├── qmt_adjustment
    ├── columns
    ├── rows
    ├── bytes
    ├── nonempty_symbols
    ├── empty_symbols[]
    ├── missing_symbols[]
    └── batches[]
        ├── batch
        ├── input_symbol_count
        ├── input_symbol_sha256
        ├── returned_symbol_count
        ├── nonempty_symbol_count
        ├── empty_symbol_count
        ├── missing_symbol_count
        ├── rows
        ├── fields[]
        ├── file
        ├── bytes
        └── sha256
```

### 5.7 正式生产封口与传输格式

正式生产不能直接把当前原型目录视为可发布批次。最新冻结格式为：

```text
Windows正式传输批次
├── <period>_<adjustment>_<shard>.parquet
├── ...
├── manifest.sha256
└── manifest.json（SFTP最后原子发布）
```

Parquet 只允许改变存储容器、压缩和行布局：

- 必须保留 `qmt_symbol`、`qmt_index` 和全部 QMT 原始字段；
- 不得重采样、合成周期、计算复权、填充缺失或修正行情值；
- 每个文件必须记录路线、标的批次、行数、字段、字节数和 SHA-256；
- 数据文件使用 `.partial` 上传，完成后原子改名；
- 完整 manifest 或 `_READY` 必须最后上传；
- Linux 只有在整个批次文件、字段、行数和哈希全部一致后才允许入库。

转换前后必须逐路线核对row count、schema、symbol、period、adjustment、时间范围、关键数值字段和`qmt_index`。QMT实机探针已经确认当前环境缺少`pyarrow`，因此由Windows外部Python读取不可变本地源证据并生成同一合同的Parquet；不得让正式链路依赖QMT内置Python的Parquet能力，也不得把CSV重新规定为永久传输格式。

### 5.8 旧单标的格式与全市场格式的兼容边界

仓库现有 `historical/qmt_kline/validation/normalize.py` 面向旧单标的24文件探针，固定表头从 `qmt_index` 开始，证券代码来自 manifest 顶层 `symbol`。当前全市场探针把多个证券合并进批次 CSV，因此增加了首列 `qmt_symbol`，并以 `summary.json` 记录路线和批次。

两种格式不能直接互换：

```text
旧单标的格式：manifest.symbol + 每文件一个标的 + qmt_index开头
全市场格式：  每行qmt_symbol + 每文件多个标的 + summary.routes/batches
```

正式 Linux 入库程序必须为全市场批次建立新的、版本化的输入合同。不得直接复用旧 `EXPECTED_COLUMNS` 后删除 `qmt_symbol`，也不得依赖文件路径推断证券代码。新版合同完成后，应保留旧格式读取器仅用于既有样本回放，或明确迁移并更新其测试。

## 6. Raw/Audit 与 Current/Serving 职责

### 6.1 Raw/Audit 层

Raw 是最终审计事实来源，按8个周期各一张普通 `MergeTree` 候选表追加保存。其职责为：

- 保存全部合法采集版本，不因消费者查询优化删除旧 revision；
- 保留 `run_id`、来源文件、manifest、哈希、原始时间和采集时间；
- 支持追溯、重放、修订调查、质量复核及重新生成 Serving；
- Raw/Audit 体系保存 `missing/empty/nonempty` 的完整证据和对应标的池分母；8张 Raw K线事实表只保存真实存在的标准化 K线行；`missing/empty` 通过 manifest、批次账本、summary/validation 证据和 universe snapshot 保存，不构造伪 K线或占位行；
- 不把普通消费者查询延迟作为唯一设计目标。

Raw 标准化行至少包含以下字段组，具体类型仍是候选：

| 字段组 | 字段 |
|---|---|
| 标的与路线 | `symbol`、`provider_symbol`、`exchange`、`period`、`adjustment`、`qmt_dividend_type` |
| 时间 | `trade_date`、`bar_time`、`qmt_time_ms`、`qmt_index`、`qmt_stime` |
| 行情 | `open/high/low/close/pre_close`、`volume`、`amount`、`open_interest`、`settlement_price`、`suspend_flag` |
| 质量 | `is_final`、`quality_status`、`schema_version`、`source_row_hash` |
| 追溯 | `run_id`、`universe_snapshot_id`、`manifest_sha256`、`source_file`、`source_file_sha256`、`collected_at`、`ingested_at`、`revision` |

原始 CSV 和 Parquet 继续保留 QMT 原字段 `settelementPrice`；只在 ClickHouse 标准列映射为 `settlement_price`。Raw 的 `qmt_time_ms` 不得因 Serving 只需秒级时间而删除。

### 6.2 Current/Serving 层

Serving 面向普通 API、研究程序和策略，只暴露最新已发布有效版本。其目标是：

- 普通查询不扫描 Raw 的全部 revision；
- 普通查询不重复执行 Raw 全量 `PUBLISHED` 过滤、业务键 `GROUP BY` 和整行 `argMax`；
- latest/current 计算尽量在批次通过发布门禁后完成；
- 使用窄表减少扫描字节和压缩负担；
- 通过 `run_id + revision` 回查 Raw，而不是复制全部审计列。

推荐的 Serving 窄字段集合为：

| 类别 | 推荐字段 | 备注 |
|---|---|---|
| 主查询维度 | `symbol`、`adjustment`、`trade_date`、`bar_time` | 必须保留 |
| 可选维度 | `exchange` | 只有消费者确有直接过滤或返回需求时保留 |
| OHLC | `open`、`high`、`low`、`close`、`pre_close` | 必须保留 |
| 量额 | `volume`、`amount` | 必须保留 |
| 股票场景候选 | `open_interest`、`settlement_price` | 只有真实语义和消费需求成立时保留 |
| 状态 | `suspend_flag` | 保留 |
| 最小追溯 | `revision`、`run_id` | 用于回查 Raw |

以下 Raw 审计字段默认不复制到 Serving：

```text
provider_symbol, qmt_dividend_type, qmt_index, qmt_stime, qmt_time_ms,
manifest_sha256, source_file, source_file_sha256, source_row_hash,
universe_snapshot_id, collected_at, ingested_at, schema_version及其他纯审计字段
```

如排障需要，通过 `run_id + revision` 和业务键回查 Raw。

### 6.3 字段类型优化候选

字段类型必须在5555只全部适用路线的字段画像完成后，以扫描成本、存储和写入成本综合决定。

| 字段 | 必测候选 | 冻结前提 |
|---|---|---|
| `open/high/low/close/pre_close/settlement_price` | `Decimal64` 仅保留为低 scale 对照；精确保存 hfq 当前 CSV 值时须测试 `Decimal128` 或明确的标准化精度合同 | hfq 最大整数5位、观测16位小数、尾差折叠后仍最高12位；最终 scale 和是否允许标准化必须 benchmark/审批 |
| `volume` | `UInt64` 提升为强候选；保守 Decimal 作为对照 | 全 DAILY 为非负整数、最大10,338,636；单位仍未确认 |
| `amount` | 不同 Decimal 宽度与 scale | 币种、最大值、小数位 |
| `open_interest` | 非负小整数与保留原数值类型候选；当前不得提升“不进入 Serving” | 全 DAILY 非零整数、值域1–18且随周期变化，业务语义未解释 |
| `bar_time` | Serving `DateTime` 提升为强 benchmark 候选；Raw 继续保存 `qmt_time_ms` | DAILY 18路 epoch毫秒转 Asia/Shanghai 后与标签全量精确一致；周/月仍待画像 |
| `symbol` | `String` 与 `LowCardinality(String)` | 实际存储、排序、过滤、IN、JOIN、写入和projection benchmark |
| `adjustment` | `LowCardinality(String)` 与固定三值 `Enum8` | 值域确认只允许 `none/qfq/hfq` |

Raw 优先兼容和可追溯，不为少量性能收益过度收紧。Serving 可以评估固定 `adjustment Enum8`；仍可能扩展的 `quality_status` 不冻结成难扩展 Enum。

当前不引入 `UInt32 symbol_id`。只有 benchmark 证明字符串证券代码构成明确热点时才另立设计；届时 ID 必须永久稳定、不复用、可追溯，API 仍对外使用业务证券代码。

## 7. 业务键、排序键、Projection 与 Granularity

### 7.1 业务键与整行版本选择

每张周期表的一根 K 线业务键固定为：

```text
(symbol, adjustment, bar_time)
```

`revision` 是版本字段，不属于业务键。latest 选择必须对完整一行执行，禁止对 OHLC、量额等字段分别独立 `argMax`，以免拼出不存在的混合版本。

### 7.2 Raw 排序键基线

Raw 为审计和版本调查服务，保留以下候选基线：

```sql
PRIMARY KEY (symbol, adjustment, bar_time)
ORDER BY (symbol, adjustment, bar_time, revision, run_id)
```

该键使同一业务键的 revision 相邻，但不是无须实测的最终合同。ClickHouse 稀疏主键不提供逐行唯一约束，幂等与唯一性仍由批次协议、revision 和发布过程保证。

### 7.3 Serving 主排序键首轮对比

Serving 不需要用 `revision/run_id` 作为多版本物理聚簇的核心。首轮至少比较：

```sql
ORDER BY (symbol, adjustment, bar_time)
```

与：

```sql
ORDER BY (adjustment, symbol, bar_time)
```

不得凭理论提前冻结。比较必须覆盖单标的一天及一年 `1m`、100只一天 `1m`、单标的多年 `1d`，并记录读取 rows/bytes、marks/granules、elapsed、peak memory、冷缓存和热缓存。

最终选择必须优先服务“指定 `symbol` + 指定 `adjustment` + 有界 `bar_time`”查询。两种候选的验收指标统一为 `rows_read`、`bytes_read`、selected marks/granules、elapsed、peak memory、cold cache 和 warm cache，不能因理论上的低基数或列顺序直接冻结。

### 7.4 全市场截面 Projection

全市场截面不能期待时间序列主排序键同时最优。它使用专用查询路径，并把以下结构定位为“全市场截面专用物理排序候选”：

```text
(bar_time, adjustment, symbol)
```

并按需比较：

```text
(adjustment, bar_time, symbol)
```

当前不写正式 projection DDL。必须先取得服务器精确版本，再根据该版本支持能力选择语法；若支持轻量 `_part_offset` projection，应纳入候选，但不能提前成为合同。验收必须使用 `EXPLAIN indexes = 1` 和真实查询确认 optimizer 实际选择，并比较额外存储、parts、写入成本和查询收益。

不得为了截面查询改变 Serving 主表面向单标的时间序列的排序目标，使两类查询互相牺牲。

### 7.5 每周期 index granularity 候选矩阵

8张周期表不得默认使用相同 granularity。首轮候选矩阵为：

| 周期 | 候选 `index_granularity` |
|---|---|
| `1m` | 默认 `8192` 基线；必要时增加较小值 |
| `5m` | `4096`、`8192` |
| `15m` | `2048`、`4096` |
| `30m` | `1024`、`2048`、`4096` |
| `1h` | `1024`、`2048`、`4096` |
| `1d` | `1024`、`2048`、服务器默认值 |
| `1w` | `1024`、服务器默认值 |
| `1M` | 服务器默认值与较小值对比 |

以上仅为 benchmark 候选。每组必须记录 primary index 大小、marks 数、metadata 开销、实际读取行数、查询延迟、峰值内存和压缩比。最终值按周期分别冻结。

`1m` 与 `1d/1w/1M` 的单标的连续行数差异巨大，不能机械采用相同 granularity。优化目标是在控制 mark、主键索引和 metadata 开销的同时，尽可能减少“指定 symbol + adjustment + 时间范围”查询读入的无关 granule；本轮不冻结具体数值。

### 7.6 不堆叠低价值 skipping index

- `symbol` 位于 `ORDER BY` 前缀时不增加 symbol bloom filter；
- `adjustment` 只有三个值也不因此增加 bloom filter；
- 不为5555个 symbol 创建独立索引对象；
- `source_file/hash/run_id` 等审计字段不进入 Serving 主排序键前缀；
- 未经 `EXPLAIN` 和真实 benchmark 不增加大量 data-skipping index。

查询优化优先顺序为：Serving 物理层、Serving `ORDER BY`、PUBLISHED promotion 正确性、截面 projection、每周期 granularity、字段类型、LowCardinality/Enum、codec 与 API/query_log 反馈，最后才考虑额外 skipping index。

## 8. 分区设计

分区基线保持不变：

```text
1m / 5m / 15m / 30m / 1h → 月分区
1d / 1w / 1M              → 年分区
```

候选表达式为：

```sql
-- 分钟及小时
PARTITION BY toYYYYMM(trade_date)

-- 日、周、月
PARTITION BY toYear(trade_date)
```

Serving 分钟及小时表在时间语义冻结后，可以比较 `toYYYYMM(trade_date)` 与 `toYYYYMM(bar_time)`，但不得为理论简洁直接修改基线。

以下约束已冻结：

- 禁止按 `symbol`、`run_id` 或 `source_file` 分区；
- 禁止改成每日大量小分区；
- 同一业务键的所有 revision 必须进入同一 Raw 分区；
- 历史回填按业务时间分区，不按入库时间分区；
- 批量写入尽量只触及任务必要分区，避免过多 parts。

## 9. Current/Latest 实现候选

### 9.1 基线 A：Raw + 普通 current View

保留现有方案作为正确性和性能基线：

```text
Raw MergeTree
→ 只保留账本当前状态为PUBLISHED的run
→ GROUP BY (symbol, adjustment, bar_time)
→ 对完整行执行argMax
```

它实现简单且便于证明正确性，但不能默认承担生产消费者热路径。必须在真实 revision 数量和真实查询规模下测试。

### 9.2 候选 B：ReplacingMergeTree Serving

窄字段物理 Serving 可以研究 `ReplacingMergeTree(revision)`，但必须明确：

- 后台 merge 异步，不能作为即时唯一性保证；
- 若消费者查询依赖 `FINAL`，必须测试 `FINAL` 在单标的、长时间和全市场截面下的真实成本；
- `ORDER BY` 决定去重业务键，必须排除 revision 本身；
- Raw 仍完整保存所有历史版本，Serving 不能替代 Raw；
- 未发布数据不得因自动写入提前进入 Serving 可见集合。

### 9.3 候选 C：预计算 latest-state Serving

重点研究适合服务器精确版本的 latest-state 实现，包括：

```text
AggregatingMergeTree + argMaxState / argMaxMerge
```

或其他能够在 publish-time 预计算完整行最新状态的方案。目标是把 latest 选择从每次消费者查询前移到批次发布步骤。必须验证状态合并、重复 promotion、更高 revision、分区回填和查询正确性。

### 9.4 候选比较结论边界

普通 View、ReplacingMergeTree Serving 和预计算 latest-state Serving 都是候选。当前不指定生产 Engine，不生成看似正式的 DDL。首轮 benchmark 必须同时比较普通 View 与至少一个物理 Serving 实现。

## 10. PUBLISHED 门禁与 Serving Promotion

### 10.1 禁止直接监听 Raw INSERT 发布

现有状态顺序为：

```text
Raw写入 → 校验 → LOADED → 整批确认 → PUBLISHED
```

因此不能简单创建监听 Raw INSERT 的 Materialized View，把所有 Raw 行立即写入消费者 current 层。Raw INSERT 时 `run_id` 尚未 PUBLISHED，直接转发会使未发布、部分失败或 quarantined 批次提前进入 Serving。

### 10.2 受门禁的显式 promotion

生产候选流程为：

```text
接收完整manifest
→ Raw完整写入
→ 文件/Raw/manifest/标的池四方对账
→ 批次确认具备发布资格
→ 显式且幂等的promotion写入不可见的Serving候选结果
→ 校验所有受影响周期、分区和业务键
→ 原子追加最终PUBLISHED状态，作为消费者可见性开关
```

具体状态名和可见性实现必须一起冻结。无论采用暂存表、发布登记表、受控查询对象还是服务器版本支持的其他机制，都必须满足“部分 promotion 不可见”。不能因为 ClickHouse 缺少跨8张表的普通事务，就默认接受半批可见。消费者查询对象如需检查一个很小的已发布批次登记集合可以接受，但不得因此退化为每次扫描 Raw 全版本并重新聚合 latest。

特别禁止把未发布的高 revision 直接写入普通用户可查询的 `ReplacingMergeTree`，随后先以 `FINAL` 去重、再按 `run_id` 过滤发布状态。该顺序可能先让未发布版本压掉旧的已发布版本，再把未发布行过滤掉，导致消费者暂时看不到本应继续可见的旧版本。候选行必须在最终门禁前物理隔离、权限隔离，或由经实测证明正确的 publication-aware latest 逻辑处理。

### 10.3 发布不变量

- promotion 重试幂等；
- 同 `run_id + manifest_sha256` 重放不改变 current；
- 同 `run_id` 但不同 manifest 必须拒绝；
- 部分 promotion 失败时消费者仍只能看到发布前的一致版本；
- 更高 revision 发布完成后消费者只能得到新版本；
- 新 revision 未 PUBLISHED 时消费者继续得到旧的已发布版本；
- FAILED、quarantined 和未完成 run 永不可见；
- Raw 旧 revision 永久可查；
- 物理 Serving 基表不直接授权普通用户，消费者只访问带门禁的查询对象。

若候选 Serving 实现无法证明这些不变量，即使查询更快也不得采用。数据正确性、可追溯性和批次原子发布优先于性能。

## 11. 入库批次账本与标的池

### 11.1 入库批次账本

账本追加保存每次状态迁移，至少包含：

| 字段组 | 内容 |
|---|---|
| 批次身份 | `run_id`、任务频率、目标日期、manifest SHA-256、标的池版本 |
| 路线合同 | 日18路、周3路或月3路的应有与实际集合 |
| 文件核验 | 文件数、总行数、总字节数、哈希、schema版本 |
| 数据核验 | 标的数、时间范围、重复键、empty/missing/nonempty、占位和质量状态 |
| Raw状态 | `RECEIVED/VALIDATED/LOADING/LOADED/FAILED` 等迁移 |
| Promotion状态 | 准备、执行、校验、失败和完成的受控状态 |
| 最终发布 | 最新状态是否 `PUBLISHED` |
| 时间与错误 | 各阶段时间、错误码和受控摘要 |

查询最新状态必须按 `run_id` 选择最高状态版本，不能以“历史上曾出现 PUBLISHED”作为当前发布判断。

### 11.2 标的池快照

标的池快照一行表示一个封口版本中的一个标的，至少包含 `universe_snapshot_id`、`effective_date`、`generated_at`、`source_sector`、`symbol`、`exchange`、`universe_sha256` 和 `is_active`。它是覆盖率核验分母，禁止从实际返回过数据的股票反向生成。当前冻结规则为：`.SH/.SZ -> 沪深A股`、`.BJ -> 京市A股`，`exchange`由后缀严格派生，`is_active=1`仅表示该symbol是当前sealed snapshot成员；任一模式、sector、计数或后缀冲突都拒绝导入。

## 12. 写入与 Promotion 策略

1. Windows 只生成封口批次、Parquet、manifest 和哈希；
2. Linux 收齐完整 manifest 后开始校验，不读取 `.partial`；
3. 按周期和目标分区批量写 Raw，禁止逐行或逐股票插入；
4. 生产映射显式列出目标列，不长期依赖 `SELECT *`；
5. Raw 写完后完成文件、manifest、Raw 和标的池四方对账；
6. 只有具备发布资格的批次才能执行显式 promotion；
7. promotion 输出必须是 Serving 窄字段和最小追溯字段；
8. promotion 全部成功并复核前，对消费者不可见；
9. 部分失败允许幂等重试，不人工删除 Raw 历史恢复；
10. 不依赖后台 merge 作为唯一幂等或即时正确性机制；
11. 写入批量、parts 和并发参数由服务器实测冻结。

## 13. 消费者 API 查询合同

普通用户不直接访问 Raw 或未加门禁的 Serving 基表。消费者 API 必须：

1. 指定 `period`，由服务层路由到对应周期查询对象；
2. 指定 `symbol` 或受控的 symbol 集合；
3. 指定 `adjustment`；
4. 时间范围有界；
5. 禁止无条件全表扫描；
6. 显式列出所需字段，不使用 `SELECT *`；
7. 单标的时间序列按 `bar_time` 排序；
8. 对 symbol 数量、时间跨度和最大返回行数设置硬上限；
9. 明确执行全市场截面时走专用查询路径/projection；
10. Raw 只通过受控审计接口查询；
11. 使用 `query_log` 定期复核 ORDER BY、projection 和实际消费模式是否匹配。

普通时间序列 API 不得因为所有股票位于同一周期表而无条件扫描整表。

## 14. Codec Benchmark

字段 dtype 冻结后，再用真实数据测试 codec，不在当前文档硬编码最终组合。至少覆盖：

| 字段类别 | 关注点 |
|---|---|
| `bar_time` | 单调性、delta类编码候选、读取CPU |
| `trade_date` | 重复度、压缩率 |
| `revision` | 分布和单调性 |
| `volume/amount` | 数值分布、整数或Decimal编码 |
| OHLC Decimal | 相邻值差异、压缩与读取CPU |
| LowCardinality/Enum | 字典或枚举开销、过滤和写入 |

每个候选记录 compressed bytes、uncompressed bytes、compression ratio、read throughput 和 CPU。不能为极限压缩显著牺牲消费者延迟。

## 15. 目标服务器只读画像

### 15.1 核验状态与连接对象

- 核验日期：2026-08-29
- 目标 Linux/ClickHouse 公网地址：`60.190.249.91`
- SSH用户/端口：`xuanling:22`
- Linux hostname：`xuanling`
- ClickHouse HTTP 端口：`8123`
- 已验证安全隧道：Windows `127.0.0.1:18123` → SSH → 远程 `127.0.0.1:8123`
- 当前结论：**目标服务器只读画像已完成**。以下值来自用户本人通过SSH和认证ClickHouse只读查询取得的snapshot；本轮文档更新未连接服务器。

目标对象核验取得的只读证据：

1. `Test-NetConnection 127.0.0.1 -Port 18123` 返回 `TcpTestSucceeded=True`；
2. 经隧道访问ClickHouse `/ping` 返回 `Ok.`；
3. 认证只读查询取得 `version/currentUser/currentDatabase/timezone/hostName`；
4. Linux只读命令取得OS、kernel、CPU、memory、filesystem、mount和时间同步状态；
5. `system.disks`、`system.storage_policies`、`system.settings`、`system.table_engines`及函数SELECT取得存储、设置和能力证据；
6. `system.parts/system.processes/system.merges`仅记录核验时点snapshot，不作为长期负载合同。

### 15.2 ClickHouse

| 项目 | 当前结果 | 证据/说明 |
|---|---|---|
| 精确版本 | `26.4.2.10` | `version()`；official build |
| ClickHouse server host | `clickhouse` | 容器hostname，不是宿主机hostname |
| 当前用户 | `default` | `currentUser()` |
| 默认数据库 | `default` | `currentDatabase()` |
| HTTP端口 | `8123` | 经SSH隧道验证 `/ping` |
| server timezone | `Asia/Shanghai` | `timezone()` |

目标版本能力以服务器实测为第一证据；官方文档只用于解释候选语法和行为，不替代目标实例实测。

### 15.3 Hardware

| 项目 | 当前结果 |
|---|---|
| hostname | `xuanling` |
| Linux发行版 | Ubuntu 24.04.4 LTS（Noble Numbat） |
| kernel | Linux 6.8.0-134-generic x86_64 |
| CPU | AMD Ryzen Threadripper PRO 9995WX；1 socket、96 physical cores、2 threads/core、192 logical CPUs |
| NUMA/cache | 1 NUMA node；L1d 4.5 MiB、L1i 3 MiB、L2 96 MiB、L3 384 MiB |
| RAM | 377 GiB total、118 GiB used、258 GiB available（snapshot） |
| swap | 8 GiB total、6.3 GiB used（snapshot；不能单独推断ClickHouse内存压力） |
| `/` | `/dev/nvme0n1p3`，ext4，1.8T total/133G used/1.6T available |
| `/data` | `/dev/nvme1n1p1`，ext4，7.3T total/625G used/6.3T available |
| `/cold` | `/dev/sda1`，ext4，24T total/11T used/12T available |
| Linux时间 | Asia/Shanghai，CST +0800；NTP active、clock synchronized、RTC UTC |

未执行 `fio`、`dd` 或任何写盘性能测试。

### 15.4 Storage

ClickHouse Docker volume宿主机路径为 `/data/containers/docker/volumes/quant-platform_clickhouse_data/_data`，位于NVMe挂载点。`system.disks` snapshot：

| disk | ClickHouse path | type | total bytes | free bytes | keep free bytes | 解释 |
|---|---|---|---:|---:|---:|---|
| `default` | `/var/lib/clickhouse/` | Local | 7,937,302,376,448 | 6,867,119,665,152 | 0 | 约7.3 TiB NVMe |
| `cold_hdd` | `/cold/clickhouse/store/` | Local | 25,788,733,751,296 | 12,600,228,868,096 | 107,374,182,400 | 约23.5 TiB HDD，保留100 GiB |

`system.storage_policies` snapshot：

| policy | volume顺序 | disks | move_factor |
|---|---|---|---:|
| `default` | default | `['default']` | — |
| `history_cold` | hdd → main | `['cold_hdd']` → `['default']` | 0.1 |
| `tiered` | main → hdd | `['default']` → `['cold_hdd']` | 0.2 |

首批开发DDL已明确采用 `SETTINGS disk = 'cold_hdd'`，8张物理表直接落到HDD，不使用`storage_policy='history_cold'`，也不新建或修改storage policy。这是`qmt_history_dev`当前开发落盘决定，不自动冻结DAILY生产storage policy。

未修改磁盘、volume、storage policy或ClickHouse配置。

### 15.5 Relevant defaults与当前负载

| 项目 | 实测值/解释 |
|---|---|
| `index_granularity` | 8192 |
| `index_granularity_bytes` | 10,485,760（10 MiB） |
| `max_threads` | auto(16)，当前单查询基线16，不等于192 logical CPUs |
| `max_memory_usage` | 0；仅表示此setting无固定单查询上限，不代表无限内存 |
| background pools | `background_pool_size=16`；`background_move_pool_size=8`；merge/mutation concurrency ratio=2 |
| parts阈值 | delay=1000；throw=3000；total=100000 |
| merge bytes | max-space=161,061,273,600（约150 GiB）；min-space=1,048,576 |
| caches | mark=5,368,709,120（5 GiB）；uncompressed=8,589,934,592（8 GiB） |

现有规模snapshot：4个非系统数据库、87张普通表、59张MergeTree系列表；active parts约1192、约406,676,388,461行、约7.86 TiB。按disk：`cold_hdd`约813 active parts/384,632,477,737行/7.82 TiB；`default`约386 active parts/22,044,048,665行/38.75 GiB。动态查询之间轻微变化属于正常现象。

瞬时负载snapshot：`system.processes`仅1条本次诊断查询，memory_usage=0、max_elapsed约0.000837秒、read_rows=0；`system.merges`为0。结论仅为核验时点前台查询和后台merge负载较低，不能推断服务器长期空闲。8192/4096/2048/1024 granularity仍全部保留为按周期benchmark矩阵。

26.4版本专项注意：官方release note说明async insert默认行为已改变，且新表可默认启用minmax/uniq自动列统计。Adapter已对每次INSERT显式传`async_insert=0, wait_for_async_insert=1`，且真实compat写入已确认HTTP返回后立即可见，因此首次导入不依赖profile默认。自动列统计仍只需在benchmark时记录相同有效设置，不是首次Raw导入阻塞。

### 15.6 Feature capability

状态只使用 `SUPPORTED/UNSUPPORTED/NEEDS_BENCHMARK/NOT_CONFIRMED`：

| 能力 | 状态 | 服务器实测证据 | 官方版本文档证据 | 仍未确认 |
|---|---|---|---|---|
| Projection | `SUPPORTED` / `NEEDS_BENCHMARK` | optimizer相关settings存在且启用 | 官方文档确认自动选择、限制与成本边界 | 具体DDL命中、收益、写入和存储成本 |
| 轻量/`_part_offset` Projection | `SUPPORTED` / `NEEDS_BENCHMARK` | `allow_part_offset_column_in_projections=1` | 官方文档确认25.5起支持 | 混合裁剪、I/O和适用查询 |
| ReplacingMergeTree(version) | `SUPPORTED` / `NEEDS_BENCHMARK` | `system.table_engines`确认 | 官方Engine语义 | Serving正确性与成本 |
| `FINAL` | `SUPPORTED` / `NEEDS_BENCHMARK` | vertical/parallel/skip-index相关settings存在 | 官方文档确认查询时合并语义 | 各查询形状、part状态和peak memory成本 |
| AggregatingMergeTree | `SUPPORTED` / `NEEDS_BENCHMARK` | `system.table_engines`确认 | 官方Engine语义 | Serving写入、合并和读取成本 |
| `argMaxState/argMaxMerge` | `SUPPORTED` / `NEEDS_BENCHMARK` | 实际SELECT分别返回状态类型与123 | 官方聚合状态语义 | 完整行state结构和性能 |

Projection相关实测settings包括 `allow_part_offset_column_in_projections=1`、`optimize_use_projections=1`、`query_plan_optimize_projection=1` 等；FINAL相关实测settings包括 `enable_vertical_final=1`、`max_final_threads=auto(16)`、`use_skip_indexes_if_final=1` 等。能力存在不等价于生产启用。

### 15.7 对开发基线与候选架构的影响

- 用户已在`qmt_history_dev`实际CREATE并验证6张DAILY Raw `MergeTree`、`qmt_ingest_runs`和`qmt_universe_snapshot`；
- 6张Raw的月/年分区、业务主键和`(symbol, adjustment, bar_time, revision, run_id)`排序键均与开发DDL一致；账本和标的池的分区、主键、排序键也已按DDL落地；
- Projection、`_part_offset`、ReplacingMergeTree、FINAL、AggregatingMergeTree和argMax状态路线已从`NOT_CONFIRMED`升级为`SUPPORTED`，但生产适用性全部为`NEEDS_BENCHMARK`；
- 开发库`qmt_history_dev`首批8张物理表显式使用`disk='cold_hdd'`；不使用`history_cold`或`tiered`，DAILY生产storage policy仍未冻结；
- granularity、codec、Decimal/LowCardinality和Serving双写仍由真实数据benchmark决定；
- 服务器已有约7.86 TiB active data，所有测试必须使用独立非生产database、明确测试前缀和独立清理边界。

### 15.8 实际建表边界与安全确认

服务器画像和首批建表均由用户本人通过SSH隧道与ClickHouse认证通道人工完成。本轮代理仅静态检查仓库并回填用户提供的结果，没有自行连接服务器或ClickHouse。

安全确认：

- 用户此前仅执行了`qmt_history_dev`和首批8张开发物理表的CREATE；本轮代理未执行任何DDL；
- 未修改任何ClickHouse配置、用户、权限、profile、quota或storage policy；
- 未INSERT、UPDATE、DELETE或导入真实行情数据；
- 未创建current View、projection或Serving表；
- 未执行`OPTIMIZE`或改变状态的`SYSTEM`命令；
- 未重启ClickHouse或修改Linux系统参数；
- 未修改QMT采集程序、采集格式、artifacts或正式状态；
- 未创建Git提交；
- 未读取或输出密码，未通过明文公网HTTP发送凭据。

## 16. 5555只全市场真实字段画像

### 16.1 输入与产物

本节证据来自已完成且离线验证通过的 `daily_full_20260828_v2_final`，不是旧单标的样本：

- task：`DAILY`，18路（`1m/5m/15m/30m/1h/1d × none/qfq/hfq`）；
- universe：5555，SHA-256 `fe992c75110fcc17f6afdf2c8c26ce73637af4044b97692d7733378c4c98d974`；
- 10008个 CSV、5,291,838 行、636,728,543 CSV bytes；完整 run 目录 686,954,980 bytes；
- 每路 5547 个 nonempty、8 个 empty、0 missing、0 final failure；empty 为 `000635.SZ`、`000711.SZ`、`002274.SZ`、`002586.SZ`、`301688.SZ`、`301689.SZ`、`301697.SZ`、`301699.SZ`；
- WEEKLY、MONTHLY 没有同等级全市场真实完成产物，状态均为 `NOT_YET_PROFILED`，不得由 DAILY 外推。

机器可读主证据为 `artifacts/historical/qmt_kline/evidence/field_profiles/daily_full_20260828_v2_final/qmt_field_profile.json`，人工摘要为同目录 `qmt_field_profile.md`。画像器逐文件流式读取、distinct 有界、复权按同批次三文件核对；本次 elapsed 471.691秒，peak RSS 171,405,312 bytes（Windows `PeakWorkingSetSize`）。

### 16.2 Schema、symbol、缺失与业务键

`summary.routes[].columns`、所有 `batches[].fields` 与 10008 个 CSV 表头三方一致，实际14列为：

```text
qmt_symbol,qmt_index,amount,close,high,low,open,openInterest,
preClose,settelementPrice,stime,suspendFlag,time,volume
```

- schema drift、非法 symbol、null、NaN、`+Inf`、`-Inf`、1970占位、超目标日期标签均为0；
- 返回标的按去重 symbol 计为 SZ 2893、SH 2315、BJ 339，共5547；universe 与返回差集就是上述8个 empty；
- 18路 `(qmt_symbol,qmt_index)` 重复键均为0，标准化候选 `(symbol,adjustment,bar_time)` 同样未发现重复；
- missing/empty 只作为批次/标的状态保存，没有合成事实行。

上述均为 `CONFIRMED_BY_FULL_RUN`。

### 16.3 数值字段事实与类型影响

| 字段 | 全量事实 | 证据等级 | 候选影响 |
|---|---|---|---|
| `volume` | 0–10,338,636；全部非负整数；145,632个0（含三复权重复统计）；三复权逐键完全一致 | `CONFIRMED_BY_FULL_RUN` | `UInt64` 提升为强候选；`VOLUME_UNIT_NOT_CONFIRMED`，不能仅凭数值冻结“股/手” |
| `amount` | 0–28,048,631,280；全部非负；仅3个值有小数且最高6位；三复权逐键一致 | `CONFIRMED_BY_FULL_RUN` | Decimal 宽度可收窄，但币种/单位与周期累计语义仍 `NOT_CONFIRMED` |
| OHLC/`preClose` | 无0、负数、null或非有限值；none/qfq 通常2位；hfq 最大11,348.32836506161，观测最高16位小数，按绝对误差≤1e-12折叠序列化尾差后仍最高12位 | `CONFIRMED_BY_FULL_RUN` | 若逐字精确保留当前 hfq CSV 数值，`Decimal64` 宽度不足；需比较 `Decimal128` 与经明确审批的 Serving 标准化精度，不能本轮冻结 |
| `openInterest` | 所有5,291,838行均为非零整数；总值域1–18，且不同周期值域变化；三复权一致 | `CONFIRMED_BY_FULL_RUN` | 反证“股票样本中全0”假设；字段名不足以确认语义，Raw保留，Serving去留暂不提升 |
| `settelementPrice` | 所有5,291,838行均为0；三复权一致 | `CONFIRMED_BY_FULL_RUN` | 当前股票 DAILY 样本未观察到业务信息；Raw仍保留，默认不进入股票 Serving 提升为强候选 |
| `suspendFlag` | 全量值域仅0；三复权一致 | `CONFIRMED_BY_FULL_RUN` | 不能据此证明0/1完整语义；本日没有 flag 标记的停牌样本 |

本轮同时保留 CSV 原文观测小数位和 Decimal 业务候选小数位。后者只消除与较低 scale 的绝对误差不超过 `1e-12` 的序列化浮点尾差；不修改源值，也不把二进制尾差直接当业务精度。QMT 源内存 DataFrame dtype 没有写入既有产物，因此明确记录 `QMT_IN_MEMORY_DTYPE_NOT_CAPTURED`，CSV parser dtype 不冒充源 dtype。

### 16.4 suspend、零量与异常行

- `suspendFlag` 全为0，但 `volume=0` 在1m每复权48,103行、5m每复权435行、15m每复权6行；30m/1h/1d为0；
- 这些 `volume=0` 行的 `amount` 同时为0，但价格字段仍为正值；因此“零成交量 = 停牌”不成立；
- 没有 all-six-price-zero 行，也没有负价格、零价格、null或非有限价格；
- 因本次没有 `suspendFlag != 0` 的真实行，停牌时 flag、价格保留和量额表现仍为 `NOT_ENOUGH_DATA`。

### 16.5 时间与交易时刻

- 分钟/小时路线的 `qmt_index` 与 `stime` 均为14位 `yyyyMMddHHmmss`；1d 均为8位 `yyyyMMdd`；二者全量逐行相等；
- `time` 全为13位非负整数，可解释为 Unix epoch毫秒；转为 Asia/Shanghai 后与对应标签5,291,838行全量精确一致，最大误差0秒；
- 1d 的日期标签对应当日 `00:00:00 Asia/Shanghai`，`trade_date` 可由该日期直接生成，不应假设固定15:00；
- 每个 nonempty symbol 的实测行数严格为：1m 241、5m 48、15m 16、30m 8、1h 4、1d 1；
- 1m 标签为09:30–11:30及13:01–15:00，共241个；5m从09:35开始，下午从13:05开始；15m从09:45开始；30m从10:00开始；1h固定为10:30、11:30、14:00、15:00；没有午间异常标签；
- Serving 秒级 `DateTime` 对 DAILY 提升为强 benchmark 候选，Raw `qmt_time_ms` 必须继续保留；1w/1M 标签规则为 `NOT_YET_PROFILED` / `NOT_ENOUGH_REAL_PERIOD_SAMPLES`。

### 16.6 三复权逐键比较

18路所有行键集合一致，未发现复权路线缺 Bar。对同一 `symbol + period + qmt_index/time`：

- none 与 qfq 在本次单交易日样本中所有比较字段完全一致；该事实不能泛化到多日历史；
- hfq 的 `open/high/low/close/preClose` 在绝大多数行变化；
- `volume/amount/suspendFlag/openInterest/settelementPrice` 在 none/qfq/hfq 三路逐键完全一致；
- 本节只说明哪些字段在本次真实产物中变化，不验证 QMT 复权算法，也不授权 Raw 去重。

### 16.7 尚未冻结与安全确认

仍未冻结：volume单位、amount币种/单位及周期累计语义、`openInterest`业务语义、真实停牌行为、QMT源内存dtype、WEEKLY/MONTHLY时间语义、价格标准化精度，以及全部最终 ClickHouse 类型、codec、Engine、排序键、projection和granularity。

本轮未再次运行QMT，未修改原始CSV或既有summary/universe/calls/resources/validation，未连接ClickHouse，未生成或执行正式DDL，未创建Git提交。

## 17. 冻结边界

### 17.1 已冻结合同

- QMT 原始返回、CSV/Parquet 原字段和值不因下游优化改变；
- `missing/empty/nonempty` 独立保留；
- 8周期、3复权及映射关系不变；
- 不自行合成周期、复权、补 Bar 或修改行情值；
- 5555个标的是 `symbol` 字段值，不按标的建表、分区或建独立索引；
- Raw 按8周期保存全部合法 revision；
- 业务键为 `(symbol, adjustment, bar_time)`；
- `revision/run_id` 保持最小回查链路；
- 未 PUBLISHED、FAILED、quarantined 或部分批次不得进入消费者可见集合；
- 分钟/小时月分区、日/周/月年分区作为稳定基线；
- Raw 全版本保留、批次追溯和发布正确性优先于查询性能。

### 17.2 已解除的服务器能力阻塞与仍待benchmark项

目标服务器精确版本、磁盘、storage policy、Projection/`_part_offset`、ReplacingMergeTree/FINAL、AggregatingMergeTree及argMax state能力均已取得只读实证，不再是进入非生产CREATE测试的阻塞项。

仍待真实测试的不是“是否存在”，而是：optimizer是否命中候选projection、FINAL和状态聚合成本、不同granularity/codec/Decimal/LowCardinality的资源代价、Serving promotion正确性，以及`default/tiered/history_cold`中DAILY生产policy的架构选择。测试不得修改服务器policy或全局settings。

### 17.3 字段画像后仍待补充证据

- 价格最终 Decimal 宽度、scale，以及是否允许 Serving 标准化；
- `volume` 单位；
- `amount` 币种、单位和周期累计语义；
- `openInterest` 的股票业务语义；
- `suspendFlag != 0` 的真实停牌样本；
- `time/qmt_index/stime` 在1w/1M的关系；
- QMT源内存DataFrame dtype；
- `String` 与 `LowCardinality(String)` 的真实基数和压缩表现；
- 多交易日、节假日周和自然月边界样本。

DAILY 真实画像已经覆盖 `1m/5m/15m/30m/1h/1d`，这6个周期可以先进入候选 DDL 与 benchmark 设计阶段，不被 WEEKLY/MONTHLY 画像阻塞。`1w/1M` 的字段和时间语义保持 pending，后续用各自真实画像冻结；所有8周期的最终生产 DDL 仍必须分别满足自己的冻结条件。

### 17.4 必须通过 benchmark 决定

- 普通 current View 与物理 Serving 的生产选择；
- ReplacingMergeTree 与预计算 latest-state 的候选取舍；
- Serving 两种主排序键；
- 截面 projection 排序和是否启用；
- 每周期 index granularity；
- String/LowCardinality、Decimal/整数、DateTime/DateTime64；
- codec；
- 分钟/小时 Serving 使用 `trade_date` 还是 `bar_time` 月分区表达式；
- 物理 Serving 和发布门禁组合的成本与正确性。

## 18. 验收标准

### 18.1 结构和正确性

- 恰有8个周期 Raw 职责，不存在按标的创建的表或分区；
- Raw 保存全部合法 revision，Parquet 与 Raw 逐行可对应；
- Serving 只含消费者字段和最小追溯字段；
- current 对完整一行选择最高已发布 revision；
- 相同 run 重放不改变结果；
- 更高 revision 只有完成 PUBLISHED 后才替换消费者结果；
- 未发布、FAILED、quarantined 和部分 promotion 均不可见；
- 日18路、周3路、月3路分别完成 manifest、来源文件、Raw 和标的池四方对账；
- Raw 旧 revision 在 Serving 更新后仍可查。
- DAILY 完整交易日 nonempty 标的逐周期验收分布为：`1m=241`（含09:30）、`5m=48`、`15m=16`、`30m=8`、`1h=4`、`1d=1`；empty、停牌和异常标的仍独立分类，不用固定行数覆盖。

### 18.2 查询场景

时间序列至少测试：

1. 单标的、单复权、单日 `1m`；
2. 单标的、单复权、一个月 `1m`；
3. 单标的、单复权、一年 `1m`；
4. 100只、单复权、单日 `1m`；
5. 单标的、多年 `1d`。

截面至少测试：

6. 某一分钟、单复权、全市场；
7. 某交易日、单复权、全市场日线。

latest/current至少测试：

8. 一个 revision；
9. 两个 revision；
10. 多 revision；
11. 新 revision 已 PUBLISHED；
12. 新 revision 未 PUBLISHED；
13. FAILED或 quarantined run；
14. 相同 run 重放。

### 18.3 对比对象

必须比较：

- Raw + current 普通 View；
- 至少一个物理 Serving 候选；
- 有/无 projection；
- 两种 Serving ORDER BY；
- 每周期必要的 granularity 候选；
- 关键字段类型和 codec 候选。

### 18.4 每个查询记录

- `elapsed`；
- `rows_read`、`bytes_read`、result rows；
- peak memory；
- selected parts；
- selected granules/marks；
- cold cache 与 warm cache；
- `EXPLAIN indexes = 1`；
- `query_log` 证据；
- projection 是否实际选用；
- 物理存储、primary index及metadata开销。

最终结构不得依据主观感受决定。性能阈值由服务器硬件、并发目标和查询 API 服务等级另行冻结。

## 19. 实施顺序与优先级

### 19.1 P0

1. 准备并比较 Serving 物理层；普通 current View 仅作为正确性和性能基线；
2. 对两种 Serving `ORDER BY` 执行第一优先级消费者查询 benchmark；
3. 设计并证明 PUBLISHED promotion 的幂等、批次原子可见和部分失败不可见。

### 19.2 P1

1. 首轮测试全市场截面 projection；
2. 按周期测试 index granularity；
3. 根据真实画像和服务器能力收窄字段类型；
4. 完成已发布、未发布、失败、隔离和重放的正确性故障注入。

### 19.3 P2

1. 比较 LowCardinality/Enum；
2. 比较 codec；
3. 冻结消费者 API 查询限制，并根据 `query_log` 持续复核实际模式。

### 19.4 低优先级或禁止项

低优先级：额外 skipping index，包括 bloom filter；以及 surrogate `symbol_id`。

禁止：按股票建表、按股票分区、每只股票独立索引、按复权拆表作为正常候选、为 current 性能删除 Raw revision、未 PUBLISHED 数据进入 Serving、用后台 merge 代替发布正确性。

## 20. 当前结论

```text
Raw开发基线：
6张DAILY周期MergeTree物理表已在qmt_history_dev实际创建并验证，当前为空表；未来1w/1M尚未创建。

Consumer：
8个周期独立的current/serving查询职责，普通消费者不直接查询Raw。

current普通View：
保留为正确性和性能基线，不再默认作为唯一首版热路径。

物理Serving：
作为生产消费者热路径重点候选，首轮必须Benchmark，并受显式PUBLISHED promotion门禁控制。

第一查询排序：
围绕(symbol, adjustment, bar_time)与(adjustment, symbol, bar_time)对比。

截面排序：
围绕(bar_time, adjustment, symbol)与(adjustment, bar_time, symbol)的projection对比。

最终Engine、ORDER BY、projection、granularity、字段宽度、symbol类型和codec：
服务器版本阻塞已解除；全部由已完成的DAILY画像、待补充的WEEKLY/MONTHLY及单位语义证据和目标服务器query benchmark冻结。

DAILY六周期状态：
DEVELOPMENT_BASELINE_CREATED_AND_VERIFIED = YES。仅表示开发库和8个物理对象已落地，不表示生产DDL已冻结。

首次真实DAILY导入准入：
BLOCKING_CONTRACT_CONFLICT = 0
BLOCKING_PENDING = 0
FIRST_REAL_DAILY_IMPORT = SUCCESS
MANUAL_END_TO_END_PIPELINE = PASS
```

本设计没有改变上游 QMT 原始格式，没有削弱 Raw 全版本保留、revision、run_id 或 PUBLISHED 批次合同。首批开发物理表已经落地，但尚未导入数据、创建current View或完成benchmark，不代表数据链路或生产DDL已经验收。
