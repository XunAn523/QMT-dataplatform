# QMT DAILY ClickHouse开发/Benchmark基线DDL（非生产冻结）

> Delivery v3 sealed coverage、universe snapshot、ledger、reconcile、轻量audit和ACK合同已在真实批次完成端到端闭环，Windows终态为`DELIVERY_CONFIRMED`；正常增量性能canary及首个无人值守交易日也已通过。当前阶段为限定canary连续交易日验收；本文仍是development/benchmark DDL记录，不授权重新导入已结案批次。

## 1. 状态、范围与命名

本文件是基于 `daily_full_20260828_v2_final` 全市场字段画像和《20260829_QMT_K线采集数据ClickHouse建表计划》的开发建表基线。用户已在ClickHouse `26.4.2.10`上人工创建并验证开发数据库 `qmt_history_dev` 及首批8个物理表；它们是development/benchmark baseline，不是最终生产结构。

当前已落地范围只覆盖取得5555只真实证据的 `1m/5m/15m/30m/1h/1d`，不生成 `1w/1M` DDL。对象状态为：

| 类别 | 数量 | 当前名称 | 性质 |
|---|---:|---|---|
| Raw物理表 | 6 | `qmt_history_dev.qmt_kline_{1m,5m,15m,30m,1h,1d}_raw` | 已人工CREATE并验证的开发基线 |
| 批次账本物理表 | 1 | `qmt_history_dev.qmt_ingest_runs` | 已人工CREATE并验证的开发基线 |
| 标的池快照物理表 | 1 | `qmt_history_dev.qmt_universe_snapshot` | 已人工CREATE并验证的开发基线 |
| current普通View | 6 | `qmt_history_dev.qmt_kline_{period}_current` | 后续阶段，首批SQL不包含 |

因此首批8个物理对象已经落地并完成`system.tables/create_table_query`核验，不含6个普通View，也没有6张物理Serving表。开发数据库名和8个开发表名已确定；生产数据库名和生产表名仍未冻结。

已执行的开发基线SQL记录在 [20260829_qmt_daily_candidate.sql](../../../historical/qmt_kline/migrations/clickhouse/20260829_qmt_daily_candidate.sql)。该文件按顺序包含 `CREATE DATABASE IF NOT EXISTS qmt_history_dev` 和8张物理表，不含View；8表统一使用 `SETTINGS disk = 'cold_hdd'`。用户已确认实际`ENGINE/partition_key/primary_key/sorting_key`与文件一致；ClickHouse展开显示`index_granularity=8192`仅是当前服务器默认值，不代表最终granularity冻结。

## 2. 真实证据基线

- universe 5555，SHA-256 `fe992c75110fcc17f6afdf2c8c26ce73637af4044b97692d7733378c4c98d974`；
- DAILY 18路，5,291,838行，10008个CSV；每路5547 nonempty、8 empty、0 missing；
- 实测单个nonempty标的 Bar 数：`1m=241`（含09:30）、`5m=48`、`15m=16`、`30m=8`、`1h=4`、`1d=1`；
- 价格最大整数5位，hfq原文最高16位小数；折叠绝对误差不超过 `1e-12` 的浮点尾差后仍最高12位；
- volume全为非负整数，最大10,338,636；amount最大28,048,631,280，最高观察6位小数；
- openInterest全为非零整数，值域1–18；settelementPrice和suspendFlag全量为0；
- `qmt_index == stime`；time是epoch毫秒，转Asia/Shanghai与标签全量零误差；1d标签为交易日00:00，不是15:00；
- null、NaN、Inf、重复业务键、schema drift均为0。

empty/missing是批次和标的状态，不构造伪K线写入Raw。

## 3. Raw职责与六表共同结构

Raw只追加真实存在的标准化K线行，使用普通 `MergeTree` 永久保留全部合法revision。业务键是 `(symbol, adjustment, bar_time)`；`revision` 是版本字段，不属于业务键。六表字段完全一致，只有表名、周期职责和日线分区表达式不同。

```sql
-- 六表共同列定义；完整展开见候选SQL文件。
`symbol` String,
`provider_symbol` String,
`exchange` LowCardinality(String),
`period` LowCardinality(String),
`adjustment` LowCardinality(String),
`qmt_dividend_type` LowCardinality(String),
`trade_date` Date,
`bar_time` DateTime('Asia/Shanghai'),
`qmt_time_ms` UInt64,
`qmt_index` String,
`qmt_stime` String,
`open` Decimal(38, 16),
`high` Decimal(38, 16),
`low` Decimal(38, 16),
`close` Decimal(38, 16),
`pre_close` Decimal(38, 16),
`volume` UInt64,
`amount` Decimal(18, 6),
`open_interest` UInt32,
`settlement_price` Decimal(38, 16),
`suspend_flag` Int16,
`is_final` UInt8,
`quality_status` LowCardinality(String),
`schema_version` UInt16,
`source_row_hash` FixedString(64),
`run_id` String,
`universe_snapshot_id` String,
`manifest_sha256` FixedString(64),
`source_file` String,
`source_file_sha256` FixedString(64),
`collected_at` DateTime64(3, 'UTC'),
`ingested_at` DateTime64(3, 'UTC'),
`revision` UInt64
```

已落地的开发基线Engine和排序：

```sql
ENGINE = MergeTree
PRIMARY KEY (symbol, adjustment, bar_time)
ORDER BY (symbol, adjustment, bar_time, revision, run_id)
SETTINGS disk = 'cold_hdd'
```

以上排序已作为development/benchmark baseline实际落地，生产适用性仍为`BENCHMARK_PENDING`。稀疏主键不提供唯一约束；幂等、重复键检查和revision生成仍由loader/发布协议负责。

## 4. 六张Raw已落地开发DDL差异

完整 SQL 已逐表展开且共同列定义完全一致：

| 表 | Engine | PARTITION BY | Bar验收基线 |
|---|---|---|---:|
| `qmt_history_dev.qmt_kline_1m_raw` | MergeTree | `toYYYYMM(trade_date)` | 241 |
| `qmt_history_dev.qmt_kline_5m_raw` | MergeTree | `toYYYYMM(trade_date)` | 48 |
| `qmt_history_dev.qmt_kline_15m_raw` | MergeTree | `toYYYYMM(trade_date)` | 16 |
| `qmt_history_dev.qmt_kline_30m_raw` | MergeTree | `toYYYYMM(trade_date)` | 8 |
| `qmt_history_dev.qmt_kline_1h_raw` | MergeTree | `toYYYYMM(trade_date)` | 4 |
| `qmt_history_dev.qmt_kline_1d_raw` | MergeTree | `toYear(trade_date)` | 1 |

禁止symbol、adjustment、run_id、source_file分区。没有每日小分区。1d loader必须从已验证的当日00:00 Asia/Shanghai标签生成 `trade_date`，不得改写为15:00。

## 5. 字段类型依据与冻结程度

| 字段 | Raw候选 | 依据与容量 | 当前判断 |
|---|---|---|---|
| symbol/provider_symbol | String | 业务代码及QMT原代码；避免未经benchmark冻结LowCardinality | 安全候选，benchmark pending |
| exchange/period/adjustment/qmt_dividend_type | LowCardinality(String) | 当前均低基数；保留字符串扩展性，不在Raw用Enum | 强候选，仍测压缩/写入 |
| trade_date | Date | A股业务日期范围充足，直接用于分区 | 基本确定 |
| bar_time | DateTime('Asia/Shanghai') | DAILY标签仅秒级；1970–2106覆盖当前股票历史和可见规划期；Raw另存epoch毫秒 | 强候选，仍与DateTime64(3) benchmark |
| qmt_time_ms | UInt64 | 当前13位非负epoch毫秒 | 强候选 |
| qmt_index/qmt_stime | String | 分钟/小时14位、日线8位；Raw逐字追溯 | 基本确定 |
| OHLC/pre_close | Decimal(38,16) | Decimal128，22个整数位+16小数位；无损覆盖当前最大5整数位/16原文小数位 | 当前数据安全；`PRECISION_POLICY_PENDING` |
| settlement_price | Decimal(38,16) | DAILY虽全0，仍是QMT原字段合同；与价格兼容 | Raw保留，周/月待画像 |
| volume | UInt64 | 全DAILY非负整数，最大10,338,636；不缩UInt32 | 强候选；单位未确认 |
| amount | Decimal(18,6) | Decimal64，12整数位+6小数位；最大999,999,999,999.999999，覆盖当前28,048,631,280约35.7倍 | 强候选，单位/币种待确认 |
| open_interest | UInt32 | 当前非负整数1–18，但语义和未来范围未知；UInt32避免按18极限压缩 | 安全候选，语义待确认 |
| suspend_flag | Int16 | 当前仅0，完整值域未知；不用Enum或UInt8假装已知 | 安全候选，真实停牌待画像 |
| is_final | UInt8 | loader产生的0/1质量元数据 | 基本确定 |
| quality_status | LowCardinality(String) | 质量状态未来可扩展，不用Enum | 安全候选 |
| schema_version | UInt16 | manifest/标准化合同版本 | 基本确定 |
| SHA-256字段 | FixedString(64) | loader必须先验证为64位小写hex | 强候选 |
| run/snapshot/source/revision/timestamps | 见共同结构 | 批次、来源和版本追溯 | 合同必需；宽度/时间类型基本确定 |

### 5.1 精度政策

`Decimal(38,16)` 属于Decimal128：precision 38大于Decimal64上限18。选择它是因为当前hfq CSV确有16位小数文本，`Decimal64` 无法同时容纳最多5个整数位和16个小数位。Raw默认按十进制文本无损写入，不得静默量化。

这并未决定未来是否把序列化浮点尾差永久视为业务精度。生产冻结前必须决定：逐字保存标准化源Decimal，还是通过有版本号、可审计且经批准的精度规则生成Serving值。状态为 `PRECISION_POLICY_PENDING`；Raw正确性优先。

### 5.2 未伪造单位

候选Raw不包含 `volume_unit` 或 `amount_unit` 常量列。当前数据只能确认量额数值，不能确认“股/手”或币种。单位应在未来已批准的schema/数据集元数据合同中表达；在此之前不得写死 `lot`、`share` 或 `CNY`。

## 6. 字段来源与loader映射

| 目标字段 | 明确来源/规则 |
|---|---|
| symbol/provider_symbol | CSV `qmt_symbol`；本轮两者同值，provider_symbol保留源标识 |
| exchange | `qmt_symbol`合法后缀SH/SZ/BJ；loader必须验证，不接受任意派生值 |
| period/adjustment | delivery manifest路线；同时验证目标周期表和文件名一致 |
| qmt_dividend_type | 冻结映射 `none→none`、`qfq→front`、`hfq→back` |
| trade_date/bar_time | `time`按epoch毫秒转Asia/Shanghai；必须与qmt_index/stime交叉核验 |
| qmt_time_ms/qmt_index/qmt_stime | CSV `time/qmt_index/stime` 原值 |
| open/high/low/close/pre_close | CSV同名及 `preClose→pre_close` |
| volume/amount/open_interest | CSV `volume/amount/openInterest` |
| settlement_price | 只在标准化入库层执行 `settelementPrice→settlement_price`，不修改源证据 |
| suspend_flag | CSV `suspendFlag` |
| is_final/quality_status/schema_version | loader依据manifest和已冻结验证合同产生，不允许数据库DEFAULT掩盖缺失 |
| source_row_hash | loader按版本化canonical-row算法计算/验证 |
| run_id/manifest_sha256 | delivery manifest及其外置SHA文件 |
| universe_snapshot_id | delivery v2按`qmt-universe-v1:<YYYYMMDD>:<universe_sha256>`携带并复算 |
| source_file/source_file_sha256 | 实际Parquet条目名及manifest条目SHA-256 |
| collected_at | delivery v2的UTC毫秒`collection_completed_at`，语义为全部预期采集route完成并封口的时间 |
| ingested_at | loader UTC写入时刻 |
| revision | loader按已批准、确定且可重放的版本算法产生；不是业务键 |

不得用空串、0或当前时间DEFAULT替代缺失审计元数据。缺字段时整批验证失败。

## 7. 已落地的共用批次账本开发基线

`qmt_history_dev.qmt_ingest_runs` 是DAILY及未来WEEKLY/MONTHLY共用的append-only `MergeTree`，不是每周期一张。每次状态迁移追加一行；`state_version` 对同一run严格递增，`recorded_at`仅作为确定性次级顺序。

核心字段覆盖：批次身份、task/frequency、target_date、manifest和universe；expected/actual路线数组与数量；文件/行/字节；schema、nonempty/empty/missing/duplicate；逐路线 `route_metrics` 版本化JSON；validation、错误和状态。DAILY期望18路，未来WEEKLY/MONTHLY各3路，schema没有写死DAILY。

```sql
ENGINE = MergeTree
PARTITION BY toYYYYMM(target_date)
PRIMARY KEY (run_id)
ORDER BY (run_id, state_version, recorded_at)
SETTINGS disk = 'cold_hdd'
```

查询当前状态必须使用：

```sql
SELECT run_id,
       argMax(state, tuple(state_version, recorded_at)) AS latest_state
FROM qmt_history_dev.qmt_ingest_runs
GROUP BY run_id;
```

只有 `latest_state='PUBLISHED'` 的run可见。不能使用 `countIf(state='PUBLISHED')>0` 或“历史曾出现PUBLISHED”，因为后续更高状态版本必须拥有最终解释权。状态值继续遵守 `RECEIVED/VALIDATED/LOADING/LOADED/PUBLISHED/FAILED`；新增内部promotion状态需要另行版本化，不能破坏冻结合同。

## 8. 已落地的共用标的池快照开发基线

`qmt_history_dev.qmt_universe_snapshot` 一行表示一个封口snapshot中的一个symbol，是coverage validation正式分母，不从行情返回反推。

```sql
ENGINE = MergeTree
PARTITION BY toYear(effective_date)
PRIMARY KEY (universe_snapshot_id, symbol)
ORDER BY (universe_snapshot_id, symbol, effective_date)
SETTINGS disk = 'cold_hdd'
```

该排序优先保证按snapshot快速取全量成员和校验重复symbol。按symbol追踪历史snapshot是次级查询；当前数据规模可接受扫描，是否增加专用projection必须等服务器版本和benchmark，本轮不生成。

## 9. 六个current普通View正确性基线

这6个View延后到第二批，当前人工执行SQL不包含任何`CREATE VIEW`。后续对象名已确定为：`qmt_kline_1m_current`、`qmt_kline_5m_current`、`qmt_kline_15m_current`、`qmt_kline_30m_current`、`qmt_kline_1h_current`、`qmt_kline_1d_current`。其正确性逻辑保持：

1. 在账本中按run_id使用 `argMax(state, tuple(state_version, recorded_at))` 取得最新状态；`state_version` 对同一run必须唯一且严格递增，相同版本冲突必须拒绝；
2. 只inner join最新状态为PUBLISHED的run；
3. 只保留 `is_final=1` 的已结束周期行；
4. 按 `(symbol, adjustment, bar_time)` 分组；
5. 使用 `argMax(tuple(r.*), tuple(revision, ingested_at, run_id))` 选择一个完整Raw行；revision相同时依次由ingested_at和run_id确定，同一业务键下三者仍完全相同但物理行不同必须由loader判为冲突并拒绝整批；
6. 禁止分别对OHLC等列执行argMax，避免拼出不存在的混合版本。

ClickHouse官方文档确认 `argMax` 的比较值可以是Tuple，也明确说明最大比较值相同时返回结果不确定。因此候选以 `(revision, ingested_at, run_id)` 建立正常数据下的全序，并把完全相同比较键却内容冲突定义为loader必须拒绝的质量错误；不能依靠任意字典序“解决”坏数据。`tuple(r.*)` + `untuple` 的建View输出列名仍须在隔离测试库执行CREATE smoke test后确认，状态为 `BENCHMARK_PENDING`，不是版本能力缺失。语义合同不变：最新PUBLISHED run集合在去重之前过滤，且整行选择。普通View只作正确性和性能基线，不是最终生产热路径；ReplacingMergeTree/AggregatingMergeTree物理Serving留给后续benchmark。

## 10. 与现有loader/代码的冲突和缺口

冻结的loader/发布逻辑接口优先。物理DAILY adapter已实现且其HTTP transport经过真实隔离写入验证；下列仍是需要保留的边界：

1. `historical/qmt_kline/importer/linux_delivery.py` 的`ClickHouseLoader`仍是早期DDL无关流程边界；真实DAILY写入实现为`clickhouse_daily_adapter.py`。首次runbook必须明确选用后者，不得将早期抽象类误当成物理实现。
2. 现有通用 `historical/qmt_kline/validation/normalize.py` 面向旧source-neutral schema，会写死 `volume_unit='lot'`、`amount_unit='CNY'`。这与最新画像的单位未确认结论冲突，本候选明确不复用这些常量。
3. 该旧normalizer没有保留本轮要求的 `qmt_time_ms/qmt_stime/open_interest/settlement_price/suspend_flag/run_id/universe_snapshot_id/manifest_sha256/source_file_sha256` 等Raw字段，不能直接作为本DDL loader。
4. `qmt_daily_parquet_delivery_v3`已补齐封口universe、确定性snapshot ID、canonical universe hash、UTC毫秒`collection_completed_at`和逐route覆盖证据；v1/v2仅保留历识别能力且无ClickHouse导入资格。
5. 33列映射、canonical `source_row_hash`、single-writer revision和`state_version`已形成独立纯合同及固定向量；物理adapter已调用这些合同，不能复制另一套算法。
6. `qmt_universe_snapshot`的`exchange/source_sector/is_active`已由sealed universe evidence冻结：`.SH/.SZ -> 沪深A股`、`.BJ -> 京市A股`，`is_active=1`仅表示该symbol存在于本次封口snapshot；模式、sector名称、计数或symbol后缀不一致必须拒绝。
7. Delivery v3保留源manifest的逐route empty/missing证据并与Parquet实际symbol集对账；Adapter在`RECEIVED`使用`NOT_RUN + 0/0/0`哨兵值，验证后各状态写入真实聚合计数及canonical route metrics，missing非零直接拒绝。

跨run lineage现已冻结：相同hash复用revision编号；仅同run已有相同审计行才SKIP；不同run必须INSERT带新`run_id`的Raw审计行。物理adapter及真实Transport兼容性已完成，universe字段证据合同和ledger覆盖率/逐状态validation证据合同均已闭合并经离线测试覆盖。

Raw的业务版本唯一性是每个业务键内`revision ↔ source_row_hash`一一对应；物理审计唯一性是同一`(run_id, business_key, revision, source_row_hash)`最多一行。当前`ORDER BY (symbol, adjustment, bar_time, revision, run_id)`无需修改：末尾`run_id`不属于业务版本，而用于区分不同run对同一内容版本的审计归属。

缺口按下一阶段门禁重新排序：

| 时点 | 必须解决的问题 | 原因 |
|---|---|---|
| 建空测试表前 | 开发database、8个物理表名和`cold_hdd`落盘边界已确定；执行前只需确认同名对象不存在或经只读`SHOW CREATE/system.tables`核验归属 | 防止碰触现有4个业务库和约7.86 TiB数据；同名对象未确认前禁止DROP或覆盖 |
| 首次真实导入 | sealed universe到snapshot的派生规则、Delivery/ledger覆盖证据和逐状态validation sentinel已冻结并通过离线及真实链路验证 | 真实批次已按独立runbook完成四方对账并归档；禁止重新导入 |
| 真实链路测试阶段 | 重放幂等、失败/隔离/PUBLISHED promotion、四方对账、性能与query_log观测 | 需要真实run和隔离测试对象才能验证 |

## 11. 目标服务器兼容性复核

目标服务器为 ClickHouse `26.4.2.10` official build，容器hostname `clickhouse`，timezone `Asia/Shanghai`。用户已人工执行CREATE并回传统一验证结果；本轮代理未连接服务器。以下结论来自用户提供的服务器实测（`SERVER_CONFIRMED`）与ClickHouse官方文档（`OFFICIAL_DOC_CONFIRMED`）。

### 11.1 Capability Matrix

| 能力 | 能力状态 | 生产适用性 | 证据 |
|---|---|---|---|
| Projection | `SUPPORTED` | `NEEDS_BENCHMARK` | `SERVER_CONFIRMED`：相关optimizer设置存在且启用 |
| `_part_offset` Projection | `SUPPORTED` | `NEEDS_BENCHMARK` | `SERVER_CONFIRMED`：`allow_part_offset_column_in_projections=1`；`OFFICIAL_DOC_CONFIRMED`：25.5起支持 |
| ReplacingMergeTree | `SUPPORTED` | `NEEDS_BENCHMARK` | `SERVER_CONFIRMED`：`system.table_engines` |
| FINAL | `SUPPORTED` | `NEEDS_BENCHMARK` | `SERVER_CONFIRMED`：vertical/parallel/skip-index相关设置存在；实际成本未测 |
| AggregatingMergeTree | `SUPPORTED` | `NEEDS_BENCHMARK` | `SERVER_CONFIRMED`：`system.table_engines` |
| argMaxState | `SUPPORTED` | `NEEDS_BENCHMARK` | `SERVER_CONFIRMED`：实际SELECT返回AggregateFunction状态类型 |
| argMaxMerge | `SUPPORTED` | `NEEDS_BENCHMARK` | `SERVER_CONFIRMED`：实际SELECT返回123 |

能力存在不等于应进入Raw或生产Serving主路径。Projection、ReplacingMergeTree、FINAL和AggregatingMergeTree均只进入隔离benchmark矩阵。

### 11.2 Candidate DDL Compatibility

| 项目 | 结论 | 复核结果 |
|---|---|---|
| `Decimal(38,16)` | `COMPATIBLE / BENCHMARK_PENDING` | 合法Decimal128，22个整数位，覆盖当前5整数位+16小数位；官方说明Decimal128运算因无原生128位CPU支持而明显慢于Decimal32/64 |
| `Decimal(18,6)` | `COMPATIBLE / BENCHMARK_PENDING` | 合法Decimal64，12个整数位，严格上界小于`10^12`，覆盖当前最大28,048,631,280；单位语义仍pending |
| `DateTime('Asia/Shanghai')` | `COMPATIBLE` | 官方支持列级IANA timezone；内部存Unix秒、timezone在列元数据中。DAILY秒级标签适用，Raw继续保留`qmt_time_ms UInt64` |
| LowCardinality(String) | `COMPATIBLE / BENCHMARK_PENDING` | 用于exchange/period/adjustment等低基数字段合理；压缩、读取与写入收益仍实测，不扩张到symbol/run_id |
| Raw `PRIMARY KEY` / `ORDER BY` | `COMPATIBLE / BENCHMARK_PENDING` | 主键`(symbol, adjustment, bar_time)`是排序键前缀，符合MergeTree要求；性能而非语法待测 |
| 月/年分区 | `COMPATIBLE` | 表达式合法；分区主要是数据管理边界，不把它当消费者索引 |
| 普通View | `COMPATIBLE / BENCHMARK_PENDING` | `(revision, ingested_at, run_id)`负责正常版本排序；完全相同比较键但内容冲突由loader拒绝；`tuple(r.*)`展开后的View列名仍需隔离CREATE smoke test |
| latest ledger state | `COMPATIBLE_WITH_CONTRACT` | 先按run取最新状态再筛PUBLISHED；同run的state_version必须严格递增且唯一 |
| 物理disk | `COMPATIBLE / CONFIRMED_FOR_DEV` | 服务器已确认MergeTree `disk` setting和`cold_hdd`；首批8表显式使用 `SETTINGS disk = 'cold_hdd'`，不使用`storage_policy` |
| Projection候选 | `BENCHMARK_PENDING` | `(bar_time, adjustment, symbol)`与`(adjustment, bar_time, symbol)`保留，暂不写入主SQL |
| 26.4 async INSERT默认 | `COMPATIBLE / EXPLICIT_SYNC_VERIFIED` | Adapter每次INSERT显式传`async_insert=0, wait_for_async_insert=1`；真实compat写入已确认HTTP返回后立即SELECT可见，不依赖profile默认 |
| 26.4自动列统计 | `BENCHMARK_PENDING` | 官方26.4 release note说明新列默认可创建minmax/uniq统计并在merge期物化；各候选必须记录相同有效设置，避免benchmark混入不同统计状态 |

官方依据：ClickHouse [Decimal](https://clickhouse.com/docs/reference/data-types/decimal)、[DateTime](https://clickhouse.com/docs/reference/data-types/datetime)、[MergeTree](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/mergetree)、[argMax](https://clickhouse.com/docs/reference/functions/aggregate-functions/argMax)、[Projections](https://clickhouse.com/docs/concepts/features/projections/projections) 与 [26.4 release note](https://github.com/ClickHouse/clickhouse-docs/blob/main/docs/cloud/reference/01_changelog/02_release_notes/26_4.md)。26.4移除项未涉及本候选使用的基础语法；仍以隔离CREATE和真实查询作为最终验收。

### 11.3 Readiness

```text
DEVELOPMENT_BASELINE_CREATED_AND_VERIFIED = YES
```

含义仅为独立开发database `qmt_history_dev`和8个物理表已经创建并可作为后续测试基线，不代表生产DDL已冻结。current View仍未创建；跨run lineage、物理Transport、universe与ledger证据合同已经在真实人工端到端批次闭环验证，不再阻塞首次真实导入。当前剩余主线为限定canary连续第2交易日及恢复/资源门禁验收。

## 12. Benchmark pending与明确排除项

仍未冻结：正式数据库名、正式表名、最终物理Serving Engine、Serving ORDER BY、projection、index_granularity、codec、storage policy、最终Decimal精度政策、LowCardinality收益和current View的CREATE/输出列实测结果。

首批SQL刻意没有：

- current View、物理Serving表、1w/1M表；
- projection或 `_part_offset`；
- symbol/adjustment bloom及其他skipping index；
- 固定index_granularity；
- Delta/DoubleDelta/T64/Gorilla/ZSTD codec；
- storage policy（开发落盘使用已确认的 `disk = 'cold_hdd'`）；
- ReplacingMergeTree作为Raw Engine。

全市场截面后续只比较 `(bar_time, adjustment, symbol)` 与 `(adjustment, bar_time, symbol)` 专用物理排序候选，不在本轮生成projection DDL。

## 13. 静态一致性结论

- SQL只包含1个开发数据库和8张物理表；全部对象位于`qmt_history_dev`，8表全部显式使用`disk = 'cold_hdd'`，不含current View；
- 六张Raw均为33列，字段名、顺序和类型完全一致；只允许1d使用年度分区，其余使用月分区；
- 每个Raw字段均有QMT原值、manifest、封口universe、loader计算或写入时钟来源；Raw 33列没有用DEFAULT掩盖；独立universe snapshot的`source_sector/is_active`缺口已显式标为首次导入阻塞；
- `settelementPrice→settlement_price` 只发生于标准化入库层；
- `revision` 不在业务键，Raw Engine不是ReplacingMergeTree；
- current View先过滤账本最新状态为PUBLISHED的run，再按业务键整行argMax；
- SQL不含missing/empty伪事实行、1d 15:00假设或1m 240根假设。

## 14. 下一阶段实施计划：非生产建表、导入与benchmark

所有操作须经用户另行明确授权后人工执行；本文件不提供自动部署脚本。测试对象不得修改现有表、policy、server settings或用户权限。

| 阶段 | 输入 | 操作 | 验证与成功标准 | 回滚/清理边界 |
|---:|---|---|---|---|
| 1. 独立database（已完成） | 已确定开发库名`qmt_history_dev` | 用户已人工创建并验证 | 数据库实际存在且与既有业务库隔离 | 未确认对象归属前禁止DROP；清理需另行批准 |
| 2. 8个核心物理对象（已完成） | 当前基线SQL、目标版本 | 用户已人工创建6 Raw、ledger、universe snapshot | 8表实际存在；Engine/键/分区/`cold_hdd`均已验证 | 不自动清理；任何DROP需另行批准 |
| 3. 6个current View | 已成功的8表、修订后current SQL | 逐周期CREATE smoke test并检查输出列名/类型 | 恰有6个View；33列名称、顺序、类型与Raw一致 | 只删除6个测试View，不动物理表 |
| 4. 导入一份真实DAILY run | 已封口Parquet、manifest、universe、loader | 先universe和ledger，再6周期Raw，最后追加PUBLISHED状态 | 18路文件全部成功；无部分发布；失败批次消费者不可见 | 以独立run_id识别测试数据；若清理，限定测试database |
| 5. 四方核对 | Raw、manifest、universe、ledger | 对路线、文件、标的状态、行数、hash做只读对账 | manifest/Raw/universe/ledger全部相符；missing=0、重复业务键=0 | 不修补原证据；失败则标记测试run失败并重建隔离数据 |
| 6. current正确性 | 已发布run及故障注入样本 | 测一个/多revision、未发布、FAILED、冲突和重放 | 只见最新已发布完整行；不字段拼接；同输入重放结果一致 | 删除故障注入测试run或重建测试库 |
| 7. Serving候选 | 正确性基线 | 分别构建ReplacingMergeTree与AggregatingMergeTree/argMaxState候选 | 结果逐键等于current基线；FINAL成本单独记录 | 每个候选独立前缀，可单独删除 |
| 8. ORDER BY | 固定数据与查询集 | 对比`(symbol,adjustment,bar_time)`和`(adjustment,symbol,bar_time)` | 记录elapsed、rows/bytes、marks、peak memory；覆盖时序和截面 | 删除落败候选表 |
| 9. granularity | 各周期固定查询集 | 比较8192/4096/2048/1024矩阵，不跨周期武断统一 | 同时记录延迟、索引/metadata、存储和写入成本 | 删除候选表，不改全局设置 |
| 10. projection | 两种截面排序候选 | 比较无projection、完整projection、必要时`_part_offset` | `EXPLAIN`和query_log证明实际命中，并量化存储/写入成本 | 只删除测试projection或候选表 |
| 11. 类型与codec | 固定真实run | 比较Decimal精度、LowCardinality及codec候选 | 值无损/按批准精度合同；记录压缩、CPU、吞吐和延迟 | 删除候选表，不改Raw证据 |
| 12. 冻结生产DDL | 全部正确性和benchmark报告 | 形成架构决策并生成单独生产DDL候选 | 所有pending有证据结论；回滚、容量和SLA获批准 | 未批准前不执行生产DDL |

## 15. 安全确认

首批DDL由用户本人在此前步骤人工执行并完成真实验证。本轮代理未连接ClickHouse或SSH、未执行DDL/INSERT、未运行QMT、未修改原始采集证据、未创建Git提交；本轮只回填状态并同步离线测试。
