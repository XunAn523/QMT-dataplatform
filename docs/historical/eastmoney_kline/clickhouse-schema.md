# ClickHouse 历史 K 线库说明

## 1. 建成状态

- 数据库：`m1_eastmoney`。
- 项目方于 2026-08-22 确认数据库、24 张物理表和 24 个 current 视图已经创建。
- 物理表使用 `ReplacingMergeTree(revision)`，存储策略为 `history_cold`。
- 仓库结构来源为 `historical/eastmoney_kline/domain/kline_schema.py`，对应 SQL 位于
  `historical/eastmoney_kline/migrations/clickhouse/20260821_m1_eastmoney_kline_draft.sql`。

本文同时记录已建的东方财富表结构和掘金 SDK 的目标批量增量表矩阵。服务器上的实时表结构、行数和存储位置应使用第 8 节
SQL 复核，不在文档中写死易过期的运行数据。

## 2. 表与视图

每个周期和复权组合使用一张独立物理表：

```text
m1_eastmoney.stock_kline_{period_token}_{adjustment}
```

每张物理表有一个同名 `_current` 视图：

```text
m1_eastmoney.stock_kline_{period_token}_{adjustment}_current
```

| 标准周期 | 表名周期 token | `interval_minutes` |
|---|---|---:|
| `1m` | `1m` | 1 |
| `5m` | `5m` | 5 |
| `15m` | `15m` | 15 |
| `30m` | `30m` | 30 |
| `60m` | `60m` | 60 |
| `1d` | `1d` | NULL |
| `1w` | `1w` | NULL |
| `1M` | `1mo` | NULL |

每个周期均有 `none`、`qfq`、`hfq` 三张表，分别表示不复权、前复权和
后复权，因此共 8 × 3 = 24 张物理表及 24 个视图。

## 3. 掘金 SDK 目标表与每日批量增量矩阵

本节是**待实施的目标合同**，不是已部署声明：当前 DDL 仅创建了 `m1_eastmoney`，尚未创建
`m1_gm`、允许 `source=gm` 的写入合同或 `gm` 查询 API。在迁移 ADR、`m1_gm` DDL、字段映射和
真实账号试运行全部通过前，掘金数据不得写入 `m1_eastmoney`。

目标库中每张物理表都有同名 `_current` 视图；例如
`m1_gm.stock_kline_1m_none_current`。物理表是唯一批量写入目标，视图只允许在全量对账成功后
由查询入口读取，禁止向视图写入。

所有批次共用以下边界：

- 批次键为 `(delivery_id, trade_date, target_table, revision, shard)`；单个批次不得跨物理表。
- `shard` 只按证券池稳定分片，用于容灾与重放；所有 worker 共用一个 SDK 授权身份和全局配额。
- `none` 表必须先通过 raw、schema、交易日历、业务键和覆盖率校验。`qfq`、`hfq` 仅在已校验的
  `none` 结果和对应复权因子版本可用时生成，不能再次向外部请求同一 K 线。
- `U` 是当日证券池快照中应覆盖的证券数。停牌、半日市、新上市、退市等情况必须登记为明确
  例外状态；不得以百分比覆盖率代替缺失解释。

| 周期 | 不复权物理表与批量输入 | 前复权物理表与批量输入 | 后复权物理表与批量输入 | 更新时点、预期覆盖与对账 |
|---|---|---|---|---|
| `1m` | `m1_gm.stock_kline_1m_none`：`history(60s)` 原始分钟线一对一标准化 | `m1_gm.stock_kline_1m_qfq`：由已验收 `1m_none` + 因子批量派生 | `m1_gm.stock_kline_1m_hfq`：由已验收 `1m_none` + 因子批量派生 | 每交易日；正常完整交易日每证券 240 根，按日历/停牌例外核验；分别按三张表聚合行数、业务键和 manifest 对账。 |
| `5m` | `m1_gm.stock_kline_5m_none`：由 `1m_none` 依交易时段聚合 | `m1_gm.stock_kline_5m_qfq`：由 `5m_none` + 同版因子派生 | `m1_gm.stock_kline_5m_hfq`：由 `5m_none` + 同版因子派生 | 每交易日；正常完整交易日每证券 48 根；父 `1m_none`、本表和 current 三方对账。 |
| `15m` | `m1_gm.stock_kline_15m_none`：由 `1m_none` 依交易时段聚合 | `m1_gm.stock_kline_15m_qfq`：由 `15m_none` + 同版因子派生 | `m1_gm.stock_kline_15m_hfq`：由 `15m_none` + 同版因子派生 | 每交易日；正常完整交易日每证券 16 根；校验聚合边界、父数据和 current。 |
| `30m` | `m1_gm.stock_kline_30m_none`：由 `1m_none` 依交易时段聚合 | `m1_gm.stock_kline_30m_qfq`：由 `30m_none` + 同版因子派生 | `m1_gm.stock_kline_30m_hfq`：由 `30m_none` + 同版因子派生 | 每交易日；正常完整交易日每证券 8 根；校验聚合边界、父数据和 current。 |
| `60m` | `m1_gm.stock_kline_60m_none`：由 `1m_none` 依交易时段聚合 | `m1_gm.stock_kline_60m_qfq`：由 `60m_none` + 同版因子派生 | `m1_gm.stock_kline_60m_hfq`：由 `60m_none` + 同版因子派生 | 每交易日；正常完整交易日每证券 4 根；校验聚合边界、父数据和 current。 |
| `1d` | `m1_gm.stock_kline_1d_none`：`history(1d)` 查询 `T-1..T`，只发布 `T`；`T-1.close` 生成 `pre_close` | `m1_gm.stock_kline_1d_qfq`：由 `1d_none` + 同版因子派生 | `m1_gm.stock_kline_1d_hfq`：由 `1d_none` + 同版因子派生 | 每交易日，属于 15:45–16:00 的 900 秒关键路径；每个应有证券 1 根或显式例外；三张表分别全市场对账。 |
| `1w` | `m1_gm.stock_kline_1w_none`：由已验收 `1d_none` 聚合 | `m1_gm.stock_kline_1w_qfq`：由 `1w_none` + 同版因子派生 | `m1_gm.stock_kline_1w_hfq`：由 `1w_none` + 同版因子派生 | 仅周线收盘日写入；其他交易日为 `NOT_DUE`，不是缺失；收盘日每证券 1 根或显式例外。 |
| `1M` | `m1_gm.stock_kline_1mo_none`：由已验收 `1d_none` 聚合 | `m1_gm.stock_kline_1mo_qfq`：由 `1mo_none` + 同版因子派生 | `m1_gm.stock_kline_1mo_hfq`：由 `1mo_none` + 同版因子派生 | 仅月线收盘日写入；其他交易日为 `NOT_DUE`，不是缺失；收盘日每证券 1 根或显式例外。 |

矩阵内列出的 24 张物理表是掘金生产批量链路的完整、封闭路由集合。任何新周期、资产类别、
来源或复权语义必须先新增 ADR、DDL、能力矩阵和对账规则，不能向上述表写入未声明的组合。

## 4. 已建 `m1_eastmoney` 表的存储结构

```sql
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold'
```

- 周期和复权由物理表确定，不重复放入排序键。
- 月分区便于按交易月份管理历史数据。
- 同一表内的业务键为 `exchange + symbol + bar_start`。
- `revision` 决定同一业务键的当前版本；普通业务读取使用 `_current` 视图。
- `_current` 视图执行 `SELECT * FROM {table} FINAL`，会在读取时合并版本。

东方财富和 QMT 共用相同物理表。若两个来源写入相同业务键，revision 较高的
一行成为 current 结果，结果中的 `source` 表明最终采用的来源。需要对比多个
来源时，应查询物理表并显式保留版本，而不是只查询 `_current` 视图。

## 5. 标准行字段

每张物理表固定包含 34 个字段。

| 类别 | 字段 | 说明 |
|---|---|---|
| 来源与路由 | `source`、`source_dataset_id`、`asset_class`、`exchange`、`symbol`、`provider_security_id`、`bar_period`、`interval_minutes`、`adjustment` | 标识来源、证券和目标表路由 |
| 时间 | `trade_date`、`bar_start`、`provider_bar_time` | 交易日、上海时区标准时间和来源原始时间 |
| 行情 | `open`、`high`、`low`、`close`、`volume`、`amount`、`amplitude_pct`、`change_pct`、`change_amount`、`turnover_pct`、`pre_close` | OHLC、量额和可空的派生行情字段 |
| 单位与质量 | `volume_unit`、`amount_unit`、`is_final`、`quality_status` | 显式单位、周期完成状态和质量状态 |
| 追溯与版本 | `source_endpoint`、`source_fields_version`、`source_row_hash`、`manifest_id`、`source_fetched_at`、`ingested_at`、`revision` | 来源接口、原始证据、抓取/入库时间和幂等版本 |

完整 ClickHouse 类型以 `historical/eastmoney_kline/domain/kline_schema.py` 中的 `COLUMNS`
为唯一代码合同。写入列不允许缺失或增加自由字段。

## 6. 已建表的写入约束

- 当前只接受 `eastmoney` 和 `qmt` 两种来源。
- 股票代码必须为六位代码加 `.SH`、`.SZ` 或 `.BJ` 后缀，且后缀与
  `exchange` 一致。
- OHLC 必须为正数并满足最高价、最低价关系；成交量和成交额允许为零。
- `bar_start` 使用 `Asia/Shanghai`，`source_fetched_at` 和 `ingested_at`
  使用 UTC 存储。
- `source_row_hash` 是 64 位小写十六进制 SHA-256。
- 同一 manifest 重放产生相同 revision；更晚抓取产生更高 revision。
- 一次批量写入只能路由到一张物理表。

写入前校验由 `historical/eastmoney_kline/domain/kline_write_contract.py` 执行，HTTP 写入由
`historical/eastmoney_kline/adapters/clickhouse_sink.py` 执行。

## 7. 推荐读取方式

普通业务查询使用 current 视图，例如：

```sql
SELECT *
FROM m1_eastmoney.stock_kline_1m_none_current
WHERE symbol = '688449.SH'
  AND trade_date = '2026-08-21'
ORDER BY bar_start;
```

只有审计、来源对比或版本排查时才直接读取物理表，并同时查看 `source`、
`manifest_id`、`revision`、`source_fetched_at` 和 `ingested_at`。

## 8. 服务器核验 SQL

确认数据库存在：

```sql
SELECT name
FROM system.databases
WHERE name = 'm1_eastmoney';
```

确认 24 张物理表和 24 个视图：

```sql
SELECT engine, count() AS object_count
FROM system.tables
WHERE database = 'm1_eastmoney'
GROUP BY engine
ORDER BY engine;
```

期望 `ReplacingMergeTree` 为 24，`View` 为 24。确认各物理表的存储策略：

```sql
SELECT name, engine, storage_policy
FROM system.tables
WHERE database = 'm1_eastmoney'
  AND engine = 'ReplacingMergeTree'
ORDER BY name;
```

确认已落盘 part 和行数：

```sql
SELECT
    table,
    count() AS active_parts,
    sum(rows) AS rows_on_disk
FROM system.parts
WHERE database = 'm1_eastmoney'
  AND active
GROUP BY table
ORDER BY table;
```

核对任一表的实际建表语句：

```sql
SHOW CREATE TABLE m1_eastmoney.stock_kline_1m_none;
SHOW CREATE TABLE m1_eastmoney.stock_kline_1m_none_current;
```

## 9. 尚待验收

建库建表完成不等同于数据链路验收。仍需分别记录：

1. 一批真实标准行写入成功。
2. 同一 manifest 重复写入后的物理行和 current 结果。
3. current 视图是否返回预期 revision 和来源。
4. 24 个周期/复权路由是否全部写入正确表。
5. ClickHouse 行数与 raw、manifest、归一化结果是否一致。
