# M1 行情 K 线自动填补与 ClickHouse 冷盘存储设计——实现程度分析（含掘金 SDK 全市场增量方案）

## 1. 分析范围

- 原设计：
  `D:\projects\pro\xuanlingquantdinger\docs\M1_数据中台\04_设计方案\已采纳\20260810_M1东方财富分钟K线自动填补与ClickHouse冷盘存储设计.md`
- 当前仓库：`D:\projects\pro\data-platform`
- 核对日期：2026-08-24
- 相关提交：
  - `efd52c8 feat：东财数据格式clickhouse数据库与数据表建表`
  - `51eedd9 feat: add historical ClickHouse query API`
  - `f0a6cd7 docs：query-api.md文档更新`
- 自动化验证：`python -m pytest historical -q`，结果为 70 passed、1 warning。

本次补充的设计决策：保留当前东方财富实现作为受控的小范围探测和既有样本的来源；每日
全市场生产增量的目标数据源改为已获授权的**掘金量化 Python SDK（`gm.api`）**。本次仅
更新方案与验收标准，尚未安装 SDK、接入账号或新增 `gm` 适配器，因此不得把下文的目标
架构视为已实现能力。

本文先按“已完成、部分完成、未完成”分类；每一类内部再按原设计章节顺序排列。

## 2. 总体结论

当前已经完成可运行的第一阶段链路：

```text
受控东财探测 -> raw JSON + manifest -> 34 字段标准化
-> ClickHouse 固定表写入 -> current 视图 -> HTTP NDJSON 查询
```

目前可以完成股票 K 线的小范围采集、标准化、入库和查询，但还不是原设计中的生产级
“自动填补平台”。PostgreSQL 控制面、自动任务、永久冷盘证据链、覆盖率、指数/ETF、
调度、监控和故障恢复仍未完成。

采集性能方面，当前东方财富适配器仍是单出口、默认最高 0.5 QPS 的受控探测，不能作为
每日全市场生产回填路径。新的目标路径通过掘金 SDK 的多证券 `history()` 批量查询获取
原始未复权数据；日线以全市场一次逻辑查询为优先，受接口输入限制时才按代码块分片。它
不依赖多 IP、多个授权身份或逐证券爬取。日终数据的最终可用时间、账号并发配额和全市场
代码串限制尚需用该账号实测后，才可承诺 15:45 启动、900 秒内正确完成。

## 3. 已完成

### 3.1 原设计第 2～3 节：代码隔离和默认关闭

- 东方财富历史模块位于独立的 `historical/` 目录。
- 没有导入 `realtime/`、review platform、Redis、交易服务或 QMT Poller。
- `DATA_PLATFORM_HISTORICAL_EASTMONEY_ENABLED` 默认关闭。
- 未配置启用开关时，不会主动访问东方财富或写入数据库。
- 历史模块测试可以独立运行。

对应实现：

- `historical/eastmoney_kline/config.py`
- `historical/eastmoney_kline/tests/test_config.py`

结论：代码层面的默认关闭和实时域隔离已经完成；进程、systemd 和资源层隔离见“部分
完成”和“未完成”章节。

### 3.2 原设计第 5 节：东方财富 HTTP 安全访问基础

- 请求域名固定为 `push2his.eastmoney.com`。
- 拒绝跳转到非白名单域名。
- 网络访问必须提供授权证据，或显式确认单日探测风险。
- 默认最高 0.5 QPS。
- 最多重试 2 次，不进行无界重试。
- 对 401、403、429、验证码、空响应、超大响应和异常 JSON 分类处理。
- 请求日期范围有上限。
- 支持以下 8 个周期参数：
  `1m/5m/15m/30m/60m/1d/1w/1M`。
- 支持 `none/qfq/hfq` 三种复权参数。

对应实现：

- `historical/eastmoney_kline/cli.py`
- `historical/eastmoney_kline/adapters/eastmoney_http.py`
- `historical/eastmoney_kline/tests/test_eastmoney_http.py`

结论：受控、小范围的东方财富能力探测已完成。

### 3.3 原设计第 6 节：标准 K 线基础合同

- 定义了固定的 34 个 ClickHouse 字段。
- 定义了 8 个周期和 3 种复权。
- `bar_start` 使用上海时区，抓取和入库时间使用 UTC。
- 校验 OHLC 为正数并满足高低价关系。
- 保存 `source_row_hash`、`manifest_id`、`source_fetched_at` 和 `revision`。
- 校验 raw SHA-256 与 manifest 一致。
- 严格解析东方财富 f51-f61 共 11 列。
- 校验目标交易日行数与 manifest 记录一致。
- 固定目标表路由，拒绝自由表名。

对应实现：

- `historical/eastmoney_kline/domain/kline_schema.py`
- `historical/eastmoney_kline/domain/kline_write_contract.py`
- `historical/eastmoney_kline/normalize.py`

结论：股票 K 线的基础字段合同和标准化已经完成。

### 3.4 原设计第 7.2 节：股票 ClickHouse 基础库表

当前已经实现：

- 数据库：`m1_eastmoney`。
- 24 张股票物理表：8 个周期 × 3 种复权。
- 24 个同名 `_current` 视图。
- 每表 34 个字段。
- `ReplacingMergeTree(revision)`。
- `toYYYYMM(trade_date)` 月分区。
- `(exchange, symbol, bar_start)` 排序键。
- current 视图通过 `FINAL` 返回当前版本。
- 固定路由的 ClickHouse HTTP 批量写入。
- 按标的和交易日核对 current 视图行数。

对应实现：

- `historical/eastmoney_kline/domain/kline_schema.py`
- `historical/eastmoney_kline/migrations/clickhouse/20260821_m1_eastmoney_kline_draft.sql`
- `historical/eastmoney_kline/adapters/clickhouse_sink.py`
- `docs/historical/eastmoney_kline/clickhouse-schema.md`

服务器和本机 Docker 均进行过建库、建表及样本写入验证。已验证
`688449.SH`、`2026-08-21`：

| 周期 | 复权 | current 行数 |
|---|---|---:|
| 1m | hfq | 240 |
| 1m | none | 240 |
| 1m | qfq | 240 |
| 5m | none | 48 |
| 合计 |  | 768 |

结论：当前定义的股票 24 表基础结构和样本写入已经完成。

### 3.5 原设计第 10 节：基础自动化测试

- HTTP 访问门禁、限流、错误分类有测试。
- raw 归档、hash 和 manifest 有测试。
- 东方财富和 QMT 标准化有测试。
- 34 字段、表路由、revision 和 ClickHouse sink 有测试。
- 查询 API 参数和响应有测试。
- 当前 `historical` 测试结果为 70 passed。

结论：代码单元测试和基础集成测试已经完成；生产故障演练仍未完成。

### 3.6 原设计之外的新增交付：HTTP 查询 API

- 接口：`GET /api/v1/historical/klines`。
- 支持来源、股票、时间范围、周期和复权参数。
- 当前来源只允许 `eastmoney`。
- 查询固定的 `_current` 视图。
- 返回完整 34 字段。
- 使用 NDJSON 流式响应，不设置总行数上限。
- 提供 Windows、Linux、Python 和浏览器调用文档。

对应实现：

- `historical/eastmoney_kline/api/app.py`
- `historical/eastmoney_kline/api/clickhouse_reader.py`
- `historical/eastmoney_kline/tests/test_kline_api.py`
- `docs/historical/eastmoney_kline/query-api.md`

结论：查询 API 已完成，但它是原自动补数设计之外增加的读取能力。

## 4. 部分完成

### 4.1 原设计第 3 节：运行和资源隔离

已完成代码依赖隔离，但还没有：

- 独立 systemd service/timer。
- 独立服务身份。
- Nice、IO、CPU 和内存限制。
- 独立健康检查和故障演练。

结论：代码隔离完成，进程和资源隔离部分完成。

### 4.2 原设计第 4 节：实现资产目录

原设计要求唯一源码根为：

```text
quant/data_platform/eastmoney_kline/
```

当前代码位于独立仓库的：

```text
historical/eastmoney_kline/domain/
historical/eastmoney_kline/
historical/eastmoney_kline/adapters/
historical/eastmoney_kline/api/
```

当前结构本身清晰，但与原设计的唯一源码根不一致。如果独立 `data-platform` 仓库是
后续正式架构调整，需要同步更新原设计和验收条件。

结论：功能目录已经形成，但与原计划目录存在设计偏离。

### 4.3 原设计第 5 节：证券范围和能力登记

已完成 8 × 3 参数组合探测，并实际进行过股票组合验证，但目前：

- `symbol` 和 `secid` 仍由命令行调用者提供。
- 没有持久化的受控证券目录。
- 没有 capability 状态表。
- 没有记录最早/最晚可用时间、正式字段版本和 unavailable 原因。
- manifest 只能证明一次请求，不能替代长期能力登记。

结论：单只股票能力探测已完成，正式证券目录和能力管理部分完成。

### 4.4 原设计第 6.1 节：raw 和 manifest 证据归档

已实现：

- 保存原始 JSON。
- 保存请求参数、指纹、响应 SHA-256、字节数、抓取时间和行数。
- 临时文件完成 flush、fsync 后原子发布。
- manifest 记录同一标的、交易日下多个周期和复权组合。

尚缺少：

- 按唯一 `manifest_id` 保存不可变文件。
- raw zstd 压缩。
- worker、配置和交易日历版本。
- 独立 work、raw、manifest、normalized、quarantine 状态。
- 已发布 manifest 的持久化账本。

本次手工导入后，服务器临时 raw、manifest 和一次性入库脚本已清理。因此已入库的
768 行可查询，但服务器侧不再具备原设计要求的长期 raw/manifest 追溯链。

结论：基础归档代码已完成，生产证据链部分完成。

### 4.5 原设计第 6.2～6.3 节：完整校验和覆盖率

已有字段、hash、OHLC、日期、时区和目标日行数校验，但还缺少：

- 交易日历和交易时段模板。
- 1m 的 240 根及其他周期的正式时间集合验证。
- 停牌、半日市、上市首日等例外模型。
- 重复业务键检测。
- 成交量和成交额非负校验。
- 分钟粒度、跨期和非交易时段校验。
- 日、周、月线所属交易周期校验。
- `covered/partial/unavailable` 状态。
- manifest、标准化文件和 ClickHouse current 行数三方自动对账。

结论：基础行校验完成，完整数据质量和覆盖率模型部分完成。

### 4.6 原设计第 7.1～7.2 节：冷盘和 ClickHouse 专用存储

当前 DDL 使用 `history_cold`，但原设计要求：

- raw 根目录：`/cold/m1_eastmoney_kline`。
- ClickHouse disk：`m1_eastmoney_kline_cold`。
- storage policy：`m1_eastmoney_kline_cold_only`。
- ClickHouse 路径：`/cold/clickhouse/m1_eastmoney_kline`。

仓库没有对应 ClickHouse XML，也没有自动核验所有 active parts 均位于专用 disk。本次
手工流程曾使用 `/cold/data-platform/historical/eastmoney_kline/raw/v1`，随后已删除。

结论：冷存储策略基础已使用，专盘、专策略和正式目录合同部分完成。

### 4.7 原设计第 8.1 节：采集到入库状态链

当前已有 HTTP 采集、raw 归档、标准化和 ClickHouse sink，各组件可以被手工串联；但
没有 application worker 自动执行：

```text
planned -> leased -> fetched -> raw_published -> normalized
-> clickhouse_inserted -> verified -> covered
```

结论：链路组件部分完成，生产状态机未完成。

### 4.8 原设计第 10 节：验收条件

目前已完成默认关闭、基础代码隔离、股票表路由、单元测试和一批真实样本验证。以下
验收尚未通过：

- 专用冷盘 parts 核验。
- 每行永久 raw/manifest 追溯。
- 全周期覆盖率。
- 403、429、ClickHouse 故障、冷盘只读和空间不足演练。
- 自动恢复和任务状态一致性。

结论：开发级验收部分完成，生产验收未完成。

## 5. 未完成

### 5.1 原设计第 5.1 节：指数和 ETF

当前合同强制 `asset_class == stock`，表名也只有 `stock_kline_*`。尚未实现：

- 指数和 ETF 受控目录。
- 指数和 ETF secid 规则。
- 指数和 ETF 采集与标准化。
- 对应物理表和 current 视图。
- 对应能力及覆盖率测试。

### 5.2 原设计第 6～7.1 节：normalized Parquet 和 quarantine

尚未实现：

- 标准化 Parquet 文件。
- quarantine 文件和拒绝原因。
- raw、normalized、manifest 三者的长期一致性校验。
- 冷盘文件保留、清理和恢复策略。

### 5.3 原设计第 7.3 节：PostgreSQL 控制面

仓库没有 PostgreSQL 迁移和以下控制表：

- `m1_em_security_catalog`
- `m1_em_source_dataset`
- `m1_em_interval_capability`
- `m1_em_fill_job`
- `m1_em_coverage`
- `m1_em_ingest_manifest`

### 5.4 原设计第 8 节：自动补数任务系统和调度

尚未实现：

- planner 和任务生成。
- worker 状态机。
- 任务租约、退避、最大尝试次数和断点恢复。
- reconcile 覆盖率复核。
- 人工 dry-run 任务审批。
- 交易日 16:30 后当日补数。
- 18:00 至次日 06:00 的历史缺口修复。
- 掘金 SDK 全市场批量采集、统一配额闸门和受控 worker 分片（见第 9 节）。
- systemd service/timer。

### 5.5 原设计第 9 节：指标、告警和恢复

尚未实现：

- `m1_em_jobs`、`m1_em_coverage_ratio` 等指标。
- HTTP、raw、ClickHouse、quarantine 和冷盘指标。
- 结构化审计日志。
- 冷盘容量告警。
- 隔离探针。
- 从最后确认状态继续的自动恢复。

### 5.6 原设计第 10 节：生产故障验收

尚未执行或固化：

- 实时服务故障前后 MainPID、重启次数和延迟对比。
- 东方财富 403、429、超时和字段变化演练。
- ClickHouse 拒绝、冷盘只读及空间不足演练。
- 所有 available 数据集的完整覆盖率验收。
- 全部 active parts 专盘核验。

### 5.7 原设计之外的 API 生产安全

查询 API 当前没有：

- API Key 或用户鉴权。
- IP 白名单实现。
- TLS 和反向代理。
- 请求审计。
- 生产部署单元。

当前接口适合本机或受控内网测试，不应直接暴露到公网。

### 5.8 掘金 SDK 数据源适配与生产验证

尚未实现：

- 在运行环境中安装并初始化 `gm.api`，以密钥管理系统注入授权信息。
- `get_symbols()` 的全市场证券池快照、交易日历和停牌/ST 状态采集。
- `history()` 的多证券日线、60 秒线、复权因子及字段映射适配器。
- `source=gm` 的独立数据集、raw/manifest 证据格式和字段版本记录。
- 全市场日线的实际代码串上限、账号配额、并发数、日终最终可用时间和端到端耗时压测。
- 15:45 启动、900 秒内正确落库的验收演练与失败重试演练。

官方文档说明 `history()` 可接收逗号分隔的多证券，日线与 60 秒线均可查询，且单次返回
最多 33,000 行；但没有给出本账号的全市场请求限制或日终最终数据可用 SLA。因此这些能力
在真实账号验证通过前均为“计划中”，而非已完成。

## 6. 需要先确认的设计偏离

### 6.1 表数量计算矛盾

原设计列出 8 个周期：

```text
1m、5m、15m、30m、60m、1d、1w、1M
```

但文档写成 `3 × 9 × 3 = 81`。按已列范围应为：

```text
3 个资产类别 × 8 个周期 × 3 种复权 = 72 张物理表
每个资产类别 8 × 3 = 24 张物理表
```

当前 24 张表正好覆盖股票的 8 × 3。继续开发前必须确认最终目标是 72 张，还是确实
还缺少第 9 个周期。

### 6.2 表名不同

- 原设计：`m1_eastmoney.em_stock_kline_{period}_{adjustment}`
- 当前实现：`m1_eastmoney.stock_kline_{period}_{adjustment}`

### 6.3 `source_dataset_id` 编码不同

- 原设计：`eastmoney:stock:1m:none`
- 当前实现：`eastmoney.stock.1m.none`

### 6.4 东方财富和 QMT 是否共表

原设计要求东方财富独立表，并禁止与 QMT 混用。当前仓库使用来源中立合同：

- `SOURCES = {eastmoney, qmt}`。
- 东方财富和 QMT 写入相同的 24 张股票表。
- current 视图按 revision 选择当前版本。

如果原设计仍有效，当前共表模型不满足验收；如果共表是后续正式决策，应新增 ADR 并
同步更新原设计。

### 6.5 源码根、冷盘目录和存储策略不同

| 项目 | 原设计 | 当前实现或本次流程 |
|---|---|---|
| 源码根 | `quant/data_platform/eastmoney_kline/` | `historical/` |
| raw 根目录 | `/cold/m1_eastmoney_kline` | 临时使用过 `/cold/data-platform/historical/eastmoney_kline/raw/v1` |
| storage policy | `m1_eastmoney_kline_cold_only` | `history_cold` |

以上项目需要确定唯一标准，避免同时维护两套命名和目录。

### 6.6 生产数据源从东方财富迁移到掘金 SDK

当前 ClickHouse 数据库、表名、`source_dataset_id`、查询 API 和写入合同均以
`eastmoney` 命名；写入合同只接受 `eastmoney`、`qmt`。因此不能把掘金数据直接伪装为
`eastmoney` 写入现有表，否则会破坏行级来源、原始证据和可复现性。

本方案建议新增 `source=gm`，并在 ADR 中二选一：

1. **推荐：独立 `m1_gm` 数据库、24 张表和 current 视图**，保留 `m1_eastmoney` 历史样本
   只读可查；查询 API 显式接受 `source=gm`。
2. 将全部存储重构为来源中立的 `m1_marketdata`，迁移旧表、视图和 API 后再接入 `gm`。

在 ADR、DDL、迁移方案和查询语义完成前，不允许生产任务向 `m1_eastmoney` 写入
`source=gm` 数据。

## 7. 建议的下一步

### P0：确定掘金数据源与存储 ADR

先确认并形成 ADR：

1. 生产来源标识固定为 `gm`，并确认 SDK 包名、版本、授权方式和可用市场范围。
2. 采用独立 `m1_gm`，或来源中立 `m1_marketdata`；不得沿用 `m1_eastmoney` 承载新来源。
3. 8 个还是 9 个周期，72 张还是 81 张表；日线、分钟线及派生周期的边界。
4. `source_dataset_id`、冷盘路径、storage policy 和源码根的最终命名。
5. 日终最终数据可用判据、15:45 调度条件、900 秒成功 SLO 与异常升级规则。

### P1：补齐永久证据链

实现正式 raw 响应/SDK 返回快照、manifest、normalized Parquet、quarantine 和 work 目录。
每次批量请求使用唯一 manifest，记录 SDK/字段版本、账号授权标识（不可记录密钥）、查询
参数、证券池版本、复权因子版本和内容哈希；成功入库后也不删除 raw/manifest。

### P2：补齐 PostgreSQL 控制面

先实现证券目录、数据集注册、能力、统一配额与 ingest manifest，再实现 fill job、租约和
coverage。配额按单一授权身份全局共享，不能由 worker 各自绕开。

### P3：完成掘金 SDK 准入与真实数据试运行

先对已完成交易日执行 100 只股票、全市场日线和全市场两日窗口三组只读试运行，固化实际
行数、字段、输入上限、响应耗时、配额和日终可用时刻；通过后才启用生产写入。

### P4：实现日线批量闭环

实现一个交易日的证券池快照、多证券未复权日线、T-1 前收盘补全、状态/复权因子补充、
校验、ClickHouse 幂等写入、覆盖率对账和断点恢复。日线优先使用少量授权批量请求，而
不是按证券、周期和复权组合分别拉取。

### P5：扩展 60 秒原始线与派生周期

在日线成功后拉取原始 `60s` 数据并派生 1m/5m/15m/30m/60m；周线、月线由日线派生。
前复权、后复权由原始数据与已校验的复权因子生成，避免重复请求同一 K 线的三种复权版本。

### P6：部署和生产验收

最后补 15:45 timer、专用账户、密钥管理、冷盘 XML、资源限制、指标、告警、故障演练和
API 鉴权；以“900 秒内全市场校验通过并可查询”为成功标准。

## 8. 当前阶段定义

> 当前阶段仍是东方财富股票 K 线历史域的第一阶段：已完成受控探测、基础证据归档、34
> 字段标准化、24 张股票表和 current 视图、真实样本入库验证及 NDJSON 查询 API。掘金
> SDK 的来源迁移、全市场批量补数、控制面、永久冷盘证据链、覆盖率、分钟数据派生、调度、
> 监控和生产安全均尚待实现。

这个定义与当前代码和运行结果一致，不会把手工样本验证误认为生产自动补数已经完成。

## 9. 采集性能与正确性方案：掘金 SDK 全市场批量增量

### 9.1 目标、边界和术语

本节定义的生产目标是：每个交易日 15:45 起，以已授权的掘金量化 Python SDK（下文简称
`gm`）补全沪深 A 股全市场的**原始未复权日线**，经校验后写入 ClickHouse；任务的硬性
验收门槛为 `p100 < 900 秒`，内部设计目标为 `p100 < 450 秒`，保留至少 50% 的失败恢复
时间预算。

- 不再使用东方财富网页接口、多 IP 或多个授权身份作为全市场生产补全方案。
- `gm` 是行级真实来源；`EmQuantAPI`、`emt` 等不同 SDK 名称不得在未确认兼容前混用。
- 本阶段“全市场”指当前已建表范围内的沪深 A 股；指数、ETF 和其他市场须在证券池、数据
  权限、DDL 与验收规则具备后单独纳入，不能计入本阶段覆盖率。
- 首次多年历史回填、全市场 60 秒线补齐与复权因子重算属于独立批处理，不得挤占日线
  900 秒关键路径。
- 日终原始日线成功后派生周线、月线；同一根 K 线的前复权、后复权不再各向外部请求一次。

官方接口依据：[`history()` / `get_symbols()` 查询文档](https://emquant.18.cn/help/doc/python/python_select_api.html)
说明多证券可用逗号分隔查询，单次响应最多 33,000 行；[股票历史行情说明](https://emquant.18.cn/help/doc/data/data_stock_history.html)
说明日线和 60 秒及其整数倍周期可用。账号套餐、输入代码串上限、并发配额和最终日线可用
时刻以实测和授权合同为准。

### 9.2 总体架构

```text
15:45 调度器 ──> PostgreSQL 控制面 / 全局配额闸门 ──> gm 批量读取 worker
                       │                                      │
                       │                                      ├─ get_symbols：T 日证券池快照
                       │                                      └─ history：T-1..T 未复权批量日线
                       ▼
       manifest + 原始 SDK 返回快照 ──> 常驻 Flink 校验/去重 ──> ClickHouse `m1_gm`
                                                           │
                                                           └─ 覆盖率与 current 对账

                                  Spark：非关键路径的历史重算、压缩和派生数据回算
```

Python SDK 读取、校验和 ClickHouse 批量写入是 900 秒关键路径。Flink 只能以常驻作业参与
关键路径，禁止为每日任务临时冷启动；Spark 只处理成功落库后的派生、压缩和历史重算，不得
成为日线增量完成的前置条件。

可部署多个 worker 以获得容灾和代码块分片能力，但它们共享一个授权身份、一个全局速率/
并发配额和一套审计账本。分片不会改变供应商许可边界，也不能通过多身份、多 IP 扩大额度。

### 9.3 每日批量读取与字段补全

1. planner 根据交易日历确认 `T` 为交易日，并用 `get_symbols()` 生成 `T` 的沪深 A 股证券池
   快照。必须显式保留停牌、ST 和退市边界状态，快照行数为后续覆盖率分母。
2. 以快照证券代码拼接多证券参数，查询 `history(..., frequency="1d", adjust=ADJUST_NONE)` 的
   `[T-1, T]` 窗口，字段至少包括 `symbol, frequency, open, high, low, close, volume, amount,
   bob, eob`。仅将 `T` 行作为当日增量，`T-1.close` 用于生成 `pre_close`。
3. 将 `get_symbols()` 中的停牌、ST、换手率、复权因子等可用状态字段作为同一 manifest 的
   辅助快照；具体字段和复权因子适用日期由 SDK 实测确认。
4. 若全市场代码串或账号服务端限制小于一次逻辑查询，按稳定、可重放的 `chunk_id` 分块；
   分块键是 `(trade_date, asset_class, frequency, chunk_id)`，不是单证券 × 周期 × 复权。
5. 对每块校验 schema、OHLC、成交量/额、`eob`、证券池归属、重复业务键和目标行数；通过后
   批量写入 `m1_gm`，最后对全市场 `current` 视图做覆盖率对账。

示意调用只表达数据合同，实际认证和 SDK 初始化必须读取密钥管理系统：

```python
symbols = ",".join(universe["symbol"])
bars = history(
    symbol=symbols, frequency="1d", start_time=t_minus_1, end_time=trade_date,
    fields="symbol,frequency,open,high,low,close,volume,amount,bob,eob",
    skip_suspended=False, adjust=ADJUST_NONE, df=True,
)
```

### 9.4 容量与性能模型

按 6,000 只股票保守估算，日线两日窗口约 12,000 行，低于单次 33,000 行响应上限。因此
日线关键路径的优化重点是“少量大批请求 + 流式校验 + ClickHouse 批写”，而不是提升逐证券
QPS。真实代码串长度和套餐响应限制可能使它变成数个 chunk，必须以试运行结果固化。

| 数据集 | 保守数据量 | 响应下限 | 900 秒定位 |
|---|---:|---:|---|
| 全市场日线 T-1..T | ≤ 12,000 行 | 1 个逻辑批量查询 | P0，必须在日终最终性确认后完成 |
| 全市场 60 秒线 T | 约 1,440,000 行 | 至少 44 个 33,000 行级响应 | 独立容量验证，不默认纳入日线 SLO |
| 5/15/30/60 分钟、周、月 | 由原始 60 秒或日线派生 | 0 个外部重复请求 | 本地计算与批写 |
| qfq/hfq | 由未复权数据与因子派生 | 0 个外部重复请求 | 因子版本校验后生成 |

计时从 15:45 的可执行判定开始，到所有必需 `m1_gm.*_current` 行数、内容 hash 和覆盖率
核验完成为止。`p100 < 900 秒` 是连续生产样本的最大端到端耗时，不以“已发出请求”或
“已写入部分分片”替代成功。

### 9.5 数据合同、存储与血缘

- 新建 `source=gm`、`source_dataset_id=gm.stock.{period}.{adjustment}`、`source_endpoint=gm.api.history`
  和显式 `source_fields_version`；数据库建议为 `m1_gm`。
- 所有 24 张 `m1_gm` 物理表的精确表名、原始输入、派生关系、更新时点、预期 bar 数、
  `NOT_DUE` 语义和逐表对账规则以
  [`clickhouse-schema.md` 的“掘金 SDK 目标表与每日批量增量矩阵”](clickhouse-schema.md#3-掘金-sdk-目标表与每日批量增量矩阵)
  为唯一标准。每个目标表都有同名 `_current` 视图，但只能向物理表批量写入。
- 每个 manifest 至少记录：`job_id`、`trade_date`、`chunk_id`、证券池 hash 和数量、SDK 版本、
  查询参数、响应 hash、响应行数、因子版本、开始/结束时间、重试链和 ClickHouse revision。
- 原始 SDK 返回以 create-only 文件保存；标准化结果使用 Parquet；不合格数据进入 quarantine，
  并以拒绝原因关联 manifest。不得记录账号密码、token 或完整授权证书。
- 日线未复权为权威原始事实。周/月与分钟聚合数据必须携带其父 manifest/revision；复权结果
  还必须携带复权因子版本和计算版本。

### 9.6 失败停止、自动重试和增量恢复

```text
planned -> universe_snapshotted -> fetch_leased -> fetched -> raw_published
       -> validated -> clickhouse_inserted -> reconciled -> covered
                                      |                     |
                                      +--> quarantined       +--> retrying / failed
```

- 任何 chunk 的 schema、行数、最终时间或全市场对账不满足条件，任务不得标记 `covered`。
- 可恢复错误仅重试缺失/失败 chunk，并沿用同一 `job_id`、新的 attempt 和递增 revision；重跑
  `[T-1, T]` 会自然修正 `pre_close` 与晚到数据。
- 供应商未提供最终日线、全局配额耗尽、字段契约变更或全市场覆盖率异常时，立即停止发布、
  告警并保留证据；不得用盘中快照伪装为最终日线。
- 900 秒截止前优先完成缺失 chunk；截止后任务继续受控补齐，但记录为 SLO 失败。系统只能
  保证自动恢复和不发布错误“成功”，不能在上游未交付最终数据时宣称绝对按时完成。

### 9.7 上线前的准入与验收

1. 在当前运行环境安装获授权的 SDK，并完成不写库的 100 证券、全市场日线和两日窗口测试。
2. 连续不少于 3 个交易日从 15:45 开始实测；确认日线 `eob`、OHLC 和复权因子在发布后不再
   变化，并记录供应商最终可用时刻。
3. 以全市场证券池快照为分母，要求所有应有证券均在 ClickHouse current、manifest 与
   normalized 结果中三方一致；停牌等例外必须有可解释状态。
4. 连续样本的 `p100 < 900 秒`，目标 `p100 < 450 秒`；任一错误行、未解释缺口或未确认的
   最终性均判定失败。
5. 演练 worker 中断、单个 chunk 超时、ClickHouse 暂时拒绝、Flink 重启和 SDK 配额拒绝，
   验证不会重复发布、不会越过全局配额且能自动恢复。

### 9.8 授权、安全与合规边界

- 仅使用用户已获授权的 SDK、市场数据范围和吞吐配额；以供应商合同和账号实际权限为准。
- 所有 worker 使用同一受控授权身份，凭据仅由密钥管理系统注入；日志和 manifest 仅记录
  脱敏授权标识。
- 记录每个请求/批次的任务、配额消耗、结果和重试，支持审计与成本核对；遇到限流或授权
  拒绝由全局闸门停止或退避，而不是切换身份、IP 或规避限制。
