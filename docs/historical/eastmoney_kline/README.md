# 历史 K 线接入

本模块处理已收盘的股票 K 线，不得导入、调用或控制 `realtime/`。

## 当前交付范围

2026-09-03目录归类：东方财富采集、API、写入适配器、旧标准行合同、DDL和测试统一归入`historical/eastmoney_kline/`；`application/`、`storage/`和`runtime/`为该项目保留的空结构。EMT探针独立位于`historical/emt_quote/`，本机配置和Python 3.10环境分别为其中的`.env`和`.venv/`。本次不改变API URL、数据库表名或任何启用门禁。

- `historical/eastmoney_kline/domain/`：8 个周期、3 种复权的来源中立标准行、表路由和写入校验。
- `historical/eastmoney_kline/`：受限的东方财富采集、原始响应归档、离线检查和标准化。
- `historical/qmt_kline/validation/normalize.py`：历史兼容工具，验证旧QMT探测目录并转换为同一标准行，继续引用本项目`domain/`；不代表QMT正式DAILY入库链路。
- `historical/eastmoney_kline/adapters/clickhouse_sink.py`：只允许固定表路由的 ClickHouse HTTP 写入与行数核验。
- `historical/eastmoney_kline/migrations/clickhouse/`：由 `kline_schema.py` 生成的 ClickHouse DDL 草案。

ClickHouse 数据库与表的建成结构、字段语义和服务器核验 SQL 见
[`clickhouse-schema.md`](clickhouse-schema.md)。项目方已于 2026-08-22 确认
`m1_eastmoney` 数据库、24 张物理表和 24 个 current 视图创建完成。

历史 K 线 HTTP 查询接口的启动方式、请求参数、NDJSON 解析示例和完整返回字段见
[`query-api.md`](query-api.md)。

当前每日全市场生产目标是经授权的掘金量化 `gm.api` 批量读取，而不是东方财富逐证券访问。
数据源迁移、15:45–16:00 的 900 秒验收、统一授权/配额、失败恢复和 Flink/Spark 的关键路径
边界见 [`20260810_M1东方财富分钟K线自动填补与ClickHouse冷盘存储设计_实现程度分析.md`](20260810_M1东方财富分钟K线自动填补与ClickHouse冷盘存储设计_实现程度分析.md)。
所有 24 张 `m1_gm` 目标物理表的精确表名、批量输入、派生关系、更新频率和对账规则以
[`clickhouse-schema.md` 的批量增量矩阵](clickhouse-schema.md#3-掘金-sdk-目标表与每日批量增量矩阵)
为唯一标准。

掘金 EMT/`gm.api` 的完整行情接口覆盖（L1 快照/历史/订阅、L2、标的、日历、成分、行业、
连续合约、分红与 IPO 清单）及其存储、启用门禁和逐项验收见
[`20260825_掘金EMT全行情接口覆盖与实施设计.md`](20260825_掘金EMT全行情接口覆盖与实施设计.md)。
整个项目的生产运行基线为 Linux；供应商 Linux SDK 的制品准入、systemd 服务/定时、密钥、
性能、容灾与部署验收见
[`20260825_掘金EMT_Linux运行基线与部署验收.md`](20260825_掘金EMT_Linux运行基线与部署验收.md)。

[`20260822_东财日常自动入库设计与实施说明.md`](20260822_东财日常自动入库设计与实施说明.md)
保留为东财批量交付的历史架构参考；其中 `eastmoney`、`m1_em_*` 和交付包约定不得作为掘金
生产写入合同。上述掘金方案仍是设计稿，不表示 SDK 适配、`m1_gm` DDL、Flink/Spark 集群或
生产定时任务已经实现。

现有东方财富单证券 HTTP 适配器仍默认关闭，只用于受控人工探测或经审批的小范围补偿：显式
设置 `DATA_PLATFORM_HISTORICAL_EASTMONEY_ENABLED` 并提供授权/风险确认、联系人和有界
日期范围后才可访问；它固定为单并发、最多 0.5 QPS、有限重试，并在访问控制或验证码响应时
停止。该适配器不是每日全市场批量链路的吞吐方案；
`DATA_PLATFORM_HISTORICAL_EASTMONEY_BULK_ENABLED` 仅属于保留的东财设计参考，不是掘金
生产链路的启用条件。

## 数据合同

- 周期：`1m`、`5m`、`15m`、`30m`、`60m`、`1d`、`1w`、`1M`。
- 复权：`none`、`qfq`、`hfq`。
- 当前已实现来源：`eastmoney`、`qmt`；两个来源共享既有的 24 张 `m1_eastmoney` 物理表并保留
  行级来源信息。计划中的 `gm` 必须使用独立 `m1_gm` 表路由，不能混写。
- 每行保留来源行哈希、manifest、抓取时间、写入时间和确定性 revision。
- QMT 输入必须包含一个 manifest 和完整的 24 个 CSV；仓库不提交本地探测产物。

## 尚待数据链路验收

- 真实 ClickHouse 写入、重复写入和 current 视图查询。
- QMT 全量历史回填及异常、停牌、周线和月线语义。
- 东方财富或 QMT 的原始样本真实性；原始数据和本机探测日志不纳入源码提交。

离线验证运行 `python -m pytest historical -q`。全仓验证还需要安装根目录
`requirements-dev.txt` 中的现有实时域测试依赖。
