# QMT DAILY ClickHouse Physical Adapter Contract

## 1. 当前状态

```text
ADAPTER_OFFLINE_IMPLEMENTATION_COMPLETE = YES
ADAPTER_MANUAL_END_TO_END_VERIFIED = YES
REAL_CLICKHOUSE_READ_COMPATIBILITY = VERIFIED
ISOLATED_WRITE_COMPATIBILITY = VERIFIED
COMPAT_DISPOSABLE_OBJECTS = CLEANED
BLOCKING_CONTRACT_CONFLICT = 0
BLOCKING_PENDING = 0
MANUAL_END_TO_END_PIPELINE = PASS
CURRENT_PHASE = CANARY_AUTOMATION_ACCEPTANCE
NEXT_PHASE = CONSECUTIVE_TRADING_DAY_2_AND_REMAINING_GATES
FIRST_REAL_CONFIRMATION_PROFILE = COMPLETED_ARCHIVED
DAILY_INCREMENTAL_PROFILE_DECISION = APPROVED
DAILY_INCREMENTAL_PROFILE_IMPLEMENTATION = VERIFIED_IN_REAL_CANARY
DAILY_INCREMENTAL_PROFILE_OFFLINE_TESTS = PASS
DAILY_INCREMENTAL_PROFILE_REAL_CANARY = PASS
PERFORMANCE_OPTIMIZATION_ACCEPTANCE = PASS
FIRST_UNATTENDED_CANARY = PASS
TWO_CONSECUTIVE_TRADING_DAYS = DAY_1_OF_2_PASS
FULL_AUTOMATION_ACCEPTANCE = PENDING
```

本文件记录物理Adapter合同及离线实现。配置、真实HTTP transport、内存Fake、单机锁、两类revision读集、INSERT planner、reconcile、coverage门禁和执行器均已实现并通过Fake闭环。真实ClickHouse读写兼容性及compat清理已人工确认；universe与ledger证据合同已闭合。

## 2. 已扫描并可复用的边界

- `daily_import_contract.py`：33列映射、canonical `source_row_hash`、revision编号决策、状态机和publish gate纯合同。
- `delivery_v2.py`及manifest/validator：封口delivery v2、18 routes、universe与时间证据。
- `linux_delivery.py`：`ClickHouseLoader`抽象流程、按`run_id + manifest_sha256`的本地状态与ACK边界；不是物理ClickHouse实现。
- `historical/eastmoney_kline/adapters/clickhouse_sink.py`：仓库已有`httpx.Client` ClickHouse HTTP模式、显式列、JSONEachRow、超时和HTTP错误处理；面向另一套K线写合同，不能直接用于DAILY 33列。
- `pyproject.toml`：已有`httpx>=0.27,<1`，没有专用ClickHouse client；本轮不新增依赖。
- DAILY候选DDL：普通`MergeTree` Raw行同时保存内容、revision与`run_id/source_file/manifest_sha256`审计；没有run-to-row关联表。

## 3. 已冻结的业务版本与Raw审计行

业务版本由`business_key=(symbol, adjustment, bar_time)`、`source_row_hash`和`revision`描述。revision只计算行情内容变化，不计算run次数。Raw物理行是一个run对该业务版本的行级审计归属，因此不同run可以合法拥有相同business key、revision和hash。

决策API分别输出：

| 场景 | version_action | row_action |
|---|---|---|
| 首次内容 | `NEW_REVISION` | `INSERT` |
| same-run replay/已成功FAILED retry | `REUSE_REVISION` | `SKIP` |
| 当前run缺行、历史已有相同内容 | `REUSE_REVISION` | `INSERT` |
| different-run same-content | `REUSE_REVISION` | `INSERT` |
| changed-content | `NEW_REVISION` | `INSERT` |

`REUSE_REVISION`绝不再隐含`SKIP`。只有当前run已有完全相同的`(business_key, revision, source_row_hash)`审计行时才能SKIP。

## 4. 纯决策API与唯一性

`decide_revision(existing_versions, current_run_rows, incoming_hash)`是纯函数：

- `existing_versions`：该业务键跨全部run的`(revision, source_row_hash)`读集，允许多个run带来重复的相同pair；
- `current_run_rows`：该业务键当前run已写入的pair；
- 返回`revision/version_action/row_action/reason`。

业务键内必须保持revision与hash一一对应；同revision不同hash、同hash不同revision均失败。同一run中同一pair出现多条物理审计行也失败。

当前`ORDER BY (symbol, adjustment, bar_time, revision, run_id)`恰好支持该模型。末尾`run_id`不属于业务版本，只区分不同run的审计归属；DDL无需修改，也不新增run-to-row表。

## 5. Reconcile与PUBLISHED语义

每个run必须能由`Raw WHERE run_id=current_run_id`完整回答实际交付数据。reconcile继续核对period、adjustment、manifest、source file/hash、行数、revision/hash、universe与18 routes；其他run已有相同内容不能抵扣当前run期望行。

不同run相同内容会写入新run审计行。因此run A即使`FAILED`/未发布，成功的run B仍拥有相同revision/hash的Raw行，可在先过滤`PUBLISHED` run的current语义中合法可见。

## 6. Adapter离线实现

实现位于`historical/qmt_kline/importer/clickhouse_daily_adapter.py`：

- `ClickHouseConfig`只给开发库`qmt_history_dev`默认值，支持host/port/base_url、凭据、连接/读取超时、batch行数和锁路径；不记录密码。
- `ClickHouseTransport`仅暴露参数化`query_rows`与显式列`insert_rows`；`HttpxClickHouseTransport`惰性加载仓库既有httpx依赖，模块导入不建连。
- `FakeClickHouseTransport`保存ledger、universe和六表Raw内存状态，支持query/insert序号、目标表及reconcile结果故障注入。
- `SingleWriterGuard`使用Linux `flock`，Windows离线测试使用`msvcrt`；覆盖run读取、revision决策、Raw写入、reconcile和PUBLISHED/FAILED收口。它只保证单机进程互斥，不是分布式锁。
- 路由固定为六个Raw表、账本和snapshot表；manifest不能提供SQL identifier。业务值使用ClickHouse query parameters或JSONEachRow结构化编码。
- revision历史按route和physical batch涉及的symbol集合批量查询，不逐行SELECT；分别构造跨run`existing_versions`与当前run`current_run_rows`并直接调用冻结`decide_revision()`。
- 一个route是逻辑单元，内部按`insert_batch_rows`切分；每个物理batch共享一个UTC毫秒`ingested_at`。成功batch不回滚，FAILED retry重新读集并SKIP当前run已有行。
- Raw INSERT显式指定33列，使用JSONEachRow；Decimal转十进制字符串，`bar_time`输出上海墙钟秒，UTC审计时间输出毫秒，禁止float转换。
- 所有INSERT固定请求`async_insert=0, wait_for_async_insert=1`；transport成功返回才算物理batch成功。
- universe字段由纯合同派生：suffix确定exchange和`沪深A股/京市A股`，source mode/sector set/count必须与sealed evidence一致；`is_active=1`仅表示snapshot membership，无空串回退。
- ledger在`RECEIVED`写`NOT_RUN + 0/0/0 NOT_VALIDATED sentinel`；`VALIDATED`及之后写真实run coverage和canonical route metrics。validation失败为`FAIL`，validation后I/O失败仍为`PASS`并记录failure stage。
- reconcile严格从`Raw WHERE run_id=current_run_id`核对完整期望行签名、18 routes、行数、manifest、source file/hash、revision/hash、universe引用，以及每路Raw distinct symbols等于sealed nonempty集合；通过后才LOADED/PUBLISHED。
- execute只返回PUBLISHED后的`ack_eligible=True`，不发送ACK。PUBLISHED重放不重载Raw或追加账本。
- `dry_run`只接受Fake transport，读取Fake历史并输出每route输入/INSERT/SKIP/新旧revision统计、universe动作和计划状态，不修改Fake状态。

## 7. 离线证据与下一步

2-symbol、18-route fixture已验证happy path、同run重放、FAILED部分batch恢复、跨run相同/变化内容、非法revision历史、snapshot冲突、五类reconcile不一致、Decimal/DateTime序列化、SQL参数安全、single-writer竞争和dry-run只读性。

真实读写兼容性已经人工核验：Raw完整33列、ledger `Array(String)`、universe多行、Decimal/Date/DateTime/FixedString/LowCardinality、同步可见性和HTTP错误映射均为`VERIFIED`；三张disposable对象已`CLEANED`。真实兼容性阻塞已解除。

Delivery v3 route coverage、universe派生、ledger sentinel/真实证据及reconcile集合校验已经独立测试。原两项`BLOCKING_PENDING`已清零。Linux正式操作员入口为`daily_clickhouse_import_cli.py`：本地dry-run不构造网络transport，真实preflight只SELECT并短暂检查single-writer锁，execute必须同时具备明确写入批准且重新确认run身份。它不运行QMT/SFTP/ACK，不复制Adapter逻辑。

截至2026-09-03，人工端到端、性能优化及首个无人值守真实交易日canary均已通过；无人值守批次`daily_20260903_20260903T153000_6074d69111`已完成发布、单次精确reconcile、轻量audit、ACK下载验证和Windows `DELIVERY_CONFIRMED`。当前项目阶段为限定canary连续交易日验收；连续第2日及剩余恢复/资源门禁通过后项目结案。

2026-09-02已批准后续正常增量编排：一次低成本写前安全校验、一次映射/revision/串行同步INSERT、一次写后完整签名精确reconcile、一次PUBLISHED后的轻量状态/证据audit。首次真实导入使用的完整preflight规划和独立第二次全量audit保留为已完成的测试确认档案；完整audit继续作为合同升级、异常恢复、reconcile异常和周期抽审的显式只读工具，不再是每个正常增量run的ACK关键路径。

该决策不改变本文件第3至6节冻结的Raw审计归属、revision、33列映射、同步INSERT、single-writer、精确reconcile和PUBLISHED语义，也不修改DDL。正常worker现使用`safety_preflight()`而不执行完整route planner；execute是唯一一次映射/revision/INSERT并产生一次精确reconcile证据，随后先将证据及其SHA原子写为`PUBLISHED_PENDING_AUDIT`，再由`lightweight_audit()`复核PUBLISHED ledger、universe、批次身份和持久化证据后进入ACK_READY。操作员`preflight()/audit()`完整工具仍保留。离线回归已通过，真实增量canary仍待执行，因此不得据此声称已部署、SLO通过或获得执行授权。权威实施与验收台账见[QMT DAILY全自动链路优化计划与验收](20260902_QMT_DAILY全自动链路优化计划与验收.md)。

## 8. Disposable write compatibility probe

本节描述的是首次真实导入/测试确认profile的既有Runbook入口，不是2026-09-02批准但尚未实现的日常增量profile。该历史入口不改变Transport wire或JSONEachRow serializer：`preflight()`读取ledger、当前run Raw计数、universe和revision历史，发现孤立Raw判CONFLICT；FIRST REAL execute在锁内复核NEW_RUN及批准SHA；`audit()`执行独立只读复核，返回ACK_READY但不发送ACK。原真实读写兼容性保持VERIFIED；Linux运行时/路径/当次健康值仍需人工precheck。

Probe位于`historical/qmt_kline/importer/clickhouse_adapter_compat_probe.py`，保留为`MANUAL / DISPOSABLE ENVIRONMENT REGRESSION TOOL`，不是生产链路入口。它固定只接受`raw/ledger/universe/error`四个显式phase；不创建或删除表、不读取Delivery、不运行完整Adapter、不发送ACK，也不会被生产流程自动调用。只有人工显式运行时才从`CLICKHOUSE_URL/CLICKHOUSE_DATABASE/CLICKHOUSE_USER/CLICKHOUSE_PASSWORD`环境变量取得连接，密码不打印。

固定对象仅为：`qmt_adapter_compat_raw_tmp`、`qmt_adapter_compat_ledger_tmp`、`qmt_adapter_compat_universe_tmp`。Probe直接复用生产`RAW_COLUMNS/LEDGER_COLUMNS/UNIVERSE_COLUMNS`与`SYNC_SETTINGS`，每个phase先确认自己的COMPAT_TEST身份不存在，再INSERT并无sleep立即SELECT。

离线准备状态：

| 项目 | 状态 |
|---|---|
| Raw 33列、Decimal、上海/UTC时间、3个FixedString hash | OFFLINE_TESTED |
| Ledger 25列及18项Array(String) | OFFLINE_TESTED |
| Universe 8列、2行、FixedString与UTC毫秒 | OFFLINE_TESTED |
| 显式列、`async_insert=0`、`wait_for_async_insert=1` | REAL_VERIFIED |
| `query_rows()` Decimal解析 | OFFLINE_TESTED；已改为`json.loads(parse_float=Decimal)` |
| 真实三表INSERT/readback/error mapping | VERIFIED；实际行数Raw/Ledger/Universe=`1/1/2` |
| 三表最终清理 | CLEANED；`system.tables`核验为空 |

ClickHouse官方文档说明`CREATE TABLE target AS source`复制现有表结构，未使用`CLONE`时不复制数据，且未另行指定ENGINE时沿用源表ENGINE；实际26.4结果仍必须逐表用`system.tables/create_table_query`确认partition、sorting、primary key和`disk='cold_hdd'`后才允许写入：[CREATE TABLE官方文档](https://clickhouse.com/docs/reference/statements/create/table)。
