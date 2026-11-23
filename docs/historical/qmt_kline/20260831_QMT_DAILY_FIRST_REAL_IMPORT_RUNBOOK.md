# QMT DAILY FIRST REAL IMPORT RUNBOOK

> 状态：`FIRST_REAL_DAILY_IMPORT_RUNBOOK=COMPLETED_ARCHIVED`，`RUNBOOK_STATUS=COMPLETED_ARCHIVED`，`FIRST_REAL_DAILY_IMPORT=SUCCESS`，`REIMPORT_AUTHORIZED=NO`。
>
> 本文保留首次真实导入的人工审批和执行方法作为历史证据。真实批次已经到达Windows `DELIVERY_CONFIRMED`，不得再次按本文执行；性能优化及首个无人值守真实交易日canary也已通过，当前阶段为限定canary连续交易日验收。
>
> 流程口径：本文的完整preflight规划与独立完整audit仅代表首次真实导入/测试确认profile。2026-09-02批准的后续日常增量profile改为“一次写前安全校验 → 一次映射/revision/INSERT → 一次写后精确reconcile → 一次轻量状态/证据audit”；真实canary已经通过，详见[优化计划与验收](20260902_QMT_DAILY全自动链路优化计划与验收.md)。

## 1. 固定边界

- 正式执行位置：Linux侧sealed Delivery落地点；链路固定为`QMT内置Python采集 → Windows外部专属venv构建Delivery v3/SFTP发送 → Linux sshd/SFTP落地 → Linux Importer专属venv >=3.12 → ClickHouseDailyAdapter → Linux本机ClickHouse`。三套Python环境完全独立，详见[运行环境合同](20260831_QMT_DAILY_PYTHON_RUNTIME_BOUNDARIES.md)。
- 正式Importer：`historical.qmt_kline.importer.daily_clickhouse_import_cli`，其写路径只调用`ClickHouseDailyAdapter`。
- 禁止使用早期DDL无关`ClickHouseLoader`，也禁止把兼容性probe当生产入口。
- 唯一可导入格式：`qmt_daily_parquet_delivery_v3`；v1/v2固定不具导入资格。
- 目标开发库：`qmt_history_dev`；目标为6张Raw、ledger和universe共8张现有MergeTree表。
- 生产endpoint必须来自获批Linux运行配置。Windows兼容性测试端点`127.0.0.1:18123`不是生产端点。架构上的本机候选是`127.0.0.1:8123`，但仓库没有最终配置证据，审批前不得用候选值替代正式值。
- 当前规模以当次sealed frozen universe为准（20260831现场为5556只）、固定18 routes。全部frozen symbols必须进入请求，QMT实际返回行原样交付；empty/missing只作为coverage证据，不在第一版阻塞。它不是某一具体run的执行授权；run_id、count、SHA仍必须由审批人确认，实际sealed universe与审批值不一致时停止并重新审批。
- 不创建或修改DDL，不创建Serving/View，不调整ClickHouse settings，不自动SFTP、不自动ACK、不自动删除Delivery。

## 2. 必须由审批人填写的值

以下值没有仓库级最终证据，禁止猜测：

```text
<WINDOWS_COMPLETED_RUN_PATH>
<WINDOWS_DELIVERY_ROOT>
<WINDOWS_CONVERSION_REPORT_PATH>
<WINDOWS_DELIVERY_PYTHON_PATH>
<LINUX_DELIVERY_V3_PATH>
<LINUX_REPOSITORY_PATH>
<LINUX_PYTHON_OR_VENV_PATH>
<PRODUCTION_CLICKHOUSE_URL>
<LINUX_SINGLE_WRITER_LOCK_PATH>
<APPROVED_RUN_ID>
<APPROVED_TARGET_DATE>
<APPROVED_UNIVERSE_COUNT>
<APPROVED_MANIFEST_SHA256>
<APPROVED_UNIVERSE_SNAPSHOT_ID>
```

密码只通过进程环境交互输入；不得写入本文、命令行参数、shell history、manifest或日志。

`<LINUX_PYTHON_OR_VENV_PATH>`明确指Linux Importer专属Python>=3.12 venv的解释器绝对路径，不是venv目录、Linux系统python、Windows Python、QMT内置Python或其他项目venv。`/opt/data-platform/venvs/qmt-daily-import/bin/python`仅为示意；真实路径由审批人填写。`<WINDOWS_DELIVERY_PYTHON_PATH>`另指Windows Delivery专属venv解释器，两侧不得复用或复制venv。创建、离线依赖安装和身份验证模板见三环境合同；环境准备不是导入授权。

## 3. 阶段状态机

```text
PRECHECK
→ SOURCE / DELIVERY APPROVAL
→ LOCAL DRY-RUN
→ REAL READ-ONLY PREFLIGHT
→ WRITE AUTHORIZATION GATE
→ REAL EXECUTION
→ POST-LOAD RECONCILE
→ PUBLISHED VERIFICATION
→ FINAL AUDIT
→ ACK_READY
```

每一阶段必须单独执行、保存结构化输出、人工判定PASS后才能进入下一阶段。任何FAIL立即STOP，禁止自动串联。

`ACK_READY`必须表示PUBLISHED已确认、独立只读`--audit` PASS且验收证据完整；不能仅凭execute exit code或`ack_eligible=true`认定。它不表示ACK已发送，ACK仍需后续独立人工审批。

## 4. Phase A：Windows QMT采集与Delivery v3生成

采集、Delivery构建和Linux导入是三个独立runtime上的动作。QMT只负责正式completed源批次；Windows外部venv先用`historical/qmt_kline/validation/validate_daily_run.py`生成源验证报告，再单独构建Delivery v3。QMT版本由自身兼容性决定，不要求匹配项目包>=3.12；正式Windows外部项目包安装仍沿用该限制，不把当前3.10.11开发环境冒充正式部署。

真实validator入口为`historical.qmt_kline.validation.validate_daily_run`的`main()`，只接收一个位置参数`run_directory`。它调用完整`validate_run()`，将报告原子保存到`<WINDOWS_COMPLETED_RUN_PATH>/validation.json`，同时向stdout输出JSON；只有`status=VALIDATION_PASS`才返回0。没有自定义报告路径参数，因此不另设source report占位符。该报告是validator生成的校验附件，不修改源CSV；Delivery builder要求它存在且为PASS，并非内部自动替代完整源验证。

【Windows PowerShell模板；在已审批项目根目录执行，报告检查及人工确认完成后才能继续转换】

```powershell
$ErrorActionPreference = 'Stop'
$WindowsPython = '<WINDOWS_DELIVERY_PYTHON_PATH>'
$SourceRun = '<WINDOWS_COMPLETED_RUN_PATH>'
$DeliveryRoot = '<WINDOWS_DELIVERY_ROOT>'
$SourceReportPath = Join-Path -Path $SourceRun -ChildPath 'validation.json'

& $WindowsPython -m historical.qmt_kline.validation.validate_daily_run $SourceRun
if ($LASTEXITCODE -ne 0) { throw 'STOP: Source validation failed' }
$SourceValidation = Get-Content -LiteralPath $SourceReportPath -Raw -Encoding UTF8 -ErrorAction Stop | ConvertFrom-Json -ErrorAction Stop
if ($SourceValidation.status -cne 'VALIDATION_PASS') { throw 'STOP: Source report is not VALIDATION_PASS' }
Write-Output "Source validation report: $SourceReportPath"
$SourceValidation | ConvertTo-Json -Depth 20
$SourceApproval = Read-Host 'Review source report and approved run/date/SHA; type SOURCE_VALIDATION_APPROVED to build Delivery'
if ($SourceApproval -cne 'SOURCE_VALIDATION_APPROVED') { throw 'STOP: Source validation approval missing' }

& $WindowsPython -m historical.qmt_kline.delivery.windows_delivery $SourceRun $DeliveryRoot > '<WINDOWS_CONVERSION_REPORT_PATH>'
if ($LASTEXITCODE -ne 0) { throw 'STOP: Delivery conversion failed' }
```

源验证失败、报告读取/解析失败、报告非PASS或未获得人工确认，均立即STOP，不执行Delivery构建。人工必须先核对source report的`status`、`errors`、`metrics.run_id/target_trade_date/manifest_sha256`与审批证据；确认字符串只批准本地转换，不是Importer的execute授权。保留原生`validation.json`及终端失败输出；转换stdout报告须放在源run和Delivery目录之外，避免污染封口证据。

Delivery转换成功后，人工保存输出，并确认：

- `contract=qmt_daily_parquet_delivery_v3`、schema version为3；
- `acceptance_smoke=false`且source sectors为`沪深A股/京市A股`；
- 18个Parquet文件、manifest、manifest SHA和universe均已封口；
- empty/missing逐route证据已保存且与实际Parquet nonempty集合闭合；实际universe count、run_id、target_date与本次审批一致。

本命令不能与SFTP或Importer拼成一键脚本。

Windows转换入口原有输出包含完整coverage集合，因此上面已重定向到审批用文件（放在Delivery目录之外，不刷屏）。只转换一次；本阶段不调用QMT、不启动SFTP或Importer。

## 5. Phase B：SFTP与Linux sealed Delivery审批

使用现有获批SFTP发布路径，将`.partial`文件和目录原子发布为最终`<run_id>/`。本Runbook不新增SFTP CLI、不包含密码或远端路径猜测。

发送方属于Windows外部venv；接收方是Linux sshd/SFTP server，非Python Importer。Linux CLI不承担SFTP接收，不因文件到达自动启动导入。

Linux侧只接受最终可见目录；拒绝`.partial`、缺少`manifest.sha256`、多余软链接或路径逃逸。Delivery在ClickHouse审计完成且ACK完成前不得删除。

## 6. Linux环境变量与凭据

【远程Linux Bash模板；不适用于sh】

```bash
cd '<LINUX_REPOSITORY_PATH>'
export DELIVERY_V3_DIR='<LINUX_DELIVERY_V3_PATH>'
export QMT_DAILY_CLICKHOUSE_LOCK_PATH='<LINUX_SINGLE_WRITER_LOCK_PATH>'
set +x
read -r -p 'Approved ClickHouse URL: ' CLICKHOUSE_URL
export CLICKHOUSE_URL
read -r -p 'Approved ClickHouse database (qmt_history_dev): ' CLICKHOUSE_DATABASE
export CLICKHOUSE_DATABASE
read -r -p 'ClickHouse user: ' CLICKHOUSE_USER
export CLICKHOUSE_USER
read -r -s -p 'ClickHouse password: ' CLICKHOUSE_PASSWORD
export CLICKHOUSE_PASSWORD
```

输入密码后按Enter。不得执行`echo $CLICKHOUSE_PASSWORD`，不得启用shell tracing。所需正式变量固定为：

```text
CLICKHOUSE_URL
CLICKHOUSE_DATABASE
CLICKHOUSE_USER
CLICKHOUSE_PASSWORD
QMT_DAILY_CLICKHOUSE_LOCK_PATH
DELIVERY_V3_DIR
```

进程环境不是对同用户/root的秘密隔离；使用受控Linux账号，不收集`env`/进程环境诊断，不启用会记录按键的终端会话。凭据不得嵌入URL；CLI拒绝公网明文HTTP，只允许本机HTTP或经审批HTTPS。所有模式必须复用同一绝对lock路径；父目录应由受控运行账号管理。结束操作后使用`unset CLICKHOUSE_PASSWORD`清除shell环境中的密码。

## 7. PRECHECK：Linux本地事实

先人工检查系统资源，只展示事实，不设置未经批准的阈值：

```bash
'<LINUX_PYTHON_OR_VENV_PATH>' --version
free -h
df -h -- "$DELIVERY_V3_DIR"
test -r "$DELIVERY_V3_DIR/manifest.json"
test -r "$DELIVERY_V3_DIR/manifest.sha256"
test -r "$DELIVERY_V3_DIR/universe.json"
test -d "$(dirname "$QMT_DAILY_CLICKHOUSE_LOCK_PATH")"
test -w "$(dirname "$QMT_DAILY_CLICKHOUSE_LOCK_PATH")"
```

随后运行本地precheck：

```bash
'<LINUX_PYTHON_OR_VENV_PATH>' -m historical.qmt_kline.importer.daily_clickhouse_import_cli \
  --delivery "$DELIVERY_V3_DIR" \
  --precheck
```

它要求Python≥3.12（仓库pyproject合同），检查并输出httpx/pyarrow/pandas的实际installed版本，检查Asia/Shanghai zoneinfo、目录可读、manifest/universe/18 Parquet、路径安全、所有SHA/schema/rows/bytes/coverage以及lock父目录可写。缺失依赖时STOP，不在首次导入中临时安装。只展示磁盘事实，不制定阈值，不连接ClickHouse，也不持有永久锁。

正式Linux依赖安装必须在独立获批的部署准备阶段完成：在获批项目根目录、使用实际Python≥3.12虚拟环境解释器执行以下模板（本轮不执行）：

```bash
'<LINUX_PYTHON_OR_VENV_PATH>' -m pip install --no-index --find-links '<APPROVED_LINUX_WHEELHOUSE>' '.[qmt-delivery]' || exit 1
'<LINUX_PYTHON_OR_VENV_PATH>' -m pip check || exit 1
```

`pyproject.toml`的`qmt-delivery` extra声明`pyarrow==19.0.1`及`pandas==2.3.3`；httpx来自项目基础依赖。仅安装基础包或依赖本机碰巧已有pandas不符合此部署方式。PRECHECK的`dependencies`输出三者真实版本，不用声明版本代替已安装版本。此依赖声明不代表目标Linux已经完成安装核验。

该extra还含Windows sender使用的Paramiko，Linux Importer不导入/调用它；共用extra只造成额外安装，不构成SFTP/QMT运行时耦合，本轮不拆组。获批Linux wheelhouse须包括按目标平台准备并记录版本/哈希的构建及传递依赖，不能复制Windows site-packages。解释器属于专属venv的身份必须独立人工核对，现有CLI的>=3.12检查本身不证明venv归属。

各`test`命令成功时通常无输出；逐条检查退出码，非0立即停止，不能用最后一条命令的成功掩盖前面的失败。本地检查的可写标志只表明权限检查通过；实际lock能否创建/取得由后面的preflight临时取得并释放证明。锁文件可保留以避免不同inode锁分裂，不代表锁仍被占用。

成功标准：exit code为0、结构化结果`status=PASS`。失败时保存原始脱敏输出并STOP。

## 8. SOURCE / DELIVERY APPROVAL

审批人必须核对precheck输出中的：

```text
run_id
target_date
manifest_sha256
universe_snapshot_id
delivery_schema_version=qmt_daily_parquet_delivery_v3
schema_version=3
expected_route_count=18
file_count=18
total_row_count
total_byte_count
run-level nonempty/empty/missing
```

每route摘要必须有period、adjustment、row_count、nonempty、empty、missing和完整file SHA。第一版允许empty/missing非零，但必须证明18路均已请求成功、实际Parquet symbol集合精确等于`frozen-empty-missing`。

Universe摘要必须有effective_date、symbol_count、universe SHA、两个source sector及各自count，并只展示first/last 5个symbol：

```text
.SH/.SZ → exchange SH/SZ → source_sector 沪深A股
.BJ     → exchange BJ    → source_sector 京市A股
is_active=1只表示当前sealed snapshot成员
```

禁止把完整5555列表打印到终端。

## 9. LOCAL DRY-RUN

【远程Linux shell模板】

```bash
'<LINUX_PYTHON_OR_VENV_PATH>' -m historical.qmt_kline.importer.daily_clickhouse_import_cli \
  --delivery "$DELIVERY_V3_DIR" \
  --dry-run
```

此模式只重复本地Delivery v3完整验证并展示密封身份，不构造网络transport、不执行SELECT或INSERT。它与旧Adapter Fake `dry_run()`不同，也不冒充真实数据库计划。它是本Runbook强制的人工步骤，必须保存PASS输出并勾选Checklist；CLI不自动伪造“人工已审阅”证据。真实revision计划必须另行执行下一节preflight。

## 10. ClickHouse最小只读健康预检

真实只读preflight会检查：HTTP可达、version、timezone、database存在、8张期望表全部存在且engine为MergeTree。额外资源事实由操作员在ClickHouse SQL控制台只读查看：

```sql
SELECT name, path, free_space, total_space FROM system.disks ORDER BY name;
SELECT count() AS active_merges FROM system.merges;
```

版本、库、表、endpoint或engine与获批值不同，立即STOP；不得自动修配置或改DDL。

## 11. REAL READ-ONLY PREFLIGHT

【远程Linux shell模板】

```bash
'<LINUX_PYTHON_OR_VENV_PATH>' -m historical.qmt_kline.importer.daily_clickhouse_import_cli \
  --delivery "$DELIVERY_V3_DIR" \
  --preflight
```

执行顺序是先完整验证本地Delivery，再连接ClickHouse；验证失败不会创建ledger RECEIVED。该模式只执行SELECT，并短暂取得后释放SingleWriterGuard，用于证明锁可用；不会INSERT。

输出必须包含：

- `run_classification`：`NEW_RUN / FAILED_RETRY / ALREADY_PUBLISHED / CONFLICT`；
- ledger latest state和current state_version；
- universe action：`INSERT / SKIP`；
- 18 routes计划；
- Raw计划汇总：insert、skip、new revision、reuse revision。
- `current_run_raw_rows`：六张Raw对当前run_id的独立计数，不能要求整个表为空。

分类规则：

- 无ledger历史且六张Raw中当前run_id均无行：`NEW_RUN`；
- 无ledger但存在当前run的Raw：`CONFLICT`；
- latest为FAILED：`FAILED_RETRY`；
- latest为PUBLISHED：`ALREADY_PUBLISHED`；
- 其他未完成状态或身份不一致：`CONFLICT`或直接失败。

FIRST REAL `--preflight`输出语义固定如下，非NEW_RUN仍保留完整`plan`（classification、latest state/version、current run Raw行数、universe action及Raw计划汇总）：

| run_classification | status | first_real_execute_eligible | exit code |
| --- | --- | --- | --- |
| NEW_RUN | PASS | true | 0 |
| FAILED_RETRY | STOP | false | 1 |
| ALREADY_PUBLISHED | STOP | false | 1 |
| CONFLICT | FAIL | false | 1 |

只有`status=PASS AND plan.run_classification=NEW_RUN AND first_real_execute_eligible=true`同时满足，且exit code为0，才能进入`WRITE_AUTHORIZATION_GATE`；这不等于已经获得写授权。FAILED_RETRY进入独立审批的`FAILED_RUN_DIAGNOSTIC` / recovery设计；ALREADY_PUBLISHED只允许audit、不允许first-real execute；CONFLICT立即STOP。

ledger identity比较边界统一使用pure helper `normalize_target_date_identity`：接受Python date、严格ISO `YYYY-MM-DD`及`YYYYMMDD`，验证真实日历日期后两边均转为`YYYYMMDD`比较；非法格式直接报错。此兼容处理不改变manifest日期合同、ClickHouse Date列或JSONEachRow序列化。ISO字符串回读的完整五态audit、FAILED_RETRY及ALREADY_PUBLISHED分类均须由离线HTTP形态回归覆盖。

## 12. WRITE AUTHORIZATION GATE

只有以下全部有保存证据的PASS结果，审批人才可批准写入：

```text
Delivery v3 validation PASS
18 routes完整
empty/missing证据与实际返回集合闭合
sealed universe与审批值一致
ClickHouse health PASS
single-writer可用
read-only preflight PASS
run classification=NEW_RUN
first_real_execute_eligible=true
无identity/universe/revision冲突
本次使用完整获批全市场batch
```

preflight绝不自动继续execute。审批人在精简Checklist签字后，才允许使用固定确认字符串：

```text
FIRST_REAL_DAILY_IMPORT_APPROVED
```

同时将已审阅的manifest SHA填入`--approved-manifest-sha256`，把审批绑定到具体批次。此值只能来自刚才人工审阅的输出，不能在execute命令中动态读取当前文件自动替代审批。

## 13. REAL EXECUTION

【远程Linux shell模板；当前未授权执行】

```bash
'<LINUX_PYTHON_OR_VENV_PATH>' -m historical.qmt_kline.importer.daily_clickhouse_import_cli \
  --delivery "$DELIVERY_V3_DIR" \
  --execute \
  --first-real-daily \
  --confirm FIRST_REAL_DAILY_IMPORT_APPROVED \
  --approved-manifest-sha256 '<APPROVED_MANIFEST_SHA256>'
```

缺少`--execute`、`--first-real-daily`、精确confirm或批准SHA任一项都会fail closed。execute会再次运行本地验证、ClickHouse健康检查和真实只读preflight，仍只允许NEW_RUN，然后只调用一次`ClickHouseDailyAdapter.execute(require_new_run=True, approved_manifest_sha256=...)`。Adapter在写锁内再次完整验证Delivery并复核批准SHA与NEW_RUN；任一不符都在首条INSERT之前停止，不自动降级成FAILED retry或PUBLISHED replay。

Adapter持有SingleWriterGuard覆盖ledger读取、revision决策、universe/Raw写入、reconcile和PUBLISHED/FAILED收口。18路按当前冻结顺序串行处理，不启用线程池、多进程或async writes；仅使用`async_insert=0`和`wait_for_async_insert=1`。

`execute`中的LOADING→reconcile→LOADED→PUBLISHED是Adapter已冻结的原子操作范围，不能人工在LOADED处另起第二套发布SQL。本Runbook阶段检查点位于execute前和返回后；内部reconcile失败立即停止且不得PUBLISHED。SingleWriterGuard是同主机协作锁，不是数据库分布式锁；执行窗口禁止其他写程序绕过该锁，sealed目录必须保持不可变。

结构化进度逐行输出：run_id、state/state_version、current route N/18、period、adjustment、route input rows、inserted、skipped、batch和elapsed。禁止输出密码、Authorization、完整行情行或完整symbol列表。

## 14. Hard stop条件

出现任一条件立即STOP：

- Delivery validation FAIL、18路请求不完整或empty/missing证据无法与实际返回集合闭合；
- run identity、universe snapshot或revision history conflict；
- single-writer lock失败；
- HTTP/ClickHouse错误；
- Raw batch INSERT错误；
- reconcile、publish gate或预期route失败；
- unexpected exception；
- 操作员观察到endpoint、库表、资源状态或sealed identity与审批不一致。

禁止人工DELETE Raw、UPDATE ledger、DROP/TRUNCATE partition、ALTER DELETE、OPTIMIZE或SYSTEM命令。

## 15. Recovery, not destructive rollback

Adapter在RECEIVED/VALIDATED/LOADING/LOADED阶段失败时，按冻结合同尽可能append FAILED。操作者不得直接重跑execute：

1. 保存CLI原始脱敏输出；
2. 只读查询完整ledger历史、FAILED的`validation_result/validation_details/error_message`；
3. 按run_id统计6张Raw已写范围；
4. 判断validation失败还是validation PASS后的I/O/reconcile失败；
5. 编写并人工审批`FAILED_RUN_DIAGNOSTIC`；
6. 再编写并审批`FAILED_RETRY_RUNBOOK`；
7. same-run retry依靠已冻结的SKIP已有行、INSERT缺失行逻辑，不删除既有Raw。

如果网络中断或进程被终止，FAILED追加本身也可能失败；实际状态可能停在LOADING/LOADED，甚至PUBLISHED已提交但响应丢失。不得把CLI异常等同于“服务端没写入”，只能依据真实ledger和Raw诊断。首次CLI不会为不明中间状态自动恢复；这些状态标记CONFLICT后单独审批处置。本轮只定义恢复入口和证据要求，不提供绕过门禁的retry命令。

## 16. 成功后的Ledger只读验收

成功不能只看exit code。先运行独立只读审计，它复用Adapter对账而不是重写loader：

【远程Linux Bash执行模板】

```bash
'<LINUX_PYTHON_OR_VENV_PATH>' -m historical.qmt_kline.importer.daily_clickhouse_import_cli \
  --delivery "$DELIVERY_V3_DIR" \
  --audit
```

它重新验证本地Delivery/健康状态，短暂持锁，只SELECT，检查完整五态历史、各状态的identity/coverage/route metrics、sealed universe映射、Raw完整行签名及coverage；只在全部通过后输出`status=PASS`、`ack_state=ACK_READY`。不会发送ACK或修复对象。该模式只接受正常首次run历史；含FAILED的恢复run必须使用另行审批的恢复审计。

额外人工SQL使用已批准、支持ClickHouse参数绑定的客户端；以下是SQL模板，不是可直接粘贴到Bash的命令。设置`run_id=<APPROVED_RUN_ID>`、`snapshot_id=<APPROVED_UNIVERSE_SNAPSHOT_ID>`，不要把未转义文本插入SQL。没有该客户端时先使用上面的`--audit`，不要临时安装工具或改用公网凭据请求。

【ClickHouse SQL执行】

```sql
SELECT
    state_version,
    state,
    recorded_at,
    validation_result,
    nonempty_symbol_count,
    empty_symbol_count,
    missing_symbol_count,
    actual_route_count,
    expected_routes,
    actual_routes,
    manifest_sha256,
    universe_snapshot_id,
    validation_details,
    error_message
FROM qmt_history_dev.qmt_ingest_runs
WHERE run_id = {run_id:String}
ORDER BY state_version;
```

正常首次run必须严格为`RECEIVED → VALIDATED → LOADING → LOADED → PUBLISHED`，版本严格递增、无FAILED；latest必须是PUBLISHED，actual routes等于expected routes，manifest和snapshot identity一致。

## 17. Raw只读验收

【ClickHouse SQL执行】

```sql
SELECT period, adjustment, count() AS rows, uniqExact(symbol) AS symbols,
       min(bar_time) AS min_bar_time, max(bar_time) AS max_bar_time
FROM
(
    SELECT period, adjustment, symbol, bar_time FROM qmt_history_dev.qmt_kline_1m_raw WHERE run_id = {run_id:String}
    UNION ALL
    SELECT period, adjustment, symbol, bar_time FROM qmt_history_dev.qmt_kline_5m_raw WHERE run_id = {run_id:String}
    UNION ALL
    SELECT period, adjustment, symbol, bar_time FROM qmt_history_dev.qmt_kline_15m_raw WHERE run_id = {run_id:String}
    UNION ALL
    SELECT period, adjustment, symbol, bar_time FROM qmt_history_dev.qmt_kline_30m_raw WHERE run_id = {run_id:String}
    UNION ALL
    SELECT period, adjustment, symbol, bar_time FROM qmt_history_dev.qmt_kline_1h_raw WHERE run_id = {run_id:String}
    UNION ALL
    SELECT period, adjustment, symbol, bar_time FROM qmt_history_dev.qmt_kline_1d_raw WHERE run_id = {run_id:String}
)
GROUP BY period, adjustment
ORDER BY period, adjustment;
```

必须正好18路；逐route rows与manifest一致，总和等于manifest row_count。`--audit`的`reconciliation.route_statistics`也会输出以上count/distinct symbols/min/max bar_time，可不依赖额外SQL客户端完成同一项验收。Adapter reconcile还必须已经验证source file/SHA、manifest SHA、universe ID、revision/hash、重复业务键和sealed coverage symbol集合。

## 18. Universe只读验收

【ClickHouse SQL执行】

```sql
SELECT
    universe_snapshot_id,
    groupUniqArray(effective_date) AS effective_dates,
    groupUniqArray(universe_sha256) AS universe_hashes,
    count() AS symbols,
    countIf(is_active = 1) AS active_members
FROM qmt_history_dev.qmt_universe_snapshot
WHERE universe_snapshot_id = {snapshot_id:String}
GROUP BY universe_snapshot_id;

SELECT source_sector, exchange, count() AS symbols
FROM qmt_history_dev.qmt_universe_snapshot
WHERE universe_snapshot_id = {snapshot_id:String}
GROUP BY source_sector, exchange
ORDER BY source_sector, exchange;
```

count/hash/effective_date必须等于sealed universe；date/hash数组必须各只有一个正确值，不能用any掩盖混杂；sector/exchange只能符合冻结映射，所有snapshot成员is_active均为1。

`--audit`同时输出已核对的universe count/hash/date及`universe_sector_exchange_counts`，没有SQL客户端时可以使用该只读入口。

## 19. 核心验收矩阵

| 项目 | 预期 | 实际 | PASS/FAIL |
|---|---|---|---|
| Delivery schema | v3 | | |
| routes | 18 | | |
| missing | 按sealed manifest实值，不单独阻塞 | | |
| universe count | sealed/approved value | | |
| manifest SHA | sealed/approved SHA | | |
| RECEIVED | present | | |
| VALIDATED | present | | |
| LOADING | present | | |
| LOADED | present | | |
| PUBLISHED | latest | | |
| Raw rows | manifest total | | |
| reconcile | PASS | | |
| ACK eligible | true | | |

只有全部PASS才记录`FIRST_REAL_DAILY_IMPORT=SUCCESS`。Current View/Serving尚未建立是预期状态，不影响Raw链路验收。

## 20. FINAL AUDIT通过后停在ACK_READY

execute的`ack_eligible=true`不能代替最终审计。必须先确认PUBLISHED，运行第16节独立只读`--audit`并取得`status=PASS`、`ack_state=ACK_READY`，再核对第19节验收矩阵全部PASS且证据完整，才记录状态停在`ACK_READY`。第16至19节共同提供FINAL AUDIT验收证据，不是在ACK_READY后补做审计。CLI不会创建或发送ACK；必须另行人工批准ACK阶段。ACK失败不得重载Raw或把PUBLISHED改为FAILED。

Windows和Linux sealed Delivery至少保留到ClickHouse审计与ACK全部完成，并遵循既有retention合同；本文不制定永久保留期，也不授权删除。

## 21. 当前审批结论

```text
FIRST_REAL_DAILY_IMPORT = SUCCESS
FIRST_REAL_DAILY_IMPORT_RUNBOOK = COMPLETED_ARCHIVED
RUNBOOK_STATUS = COMPLETED_ARCHIVED
REIMPORT_AUTHORIZED = NO
```

当前下一步：全自动流程设计、限定canary和连续交易日验收。本文不再是当前操作入口。

## 22. 人工源码审查后三项修复的离线验证记录

在本地Windows Python 3.10.11执行以下测试；没有SSH、ClickHouse请求、QMT、SFTP、真实INSERT或ACK。测试中的网络接口使用Fake/Stub；不把离线结果当成Linux实机预检通过。

```text
python -m pytest -q historical/qmt_kline/tests/test_daily_clickhouse_import_cli.py
28 passed, 0 failed

python -m pytest -q historical/qmt_kline/tests/test_clickhouse_daily_adapter.py
33 passed, 0 failed

python -m pytest -q historical/qmt_kline/tests/test_delivery_v2.py historical/qmt_kline/tests/test_coverage_contract.py historical/qmt_kline/tests/test_downstream_delivery.py historical/qmt_kline/tests/test_daily_import_contract.py
79 passed, 0 failed

python -m pytest -q historical/qmt_kline/tests
149 passed, 0 failed

python -m pytest -q historical/qmt_kline
241 passed, 0 failed

python -m compileall -q historical
PASS

git diff --check
PASS
```

Python≥3.12门禁的单元测试模拟版本分支；不宣称已在目标Linux运行。目标环境真实Python/依赖、目录、endpoint及批准批次仍由人工PRECHECK核验。本轮不修改DDL/Transport wire/JSONEachRow算法，不重置先前真实兼容性VERIFIED结论。多数任务文件目前尚未被Git跟踪，因此另外对本轮文件做no-index空白检查，不能仅依赖`git diff --check`覆盖全部改动。

本轮先复现ISO日期identity误判及非NEW_RUN错误PASS，再增加canonical合法/非法日期、两边比较、HTTP JSONEachRow五态audit及历史状态分类、四类preflight完整plan、三类非NEW_RUN execute拒绝、pandas正式声明与实际版本输出测试。遵循最小修复，仅调整identity比较、CLI结果语义和正式依赖声明；不改变已有写锁内门禁、revision/Raw映射或授权状态。
