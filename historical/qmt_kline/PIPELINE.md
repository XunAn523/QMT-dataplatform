# DAILY Parquet Delivery v1 / v2 / v3

> 首次真实ClickHouse导入只允许使用[Delivery v3合同](../../docs/historical/qmt_kline/20260831_QMT_DAILY_Parquet_Delivery_v2_Contract.md)。v1/v2仅保留历史识别能力且不得用于ClickHouse DAILY导入。整体准入见[首次真实数据导入前合同冻结](../../docs/historical/qmt_kline/20260831_QMT_DAILY首次真实导入前合同冻结.md)。

`contracts/`、`delivery/`、`importer/`和`operations/`共同实现已经冻结的DAILY下游逻辑合同，不包含WEEKLY/MONTHLY，不包含ClickHouse DDL。

```text
QMT内置Python（仅采集）
→ completed source run（原始封存）
→ Windows外部专属venv读取/验证原始批次
→ Parquet + ZSTD
→ 转换一致性校验
→ manifest.json + manifest.sha256
→ Windows SFTP sender .partial发布
→ Linux sshd/SFTP server落地sealed Delivery
→ Linux Importer专属venv >=3.12执行一次写前安全校验
→ ClickHouseDailyAdapter执行一次映射/revision/串行同步写入
→ 按run_id执行一次完整签名精确reconcile
→ PUBLISHED
→ 轻量状态/持久化reconcile证据audit
→ ACK_READY
→ 后续独立审批ACK流程（含Windows确认）
```

## 文件职责

- `windows_delivery.py`：显式v1/v2/v3验证分发；正式`build_delivery_from_completed_csv`入口从QMT completed批次构建v3。
- `delivery_v2.py`：文件名为历史延续；当前实现v3 universe/coverage封口、自包含builder及严格validator。
- `daily_clickhouse_import_cli.py`：Linux操作员入口；默认不写，区分本地dry-run、真实只读preflight和三重授权execute，不运行QMT/SFTP/ACK。
- `windows_daily_prepare_cli.py`：Windows无网络单次编排入口；按交易日从`completed`中选择最早未准备的正式run，执行source validation、构建或复核Delivery v3，并原子记录`READY_FOR_SFTP/PREPARE_FAILED`队列状态。每次最多推进一个run，失败即停；它不连接SFTP或ClickHouse。
- `windows_daily_sftp_cli.py`：Windows单次SFTP发送入口；只消费最早的`READY_FOR_SFTP/SFTP_FAILED`记录，严格加载指定known_hosts并拒绝未知主机，凭据仅从环境取得且错误持久化前脱敏。成功记录`SFTP_PUBLISHED`，重复远端run由现有manifest SHA幂等合同处理；每次最多发送一个Delivery，不连接ClickHouse。
- `linux_daily_inbox_cli.py`：Linux单次收件校验入口；忽略仍在传输的`.partial`目录，按顺序选择一个sealed正式Delivery，复核目录/run/date身份、production sector universe及完整Delivery v3，原子记录`READY_FOR_PREFLIGHT/INBOX_VALIDATION_FAILED`。它不连接ClickHouse、不导入、不生成ACK。
- `linux_daily_import_worker_cli.py`：Linux单批自动增量入口；仅在部署环境设置精确自动化确认值后消费`READY_FOR_PREFLIGHT/PUBLISHED_PENDING_AUDIT`，执行本地安全检查与ClickHouse健康检查。正常`NEW_RUN`只做一次映射/revision/串行同步写入和一次完整签名精确reconcile；随后先把绑定批次身份的reconcile证据及其SHA原子写入队列，再做不重映射Raw的轻量audit并记录`ACK_READY`。PUBLISHED后进程中断只允许从可信持久化证据恢复轻量audit；证据缺失/损坏、`FAILED_RETRY/CONFLICT`均停在`IMPORT_REQUIRES_REVIEW`，不自动重写、不生成ACK。
- `linux_daily_ack_cli.py` / `windows_daily_ack_cli.py`：Linux把`ACK_READY`及完整audit证据封成带双重SHA绑定的ACK v2；Windows经严格known_hosts的SFTP连接拉取，重新核对ACK文件、audit证据和Delivery身份后才记录`DELIVERY_CONFIRMED`。两端均保留源数据，不自动删除。
- `windows_daily_pipeline_cli.py` / `linux_daily_pipeline_cli.py`：供平台调度器周期调用的单周期入口。Windows按prepare→SFTP→ACK receive，Linux按inbox validate→safety preflight→import/exact reconcile→lightweight evidence audit→ACK publish推进；每阶段仍最多消费一批，前置失败立即阻断后续阶段，已有积压可在无新输入时继续推进。
- 操作员`--preflight/--audit`继续保留完整规划和完整独立复核能力，供首次确认、异常恢复、合同变更和周期抽审；它们不属于正常增量ACK关键路径。首次执行历史操作见已归档[Runbook](../../docs/historical/qmt_kline/20260831_QMT_DAILY_FIRST_REAL_IMPORT_RUNBOOK.md)与[Checklist](../../docs/historical/qmt_kline/20260831_QMT_DAILY_FIRST_REAL_IMPORT_CHECKLIST.md)，日常增量以[优化计划](../../docs/historical/qmt_kline/20260902_QMT_DAILY全自动链路优化计划与验收.md)为准。
- `parquet_backend.py`：Windows/Linux外部venv共享的pyarrow/ZSTD实现，采用延迟import；共享代码不等于共享venv，QMT内置Python不依赖该模块。
- `sftp_transport.py`：SFTP客户端适配器，数据文件先以`.partial`上传并原子改名，manifest最后上传，最后把整个run目录从`.partial`原子改名为可见目录。
- `linux_delivery.py`：保留早期落地文件校验、逻辑账本及DDL无关Loader/ACK helper；不是SFTP接收服务。含自动ACK的`process_delivery()`禁止作为真实DAILY入口，Windows ACK消费helper也仅属后续独立审批流程。
- `qmt_parquet_capability_probe.py`：保留的能力证据/诊断工具，不是正式链路依赖。当前实机结论为`QMT_DIRECT_PARQUET = UNSUPPORTED_CURRENT_ENVIRONMENT`，原因是QMT内置Python缺少`pyarrow`。

## 三套独立runtime与正式依赖

职责、版本、依赖矩阵及分平台venv创建/离线安装模板见[三环境合同](../../docs/historical/qmt_kline/20260831_QMT_DAILY_PYTHON_RUNTIME_BOUNDARIES.md)。QMT embedded只负责采集，确实使用采集自身的pandas，但不套用外部pandas pin、不安装下游extra。Windows外部venv负责source validation / Delivery build / SFTP send；Linux专属venv负责validate / import / reconcile / audit，SFTP接收由sshd提供。

两侧正式完整项目包安装沿用`requires-python >=3.12`，不约束QMT内置Python。当前本机3.10.11是已有开发测试环境，不自动升级、不冒充正式部署。B/C无xtquant依赖；Linux复用`windows_delivery.py`中的通用校验函数不依赖Windows运行时。共用extra给Linux多装Paramiko、给Windows多装httpx/API包，但不会调用无关服务，本轮不拆extra。

Delivery v3 validation/import使用项目`qmt-delivery` extra，声明`pyarrow==19.0.1`和`pandas==2.3.3`；httpx来自基础依赖。独立获批的部署阶段，在项目根目录用Python≥3.12虚拟环境解释器安装（本轮不执行）：

```bash
'<LINUX_PYTHON_OR_VENV_PATH>' -m pip install --no-index --find-links '<APPROVED_LINUX_WHEELHOUSE>' '.[qmt-delivery]' || exit 1
'<LINUX_PYTHON_OR_VENV_PATH>' -m pip check || exit 1
```

首次导入PRECHECK输出httpx/pyarrow/pandas实际installed版本；缺失时STOP，不在导入过程中安装。FIRST REAL只在预检`status=PASS`、`plan.run_classification=NEW_RUN`、`first_real_execute_eligible=true`且exit code=0时进入人工写授权门禁。FAILED_RETRY / ALREADY_PUBLISHED输出完整plan但STOP、非0退出，不能进入首次执行。

## 当前烟测批次转换

```powershell
& '<WINDOWS_DELIVERY_PYTHON_PATH>' -m historical.qmt_kline.delivery.windows_delivery `
  "D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\source\acceptance_smoke\completed\trade_date=20260828\acceptance_daily_20260828_20260829T163723_55d23a908c" `
  "D:\projects\pro\data-platform\artifacts\historical\qmt_kline\runtime\delivery"
```

`<WINDOWS_DELIVERY_PYTHON_PATH>`是已审批Windows Delivery专属venv解释器绝对路径，不是裸系统python/QMT内置Python。命令只读已经由`validation/validate_daily_run.py`验证的completed输入，新产物写到第二个目录。该Windows外部转换是正式默认路径；模板不授权本轮执行。

## 真实SFTP验收状态

2026-08-29已使用1只正式烟测批次完成真实`Windows → 60.190.249.91:22 → Linux`联调，状态为`PASS`：18个Parquet、954行、188181字节，Windows与Linux的manifest SHA-256均为`d943e2ca337848d4f713890aac4d296b6b721e700793db06384862085c00dae0`。Linux返回`LINUX_TRANSFER_VALIDATION_PASS`。完整边界与未验证范围见[实机验收记录](../../docs/historical/qmt_kline/20260829_QMT_DAILY_SFTP实机验收记录.md)。

现有`SftpPublisher.publish()`实现每文件`.partial`、manifest最后、唯一整批`.partial`目录、整批原子rename、相同manifest幂等返回及同run不同manifest冲突拒绝。`windows_daily_sftp_cli.py`已封装单次发送的连接配置、严格主机指纹校验和环境凭证读取；Windows生产调度仍待接入。

## Manifest v1 / v2 / v3

传输manifest绑定`run_id`和`source_manifest_sha256`，固定`format=parquet`、`compression=zstd`和DAILY 18路。每个文件记录period、adjustment、shard、行数、字节数、SHA-256、schema、symbols、首尾`qmt_index`、关键数值摘要和转换校验状态。`manifest.sha256`解决manifest自身不能包含自身哈希的问题。

v3继续保留v2字段，并将源manifest逐route empty/missing证据纳入manifest SHA；Parquet symbol集合必须严格等于推导出的nonempty集合。empty/missing作为非阻塞来源证据保留，实际返回的全部行原样交付；QMT API或文件完整性失败仍阻塞。完整schema及固定向量见Delivery合同。v1/v2验证结果固定标记`NOT_ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT`。

## SFTP与ACK目录

```text
/srv/data-platform/incoming/qmt/<run_id>.<attempt_id>.partial/  # 上传中，不可消费
/srv/data-platform/incoming/qmt/<run_id>/          # manifest最后到达且目录原子发布
/srv/data-platform/ack/qmt/<run_id>/ack.json
/srv/data-platform/ack/qmt/<run_id>/ack.sha256
```

ACK必须为`status=PUBLISHED`、`reconciliation_status=PASS`，并与本地`run_id + manifest_sha256`完全匹配。Windows确认后只写`DELIVERY_CONFIRMED`状态；当前实现明确不自动删除任何源证据。

## ClickHouse边界

`ClickHouseLoader`保留为早期DDL无关边界，禁止作为真实DAILY入口；真实物理实现是`clickhouse_daily_adapter.py`的`ClickHouseDailyAdapter`，正式操作员入口是`daily_clickhouse_import_cli.py`。18路coverage来自sealed source manifest而非Parquet缺行推断；Raw按每路实际nonempty集合核对，universe snapshot仍保存完整frozen集合。当前Runbook已起草但未获人工批准：`RUNBOOK_STATUS=AWAITING_HUMAN_APPROVAL`、`EXECUTION_AUTHORIZED=NO`。
