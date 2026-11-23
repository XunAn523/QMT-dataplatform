# QMT K线生产采集

> 2026-09-08：DAILY已验收；九只持仓一次性回填也已完成（3666项入库、21项停牌空返回）。其余股票未启动。下文“最终/仅DAILY”等旧描述指当时阶段；当前状态以[项目当前进度](../../docs/项目当前进度.md)为准。

> **2026-09-07 最终状态：验收完成，项目收尾。** 远程 Windows 交易记录四账户全部入库并确认 ACK；K 线最终为 `DELIVERY_CONFIRMED / PASS`。用户确认今天自动成功即可收尾，保持现有自动日增运行。以[最终验收与收尾记录](../../docs/historical/20260907_QMT远程自动日增验收与收尾.md)为当前状态依据；下文早期日期的待验收、限定 canary 和连续两日要求保留为历史，不再作为本次交付待办。

## DAILY 内存与磁盘余量门槛（2026-09-21 调整）

经用户批准，正式 DAILY 采集器的 Windows 整机可用物理内存下限为 **4 GiB**，采集输出所在磁盘可用空间下限为 **50 GiB**。2026-09-21，5568 只真实日增在整机仍有约 10 GiB 可用内存时于 4 GiB 当前工作集门槛停止，因此当前工作集上限调整为 **6 GiB**、峰值工作集上限调整为 **8 GiB**；可用内存、磁盘及其他保护不变。启动前先执行资源门禁，未通过时不创建新的失败 run；每次采集退出后执行 Python 垃圾回收。提高门槛不会降低实际资源消耗，也不替代对 QMT 工作集和句柄增长的持续观察；本次不启用自动清理、不删除文件。

当日 15:30 失败批次在 `run_start` 记录可用内存 8,277,037,056 字节（约 7.71 GiB），按旧门槛停止，未开始行情下载。保留失败证据，不将其改为成功。历史可行性原型及其冻结的 8 GiB 合同不随正式 DAILY 参数调整而改写。仓库脚本更新后，需在 QMT 中替换、保存并重新加载策略才能生效；若已在采集中，先等本次运行结束，勿中途停止。

## 项目目录归属

K线项目按内容类型分类，但每个分类路径都保留`historical/qmt_kline`项目标识：

- `historical/qmt_kline/collection/`：QMT采集与交易日历；
- `historical/qmt_kline/validation/`：源批次校验、字段画像与能力探针；
- `historical/qmt_kline/contracts/`：跨Windows/Linux共享的数据和证据合同；
- `historical/qmt_kline/delivery/`：Windows Delivery构建、SFTP发布与ACK接收；
- `historical/qmt_kline/importer/`：Linux inbox、ClickHouse导入、对账与ACK发布；
- `historical/qmt_kline/operations/`：状态通知与保留清理；
- `historical/qmt_kline/tests/`、`migrations/`、`prototypes/`和`.venv/`：测试、DDL、历史探针与专属运行环境；
- `deploy/historical/qmt_kline/`：Windows计划任务和Linux systemd部署文件；
- `docs/historical/qmt_kline/`：设计、合同、运行手册和验收记录；
- `artifacts/historical/qmt_kline/`：本机runtime、Delivery、状态、日志、证据和离线wheelhouse，不提交Git。

委托成交项目不得复用这些runtime、状态、队列、ACK或部署任务路径。凭据因安全权限保存在操作系统私有目录，但其路径仍包含`historical/qmt_kline`归属标识。

历史兼容工具`validation/normalize.py`仍复用`historical/eastmoney_kline/domain/`的旧24表标准行合同；这里只调整合同归属和导入路径，不复制或改变算法。正式DAILY的采集、Delivery、Importer和ACK使用本项目`contracts/`，不依赖该旧标准行合同。

当前正式实现只包含 DAILY：

- `collection/daily_incremental_collector.py`：纯 ASCII、首行 `#coding:gbk`、可直接粘贴到大QMT内置Python；
- `validation/validate_daily_run.py`：在QMT外离线验证一个已发布 DAILY run；
- `tests/test_daily_incremental_collector.py`：FakeContext与离线破坏性用例，不调用QMT。

WEEKLY、MONTHLY正式采集尚未实现，不能从DAILY配置或状态推断其可用。

## DAILY第一版原样交付合同

DAILY先冻结完整universe，并保证5556只（以当次实际冻结数量为准）全部进入下载和18路读取请求。批次成功表示下载与读取调用全部完成、18路产物和hash/lineage完整；不表示每只证券在目标日一定存在K线。

QMT实际返回的全部K线原样写入CSV并交付，不按证券异常做分类、白名单、quarantine或行过滤。接口成功但返回空DataFrame记入route的`empty_symbols`；成功的批量响应未包含某symbol key记入`missing_symbols`。每路`nonempty/universe`达到90%时，两者作为非阻塞coverage证据随manifest传到Linux，不由Windows采集器推断停牌、上市、退市或合理缺数；任一路低于90%视为全局数据尚未就绪，本次不生成`SUCCESS`，保留failed证据并由后续30分钟调度重采同一交易日。

批量`get_market_data_ex`重试耗尽后，每route最多允许1个失败batch转为逐symbol fallback；fallback必须全部调用成功，任何单symbol API异常、第二个失败batch、download最终失败、schema变化、universe/calendar/文件/hash/lineage损坏仍阻塞批次。empty/missing是成功响应的数据现象，不等同于API异常。

Delivery v3封装所有实际返回行和完整frozen universe，并密封逐route empty/missing证据。Linux Importer按每路`frozen - empty - missing`核对实际Raw symbol集合，universe snapshot仍保存完整frozen集合。数据异常分类、补数和Serving治理留到Linux侧后续阶段；第一版不扩展ClickHouse表结构或ledger状态枚举。

## DAILY内置交易日历前置阶段

`collection/daily_incremental_collector.py`是QMT中唯一需要加载和长期运行的DAILY策略。交易日历是采集内部的前置阶段，不再是需要单独启动的正式业务策略。策略自行维护`STATE_ROOT/trading_calendar.json`，只重查`CALENDAR_START_DATE=20260829`至本机当天的已观察交易日，不查询未来，不预测休市，不用weekday补日期。每次独立调用`000001.SH`、`399001.SZ`、`899050.BJ`交叉验证；三市场任何差异或无效返回均STOP。

同一策略在15:20起执行日历更新，15:30起允许采集。15:30前日历更新成功只进入等待；15:30后任意日历回调一旦成功，立即调用现有`run_due_once(C)`。策略在15:20和15:30两个错开的30分钟调度网格上重查；启动时若现有日历中存在早于当天且尚未成功的历史欠账，`after_init`不等待15:30而立即补采，当前交易日仍受15:30门禁约束。ledger和DAILY/重任务锁保证成功日期不重复采集。

已有日历必须严格满足原三字段schema，日期合法、排序、唯一、无周末，且全部在起点至当天之内。未来日期、历史日期消失或向已有最后日期之前插入新日期都STOP，旧文件不覆盖；只允许尾部追加。发布继续采用同目录临时文件、flush、fsync和`os.replace`。日历失败不创建run，也不写ledger、SUCCESS或manifest。

无known pending且today缺失时进入`WAIT_CALENDAR_FRESHNESS`，不创建run或持久采集状态。周末/节假日也允许保守WAIT，不用weekday推断休市。`collection/qmt_trading_calendar_updater.py`仅保留为历史验证/诊断工具，正常运行时禁止它与`collection/daily_incremental_collector.py`同时启用。

## 1只证券验收烟测

正式采集器内置默认关闭的`ACCEPTANCE_SMOKE`。首次在真实QMT验证生产生命周期时，临时设置：

```python
ACCEPTANCE_SMOKE = True
ACCEPTANCE_TARGET_TRADE_DATE = "20260828"
ACCEPTANCE_SYMBOLS = ("688449.SH",)
```

烟测在`after_init`立即执行，不等待15:30，只绕过sector全市场清单和schedule等待。下载、18路读取、心跳、两类锁、账本、staging、manifest、内部校验、原子发布、`SUCCESS`和游标均使用正式路径。烟测状态与正式状态隔离保存于：

```text
qmt_daily/acceptance_smoke/
qmt_daily_state/acceptance_smoke/
```

QMT重任务锁仍与正式任务共享。成功批次的manifest和`SUCCESS`均包含`acceptance_smoke=true`；同一烟测账本中目标日期成功后再次启动会直接短路。烟测完成并通过离线validator后，必须将`ACCEPTANCE_SMOKE`恢复为`False`，不要修改另外两个烟测常量。

## 首次运行前配置

1. 检查采集器顶部的 `OUTPUT_ROOT`、`STATE_ROOT` 和 `COLLECTION_START_TRADE_DATE`。当前起点为`20260829`，表示首个应采生产交易日从该日期之后的本地日历中取得；可行性run不冒充生产成功批次。
2. `collection/daily_incremental_collector.py`在采集前自行维护并核对`STATE_ROOT/trading_calendar.json`，不允许使用weekday替代。文件格式为：

```json
{
  "schema_version": 1,
  "market": "CN_A",
  "trade_dates": ["20260831"]
}
```

3. QMT人工登录后，只启用`collection/daily_incremental_collector.py`的“终端启动后自动运行”。`init`注册15:20日历、15:30采集和5分钟心跳调度；15:20后重启时`after_init`立即补做日历检查，15:30后日历成功则立即补采。

## 状态与目录

```text
artifacts/historical/qmt_kline/runtime/source/
├── staging/<run_id>/
├── failed/trade_date=YYYYMMDD/<run_id>/
└── completed/trade_date=YYYYMMDD/<run_id>/
    ├── universe.json
    ├── calls.jsonl
    ├── resources.jsonl
    ├── <period>_<adjustment>_batch_NNNNN.csv
    ├── manifest.json
    ├── manifest.sha256
    └── SUCCESS                       # 发布后最后生成

artifacts/historical/qmt_kline/runtime/state/
├── trading_calendar.json
├── ledger.json
├── heartbeat.json
└── locks/{daily.lock,qmt_heavy.lock}/owner.json
```

账本任务状态为`pending/running/failed/success`。只有18路、manifest、文件SHA、原子发布和最后的`SUCCESS`全部完成后，才推进`last_success_trade_date`。启动时遗留`running`会变为`failed`，后续按交易日由旧到新补采；失败尝试保留且新尝试使用新`run_id`。

离线验证命令：

```powershell
& '<WINDOWS_DELIVERY_PYTHON_PATH>' -m historical.qmt_kline.validation.validate_daily_run '<completed-run-directory>'
```

验证器写入`validation.json`，不修改CSV。console仅供人工观察，不参与`SUCCESS`或验证判定。

## DAILY下游冻结链路

```text
Windows QMT内置Python：仅采集 → completed source run
Windows Delivery专属venv：源验证 → Delivery v3 / Parquet / universe / manifest / SHA / coverage → SFTP sender
Linux sshd/SFTP server：接收落地sealed Delivery（不是Python Importer）
Linux Importer专属venv >=3.12：写前安全校验 → 一次映射/revision/INSERT → 一次精确reconcile → PUBLISHED → 轻量证据audit → ACK_READY
正式自动ACK流程：Windows校验ACK后将run标记为交付完成
```

实机能力结论为`QMT_DIRECT_PARQUET = UNSUPPORTED_CURRENT_ENVIRONMENT`，直接原因是QMT内置Python缺少`pyarrow`。不向QMT额外安装该依赖；QMT固定负责采集和本地原始封存，Windows外部Python固定负责Parquet/ZSTD转换、转换校验、manifest、SHA-256和SFTP。当前正式completed批次的CSV属于不可变源证据，外部转换程序可直接读取，但CSV不是正式传输格式。能力探针仅作为证据/诊断工具保留，正式链路不依赖它。

三侧必须使用独立runtime，具体版本/依赖/入口/安装模板见[三环境合同](../../docs/historical/qmt_kline/20260831_QMT_DAILY_PYTHON_RUNTIME_BOUNDARIES.md)。QMT采集器自身显式使用pandas，沿用QMT兼容版本，不要求其安装外部`qmt-delivery` extra或升级到3.12。外部B/C按完整项目包正式安装时受`pyproject.toml >=3.12`约束；现有Windows 3.10.11仅是开发测试证据。`<WINDOWS_DELIVERY_PYTHON_PATH>`必须指向获批B专属venv；Windows程序通过封口文件消费采集结果，不import QMT进程状态、不执行Linux Importer。

开发库`qmt_history_dev`的8张MergeTree物理表已实际建立；真实DAILY物理入口固定为`ClickHouseDailyAdapter`，状态机为`RECEIVED → VALIDATED → LOADING → LOADED → PUBLISHED/FAILED`。只有按`run_id`完成完整reconcile才允许`PUBLISHED`；ACK由Adapter之外的已授权自动编排校验证据后发布。Serving/View仍不在首次Raw导入范围。

DAILY跨run lineage已冻结：revision只表示业务内容版本；相同内容跨run复用revision，但每个新run仍写入自己的Raw审计行。Delivery v3将采集端每route的empty/missing证据纳入manifest SHA，实际返回行全部进入Raw，完整frozen universe进入snapshot。universe suffix/sector/count派生和ledger `NOT_RUN/PASS/FAIL`已冻结并离线测试。真实ClickHouse 26.4.2.10读写兼容性保持`VERIFIED`。人工端到端闭环、正常增量性能canary及首个无人值守真实交易日均已通过；首个无人值守批次5293746行、精确对账零差异，`SUCCESS → DELIVERY_CONFIRMED=759s`。2026-09-07远程主机真实无人值守批次已完成ACK闭环，用户确认全自动日增验收完成并收尾，现有自动化继续运行。

真实SFTP阶段已于2026-08-29使用1只烟测批次通过：18文件、954行、188181字节，Windows与Linux的manifest SHA-256一致，Linux结果为`LINUX_TRANSFER_VALIDATION_PASS`。该结论只覆盖传输与Linux落地完整性，不包含ClickHouse、`PUBLISHED`或ACK。证据见[QMT DAILY SFTP实机验收记录](../../docs/historical/qmt_kline/20260829_QMT_DAILY_SFTP实机验收记录.md)。
