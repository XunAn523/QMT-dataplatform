# QMT 分频可行性探针（PROTOTYPE）

本目录提供三份相互独立、完整、自包含、可丢弃的一次性 QMT 内置 Python 探针。它们用于补全 DAILY、WEEKLY、MONTHLY 三项可行性实测证据，不是生产采集器，不含运行时任务模式、调度、循环、线程、守护、游标、企业微信、SFTP 或 ClickHouse。

截至 2026-08-29，DAILY 1只、18路QMT功能冒烟已真实完成并得到`VALIDATION_PASS`；当前DAILY脚本已冻结为5555只全市场待运行配置，但尚未运行全市场。正式状态仍为：

```text
GO_DAILY       = NOT_RUN
GO_WEEKLY      = NOT_RUN
GO_MONTHLY     = NOT_RUN
OVERALL_STATUS = NOT_RUN
```

旧 5216 只、24 路结果仅是历史辅助性能证据，不能代替 5555 只的三个正式测试。`PROTOTYPE_COMPLETE` 只表示探针控制流正常结束，不表示 `VALIDATION_PASS`，更不表示任何 GO。

实施准入按任务范围独立：

```text
DAILY_IMPLEMENTATION_GATE   = GO_DAILY == GO
WEEKLY_IMPLEMENTATION_GATE  = GO_WEEKLY == GO
MONTHLY_IMPLEMENTATION_GATE = GO_MONTHLY == GO
FULL_24_ROUTE_GATE          = GO_DAILY == GO && GO_WEEKLY == GO && GO_MONTHLY == GO
```

WEEKLY、MONTHLY的`NOT_RUN`不阻塞DAILY；但DAILY先GO只能实施和承诺每日18路，不能宣称完整24路可用。

## 三份固定任务脚本

| 任务 | 脚本 | 基础下载 | QMT 原样读取 | 默认标签前缀 |
|---|---|---|---|---|
| DAILY | [`PROTOTYPE_full_market_feasibility.py`](./PROTOTYPE_full_market_feasibility.py) | 目标日 `1m/5m/1d` | `1m/5m/15m/30m/1h/1d × none/front/back`，18 路 | `daily_full_` |
| WEEKLY | [`PROTOTYPE_full_market_weekly_feasibility.py`](./PROTOTYPE_full_market_weekly_feasibility.py) | 完整已结束交易周范围内 `1d` | `1w × none/front/back`，3 路 | `weekly_0001_` |
| MONTHLY | [`PROTOTYPE_full_market_monthly_feasibility.py`](./PROTOTYPE_full_market_monthly_feasibility.py) | 完整已结束交易月范围内 `1d` | `1mon × none/front/back`，3 路 | `monthly_0001_` |

每份脚本第一行都是 `#coding:gbk`，并保持源码纯 ASCII；中文板块名用 Unicode 转义。每份脚本都有完整 QMT `init/after_init/handlebar` 入口和完整采集逻辑，不导入其他原型或自定义模块。`TASK_KIND` 只是产物身份字段，不用于运行时切换路线。不要把编码声明改为 UTF-8。

表中的DAILY“3个基础周期”和“18条route”是合同种类数，不是FULL_MARKET实际QMT API调用次数。对`symbol_count`只证券、批大小`READ_BATCH_SIZE`：

```text
download logical calls = symbol_count × 3
read logical calls = ceil(symbol_count / READ_BATCH_SIZE) × 18
```

因此5555只、批大小10时，DAILY预计为16665个download logical calls和10008个read logical calls；重试attempt另计，不能把3和18描述成全市场实际调用次数。

探针对 QMT 返回值只增加 `qmt_symbol` 和 `qmt_index` 两个溯源列，然后原样 CSV 序列化。周期合成和 `none/front/back` 复权均由 QMT 的 `get_market_data_ex` 返回；探针不聚合、不复权、不填充、不改行情值。

## 人工配置与安全顺序

三项都必须新建独立 QMT 策略，禁止勾选自动运行。每次只运行一个全市场重任务；同一 QMT 上 DAILY、WEEKLY、MONTHLY 必须串行，通过人工排程避免重叠。

DAILY 1只冒烟已经完成。当前脚本顶部已冻结为以下全市场待运行配置：

```python
RUN_LABEL = "daily_full_20260828_v1"
TARGET_START_DATE = "20260828"
TARGET_END_DATE = "20260828"
RUN_SCOPE = "FULL_MARKET"
UNIVERSE_SOURCE = "sector"
SYMBOL_LIMIT = 0
READ_BATCH_SIZE = 10
ALLOW_FULL_MARKET = True
FULL_MARKET_CONFIRM = "I_CONFIRM_DAILY_FULL_MARKET_5555"
```

WEEKLY 必须显式配置一个已经结束、位于同一 ISO 周内的起止日期；MONTHLY 必须显式配置一个已经结束、起止日期位于同一自然月内的范围。完整交易周/月仍需操作员结合交易日历人工确认。MONTHLY 不允许跨月，三个脚本都不下载 120 日历史。

DAILY本次使用有边界的历史实测升载豁免，执行顺序固定为：

```text
离线测试
→ 1只QMT功能冒烟
→ 冻结5555只清单和停止阈值
→ 直接执行5555只每日18路全市场测试
→ 离线验证
→ 无数据证券证据分类
→ 判定GO_DAILY/CONDITIONAL/NO-GO
```

1只冒烟只确认编码、QMT接口、18路、JSON/JSONL/CSV、重试、资源采样和验证器兼容性，不用于估算性能。允许从1只直接进入5555只，是因为当前环境已有同机、同国金QMT、同网络和磁盘的5216只旧24路真实运行，新DAILY只有18路，并固定沿用`READ_BATCH_SIZE=10`、专用QMT和盘后人工观察。这是有边界的升载豁免依据，不是5555只性能实测。

使用 QMT 板块清单时设置：

```python
UNIVERSE_SOURCE = "sector"
SECTOR_NAMES = (u"\u6caa\u6df1A\u80a1", u"\u4eac\u5e02A\u80a1")
```

任一板块为空会失败。DAILY全市场必须同时满足以下解锁配置：

```python
RUN_SCOPE = "FULL_MARKET"
RUN_LABEL = "daily_full_20260828_v2_final"
UNIVERSE_SOURCE = "sector"
SECTOR_NAMES = (u"\u6caa\u6df1A\u80a1", u"\u4eac\u5e02A\u80a1")
SYMBOL_LIMIT = 0
READ_BATCH_SIZE = 10
ALLOW_FULL_MARKET = True
FULL_MARKET_CONFIRM = "I_CONFIRM_DAILY_FULL_MARKET_5555"
EXPECTED_UNIVERSE_COUNT = 5555
EXPECTED_UNIVERSE_SHA256 = "fe992c75110fcc17f6afdf2c8c26ce73637af4044b97692d7733378c4c98d974"
SCALE_WAIVER_BASIS = "historical_5216_symbols_24_routes_same_environment"
STOP_THRESHOLDS_APPROVAL_STATUS = "APPROVED"
PROCESS_HANDLE_POLICY = "OBSERVE_ONLY"
HANDLE_POLICY_BASIS = "v1_resource_stop_plus_repeat_unique_and_fixed_18_route_diagnostics"
STOP_THRESHOLDS = {
    "qmt_unresponsive_seconds": 120,
    "min_available_memory_bytes": 8 * 1024**3,
    "max_current_working_set_bytes": 4 * 1024**3,
    "max_peak_working_set_bytes": 6 * 1024**3,
    "max_process_handle_count": None,
    "min_disk_free_bytes": 100 * 1024**3,
    "max_consecutive_final_failures": 3,
    "max_batch_seconds": 60,
    "max_task_seconds": 8 * 60 * 60,
    "stop_on_resource_sampling_error": True,
    "stop_on_evidence_write_error": True,
}
POST_COLLECTION_COOLDOWN_OFFSETS_SECONDS = (0.0, 0.5, 1.0, 2.0, 5.0, 10.0, 30.0, 60.0)
STABILITY_ACCEPTANCE_APPROVAL_STATUS = "APPROVED"
STABILITY_ACCEPTANCE = {
    "download_recovered_retry_rate_max": 0.005,
    "read_recovered_retry_rate_max": 0.005,
    "download_final_failures_required": 0,
    "read_final_failures_required": 0,
}
```

实际合并去重清单必须恰好5555只且SHA-256与冻结值相同，两个板块都必须存在且非空。市场清单变化时必须重新封口和批准，不能为通过门禁静默改数量或SHA。输出目录已存在时脚本拒绝覆盖。除全市场解锁字段外，不得同时改变日期范围、最大重试、等待时间或封装方式。

更换服务器、QMT/券商版本且接口行为变化、网络/磁盘/数据目录，显著改变批大小或读取范围，改变并发、序列化格式或物理封装，历史证据不可确认，或1只冒烟出现新资源/稳定性异常时，本次豁免失效，必须重新评估升载方案。WEEKLY、MONTHLY是否采用类似豁免，本轮不决定，也不继承DAILY依据。

最终DAILY v2的QMT无响应时长、Windows可用内存、当前/峰值工作集、磁盘余量、连续最终失败、单批耗时、任务硬截止及资源采样/证据写入失效条件已经批准并冻结为上述数值。只有`max_process_handle_count=None`是经诊断证据支持的显式批准值；其他阈值的`None`、空值、待批准值或不完整快照仍会在下载前拒绝启动。

探针在每次资源采样后执行已批准的内存、当前/峰值工作集、磁盘和采集任务时长检查，在每批结束后检查单批耗时，并按连续最终失败阈值停止后续工作。`process_handle_count`仍在每个资源样本中记录并维护真实峰值及位置，但属于`OBSERVED_OPERATIONAL_METRIC`，不因绝对数量触发STOP或`VALIDATION_FAIL`。若QMT实际因句柄资源耗尽而卡死或崩溃，任务仍无法完成正式验收。同步QMT API调用若自身阻塞，Python无法在调用内部强制打断；`qmt_unresponsive_seconds`只能在调用返回后判定超限，阻塞期间必须由操作员人工观察。

18路采集结束后立即冻结`collection_completed_at`和`collection_wall_seconds`，然后在不调用任何QMT行情API的前提下，按累计偏移`0/0.5/1/2/5/10/30/60`秒被动采样。正式6小时GO和8小时硬截止只使用`collection_wall_seconds`；`post_collection_observation_seconds`单列，`total_wall_seconds`包含该约60秒观察期。

DAILY首轮全市场稳定性接受线也在运行前冻结：download和read分别以`recovered_retry_successes / logical_calls`计算，二者均不得超过`0.005`，且各自最终失败必须为0。两个调用类型独立计算分母，不合并。0.5%是预批准的运行完成后GO稳定性子门禁，不是运行时停止阈值，也不是由1只冒烟线性推导得到；SMOKE_1不应用该比例判定，WEEKLY/MONTHLY不继承本门槛。

## 统一人工可读实时进度日志

DAILY、WEEKLY、MONTHLY三份探针使用相同的console日志合同，后续正式三类采集脚本也必须沿用。console只供操作员实时观察；`summary.json`、`calls.jsonl`、`resources.jsonl`仍是权威机器证据，验证器不读取console，console不得参与`VALIDATION_PASS`或GO计算。

固定节流为：下载每100只及周期结束打印一次，读取每25个batch及route结束打印一次，资源随既有采样每100个read batch及route结束低频打印。禁止逐证券或逐正常batch打印。日志只读取已有计数和已有资源样本，不增加QMT调用、资源采样、路线、重试或行情处理。

主要事件及格式示例：

```text
[qmt-feasibility][INFO][START] task=DAILY run_label=daily_full_... run_scope=FULL_MARKET target=20260828:20260828 expected_universe_count=5555 read_batch_size=10 route_count=18
[qmt-feasibility][INFO][UNIVERSE] actual_count=5555 sha256=fe992c... source=sector full_market_gate=PASS
[qmt-feasibility][INFO][STAGE] name=base_download period=1m state=START
[qmt-feasibility][INFO][DOWNLOAD_PROGRESS] period=1m completed=100/5555 percentage=1.80% elapsed=... average_rate=... recovered_retries=0 final_failures=0
[qmt-feasibility][INFO][READ_PROGRESS] period=1m adjustment=none batches=25/556 symbols=250/5555 percentage=4.50% route_elapsed=... total_elapsed=... recovered_retries=0 final_failures=0
[qmt-feasibility][WARN][RETRY] call_type=download period=1m adjustment=None symbol=... batch=None batch_index=None attempt=1/2 error=...
[qmt-feasibility][ERROR][FINAL_FAILURE] call_type=read period=1m adjustment=none symbol=None batch=... batch_index=... attempt=2/2 error=...
[qmt-feasibility][WARN][RESOURCE] stage=route_batch available_memory=... current_working_set=... peak_working_set=... handles=... disk_free=... near_threshold=...
[qmt-feasibility][STOP][THRESHOLD] reason=resource threshold breached: ...
[qmt-feasibility][INFO][COLLECTION_COMPLETE] task=DAILY run_label=daily_full_20260828_v2_final routes=18 collection_wall_seconds=...
[qmt-feasibility][INFO][HANDLE_COOLDOWN] offset=60.0s handles=... peak=... current_working_set=... available_memory=...
[qmt-feasibility][INFO][COMPLETION] task=DAILY run_label=... total_symbols=5555 completed_routes=18 collection_wall_time=... post_collection_observation=... total_wall_time=... max_handles=... handle_at_60s=... note=run_complete_!=_validation_pass
```

若以后增加ETA，必须标记为estimate，只用于人工观察，不能进入正式性能判定。以5555只、batch=10、18路计算，DAILY正常全市场预计产生168条下载进度、414条读取进度、约114条资源日志，另有约50条START/UNIVERSE/STAGE/COMPLETION行；无重试时合计约750行，不随每只证券或每个正常batch打印。

## get_market_data_ex句柄增长诊断

[`PROTOTYPE_diagnose_qmt_handle_growth.py`](../diagnostics/PROTOTYPE_diagnose_qmt_handle_growth.py)是独立、自包含、可丢弃的诊断策略，只用于隔离真实全市场运行中`1m/none`读取阶段观察到的句柄持续增长。它不导入三份正式可行性探针，不下载历史数据，不生成route CSV；其证据后来用于v2运行前合同修订，但诊断脚本本身不修改GO状态。

诊断使用已缓存的2026-08-28数据，先对固定10只证券重复调用100次，再对互不重复的10只batch最多调用150次。每次调用分别在API前、API返回后、数据检查后、`del`后、GC后及0.5秒等待后采样句柄和内存，只写`diagnostic.jsonl`与`summary.json`。若UNIQUE阶段至少20批后清晰复现每批20个以上句柄的线性增长，可提前结束；若达到诊断专用7500句柄、10GiB可用内存或4GiB当前工作集安全线，则保存已有证据并停止。这些数值只属于诊断，不回写DAILY `STOP_THRESHOLDS`。

在QMT中运行前必须确认新的唯一`RUN_LABEL`、冻结清单数量/SHA和输出目录不存在。运行完成后依据两个阶段的斜率以及`del/GC/wait`释放量判断更符合“每次调用”“新证券缓存”“Python引用”还是“延迟释放”；诊断脚本本身不直接给出GO或修改正式结论。

第一轮诊断的实际证据为：同一固定10只证券在同一`1m/none`路线重复100次时句柄没有持续增长；改用互不重复的新证券后，句柄约按每只证券增加3个，且`del`、GC及0.5秒等待后未见释放。该结果基本排除“每次API调用固定增加约30个句柄”，但不能证明资源只按证券建立。

[`PROTOTYPE_diagnose_qmt_handle_growth_routes.py`](../diagnostics/PROTOTYPE_diagnose_qmt_handle_growth_routes.py)是第二个独立、自包含、可丢弃的诊断策略。它从通过5555只数量和冻结SHA校验的清单中确定性选择排序后前40只，以10只一批，按正式DAILY顺序读取`6 periods × 3 adjustments`共18条路线；所有路线复用完全相同的40只证券，总计72次`get_market_data_ex`逻辑调用。它只验证同一证券切换period、adjustment或route后句柄是否继续增长，不下载数据、不生成CSV，也不提前给出根因结论。

第二个诊断只写`diagnostic_routes.jsonl`和`summary.json`，逐批记录API前、返回后、最小检查后、`del`后、GC后及0.5秒等待后的资源采样，并在每条路线结束时追加立即、GC后和2秒等待后的边界采样。自动分类仅允许`SYMBOL_ONLY_LIKE`、`ROUTE_DIMENSION_RELATED`、`PERIOD_DIMENSION_RELATED`、`ADJUSTMENT_DIMENSION_RELATED`、`MIXED_OR_INCONCLUSIVE`或`SAFETY_STOPPED`；这些是保守模式标签，不是“句柄泄漏已确认”。console仅供人工观察，不参与机器分类。

本诊断使用独立的7500句柄、10GiB最小可用内存和4GiB最大当前工作集安全线。该诊断已证明固定证券切换18路时不存在18倍线性累积且等待后存在明显回落。基于v1停止证据、重复/新证券诊断和固定40只×18路诊断，最终DAILY v2在运行前把handle正式修订为`OBSERVE_ONLY`；诊断阈值不写回正式探针，`GO_DAILY`仍为`NOT_RUN`，必须等待v2真实5555×18及离线验证。

## 运行产物合同

正常结束的运行目录包含：

```text
summary.json                 # 权威运行清单；不存在 manifest.json
universe.json                # 实际标的、板块数量、去重数量和 SHA-256
calls.jsonl                  # 每一次下载/读取 attempt
resources.jsonl              # 阶段和批次资源曲线
<period>_<adjustment>_batch_<n>.csv
PROTOTYPE_COMPLETE           # 仅 PROTOTYPE_RUN_COMPLETE
```

验证器另行原子写出 `validation.json`。正式生产设计中的 `SUCCESS` 不在本原型中使用。

`summary.json` 包含任务、目标范围、QMT 调用合同、实际路线、每批输入数量/哈希、返回/非空/空/缺失数量、行数、字段、文件名/字节/SHA-256、调用聚合、资源错误和计时。DAILY v2另含起始handle、实测最大handle及其时间/stage/period/adjustment/batch位置、采集结束handle、完整cooldown样本、60秒handle、峰值至60秒回落量/比例和描述性尾部趋势。它是唯一权威运行清单，不再创建内容重复的 manifest。

`calls.jsonl` 每行记录调用时间、任务、下载/读取类型、合同周期/QMT 周期、复权、单标的或批次 ID、批次序号/数量/SHA/首尾摘要、attempt、是否重试、开始时间、耗时、成功、错误类型/摘要及重试等待。批次不复制完整代码清单；完整清单只保存在 `universe.json`。汇总将首次成功、首次失败、重试恢复、最终失败、总 attempt、重试 attempt 和等待时间分开。

`resources.jsonl` 在运行开始、清单完成、每个基础周期下载后、每个路线批次、GC 后、正常结束及异常前采样。字段包括Windows可用内存、当前工作集、Windows进程峰值工作集、进程句柄数和磁盘余量。SMOKE_1下Windows API不可用时对应值为 `null` 并记录受控错误；但缺失正式资源证据会使验证失败，FULL_MARKET还会按批准的失效条件停止。

JSONL 每条记录立即 `flush`，以减少异常退出时的证据丢失；在每个基础下载周期、每个路线批次和运行结束时执行 `fsync`。这在证据及时性与每次系统调用开销之间取平衡。`summary.json`、`universe.json` 和完成标志使用临时文件、`fsync`、原子替换。CSV 写完后单独计时 SHA-256。

## 互斥计时边界

`summary.timing` 使用 `time.perf_counter()` 计算 wall time，并分别记录：

```text
universe_seconds
download_first_attempt_seconds
download_retry_attempt_seconds
download_retry_sleep_seconds
read_first_attempt_seconds
read_retry_attempt_seconds
read_retry_sleep_seconds
serialize_seconds
hash_seconds
metadata_seconds
collection_wall_seconds
post_collection_observation_seconds
total_wall_seconds
wall_seconds
accounted_seconds
unaccounted_seconds
```

下载/读取 attempt 不包含重试睡眠；CSV 的 `pd.concat + to_csv` 计入序列化，文件 SHA-256 单独计时；JSON/JSONL、清单和完成标志写入计入 metadata。DAILY的`wall_seconds`保留为`total_wall_seconds`兼容别名；正式性能判定只读取`collection_wall_seconds`，不能把cooldown算入6小时/8小时门槛。

## 离线验证

探针正常结束后，在普通项目 Python 环境执行：

```powershell
python historical/qmt_kline/prototypes/feasibility/PROTOTYPE_validate_full_market.py `
  D:\projects\pro\data-platform\artifacts\historical\qmt_kline\evidence\prototypes\full_market_feasibility\<RUN_LABEL>
```

验证器根据 `summary.task_kind` 严格检查 DAILY 18 路、WEEKLY 3 路或 MONTHLY 3 路，包括：全部文件可解析、完成标志真实语义、基础周期限制、文件清单/字节/哈希/行数/schema、溯源列、重复键、调用聚合可重建、资源字段、`19700101`、全零 OHLC、全零 OHLC/volume、空/缺失、周标签、合法月末标签、未来/越界/未完结月标签以及三复权键集合。FULL_MARKET DAILY v2还会从`resources.jsonl`重建handle峰值和位置、核对完整cooldown及60秒样本，并严格检查除handle数值外的资源硬门槛；handle具体高低不单独导致失败。验证器不读取console。

若QMT合法地返回空或缺失证券，可在运行目录中人工补入可选的`symbol_exceptions.json`并重新运行验证器；原始CSV和运行证据不得修改。文件顶层是数组，每只异常证券恰好一条，例如：

```json
[
  {
    "symbol": "000001.SZ",
    "target_start_date": "20260828",
    "target_end_date": "20260828",
    "classification": "SUSPENDED_ENTIRE_PERIOD",
    "evidence_reference": "QMT证券状态截图或权威清单编号"
  }
]
```

只接受`NOT_LISTED_YET`、`DELISTED_BEFORE_PERIOD`、`SUSPENDED_ENTIRE_PERIOD`、`NO_TRADING_DUE_TO_CONFIRMED_STATUS`，且周期必须精确匹配、证据引用非空。`PERMISSION_ERROR`、`UNKNOWN_EMPTY`、`PLACEHOLDER`、未列出的异常或冲突记录均阻止通过；多余记录会形成明确警告。该文件只能闭环合法空/缺失，不能豁免`19700101`、全零占位、最终失败、错哈希、错schema或错路线。

所有硬问题都会得到 `VALIDATION_FAIL`。验证器不会修改 CSV，不自动分类无数据证券，不更新 NOTES，也不计算或写入 GO。旧版产物会得到明确的 `legacy/incompatible contract` 失败，而不是被误当成新版证据。

离线合同测试不调用 QMT、网络或数据库：

```powershell
pytest -q historical/qmt_kline/prototypes/feasibility/test_PROTOTYPE_feasibility_contracts.py
```

## 状态和待批准门槛

DAILY 已冻结运行窗口 15:30–23:30、时间 GO 子门禁 6 小时、硬截止 8 小时；但仍必须完成真实 5555 只 18 路测试、数据质量、资源、重试和离线验证后，才能判定 `GO_DAILY`。

以下数值仍为 `PROPOSED/PENDING_APPROVAL`，本轮代码没有把它们固化成 GO 规则：

- WEEKLY 运行窗口和时间预算；
- MONTHLY 运行窗口和时间预算；
- WEEKLY、MONTHLY的恢复性重试率上限。

DAILY最终v2停止与观察合同已经批准并写入探针；这只解除静态运行门禁，不改变`GO_DAILY = NOT_RUN`。下一次唯一QMT运行是`daily_full_20260828_v2_final`真实5555只×18路，不再安排新的专项诊断或中间规模QMT运行。

WEEKLY/MONTHLY本轮只同步到安全的1只默认冒烟；是否获得独立升载豁免仍未决定。它们优先级较低，不阻塞DAILY的独立验证和后续`GO_DAILY`判定。

周/月窗口需要 QMT 盘后数据就绪时间、月末周五串行顺序、运维截止和补测空间作为依据；重试率需要多档实测分布和允许运维频率作为依据。不得看到全市场结果后反向放宽门槛。

周/月数据链路测试可使用已经结束的历史完整交易周或自然月，不必等待下一个真实周末或月底；这不等于真实周五/月末自动调度验收。

正式合同见[可行性判定方案](../../../../docs/historical/qmt_kline/20260828_QMT全市场24路K线采集可行性判定方案.md)，历史证据边界见[基线差异清单](../../../../docs/historical/qmt_kline/20260829_QMT分频可行性基线差异清单.md)。历史运行记录见 [NOTES](./NOTES.md)。
