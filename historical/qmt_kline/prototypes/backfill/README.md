# 九只持仓历史回填：首轮探测原型

## 最新待执行：连续月窗口（MONTH_CHECK）

已预填长电科技 600584.SH，2024-03-07 至 2024-04-06（两端包含，按 QMT 指数交易日筛选）。一次启动，按交易日串行处理，每日 18 路，每路写文件后释放内存。此次验证的是逐日小块连续运行，不是一次把整月载入内存；不会进行 SFTP 或入库。固定起点、上市日门禁、VIP 独立锁及原有资源检查保留，普通 QMT 日增不动。

先运行桌面 watch_backfill_probe.ps1，看到 OK 后，将本目录 PROTOTYPE_holdings_probe.py 全部内容覆盖远程 VIP QMT 的资源探测策略并保存、运行。控制台应出现 mode=MONTH_CHECK。参数已写好，无需手改；原基线报告仅适用于 VIP 进程未重启的情况。

等待最终 RANGE_SURVEY_REPORT 和 RANGE_SURVEY_STATUS，之后 Ctrl+C 结束外部观察。总报告路径仍在 range_survey_<唯一编号>/report.json，包含每日样本、待处理任务、资源指标及 daily_review（行数、活动异常、分钟与日线汇总差值）。把总报告回传；不必逐日复制子报告。空日或短日标为待复核，不猜停牌、不补造 K 线。成交额差值原样记录，不宣称精确一致。300 秒整体检查及单次 API 返回后 60 秒检查保留，并非强制中断卡住的 API。

本地 24 项测试及 Python 3.6 语法检查通过后交付，远程结果待回传。下文为历次配置记录，以本节为准。

## 当前待执行：固定起点合并质量验证（FIXED_START_CHECK）

最新脚本预填FIXED_START_CHECK，统一20240307，九只使用已回传上市日期取较晚者；每只请求起点后前三个真实交易日，共27个证券日期任务、最多486路。规划按SH/SZ/BJ参考指数查询日期，相同市场同一起点只查一次；不重复上市信息或逐年边界探测。跨日执行固定起点不变，下载前每次检查日期不早于任务起点及上市日。

本轮复用逐日有界读取，不是较大窗口容量验收。先把已发现的分钟占位问题在授权范围起点排查清楚，避免扩大无效数据采集；无异常后不再重复这种边界检查，进入正式分块与连续窗口验证。

总报告每条非空路线增加activity：非零成交行数、平价零成交行数、OHLC/volume/amount汇总，以及suspected_close_only_placeholder/needs_review。复现的2003分钟模式会标记待复核，不因格式正确就视为真实；启发式命中不是自动判定造假或直接删数据。零成交非空分钟也标待复核，empty/missing仍保留。非有限数值、OHLC关系错误、负成交量/额则停止；时间、证券与重复键检查保留。分钟与日线汇总可从同日同复权报告对照，浮点误差和单位差异需按字段合同核查，不能仅看pass。

先启动原外部监测看到OK，再将最新脚本复制至VIP QMT保存运行；无需改参数，普通QMT日增不动。最终仍打印RANGE_SURVEY_REPORT/RANGE_SURVEY_STATUS。回传总report.json即可先核查27项；所有原始CSV及events保留用于必要复核。全程300秒及资源门槛不变，无14:00限制；出现异常停止并记录未完成任务，不自动重试。未传SFTP，未写ClickHouse，不算正式回填完成。

最新起点规则：任务统一固定2024-03-07，不随多天执行/重试/恢复滚动。每只取固定起点与上市日较晚者，18路一致，collected_at仍记真实采集时间。此前“随实际执行日期核定起点”作废，后续脚本须读取冻结任务配置；旧诊断原型暂不继续运行。

最新用户决定：全部18路统一最近30个日历月（两年半），取代此前三年范围。下一轮用一个预填脚本合并九只起点窗口、真实性及资源检查，仅对异常样本追加测试，不再逐年探索最早权限边界。旧LISTING_AUDIT不具备新门禁，暂不继续运行；详见计划文档顶部。

最终用户范围：六周期含日线、三复权共18路统一最近三年；上市不足三年从上市日起。此前更早历史探测只留诊断用途，不再执行；下一轮须实现全18路三年范围门禁。详见计划文档顶部最终范围。

最新用户决定：分钟线按官方VIP最近三年回填，15m/30m/1h随5m基础数据采用相同范围，日线另定。此前超三年分钟边界探测到此结束；当前LISTING_AUDIT只保留历史诊断用途，不再作为下一轮执行配置。正式采集须先实现三年范围门禁，具体冻结规则见计划文档顶部。

当前验收更正：2003年原始分钟CSV呈现前240行平价零成交、仅收盘集中全天成交且高低价不符日线。既有pass只涵盖格式/键检查，不代表真实分钟行情；不可将此前上市日起点用于正式分钟回填。先做内容质量和VIP三年范围验证，见计划文档最新更正。

## 当前配置：上市附近与中芯国际空样本复核（LISTING_AUDIT）

最新脚本已预填LISTING_AUDIT，取代之前RANGE_SURVEY默认配置。先运行外部监测，OK后运行VIP脚本，普通QMT日增不动。所有参数预填，无14:00截止，资源及300秒整体检查保留。

1. 使用内置C.get_instrumentdetail读取九只证券的ExchangeID、InstrumentID、InstrumentName、OpenDate、CreateDate、ExpireDate。官方说明 https://docs.thinktrader.net/pages/fd9cbd/ 将OpenDate定义为股票IPO日期；它是数据源元数据，不等于已由交易所公告核验的代码沿革。
2. 对有效OpenDate查询前7至后14自然日的指数交易日期，选日期前最多2个、日期起最多3个，共每只最多5个交易日。无效/缺失OpenDate列入unresolved_metadata，不猜测、不因此把该证券标为数据完整。IPO早于支持范围或尚未发生亦不发下载请求。
3. 对688981.SH额外复查20250904和相邻的指数交易日，分辨原空返回是否仍存在。并不自动归因停牌、权限或缓存。
4. 复用单日18路下载读取，新增原始导出行检查：qmt_symbol匹配、qmt_index格式合法且属于目标日、业务键无重复；保留合法09:30记录。失败阻止该路写为正常产物，并保留错误证据。尚未增加价格真实性、全部交易时段和OHLC关系审计，不能宣称完整数据质量通过。
5. 总报告含instrument_metadata、unresolved_metadata、planning_calls和每路线quality，仍用RANGE_SURVEY_REPORT/RANGE_SURVEY_STATUS标识最终结果，总文件夹仍为range_survey_开头。不要在中间子报告STATUS时结束监测。

读取元数据与短日期规划仅为轻量只读操作；实际下载仍使用VIP独立锁，普通QMT锁不变。上市附近空返回和来源日期不一致需继续核实，不把上市前空样本或旧代码覆盖简单解释为缺数。原始CSV仍保存在子目录，报告记录的哈希尚未跨机独立复核。此轮代码已完成离线验证，远程实测待用户执行。

## 当前配置：一次性九只历史范围抽样（RANGE_SURVEY）

用户要求合并测试，最新脚本已预填RANGE_SURVEY。九只股票分别探测20260904、20250904、20240904、20230904、20220905、20210906、20200907、20150907、20100906、20050905、20000904，共99个证券日期任务，每任务18路，串行执行，不一次读入多年数据。所有日期仍由指数日期列表核验，不以星期推算交易日；个股日期为空保留证据。普通QMT日增始终保持运行，VIP独立锁不变。

这是范围抽样，不是精确边界搜索。每路汇总earliest_returned_sample、nonempty_dates、empty_or_missing_dates，exact_boundary_proven固定为false；上市前、停牌、代码变更和权限造成的空样本未分类，不能用空样本认定最早边界。早于2000或样本之间仍未知；实际边界需在本轮结果基础上查上市日期与相邻窗口，不承诺一次抽样能证明连续全覆盖。

先启动原外部监测，看到OK后复制运行最新VIP脚本，无需修改参数。每个任务独立封口，整轮共享300秒资源检查预算；超过上限或API失败停止后续任务并保存pending_tasks，不自动重试、不清缓存。此版本记录进度但尚不自动续跑未完成项。每任务18路返回不代表空样本已解决。网络速度、主机负载和日历可用性决定能否在一轮完成99项。

最终以RANGE_SURVEY_STATUS为准，不在第一个子任务STATUS时结束监测。回传RANGE_SURVEY_REPORT指向的总report.json，内含精简的99项样本、资源统计和每路覆盖概况，子报告/CSV留在各自probe目录。尚未实机运行这一模式，不做SFTP或ClickHouse写入。

当前规则更正（2026-09-07）：已取消探测脚本14:00硬截止。下文历史记录中的14:00/13:45限制不再适用。VIP与普通QMT独立，普通日增保持运行；仍需启动外部监测，保留整机资源门槛、单调用60秒返回后检查及全程300秒检查。当前没有自动识别日增繁忙并暂停回填的功能，不据此承诺共享主机资源完全无影响。

## 当前执行配置：约三年前单日样本

最新脚本预填HISTORICAL_DAY、600584.SH、20230904，用户无需手改参数。外部监测启动OK后，在VIP QMT运行。先在VIP独立锁和资源检查下调用QMT交易日历，000001.SH必须明确返回目标日才执行下载；600584.SH日期列表仅作证据，空列表不阻止下载；不修改普通日增日历，日历失败即停止。仍限制14:00前调用、单次60秒返回后检查、全程300秒检查，不暂停普通QMT日增。

目标为验证约三年前一天的实际可用性，不证明全年连续覆盖或最早历史边界；空返回保留核查，不能当作权限截止。实际网络下载与缓存命中仍需调用证据支持。实机执行尚未完成。结束以STATUS为准，回传REPORT路径的report.json；建议同时保留events.jsonl供下载耗时检查。后续通过后再探测更早样本。

## 历史阶段配置：长电科技连续五日（已完成）

当前脚本已预填FIVE_DAYS，600584.SH，20260831、20260901、20260902、20260903、20260904。此配置取代上一轮HOLDINGS_DAY默认配置，无需用户修改参数。五个日期全部通过已观察日历检查才开始下载；逐日独立运行、输出和VIP锁，每日18路，整体最多90路。全序列300秒检查与14:00前调用限制保留，SDK阻塞仍只能返回后检查。普通QMT日增不动。

先用原命令启动外部监测看到OK，再运行VIP策略。最终以FIVE_DAYS_STATUS为整轮结束标志，不要在第一个单日STATUS时关闭监测。回传FIVE_DAYS_REPORT路径里的总report.json；它内含五个子报告及资源极值，可比较逐日趋势。当前仅离线测试，实机五日尚未执行。

最新运行配置（用户要求直接预填）：脚本现为 `MODE="HOLDINGS_DAY"`、`TARGET_DATE="20260904"`、`EXTERNAL_MONITOR_READY=True`。复制后无需修改参数，先启动外部监测看到OK，再在VIP QMT手动运行一次。以下早期BASELINE默认及手动改参数说明仅作历史阶段参考；当前文件启动会实际执行九只单日下载。监测标志不是自动存活检测，14:00时间门槛和资源保护仍生效。

当前资源基线和长电科技单日18路已完成远程运行并复核报告元数据；九只逐只单日模式已实现、待远程实测。多日窗口、历史深度探测、自动交付和入库尚未实现，不是正式回填采集器。

## 文件

- `PROTOTYPE_holdings_probe.py`：在远程 VIP 模拟盘 QMT 内加载，`after_init` 仅执行一次，不注册调度。默认 `BASELINE`，不调用行情接口。
- `test_holdings_probe.py`：FakeContext 离线验证，不连接 QMT。
- `../../../../deploy/historical/qmt_kline/windows/backfill_resource_baseline.ps1`：Windows 外部只读资源观察入口，不停进程、不修改任务、不读取凭据。

## 先做资源基线

1. 将本次文件与现有 `collection/daily_incremental_collector.py` 放在远程仓库对应目录。原型从该文件加载资源和行格式辅助函数，不调用其 `init/after_init`，不修改 DAILY 脚本。
2. 在远程确认 VIP 模拟盘的真实 PID 和缓存目录，勿将其他账户 QMT 进程当作目标。
3. 运行外部 PowerShell 入口，参数使用已核实的值：

```powershell
& 'D:\projects\pro\data-platform\deploy\historical\qmt_kline\windows\backfill_resource_baseline.ps1' -QmtProcessId <真实PID> -CachePath '<真实VIP缓存目录>'
```

4. 用户通过 UU 远程操作 QMT：可先保持全部默认参数直接运行原型，`CACHE_PATH` 为空时仍输出内存和输出盘基线，但状态明确为 `BASELINE_INCOMPLETE_CACHE_PATH`，缓存盘待核查。若已知真实目录再填写它。保持 `MODE = "BASELINE"`、`EXTERNAL_MONITOR_READY = False`，在 VIP QMT 中手动运行一次，无需更改日增策略或自动运行设置。
5. 输出位于 `artifacts/historical/qmt_kline/evidence/backfill_probe/<run_id>/`，检查 `report.json` 与 `events.jsonl`。默认基线只证明采样当时满足门槛，不证明历史下载容量安全。

2026-09-07 补充：用户已提供安装目录 `datadir` 的文件夹截图，脚本现已预填该路径。可保持默认参数再次运行 BASELINE，核对缓存盘余量；上述缓存路径留空的降级行为仍保留。

## 运行拓扑与单只单日操作（已纠正）

用户明确：回填运行于 VIP QMT，日增运行于另一个普通 QMT。两个客户端进程独立，普通 QMT 日增保持正常运行，无需停止或恢复它。此前有关暂停日增、共用进程重任务锁以及日增回收该锁的说明作废。

探测使用独立的 `runtime/backfill_vip_state/locks/qmt_heavy.lock`，只防止多个 VIP 探测同时运行，不读取或修改普通 QMT 的锁。已观察交易日历仍从日增状态中只读读取，不推进其游标。同一 Windows 主机的整机内存、磁盘、CPU 和网络仍共享；以后接入 ClickHouse 时还需串行协调分区写入。独立客户端不等于主机资源完全隔离。

1. 普通 QMT 日增及交付服务保持正常运行。将最新探测代码替换到 VIP QMT，保持一次性手动运行，不设置启动后自动运行。
2. 将最新 `deploy/historical/qmt_kline/windows/watch_backfill_probe.ps1` 放到远程桌面，用下面命令启动监测；看到 OK 后保持窗口打开。它只观察基线报告中的 VIP 进程，不控制任何QMT或任务。
3. 在 VIP 探测策略中设置 `MODE = "SINGLE_DAY"`、`TARGET_DATE = "20260904"`、`EXTERNAL_MONITOR_READY = True`，保持 `SYMBOL = "600584.SH"`，保存后重新运行一次。日期必须已存在于日历且早于当天；当前首轮保守限制在14:00前启动和调用，建议13:45前开始，为共享主机上的日增预留资源。
4. 三个基础周期下载、18路读取均串行执行；不传SFTP、不写库。超过单次60秒或任务300秒仅在调用返回后停止后续工作，不是SDK硬超时。
5. 结束后停止VIP探测策略，将MODE恢复BASELINE、EXTERNAL_MONITOR_READY恢复False，监测窗口Ctrl+C退出。回传report.json、events.jsonl和monitor_*.jsonl，至少先回传控制台最终状态。普通QMT日增全过程保持运行。

```powershell
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "$env:USERPROFILE\Desktop\watch_backfill_probe.ps1" -BaselineReport 'D:\projects\pro\data-platform\artifacts\historical\qmt_kline\evidence\backfill_probe\probe_674f0b3b10594eb384b611c4f6ac031e\report.json'
```

如果桌面重定向，按实际路径替换。监测绑定基线中的主机、PID及进程启动时间，VIP QMT重启后需重做基线。它每5秒记录内存、盘余量和句柄数；五分钟后提醒人工复核，不自动强杀进程、不自动暂停采集。

出现资源告警或VIP调用卡住时，不启动更多回填工作，回传日志；不要删除VIP锁重试，也不要操作普通QMT日增。共享资源竞争仍需现场观察和后续容量验证。当前已有锁一律不抢占；进程异常退出后的VIP锁需核实原调用已结束后再处理。

外部监测只完成语法检查，待目标机实测。离线测试已验证普通QMT重任务锁存在时VIP单日探测能独立执行，且普通锁内容不变；这不代表大量历史下载不会影响主机资源。

## 下一轮：九只逐只单日

普通QMT日增保持运行。复制最新探测代码到VIP策略，重新启动原有PowerShell监测；若VIP进程未重启，可继续使用之前的BASELINE报告。看到OK后设置：

```python
MODE = "HOLDINGS_DAY"
TARGET_DATE = "20260904"
EXTERNAL_MONITOR_READY = True
```

HOLDINGS_DAY使用固定九只HOLDINGS列表，忽略单只SYMBOL选择。仍要求14:00前调用，整体300秒上限不变，SDK超时仍只能在返回后检查。脚本串行执行每只的3个基础周期下载和18路读取，再进入下一只；不并发，不同时持有九只DataFrame。

总目录控制台会打印REPORT路径。每只证券有自己的子目录和symbol_report.json，顶层report.json记录162路证据、completed_symbols、pending_symbols、每只耗时、总行数和资源采样最大/最小值。每只完成后刷新顶层报告；中途失败停止后续股票并记录failed_symbol，不自动跳过失败继续跑。空/missing仍作为待核查证据，并不等同于接口异常，completed_symbols只表示该证券的请求与落盘步骤完成，不表示历史完整。

控制台逐只打印SYMBOL_START和SYMBOL_DONE。最终PROBE_COMPLETE_REQUIRES_REVIEW后可Ctrl+C结束外部监测，回传顶层report.json。输出只在evidence目录，不发送SFTP、不写ClickHouse。该原型重启会创建新run，不提供正式断点续传；历史任务恢复仍属后续实现。

本次9个离线用例通过，包括162路串行执行、空返回保留、第二只失败后不再调用后续证券、普通日增锁不受影响。脚本通过纯ASCII及Python3.6语法检查，不替代远程运行兼容性验收。

## 离线验证

```powershell
python -m pytest historical/qmt_kline/prototypes/backfill/test_holdings_probe.py -q
```

2026-09-07 本地 Python 3.10.11 开发环境：9 passed。这不是远程 QMT 内置环境兼容性、资源容量或 Linux 入库验收。QMT 控制台会输出 BASELINE、REPORT 路径和 STATUS；用户可回传 report.json 或对应控制台文本。

### 一年前样本复核与下一步（2026-09-07）

用户回传report.json和events.jsonl文本，run_id=probe_691df83fab7241239eaa3be4ea2eb3e8，600584.SH，20250904。两个日历请求均确认目标日期，三个基础周期下载调用和18路读取均返回，报告18路共954行、128260字节，无empty/missing，首末日期均为目标日期；总耗时0.7930673秒，三个下载调用分别约0.016745、0.017335、0.016511秒。资源采样最大工作集885301248 bytes，约844.29 MiB。调用记录与报告支持该单日样本可获取，不证明网络下载量、全年连续覆盖或三年容量。CSV未回传，文件哈希和逐行质量仍未独立实核。

下一轮已预填20240904，同一股票、同样单日18路和资源门槛；待VIP实机运行。用户无需手动修改参数，普通QMT日增继续运行。仍按先启动外部监测、再启动探测执行，若已到14:00则改在下一可用窗口测试，不绕过时间门槛。

### 20240904前置检查修正（2026-09-07）

run probe_cf422858299c4f65a9775ad55ca524e1：指数日期列表为[20240904]，个股为[]，0.228秒后停止，routes为空，没有开始下载。旧代码错误地把下载前的个股K线日期列表作为请求历史数据的必要条件。官方内置接口说明：https://docs.thinktrader.net/pages/fd9cbd/ ，get_trading_dates定义为指定个股/合约/指数K线日期列表。

已用相同指数有日期、个股空列表的FakeContext复现原错误，再修改为指数日期仍阻塞核验、个股空列表保留证据但允许单日有界下载；API异常和无效日期格式仍停止。未认定空列表来自本地缓存缺失、停牌或权限范围，实际原因需此次下载/读取进一步区分。旧FAILED证据保留，不改为成功。最新脚本继续预填600584.SH、20240904，用户直接替换后运行；普通QMT日增不动。回传report.json和events.jsonl。回归用例覆盖原失败路径，完整15用例待本轮验证结果记录。

### 下一轮预填配置（2026-09-07）

HISTORICAL_DAY、600584.SH、20230904，配置及Python3.6语法检查通过。仅修改目标日期，保留指数日期核验、个股日期空返回证据、VIP独立锁、资源和耗时检查；不设14:00截止，不影响普通QMT日增调度。待用户启动外部监测后在VIP QMT运行并回传report.json、events.jsonl。本日期略早于当前日期三周年，仅作约三年前样本；即使返回为空，也不能单点推断三年权限边界，需继续核查附近日期和实际返回。
