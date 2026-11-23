# 北交所代码离线核对

## 首批正式入库准备（2024-03-07 日线）

`prepare_first_daily_batch.py` 以 QMT 当前 PUBLISHED、none 日线为唯一来源，准备起点当天全市场股票候选。仅接受目标证券资料中 type 1/8/9/11 的证券；不因当前退市状态丢弃历史行情。缺资料、质量标记非 valid、价格不合法等记录写入 held 清单，不伪造或自动修复。源证券重复、目标键重复、目标列结构改变会停止；同证券同日任何时刻存在目标记录都会产生碰撞清单，阻止直接追加。

输出源记录、候选、证券快照、目标当日数据备份、DDL/列快照、隔离清单和 SHA256 manifest。正式连接全部 SELECT，HTTP readonly=1，2 查询线程，512 MiB 查询内存上限。不会写库、重启服务或修改原文件。目标日备份不是整库备份，不授权整分区删除。`PREPARED_NOT_IMPORTED` 仅表示候选准备完成；执行前仍需重检目标/来源/DDL，进行 MergeTree 隔离演练和单写入者约束，未知结果的插入不能直接重试。Mac、权息、其他日期和周期不属于首批范围。

推送前 review：核对采集字段、发布状态选择、上海零点、UInt32/64 边界、Decimal 精度、重复证券、非零点目标碰撞、证券类型与只读限制。7 项本地测试通过：`python -m unittest discover -s historical/hikyuu/migration -p test_first_daily_batch.py -v`。服务器先单独 `sudo -v`，再执行 `python3 historical/hikyuu/migration/prepare_first_daily_batch.py`。

首批准备结果：`first_daily_batch_oc87mtjj`，5251 条，SH 2223 / SZ 2786 / BJ 242，held=0、目标日行数=0。候选 SHA256 为 `d7e461b595fb6078ae51956879a1d35fd3cc16bd124ca5edb2831f37685691a6`。49 个价格字段有舍入，金额截断合计 7.830000800；该结果尚未正式入库。

`first_batch_rehearsal.py` 固定本批源、证券、DDL、候选的已返回哈希，重新转换并验证全部 5251 条，生成价格误差明细，超过 0.0005 元停止。启动前只读重查正式 day_k DDL、分区/排序键及目标日空状态。复用独立容器测试路径，day_k 使用真实 MergeTree、同列类型、PARTITION BY market、ORDER BY (market,code,date)；临时磁盘和其他存储设置不复制正式配置，基础资料等其他表仍为 Memory。SQL 精确对账、active parts 行数校验及 Hikyuu 5251 条日线全量读回通过才记录成功。客户端超时 300 秒，容器在结束后清理，报告保留，正式连接仍强制只读。推送前 24 项回归检查通过；真实服务器演练待执行。运行：`python3 historical/hikyuu/migration/first_batch_rehearsal.py`。

服务器演练已通过：`qmt_isolated_roundtrip_nyghsiei`，5251 条 SQL/客户端全量相符，三个市场 active parts 计数相符，容器清理成功。49 个价格尾差最大绝对值 2E-14 元。

### 首批正式执行

`import_first_daily_batch.py` **会向正式 hku_data.day_k 追加该固定批次**，不运行 DDL、删除或覆盖。要求上述演练成功回执与候选哈希匹配，重查当前 PUBLISHED 源哈希、目标 DDL/时区/证券类型及未完成 mutation。当前 localhost HTTP 配置沿用 API 进程凭据，native 端口沿用已验证的 9000，不输出凭据。

执行目录为 `first_daily_production_20240307/run_*`，保存正式日线全表写前/写后快照、DDL、SQL与客户端验收报告。候选采用固定哈希，写入一次且关闭 async_insert，发送前将 query_id 和状态 fsync 到共享控制目录。重复运行：完整一致只验收；部分/冲突停止；曾尝试发送后目标为空也停止，不自动重发。没有自动删除或回滚，异常需要结合快照与 query_id 核查，不得手动清空发送标记后重试。`flock` 仅协调本脚本，不是数据库全局锁；执行期间避免其他程序向目标写入。全表快照受 20000 条返回上限保护，仅适用于当前首批，不是后续大批量方案。

推送前 review 与32项回归检查通过。先单独 `sudo -v`，再 `python3 historical/hikyuu/migration/import_first_daily_batch.py`。成功状态 `IMPORTED_AND_VERIFIED`，重复验收成功为 `ALREADY_PRESENT_AND_VERIFIED`；客户端最多300秒。失败报告 `STOPPED_REQUIRES_REVIEW` 的 `last_successful_stage` 区分尚未发送、已尝试发送、SQL已验收，不能把客户端错误误当作未入库。

首批正式入库回执：`first_daily_production_20240307/run_c_m9c_vw`，状态 IMPORTED_AND_VERIFIED，新增5251条、客户端5251条通过，正式 day_k 共5256条（原5条保留）。

### 后续日线范围批次

`import_daily_range.py --start 2024-03-08 --end 2024-03-21` 逐日正式入库，复用已验收的转换与客户端读取流程。一次最多31个自然日，日期限定2024-03-08至2026-10-09。每批保存源、候选、证券快照、目标日写前/写后快照、舍入统计、发送标记与客户端日志。不是全表扫描：SQL验收按本日，原有其他日期不被写入或删除。

要求首批正式成功回执。沿用首批 writer.lock；外部写入者仍需避开窗口。重查原DDL、待完成mutation、证券类型、源一致性；有 held 记录停止整日，不将不完整日标为成功。当天目标完整一致则不插入、仍做SQL和客户端验收；不完整、重复、不同数据或曾尝试发送后为空均停止。发送状态不明不能自动重发；不得删除标记绕过。源为空记 NO_PUBLISHED_SOURCE，不能视为交易日完整性证明；曾尝试写入的日期源为空则停止。任何日失败终止后续日期。每个非空日客户端最长300秒。控制目录 `daily_production/<date>`，范围总结 `daily_production/range-<start>-<end>.json`。

推送前 review：日期参数化、截止日期限制、每日SQL范围、共享锁、来源复查、稳定证券快照顺序、整数精度和持久化发送标记。35项回归通过，包含模拟整批首次写入、重复验收不发送、超时后禁止重发。正式服务器效果以每批回执为准。

### 剩余日线一次后台执行

`launch_daily_continuous.py` 固定从2024-03-22至2026-10-09，在当前dev上复制迁移脚本到独立job目录，以当前用户、独立session启动后台任务。启动时仅一次sudo读取已有凭据，再通过stdin管道传入；不写凭据文件，不以root运行客户端，不依赖后续sudo授权缓存。通过 `--status` 查看PID及Linux进程启动标识、当前日期、累计进度、日志路径；FinalShell命令返回后后台继续。

连续模式复用一个已激活Hikyuu进程，避免每日初始化证券资料；仍按天进行源数据复核、同步INSERT、SQL精确对账和全证券客户端读取。预加载关闭，各日期独立Query；客户端回传仍逐条校验。客户端新增证券不在启动清单时在INSERT前停止。没有自动重连或重复发送。正常范围调用仍限制31天，仅明确continuous模式放开区间上限，历史起止范围不变。共享writer.lock协调新旧脚本。

已完整存在的日期只重新验收；部分记录、原有5条的日期冲突、缺基础资料、源变化均停止待处理。不能承诺任务自动越过这些已知缺口。中断后不要删除insert-attempt标记；经核查后同一启动命令可重新验收并续跑，已有行不会盲目追加。完成仅代表所选日期范围内的日线流程，不代表分钟线、权息或全历史完整性。

`audit_daily_completion.py` 对固定的 2024-03-07 至 2026-10-09 范围做
只读终验：逐日完成回执必须与当前已发布、不复权 QMT 日线的日期和行数一致，
并核对 `day_k` 的活动 part 行数、全表计数、首末日期与未完成 mutation。
逐条值与 Hikyuu 客户端读回以各日导入回执为证据，此终验不重新扫描全部值。

review及38项测试通过，包含真实子进程的双日期协议测试、凭据脱敏、进程关闭与原有重复写保护。真实Hikyuu跨日读取与提速效果待服务器验证。启动：先单独sudo -v，然后 `python3 historical/hikyuu/migration/launch_daily_continuous.py`；查看：同命令加 `--status`。

`verify_bj_mapping_offline.py` 内嵌从北交所官方新旧代码对照网页保存的 HTML 快照，校验 SHA256 后解析 248 对代码。运行时无需网络，不连接或写入数据库，不应用代码映射。

- 来源：https://www.bseinfo.net/service/code_mapping.html
- 快照获取日期：2026-10-13
- 保存的 HTML SHA256：`95d43bba3b5ca2d6e5a2654755ea732ef52fa8d2c39fe667b5d4eab533a3b877`
- HTML 为获取后保存的 UTF-8 文本；哈希标识此快照，不是签名或网络响应原始字节认证。

自检：

```bash
python3 verify_bj_mapping_offline.py --self-test
```

服务器核对：

```bash
python3 verify_bj_mapping_offline.py
```

默认读取以下已生成的报告：

```text
/data/projects/test_home/data-platform/artifacts/historical/hikyuu/migration_20240307/stock_identity_review_bekecnqc/bj-code-clues.jsonl
/data/projects/test_home/data-platform/artifacts/historical/hikyuu/migration_20240307/stock_diff_m_nvlkkm/target-stock-snapshot.jsonl
```

输出到同一迁移证据目录下新建的 `bj_official_mapping_offline_*` 子目录，保留来源 HTML、官方映射、逐条结果和汇总。只校验代码身份与已有快照，不确认当前实时证券状态、历史行情阶段、权息重叠或合并规则；同名不替代官方映射，不能按 `920` 加旧代码后三位推测。

脚本不包含数据库密码、激活码或许可证。

## QMT 样本隔离读回

`test_qmt_isolated.py` 仅在服务器运行，校验固定 SHA256 的 147 条候选后，复用已确认的本地 ClickHouse 镜像启动临时容器。仅将 HTTP/native 端口随机映射到 127.0.0.1，限制 2 CPU、4 GiB 内存，不挂载正式数据目录、不加入 quant-net。正式连接强制 readonly=1 且仅允许 SELECT。

临时实例复制 27 张表的列名和类型，使用 Memory 引擎以及部分基础资料；不修改正式 schema，不验证 MergeTree 存储、分区、性能或恢复。先逐字段比对 SQL 读回，再用现有已激活 Hikyuu 客户端比对时间、价格及量额编码。成交量业务单位仍未确认，编码测试成功不等于可正式批量入库。临时密码只用于临时容器，凭据文件权限 0600，启动后删除；客户端输入走 stdin，日志脱敏。

正常完成或捕获异常后按本次 container ID 删除临时容器及其匿名卷，报告保留在 `artifacts/historical/hikyuu/migration_20240307/qmt_isolated_roundtrip_*`。进程被强杀时可能留下容器，`container.id` 可用于定位；不要删除已有 quant-clickhouse。脚本不重启现有服务。

本地自检：`python -m unittest discover -s historical/hikyuu/migration -p test_isolated_checks.py -v`。
服务器先单独执行 `sudo -v`，再运行 `python3 historical/hikyuu/migration/test_qmt_isolated.py`。依赖固定样本目录及之前安装激活的客户端，客户端最长等待 90 秒。

启动故障记录：2026-10-14 服务器日志显示该镜像请求创建 512 个后台调度线程，与临时容器 512-task 上限不兼容，随后先收到 SIGABRT 再收到 SIGSEGV。脚本为临时实例只读挂载独立配置，将 `background_schedule_pool_size` 覆盖为 16，启动后从 `system.server_settings` 校验生效；不增加容器资源、不修改正式配置。参数参见 [ClickHouse 官方配置](https://github.com/ClickHouse/ClickHouse/blob/master/programs/server/config.xml)。真实启动及客户端读回仍需服务器执行验收。失败时保存容器状态、控制台以及内部日志末尾，再清理容器。

## 新旧代码数据重叠审计

`audit_bj_overlap.py` 读取服务器已通过的248条映射报告、已固定哈希的Mac权息候选以及BJ日线HDF5，比较新旧代码下同日期的源编码字段。行情只检查2024-03-07起；权息保留全部历史。每个日线节点最多读取50000行，发现源内重复日期直接停止。不会修改源文件、合并数据或连接数据库。

运行环境使用服务器已安装h5py的 `historical/hikyuu/.venv/bin/python`。可用 `--mapping-report` 指定报告目录，默认使用本次已验收的 `bj_official_mapping_offline_qp7w_c3b`。`--self-test` 不依赖h5py或服务器文件。相同源编码不证明事件完整性，冲突记录不自动选择优先方。


### Resume after reviewed source discrepancy (2026-10-14)

The July 26 stop matched five of QMT's 17 previously admitted cross-period
volume/amount discrepancies. `reviewed_source_quality.py` pins all 17 original
receipt hashes from the supplied `DISCREPANCY_VERIFIED` summary. Each marked row
requires the exact receipt hash, verified run, single-symbol/date scope, daily
unadjusted coverage and successful audit. Other quality states remain blocked.
The source status is never rewritten: `source.json` and
`source-quality-evidence.json` retain the discrepancy and receipt identity outside
Hikyuu's unchanged schema. Numeric conversion and full SQL/native readback remain
mandatory; this does not resolve the original cross-period discrepancy.

After the previous job has exited, resume with
`python3 historical/hikyuu/migration/launch_daily_continuous.py --start 2024-07-26`.
The endpoint remains 2026-10-09; `--status` follows the newly launched job.
Previous per-day insert markers and receipts remain in force. No automatic insert
retry, deletion, source update, or schema change is introduced.


### Retire the five original 08:00 daily samples

`retire_legacy_daily_samples.py --execute` handles only the original SH600000
records on 2026-09-02/03/04/07/08. It requires exact equality of all nine fields
and no other target records on those five dates. Under the shared writer lock it
verifies the pinned daily schema, timezone, absence of pending mutations and
valid published QMT replacements, then durably saves the original rows, source,
converted candidates and schema. The deletion predicate includes every field of
each pinned original; it does not delete a partition or change the schema.
A durable send marker prevents retries after uncertain outcomes. A synchronous
mutation and empty-target/unchanged-schema readback must succeed before resuming
with `launch_daily_continuous.py --start 2026-09-02`. This script only retires
old samples; the daily importer performs replacement insertion and native client
verification. Backup is at `migration_20240307/retire_legacy_five_20260902`.
Without `--execute` it only prepares the backup. The cooperative lock cannot
exclude unrelated writers. If interrupted, keep the marker and inspect mutation
status and the saved report before taking further action.


### Fill 15 missing listed-equity identities (2026-09-09 blocker)

`add_verified_stock_metadata.py --execute` adds 15 previously absent `hku_base.stock`
rows after checking the saved official stock schema, target absence, published QMT
coverage and source first dates against actual exchange listing dates. It preserves
the stock schema, never overwrites an existing row and writes a durable attempt
marker before the one insert. `stock-before.json`, `qmt-coverage.json`, candidates,
schema, and SQL readback are saved under
`migration_20240307/stock_metadata_fifteen_20260909`. Run without `--execute`
for read-only preparation. A failed or uncertain insert requires reconciliation;
never delete the marker or blindly retry. After `STOCK_METADATA_INSERTED_AND_VERIFIED`,
restart the licensed Hikyuu reader by launching the daily job with
`--start 2026-09-09`; the daily importer performs its usual full readback.

Exchange/company-source records used for names and listing dates:

| Market | Symbols and first listing dates | Evidence |
| --- | --- | --- |
| BJ | 920268 百迈科 09-09; 920298 腾信精密 09-16; 920229 世纪数码 09-22; 920025 凯达重工 09-23; 920201 百瑞吉 09-24; 920202 安达股份 09-29 | [BSE recent listings](https://www.bseinfo.net/index.html) |
| BJ | 920157 宇特光电 10-09 | [Issuer listing announcement (mirrored text)](https://money.finance.sina.com.cn/corp/view/vCB_AllBulletinDetail.php?id=12628834&stockid=920157) |
| SH | 688801 燧原科技 09-11; 688837 信诺维 09-16; 601091 沈鼓集团 09-17 | [SSE IPO listings](https://www.sse.com.cn/ipo/listing/) |
| SZ | 301699 洛轴股份 09-09; 301689 电科思仪 09-10; 301686 中塑股份 09-22; 301716 鸿富诚 09-29 | [SZSE listing reports](https://investor.szse.cn/marketServices/listing/report/index.html); [301689 issuer announcement](https://static.cninfo.com.cn/finalpage/2026-09-09/1225554589.PDF); [301686 issuer report](https://static.cninfo.com.cn/finalpage/2026-09-22/1225577873.PDF) |
| SZ | 001246 力勤资源 09-30 | [Issuer listing announcement](https://static.cninfo.com.cn/finalpage/2026-09-29/1225586094.PDF) |

All dates above are in 2026. Stock types use the existing Hikyuu codes:
SH/SZ main board 1, ChiNext 8, STAR 9, BSE 11. `valid=1` and
`endDate=99999999` reflect the active listings at the 2026-10-14 migration
snapshot, not an inference from the first QMT bar. Published QMT rows preceding
an exchange listing date stop the script for review.


### Confirmed migration scope (2026-10-14)

Market bars: QMT published unadjusted day, 1-minute and 5-minute, beginning
2024-03-07, with QMT priority on overlaps. Hikyuu official importers are the
requested source for the security/index/fund directory, weights, current finance
and historical finance. Timeline and transaction data are deferred. Keep the
existing Hikyuu table definitions. Do not run the official full K-line importer
against QMT-owned bar tables.

The user's UI screenshot shows 14,491,591 daily rows and millions of minute
rows; its instance/filters have not been tied to this production ClickHouse.
`probe_minute_and_official_importers.py` reads live target counts/schema,
one published QMT source day for each minute period, and installed Hikyuu
importer entrypoints. It writes only a local JSON report. Its results must be
checked before selecting batch boundaries and starting the minute writers or
official source jobs; screenshot totals are not migration receipts.

The live inventory confirms `min_k` and `min5_k` are empty, while published
unadjusted QMT has 1,254,405 one-minute and 252,048 five-minute rows on
2024-03-07. `import_first_minute_day.py --period 5m` and `--period 1m` import
that date separately through a single ClickHouse `INSERT SELECT` per period.
Each run checks the official table definition, source quality/unique keys,
clock, numeric bounds and equity metadata; writes a durable attempt marker;
then compares per-market counts and two independent row-hash sums and reads a
bounded sample through the licensed native client. If a send is uncertain or a
check fails, retain the marker and report. The aggregate verification is not an
independent full-row comparison. The script never changes a schema or deletes
rows, and it does not fill other dates or Mac gaps.

Do not invoke the broad Hikyuu `import_data` entrypoint for these QMT-owned
tables. Inspection of the installed `pytdx_to_clickhouse.py` shows that it can
write K-line and derived tables and remove failed imported ranges. Its official
directory routines can also delete/reinsert existing stock rows when refreshing
validity. Run directory, weight and finance crawlers as separately scoped jobs
after reviewing their installed source and target-row collision policy; a
generic official "import all" command is not a safe substitute.

After both 2024-03-07 minute receipts say `IMPORTED_AND_VERIFIED`, run
`launch_minute_continuous.py --start 2024-03-08` on server `dev`. It snapshots
the migration scripts into one detached job and pipes credentials once. The
single minute writer processes 5m then 1m for each published QMT daily date
through 2026-10-09. On a date with no published daily source, it verifies both
minute sources are empty before recording `NO_PUBLISHED_DAILY_SOURCE`. Any
missing minute source, failed quality check, target collision or uncertain
insert stops the job at that date. Resume with `--start` set to the stopped
date only after reviewing its report; completed period/day pairs are compared
again and never blindly appended. No official crawler should update the stock
directory while this job is running.

`launch_minute_continuous.py --status` shows the current date/period and
completed pair count. `tail -f <log>` shows each insertion and verification
result. The job directory and log path appear in the launch/status response.

While the minute writer runs, `inspect_official_import_scope.py` can inspect
the installed Hikyuu directory, weight and finance importer function calls,
signatures, module hashes and referenced target tables. It does not import
these modules, connect to the database or crawl a remote feed. Use its report
to prepare narrowly scoped official jobs; do not concurrently refresh
`hku_base.stock` while the minute writer depends on that directory.

The installed official current-finance module hash matches the local 2.8.3
source. It reads the official eligible stock types, including indices and B
shares, and requests one finance record per identity from pytdx, then normally
inserts an entire market into
`hku_base.stkfinance`. `collect_official_current_finance.py` invokes that
exact official entrypoint with a read-only ClickHouse adapter that captures
its insert context as a candidate file; the production table is never written
by this collection step. Run it with the activated Hikyuu Python, one market
at a time. It records upstream request counts, candidate rows and missing
securities, validates numeric/key fields and refuses an installed module
hash change or any existing target-finance rows. The default TDX endpoint is
the one in the installed module's own example and can be overridden explicitly
if unreachable. Candidate acceptance and production insertion are separate.
Official responses with an invalid `updated_date` (observed as zero for index
`SH880001`) are saved in `held-finance.jsonl`, omitted from the candidate, and
reported as `CANDIDATE_REVIEW_REQUIRED`. Missing upstream responses are counted
separately. The collection remains read-only; a held row must be reviewed before
any production insert is prepared.

For the 2026-10-14 official crawl receipts, `import_current_finance.py`
pins the three candidate hashes, original stock-directory hash, and twelve
held `SH880xxx` index identities. Without `--execute` it only checks receipts,
live stock and finance schema, and current target contents. With `--execute`
it writes the 5,573 dated candidate rows to the unchanged official
`hku_base.stkfinance` table in one journaled INSERT, then compares every
target row with the candidates. An uncertain insert is never sent again;
review its marker and target before recovery. The twelve zero-date index
records remain in their held file and are not inserted.

For historical finance, the installed Hikyuu GUI task reads the official
`tdxfin/gpcw.txt` catalogue from its TDX file server before downloading ZIPs.
Its ClickHouse import function deletes existing rows for the same file date;
do not invoke the broad GUI task on this migration target. Run
`probe_official_history_finance_manifest.py` first with the activated Hikyuu
Python to pin the official file list and sizes. This probe downloads only the
small catalogue, does not unpack an archive or access ClickHouse, and never
changes any database table.

The 2026-10-15 catalogue is pinned by SHA256
`44c912d37d0ec9e84d809986e18d19caea880411c23cc39a7b6fdbd1b047309d`:
148 ZIP entries totalling 276,025,826 bytes. Run
`download_official_history_finance.py --manifest-dir <report_directory> --one 20240331`
with the activated Hikyuu Python for the first archive, then use `--all` to
resume and verify every eligible archive. The downloader checks the catalogue
receipt, archive size, MD5, exact `.dat` member and ZIP CRC, and records
durable per-file progress. It never connects to ClickHouse. It excludes file
dates after the current Asia/Shanghai date; the catalogue currently includes
a future-dated 2026-12-31 placeholder. Downloaded archives remain candidates:
parsing, target collision review and database insertion are separate steps.
Run `probe_official_history_finance_parse.py --manifest-dir <report_directory>`
with the activated Hikyuu Python to parse the verified 2024-03-31 ZIP using
the installed official reader. The probe reports market counts, announcement
date range, payload sizes, invalid identities, and reader source hashes.
It creates no database connection or import candidates for production.
After the single-file probe succeeds, run
`audit_official_history_finance_archives.py --manifest-dir <report_directory>`
with the same Python to parse all 147 eligible ZIPs through that reader. It
pins the 2026-10-15 archive set, records a per-file summary and durable
progress, and reports invalid rows or parse failures without writing any
database table. A clean archive audit is still separate from collision review
and production import.
The pinned 2026-10-15 full audit parsed all 147 archives: 303,597 rows,
303,505 accepted keys, 44 files with 92 anomalies, and no parse failures.
`review_official_history_finance_anomalies.py` rereads only those 44 verified
archives, checks each parse against the original audit, and records complete
anomaly reasons plus identical/conflicting duplicate payload counts. It uses
the reviewed audit directory and has no database connection.
The anomaly review classified all 92 as duplicate `(market, code, report_date)`
within a ZIP: 53 have identical payloads and 39 have different payloads.
Keep both source records visible in evidence; do not choose one conflicting
financial value by position. `probe_history_finance_target.py` inventories
the unchanged official `hku_base.historyfinance` table before deciding how
to handle existing rows and duplicate source records. It is read-only.
The target inventory confirmed that `hku_base.historyfinance` is an unchanged
five-column MergeTree with zero rows. `import_official_history_finance_file.py`
uses the installed official reader and writes all raw rows for one pinned ZIP,
including identical and conflicting duplicate identities, with ClickHouse
RowBinary so the `values` payload stays byte-for-byte intact. The default is
preflight only; `--execute` sends one INSERT after a durable attempt marker.
It compares the full target multiset and SHA256 of each binary value after
insertion. Existing, partial, or uncertain target state stops without a
blind resend; it never deletes or alters the official table.
Before the first production insert, `rehearse_history_finance_rowbinary.py`
checks the exact binary encoding and duplicate multiplicity in a disposable,
loopback-only ClickHouse container, then removes that container. Run it with
`sudo -v` available. Use `import_official_history_finance_file.py
--manifest-dir <report_directory> --file-date 20240331 --execute` only after
the isolated check passes; this first run remains limited to one ZIP.
The isolated rehearsal passed on ClickHouse 26.4.2.10 and the 2024-03-31 ZIP
was inserted with 5,291 source and target rows, including two identical
duplicate keys. `launch_official_history_finance.py` now runs the remaining
pinned archives sequentially. It checks that first-file readback before any
further insert, uses a single background writer and durable per-file progress,
and stops on the first uncertain result. Start it under the activated Hikyuu
venv with `sudo -v` cached, then use `--status` or tail the reported job log.
The `--start-file-date` argument supports a reviewed restart at a pinned ZIP;
the per-file importer prevents blind resend after any prior insert attempt.

`probe_native_finance_read.py` performs a bounded read-only Hikyuu client
smoke check for current finance, historical finance and weights on one SH,
one SZ and one BJ stock. It compares nonempty native results with SQL sample
counts and records the client log without writing any ClickHouse table. The
separate full-table SQL audits remain the coverage and value evidence.
`audit_current_finance_target.py` rechecks every row of the pinned 5,573-row
current-finance candidate against the target without requiring the old stock
directory hash, which changed when later ETF and BJ50 metadata were added.
The 12 zero-date SH index records remain held separately.
`profile_current_finance_extras.py` classifies any target rows beyond that
snapshot without changing or deleting them. The native read probe compares
all weight dates and reports each stock's directory `startDate` for diagnosis;
the official source-to-target audit retains all rows.
`audit_official_current_finance_live.py` runs the pinned Hikyuu current-finance
importer against an in-memory collecting sink. It answers the importer's
existing-row lookup as empty so every live source row can be compared with the
populated target; stock-directory queries still read production. It sends no
database writes.

The pinned 2026-10-15 official directory source audit matches all currently
listed SH/SZ/BJ stocks and 562 indices to `hku_base.stock`. Its 2,151 fund
entries expose 119 missing fund identities (79 SH, 40 SZ) and 61 existing SH
name differences. It holds 38 blank SZ stock-source records with both code
and name NaN. `prepare_official_fund_gap.py` reads that saved source snapshot
and the live `hku_base.coderuletype` longest-prefix rules to classify only
the missing funds. It writes a candidate and held report; it does not alter
the stock table or re-run the network crawl. Review its output before any
fund metadata append. Existing name differences remain unchanged.

The classified gap has no existing prefix rule at all. A separate prefix
profile pins five ETF bands: SH 520/526/530/551 and SZ 158. Run
`import_official_fund_gap.py` without arguments for a read-only preflight of
the saved source, unchanged directory, target schema and prefix rules. Its
`--execute` mode appends only those five type-5 prefix rules and 119 pinned
fund identities, with an attempt marker before each INSERT and exact full
table readback. An uncertain or partial insert is a manual-review stop; do
not retry blindly. The 61 preexisting fund name differences are untouched.

`audit_official_weight_source.py --market BJ` runs the installed Hikyuu
`pytdx_import_weight_to_clickhouse` conversion through a collecting sink.
The sink returns an empty last-weight row so the official converter requests
full TDX history, but forbids database commands and captures proposed inserts
without writing them. The audit compares all captured fields against the
unchanged `hku_base.stkweight` rows and reports missing, extra and changed
identities. Run SH and SZ separately after BJ succeeds. This is a live-source
comparison, so any differences need review before production repair.

For an isolated SH weight gap, a repeat of `audit_official_weight_source.py`
now saves `missing-candidates.jsonl` with a SHA-256 and code breakdown in its
report directory. `import_official_weight_gap.py --audit-dir PATH` only prepares
the exact missing rows after checking the pinned audit, unchanged target
fingerprint, target schema, and ETF metadata. After reviewing that report,
`--execute` appends the 74 missing rows once and compares every SH target row.
If the INSERT outcome is uncertain, inspect the attempt marker and target;
never resend automatically.

The installed Hikyuu index-list source does not return BJ899050. The
[Beijing Stock Exchange notice](https://www.bse.cn/important_news/200013826.html)
identifies the 北证50成份指数 code, its 2022-04-29 base date, and its
2022-11-21 publication. `import_bj50_directory.py` prepares one explicit
supplemental index-directory row using that exchange notice; it checks the
existing BJ899 type-2 rule and unchanged target, then with `--execute` sends
one marked INSERT and reads back the whole table. This is labelled BSE
supplemental evidence, not an Hikyuu index-list result.

`reconcile_official_fund_names.py` prepares the 61 existing SH fund names that
still differ from the pinned installed-Hikyuu fund source. It requires all
2,151 official fund identities to exist with valid fund types, and checks the
unchanged 8,686-row stock directory. With `--execute`, one synchronous
ClickHouse mutation changes only those names, followed by exact full-directory
readback. The mutation has an attempt marker; an uncertain result must be
audited before any retry.

If a minute batch stops on source quality, run `probe_minute_quality.py`
with `--date YYYY-MM-DD` on the server. It groups non-valid published 1m/5m rows and reads
the pinned discrepancy receipts without changing ClickHouse. Review its
period-specific evidence before changing the import gate or resuming the writer.

For the previously reviewed `source_cross_period_mismatch` QMT batches, the
minute writer now checks each non-valid source row against a hash-pinned
`BACKFILL_VERIFIED` receipt. The receipt must cover that exact date, symbol,
unadjusted minute period and row count, with a passing source audit. The writer
records the source row hashes and rechecks them before insertion. All other
quality states, missing receipts and changed source rows still stop the batch;
the source prices, volume and amount are never altered to hide the discrepancy.

If a resumed minute launcher exits while progress is still `STARTING`, run
`probe_minute_resume_gate.py` before retrying. It repeats only the read-only
first-day count gate and prints the ClickHouse response body on HTTP failure.
The existing target tables are ordered by `(market, code, date)`, so a
date-only count can read more than ten million rows after the backfill grows.
Only explicit reads of `hku_data.min_k` or `hku_data.min5_k` use the larger
read-row limit; QMT source reads keep the original ten-million-row limit.

`restore_official_history_finance.py` is the controlled recovery path after
the unrelated 2026-10-15 `TRUNCATE` and reimport changed `hku_base.historyfinance`.
Run `preflight`, inspect its read-only source/target receipt, then run `build`
to load the 147 pinned ZIPs into a separate shadow table. `switch` rechecks
every row and atomically exchanges the two tables in the Atomic database.
The divergent former production table remains under the shadow table name as
a backup. Each phase has durable attempt evidence; if build or switch fails,
inspect database state and the evidence before any retry. Finish with
`audit_history_finance_target_full.py` against the restored production table.

`audit_index_day_composed_source.py` pins the daily-index source used for the
2024-03-07 through 2026-10-09 migration. The fixed official TDX capture is
authoritative when it returned bars; an index's HDF5 archive is used only when
that TDX request failed or returned no rows. Its current candidate has 352,264
rows. The existing SH/BJ target rows are preserved because 130,483 rows already
match, 1,109 SH rows reflect source revisions, and 12 SH rows exist beyond the
archive cutoff. The approved append therefore consists only of the 220,672
missing SZ rows.

`import_index_day_sz.py` controls that append in three phases. `preflight` is
read-only. `build` writes the pinned SZ candidate to
`hku_data.index_day_sz_stage_20261015` and reads every row back. `publish`
revalidates both schemas, pending mutations, the complete staging-table row
set, and an empty live SZ target scope before one append-only `INSERT SELECT`.
It never deletes or replaces existing `day_k` rows. Durable attempt markers
stop blind retries after an uncertain result. The terminal prints only status,
key counts, hashes, and errors; complete comparisons remain in the phase's
artifact report directory.

Before importing the minute archives, run
`diagnose_index_archive_ohlc.py`. It scans every 1-minute and 5-minute source
row in the approved range and verifies that the previously reported OHLC
exceptions are limited to a close just outside the stored high/low range. The
terminal shows only aggregate counts, clocks, directions, and deltas. Every
exception and its SHA-256 remain in the report directory; the diagnostic never
changes HDF5 or ClickHouse.

After that diagnosis, run
`prepare_index_minute_archive_manifest.py --period 1MIN`.
It reuses the pinned full-row quality audit instead of rescanning 81.9 million
rows, validates the exact 520-row reviewed exception set, checks the live index
identity scope and empty `min_k` target, and writes a per-index archive manifest.
The later staging importer must recompute each node hash before sending that
node. Prices remain the stored integers; `transAmount` and `transCount` are
scaled by 1,000 for the official ClickHouse field units. Close-outside-range
rows remain unchanged. Terminal output is limited to counts, hashes, status,
the report directory, and any error; per-index records stay in artifacts. This
manifest is only the HDF5 historical component: because many archive nodes end
before 2026-10-09, a separately captured and pinned official TDX tail must be
composed with it before any staging-table build.

`collect_index_min1_tdx_tail.py` captures that official 1-minute tail from the
fixed TDX endpoint. For every archive-backed identity it pages backward only
until the archive boundary, requires the boundary bar to overlap, applies the
installed Hikyuu importer's one-percent OHLC guard, and emits only later bars.
For an archive-missing identity it keeps the explicitly labelled retained TDX
window; it does not imply coverage back to 2024-03-07. The script writes no
database rows. Its terminal summary omits per-index detail and includes at most
three error examples; full evidence remains in the artifact directory. Close
outside the vendor high/low range is preserved in the candidate and captured
at the same time in `ohlc-exceptions.jsonl`; any other malformed OHLC field
still rejects that identity. This avoids relying on a later TDX replay after
the vendor has revised historical bars.

`audit_index_min1_composed_source.py` pins the same-run TDX candidate and OHLC
exception hashes, streams every candidate row, and checks ordering, target
types, archive boundaries, per-index receipts, and exact exception membership.
It then writes a 575-identity composed manifest combining the already hashed
HDF5 archive nodes with the TDX tails. Missing and archive-only identities stay
explicit; terminal output includes at most three gap examples.

Before creating a 1-minute staging table, run
`preflight_index_min1_import.py`. It reconciles that composed manifest against
both pinned components, verifies the live `min_k` UUID, schema, timezone,
mutation state and empty index scope, and estimates the two-copy peak space
from the live table's measured compressed bytes per row. It writes only an
artifact report and prints the source, target and capacity summary.

After that preflight passes, `build_index_min1_stage.py --market BJ` creates
the dedicated `hku_data.index_min1_stage_20261016` table and loads only the
150,479-row BJ tracer. Run SH and SZ only after reviewing that receipt. The
builder rehashes every HDF5 node, uses the pinned TDX snapshot, writes at most
eight identities per batch, and reads each batch back as ordered RowBinary.
It also verifies the complete market hash after all batches. A durable marker
is written before table creation and before every insert; an empty, partial or
conflicting result after an attempted send stops for manual review instead of
being resent. The live `hku_data.min_k` table is never written by this step.
Terminal output contains only progress every five batches and the final status,
counts, market hash, staging counts, report directory and error.

When all three markets are built, run `audit_index_min1_stage_full.py` before
preparing a live-table publish. It pins the three successful build receipts,
requires exactly 83,395,983 staging rows and an empty live index scope, then
streams each complete market in target order and compares its RowBinary hash
with the source hash recorded by the builder. It performs a final schema and
scope stability check and never writes ClickHouse. Terminal output is one
compact exact result per market followed by the final summary.

`publish_index_min1.py` performs the complete live append and acceptance in one
controlled run. It requires the pinned full staging audit, rechecks schemas,
identity scope, staging counts and all three full-market hashes, then copies at
most eight identities per durably journaled `INSERT SELECT`. Exact batches
with matching attempt markers
can be reconciled after interruption; empty, partial, conflicting or unmarked
live batches stop instead of being resent. After all batches, it verifies the
complete live count and the three full-market RowBinary hashes and reads a
bounded BJ/SH/SZ sample through the installed Hikyuu client. Before the first
live write it also reads the same indices from `day_k` through Hikyuu, so index
metadata/client visibility failures stop while `min_k` is still untouched. It
executes only these client reads as the licensed `xuanling` service account;
the enclosing controlled publisher retains its original privileged context. It
never deletes, updates, truncates, swaps or alters the existing `min_k` table.
Terminal output is limited to progress every ten batches, three final market
results and the compact final summary. Staging construction and live
publication share one cooperative writer lock. Publication also holds the
existing minute-production writer lock for the complete live append.

`prepare_index_min5_source.py` combines the read-only 5-minute preparation
steps in one run. It regenerates and verifies the reviewed 565-node HDF5
archive manifest, captures the official category-0 TDX tail for all 575 listed
indices, checks archive overlap and the explicit 15:00 OHLC exception set,
builds the composed manifest, confirms the live `min5_k` index scope and stage
are empty, and checks disk headroom for both stage and live copies. It writes
only migration artifacts and emits one compact final summary.

`build_index_min5_stage_all.py` pins that composed source and builds BJ, SH,
and SZ into an isolated staging table in one run. Every attempted batch has a
durable marker and exact RowBinary readback. After all markets finish, the
script rereads each complete market, verifies its source hash and row count,
and emits one compact audit result. It does not publish into live `min5_k`.

`publish_index_min5.py` performs the final live append and acceptance in one
run. It pins the successful combined staging report, its three market reports
and every batch receipt, then rereads all staging rows and hashes. Before the
first live write it verifies index visibility through the licensed Hikyuu
client. It publishes at most eight identities per durable batch, reads every
batch back exactly, then verifies all three full-market RowBinary hashes and a
bounded Hikyuu MIN5 sample. It never deletes, updates, truncates, swaps or
alters `min5_k`; partial, conflicting, unmarked or uncertain results stop for
review. Terminal output contains only progress every ten batches, three final
market results and the compact final summary.

`audit_hikyuu_migration_final.py` is the final read-only acceptance. It checks
all seven formal tables at their combined stock-plus-index totals, reconciles
the stock K-line portion with 627 daily/minute receipts, recomputes the accepted
daily-index comparison, streams the full 1-minute and 5-minute index scopes for
their pinned market hashes, compares all 147 history-finance archives as a
multiset, and reads bounded samples of all three K-line periods through Hikyuu.
Detailed hashes and comparisons remain in artifacts; the terminal emits one
compact result including the explicit unavailable/archive-only index coverage.

`restore_day_k_verified_sources.py` repairs the 2026-10-15 unauthorized daily
reload without deleting individual rows. `preflight` is read-only: it rebuilds
and hashes every one of the 627 accepted QMT equity batches against its durable
receipt, rechecks the accepted 352,276-row index window, fingerprints the live
incident table, and checks disk headroom. `build` writes only an isolated
replacement table and verifies market counts, unique keys and two independent
aggregate hashes. `switch` repeats all gates, atomically exchanges the two
tables, retains the 5,800,359-row incident table as
`hku_data.day_k_restore_20261016`, then runs SQL, source, index and licensed
Hikyuu-client checks. Durable attempt markers prohibit blind retries after a
write or exchange may have been sent.

## 最终验收（2026-10-16）

最终只读审计状态为 `HIKYUU_MIGRATION_FINAL_VERIFIED_NO_WRITES`。正式表行数为：

| 数据 | 股票 | 指数 | 合计 |
| --- | ---: | ---: | ---: |
| 日线 | 3,374,485 | 352,276 | 3,726,761 |
| 1 分钟 | 813,168,941 | 83,395,983 | 896,564,924 |
| 5 分钟 | 161,963,397 | 16,741,019 | 178,704,416 |

基础资料表为 `stock=8,686`、`stkweight=189,266`、`stkfinance=6,307`。
`historyfinance` 已按 147 份固定官方 ZIP 恢复并逐行多重集核验，共
303,597 行。最终 Hikyuu 客户端分别读取日线 6 行、1 分钟 1,440 行、
5 分钟 288 行。验收证据目录为
`final_migration_audit/run_ei5za30d`。

指数已知缺口保留为显式状态：日线 10 个身份不可用；1 分钟 11 个身份
不可用、1 个仅有归档数据，并原样保留 564 条 15:00 OHLC 例外；5 分钟
10 个身份不可用、2 个仅有归档数据，并原样保留 217 条 15:00 OHLC
例外。官方 TDX 分钟接口在偏移 25,600 时不再返回数据，因此更早历史
来自已固定并校验的 HDF5 归档，不能把 TDX 接口视为完整分钟历史源。
这些 `merge_fixed_*` HDF5 是由用户提供的 Mac 原始汇总和增量文件合并生成的
迁移中间产物，不是 Hikyuu 官方发布的数据源。若验收策略只认可 QMT 和 Hikyuu
采集链所用的 TDX 行情，则这些归档行必须单独标记为未获批来源，不能因其通过
结构、哈希和目标一致性检查就称为官方行情。
日线接受 1,109 条已有来源修订差异和 12 条归档截止之后的已有记录，
最终正式表没有缺失候选行。

2026-10-15 的非计划全量重导曾改写正式日线和历史财务。修复后保留三张
事故备份表，不自动清理：`hku_data.day_k_restore_20261016`（5,800,359
行）、`hku_base.historyfinance_restore_20261015`（303,909 行）和
`hku_base.historyfinance_repair_20261016`（303,597 行，含 41 个归档日期的
44 对值漂移）。清理这些表必须另行核对容量、UUID 和最终验收回执。

## 表归属、变更记录和清理红线（2026-10-16）

Hikyuu 2.8.3 官方 ClickHouse `createdb.sql` 声明 27 张正式表。这 27 张表在
本次迁移开始前已经存在，本次迁移没有创建任何新的正式表，也没有对正式表
执行 `ADD COLUMN`、`MODIFY COLUMN`、`DROP COLUMN` 或 `RENAME COLUMN`。
迁移开始前 `hku_data.day_k.market/code` 已分别为 `FixedString(2)` 和
`FixedString(6)`，而官方 SQL 为 `String`；本次迁移只兼容该既有类型，没有
修改它。其他实际字段差异必须由
`audit_hikyuu_official_schema_provenance.py` 逐列核对，不能凭表名推断。

本次迁移写过以下 8 张正式表的数据：

| 正式表 | 本次操作 | 是否改变结构 |
| --- | --- | --- |
| `hku_base.stock` | 追加官方证券、基金、指数目录；同步 61 个基金名称 | 否 |
| `hku_base.coderuletype` | 追加 5 条已审查的 ETF 代码规则 | 否 |
| `hku_base.stkweight` | 导入官方权息及已审查缺口 | 否 |
| `hku_base.stkfinance` | 导入当前财务数据 | 否 |
| `hku_base.historyfinance` | 导入 147 份官方归档；事故后两次受控恢复交换 | 否 |
| `hku_data.day_k` | 导入股票和指数日线；删除 5 条已固定旧样本；事故后恢复交换 | 否 |
| `hku_data.min_k` | 追加股票和指数 1 分钟线 | 否 |
| `hku_data.min5_k` | 追加股票和指数 5 分钟线 | 否 |

本次迁移明确创建过且当前保留的辅助表只有以下 7 张：

| 辅助表 | 用途 | 当前策略 |
| --- | --- | --- |
| `hku_data.index_day_sz_stage_20261015` | 指数日线发布前 staging | 暂不删除；最终清理必须删除 |
| `hku_data.index_min1_stage_20261016` | 指数 1 分钟发布前 staging | 暂不删除；最终清理必须删除 |
| `hku_data.index_min5_stage_20261016` | 指数 5 分钟发布前 staging | 暂不删除；最终清理必须删除 |
| `hku_data.day_k_restore_20261016` | 日线事故前表的回滚/取证副本 | 暂不删除；保留期结束后最终清理 |
| `hku_base.historyfinance_restore_20261015` | 历史财务异常重导副本 | 暂不删除；保留期结束后最终清理 |
| `hku_base.historyfinance_repair_20261016` | 历史财务漂移副本 | 暂不删除；保留期结束后最终清理 |
| `hku_data.factor_day_repair_20261016` | 已撤销的越界因子修复副本 | 暂不删除；因子负责人确认后最终清理 |

`hku_data.factor_day` 曾被越界修复表短暂交换，随后已恢复到介入前的原表和
原行数；这个经过必须保留在审计记录中。除上表中的
`factor_day_repair_20261016` 外，因子表不属于本迁移。

以下 11 个对象不是本次迁移创建的，禁止由本任务删除：

- 迁移开始前已有的
  `hku_base._qdc_stage_holiday_f2592a2810a147f2a271d518f44e0eed`、
  `hku_base._qdc_stage_stock_731bb60ac0534a2c9d205052e38ee6ee`、
  `hku_data._qdc_stage_day_09c05823e2424cf59c90a8f5bc345dd4`、
  `hku_data._qdc_stage_day_22804e0823f24a049e4ed2bc82427e09`、
  `hku_data._qdc_stage_day_768e9f0578014cfc94fba3330e7f9c5d`；
- `hku_data.factor_day`、`factor_meta`、`factor_set`、
  `factor_special_factor_fixed_day_values` 这 4 张外部因子表；
- `hku_base.historyfinance_v` 和 `hku_base.historyfinance_wide` 两个既有视图。

未知对象默认视为他人所有，禁止删除。表名相似、空表、长期无查询或不在官方
27 表中，都不能作为删除依据。

所有辅助表当前均保留。只有同时满足以下条件，才进入最终清理：历史回填完成、
日增链路完成并验收、正式表最终审计再次通过、无未完成 mutation、无运行依赖、
UUID/行数与本记录和回执一致。最终清理采用上述 7 张精确表名白名单，逐表保存
删除前证据；任何名称、UUID、行数或所有权不一致都停止。清理完成后的目标状态
是不再保留本次迁移创建的 staging、事故备份和越界修复副本，同时不触碰任何
非本次迁移创建的对象。

2026-10-17 指数已按 `HIKYUU_OFFICIAL_TDX_ALL_INDEX_KLINES` 策略完成替换，
正式表终审、来源审计和 `chenhao` 跨账户读取均通过。第一批 10 张 K 线 staging、
事故副本及替换副本已按固定 UUID 清理。最后保留的两张历史财务事故副本和一张
已撤销因子修复副本由 `cleanup_hikyuu_migration_auxiliaries.py` 执行最终清理；它
只允许这 3 个固定表名，并在删除前复核创建回执、UUID、精确行数、依赖、运行
查询和 mutation。Hikyuu 2.8.3 当前固定环境的官方 `createdb.sql` 哈希为
`e27ced4b90ced6495f358128bda97969144a1f8bf7a2026f57596bbe7c3b207f`；其解析后的
27 表字段契约已通过审计，因此与早期 2.8.3 包哈希共同列为已审查版本。

最终清理已于 2026-10-17 完成。预检按创建和撤销回执固定 UUID 与行数后，删除
`hku_base.historyfinance_restore_20261015`（303,909 行）、
`hku_base.historyfinance_repair_20261016`（303,597 行）和
`hku_data.factor_day_repair_20261016`（3,728,732 行）。清理后的官方结构审计显示
27 张官方表全部存在、`our_created_objects=[]`、`unattributed_objects=[]`；其余
11 个对象均确认不由本迁移创建并原样保留。随后正式数据终审再次返回
`HIKYUU_MIGRATION_FINAL_VERIFIED_NO_WRITES`。本迁移创建的数据库辅助表至此全部
清理完毕，审计报告和源数据取证文件继续保留在项目 artifacts 中。

## 日增范围和剩余回填边界（2026-10-16）

完整的 27 张正式表逐表策略固定在
`incremental_scope_20261016.json`，并由 `test_incremental_scope.py` 检查没有
漏表、没有把因子表或他人对象纳入。本任务的日增不是“只有 K 线”，而是两种
不同动作：K 线在每个已完成交易日实际发布；基础资料每天比对来源，只有发生
变化才写。

每个已完成交易日必须发布并核验 `hku_data.day_k`、`hku_data.min_k` 和
`hku_data.min5_k`。股票和指数的日增都只使用 Hikyuu 官方采集链所连接的固定
TDX 端点；QMT 不参与 Hikyuu 日增。日增日期由沪深京三只代表指数在 TDX 上共同
出现且 DAY/1MIN/5MIN 会话完整后确认，不能把“来源为空”猜成休市。三张 K 线
全部验收后，才允许核对并推进 `hku_base.market.lastDate`。

以下表每天检查，但没有来源变化就不写：

- `hku_base.stock`：新增上市、退市状态、名称和证券类型变化；只写逐项审查的
  差异，不运行会整表重建的宽泛官方任务。
- `hku_base.stkweight`：新增权息记录；允许未来生效日期，按键和值去重后追加。
- `hku_base.stkfinance`：当前财务快照变化；隔离无效日期或无效身份。
- `hku_base.historyfinance`：每天只检查官方 `gpcw.txt` 目录；仅在出现新的、完整
  校验的归档时按原始多重集导入，禁止清表重导。

`version`、`historyfinancefield`、`stocktypeinfo` 和 `coderuletype` 只在 Hikyuu
升级或代码规则确有变化时维护，不做日写。`block`、`blockindex`、`zh_bond10`
是既有数据且不属于本任务；只读观察，不替其他负责人更新。`holiday` 旁边存在
本任务开始前已有的 `_qdc_stage_holiday_*`，所有权尚未确认，所以本任务只审计
其覆盖，不写正式表；日增调度使用 TDX 三市场代表指数共同确认交易日。

剩余工作分两类。当前任务上线日增前必须完成：

1. 从已验收截止日 2026-10-09 之后，补齐到“运行时最新一个已由 TDX 三市场
   代表指数共同确认完成的交易日”的股票和可取得指数 DAY/1MIN/5MIN。
2. 把股票目录、权息、当前财务和历史财务目录的每日差异检查接入同一条可重入
   流程，并在全部 K 线成功后更新市场水位。
3. 再跑完整迁移验收、跨账号读取和官方结构/对象归属审计，成功后才能启用无人
   值守调度。

2,151 个基金身份是否回填 K 线仍待决定；`timeline`、`transdata` 已明确暂缓；
2024-03-07 之前不在已验收窗口；指数的不可用或仅归档身份是已声明来源缺口，
必须有新的获批来源才可补。`week/month/quarter/year` 和
`min15/min30/min60` 后续只允许从各自的 Hikyuu 官方 TDX 周期接口直接回填；
每一周期完成精确验收后，必须加入日增。禁止从 DAY 或 5MIN 在本地聚合、拟合
或改写 K 线。`halfyear/hour2` 没有已核准的 TDX 直接周期，保持空表，直到出现
可直接提供该周期的获批来源。所有周期已经作为关闭状态写入
`hikyuu_daily_periods.json`；后续只启用通过验收的直接来源注册项，主流程、
发送凭据和恢复状态机不改。

## 日增实现和运行门（2026-10-16）

`prepare_hikyuu_daily_incremental.py` 是只读准备阶段。它从固定 TDX 端点读取
沪深京代表指数确定新交易日，并通过 Hikyuu 同一采集链分别调用
`get_security_bars` 与 `get_index_bars` 采集股票和指数 DAY/1MIN/5MIN，同时运行
证券目录、权息、当前财务和历史财务目录检查。全部候选以 RowBinary 和 SHA256
固定在 artifacts；
控制台只打印汇总，完整来源回执进入日志。任何目标冲突、来源部分覆盖或元数据
变化都会生成 `REVIEW_REQUIRED` 计划，不能发布。

`publish_hikyuu_daily_incremental.py` 只消费一份可发布的固定计划。每个
“周期×日期×股票/指数”都是独立步骤：发送前写持久凭据，发送后精确回读；目标
已精确存在则复用，部分冲突或曾发送但仍为空则停止，禁止盲重试。全部三周期
通过后，再由授权的 Hikyuu 客户端读取样本并推进 `hku_base.market.lastDate`。
该流程不创建任何 ClickHouse 辅助表，只在项目 artifacts 中保留计划、候选、
日志和发送凭据；因此不会扩大前述 7 张辅助表白名单。

`run_hikyuu_daily_incremental.py` 是后续调度入口：不带 `--execute` 时只准备和
审计，带 `--execute` 时也只会发布本次刚生成且状态为 READY 的计划；无新交易日
是成功空操作。任一步失败只打印一份精简 JSON，详细过程保存在报告目录；若发送
结果未知，会明确要求不要重跑。首次生产运行仍必须分开执行准备和发布，完成验收
后才把这一入口接入定时调度。

日增计划采用滚动水位：只纳入三市场共同 `lastDate` 之后、TDX 三市场代表指数
共同具备完整收盘数据的新日期。已有发布计划形成不可重叠的验收链，TDX 日历、发布
链和三市场水位任一不一致都会停止；因此每天不会重复采集和复核全部历史日增，
也不会随着运行时间增长而触及 TDX 分钟接口 25,600 行的深度限制。

WEEK/MONTH/QUARTER/YEAR 按各自已验收的原生周期日期推进。准备阶段读取其他周期
历史回填的固定计划 SHA256 和完成发布凭据，并读取已成功日增中股票、指数两类
批次共同覆盖的日期；这些已验收日期不再重采或与 TDX 新快照重复比较。新日期仍
必须通过来源、目标冲突和写后精确回读检查，已有目标完全一致的批次也保留发布
回执（包括空批次）。不会按 DAY 水位直接裁剪长周期，因此节假日周线以及跨月、
跨季、跨年后才确认收盘的原生 K 线仍会补采。该规则保留原始 TDX 时间戳和字段，
不做价格容差、改写或本地聚合；回填发布凭据缺失或不一致时停止。

无人值守入口位于 `deploy/historical/hikyuu/linux`。定时器在工作日 15:30
（Asia/Shanghai）触发；休市日和 TDX 尚未形成完整收盘数据时均为空操作。安装脚本只把
单元安装为 disabled/inactive，不创建启用标记；激活脚本必须接收完整、已 review
的 Git commit，并把该 commit 固定到 root 管理的标记文件。运行时要求该 commit
仍是当前 HEAD 的祖先，并核对整个 Hikyuu migration/部署目录和独占锁；相关代码
漂移或并发执行都会失败关闭，无关目录后续提交不影响日增。自动流程不执行
`git pull`，不触碰因子表，也不创建 ClickHouse 辅助表。新增直接 TDX 周期时仍
通过 `hikyuu_daily_periods.json` 的已关闭注册项启用，无需改 systemd 入口；
注册表明确拒绝任何 `DERIVED_FROM_*` 本地 K 线聚合处理器。

服务在 15:30 启动后先运行轻量只读 TDX 水位和完整会话探针；若当日三市场
DAY/1MIN/5MIN 尚未齐备，每 5 分钟重查一次，来源完整后才执行一次完整准备、
入库和核验，最晚等到 23:30。等待期间不跑元数据全审计，也不产生企微噪声；
周末因 `Persistent` 补触发时直接空操作。

股票行情采集使用 8 个相互隔离的 TDX 会话并发读取；连接不在线程间共享，单只
证券仍按页串行并验证完整会话。`audit_hikyuu_daily_tdx_equity_source.py` 可只读
重采已接受的 2026-10-12 至 2026-10-16 股票日增并与正式表逐日精确比较，候选
文件固定在 artifacts，供后续审查和来源纠正使用。

首次安装要求显式传入企微机器人凭据文件；活动部署升级从当前 Hikyuu 服务保留
既有凭据。只接受 root:root 0600 的非空文件，再通过独立的 `LoadCredential` 注入；
URL 不进入参数、环境文件或日志。新交易日完成入库和精确回读后发送一条精简成功
通知；需要人工复核时发送不含异常正文的告警；休市日或尚无新日期时保持静默。
企微网络故障会以脱敏类型写入本次 JSON，但不改写已经核验的数据库结果。

最终验收从已经精确发布的最新日增凭据推导当前期望值，不再把 2026-10-09 的
历史回填总数误当成永久终点。历史段仍以原始来源行数和 RowBinary SHA256 独立
验收；日增段逐个复核固定 TDX 计划、发送回执、当前目标签名和三市场 `lastDate`，再把
两段按市场合并核对正式表总数。证券目录与权息、当前财务的期望值同样来自已精确
发布的固定计划，因此后续新增交易日或参考资料时不需要手改审计常量。
跨账号审计仍由 `chenhao` 执行正式表查询；仅用受限的 `sudo` 子步骤读取 root
所有的固定计划与发布回执，并把核验后的期望行数返回给 `chenhao` 审计进程。

`audit_hikyuu_kline_source_quality.py` 按来源可信策略重新审计三张正式 K 线表。
它把历史股票 QMT 回执、日增 TDX、指数 TDX 固定采集和 Mac HDF5 分开计数；
指数日线逐行直接比较 TDX、Mac 归档和正式表，指数分钟历史再次核对固定来源哈希，
日增段逐计划核对 TDX 目标签名。脚本同时读取九份 HDF5 内嵌的
`merge_report_json`，确认
其输入都落在 Mac 原始目录，不再把 `merge_fixed_*` 误写成官方 Hikyuu 数据。

指数来源清理使用 `replace_index_klines_with_tdx.py`。预检通过 Hikyuu 固定版本所用
的 TDX 指数接口，重新抓取 575 个指数在既定 2024-03-07 起始窗口内当前能够取得的
DAY、1MIN、5MIN 历史，
按正式表编码生成带 SHA256 的 RowBinary 批次；TDX 未提供的身份、超出接口历史
深度的日期及无效单条记录均保留为显式缺口，不再由 Mac HDF5 补齐。构建期克隆
三张正式 K 线表，只删除审核清单内的 575 个指数键并写入固定 TDX 批次，股票行
数保持不变；逐市场全量 RowBinary 哈希通过后才原子交换。旧正式表先作为回滚副本
保留，最终审计和来源审计均通过后，`cleanup` 只删除本迁移明确创建的指数 stage、
日增修正备份和本次回滚副本；因子表、因子修正副本及未知对象不在清理白名单内。

2026-10-12 至 2026-10-16 的首批日增最初使用了 QMT 股票 K 线，随后只读重采
发现三周期的五个交易日均与 Hikyuu 官方 TDX 股票源存在 payload 差异，其中
1MIN 的 TDX 总数少 27,815 行。`repair_hikyuu_daily_tdx_equity.py` 仅修正这五天的
股票范围：预检固定 TDX、原股票切片和需保留的指数/非股票切片；构建使用
ClickHouse `CLONE` 创建三个写时复制副本并做逐日 RowBinary 精确核验；切换使用
`EXCHANGE TABLES`，不会在构建期改正式表。切换后的旧表保留为
`day_k_tdx_repair_20261017`、`min_k_tdx_repair_20261017` 和
`min5_k_tdx_repair_20261017`，待全部历史回填和日增验收结束后统一清理。本修正
不触碰因子表、证券目录、权息、财务或五天以外的数据。修正后，2026-10-09
及以前的股票历史仍以已验收 QMT 回执为准；从 2026-10-12 起的股票和指数日增
均以 Hikyuu 官方 TDX 固定采集为准。

基础资料日增采用窄范围校验。执行模式先用
`sync_hikyuu_daily_reference_updates.py` 的完整来源快照、SHA256、目标 UUID/指纹、
持久写入凭据和写后精确回读，同步可信 TDX 权息与当前财务差异，再生成 K 线计划；
来源无变化时不写。证券目录出现未知身份或历史财务出现新归档时仍停止并留下差异
证据，必须由对应的窄范围导入器审核，不能自动猜测或整表重建。该流程不触碰因子
表、`holiday` 或其他所有权未确认对象。无新行情日期但权息或当前财务已更新时，
返回独立成功状态并发送企微通知。

`diagnose_hikyuu_daily_metadata_plan.py --plan-directory <计划目录>` 只读取已经固定的
计划和各项审计回执，不连接数据库或网络。它按证券目录来源、市场权息、当前财务
和历史财务目录分类汇总差异，每类最多打印三个样例；完整证据仍留在原报告目录。
准备阶段对历史财务文件变化也只打印数量和三个样例，避免把整份文件名单输出到
终端。

`sync_hikyuu_daily_stock_metadata.py` 负责证券目录门禁中的窄范围新增。候选必须先
写入 `hikyuu_daily_stock_approvals.json`，包含逐项审核的市场、代码、名称、证券
类型、上市日和至少两条来源证据。`preflight` 会同时核对 Hikyuu 官方目录、最长
代码前缀类型、QMT 三周期首日覆盖、正式表结构和现值，固定成带 SHA256 的计划。
若 Hikyuu 动态目录在上市当日尚未收录，只允许使用审批清单中已固定的上市公告
证据作为显式回退；上市首日临时简称也必须逐代码写入审批清单的
`official_names`，不会使用前缀裁剪或模糊匹配放宽到其他身份；
`publish` 只消费指定计划，发送前留下持久凭据并精确回读。未知代码仍会停止日增，
不会自动猜测类型或上市日期。2026-10-16 首个日增候选为北交所 `920196 南方乳业`
（`type=11`，上市日 `20261016`）。该流程只向既有 `hku_base.stock` 追加审核行，
不创建数据库辅助表。

`sync_hikyuu_daily_reference_updates.py preflight` 在一个只读阶段重新运行三市场权息
和当前财务官方采集，将完整来源、缺失候选、有效财务目标及 SHA256 固定进计划。
权息新增行可以追加；已有键的值变化最多允许 100 条。当前财务追加有效日期的新键；
同一有效日期键的值变化最多允许 100 条。统一日增在执行模式下只会自动发布通过
这些固定来源、字段、身份、有限变更量和目标不变检查的计划；任一检查不通过便停止。
日期为 `0` 或不合法日期的来源记录继续隔离，已有历史快照继续保留。`publish` 在
任何写入前留下持久凭据，逐项写后对权息完整来源和财务完整目标做精确回读；若
结果未知会要求停止，不能盲目重跑。该流程不创建 ClickHouse 辅助表，也不触碰
证券目录、历史财务、因子或他人对象。
