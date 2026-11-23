# 历史回填当前值导入适配

## 实库单批验收成功（2026-09-07，最新）

同批重复执行验收也已通过：第二次返回的完整JSON与第一次相同，仍为BACKFILL_VERIFIED，18路954行、双向差异为0，ledger仍停留PUBLISHED/version=9，发布时间2026-09-07 08:14:23.122及回执SHA均未改变。本次已发布批次复核未新增发布版本；不将该结果扩展为不同run_id重采覆盖的实库分项计数证明。重复回执另存backfill_20260904_6f46046331d82b9d_replay_verified.json。该单批重复验收到此结束，无需再重跑同一个验收命令。

用户回传 backfill_20260904_6f46046331d82b9d：BACKFILL_VERIFIED，600584.SH/20260904，18路954行读回对账通过，expected_only=0、actual_only=0，ledger最终PUBLISHED（state_version=9）。此前数组参数编码失败后，同批重试成功。manifest SHA为06d95c24475136a6746f49f9acb0010a7fefa80129f375f1babe22388dd47f97。

服务器回执：/data/projects/test_home/state/historical/qmt_kline/backfill_receipts/backfill_20260904_6f46046331d82b9d.json；用户回传回执SHA为80d3db2a1c6aeccf6efad119aa5acf9d7792aadf20e8323d5ef2b0f1d5a73b01。回传证据副本保存于 artifacts/historical/qmt_kline/evidence/backfill_acceptance/backfill_20260904_6f46046331d82b9d_verified.json（重新格式化的证据副本，不冒充服务器原文件字节）。

954是核对行数，不是新增行数。本回执没有insert/skip/update分项或全市场前后快照，不能据此声称954行全部跳过或独立证明范围外逐行未变。下一步原命令重跑同一批次，验收已发布批次的重复执行；全量九只回填尚未开始。下文未部署等描述为此前阶段记录，以本节为准。

## 最新：单批交付与验收入口已接入

实机修复（2026-09-07）：probe_ddfbb07ce66644b78407135c47f6a7d8 转换在创建交付目录前因采集时间含微秒被拒绝。回填转换现将原事件的采集完成时间向下截断到毫秒，再按原规则转UTC；保留原events.jsonl，不改K线时间、不放宽日增校验。新增微秒、时区及临近日末回归，验证可重复转换；更新包为qmt-backfill-acceptance-v2.zip。此次失败尚未上传或入库，无需重采或清理已有数据。

新增 `backfill_delivery_cli`：读取单只单日 probe 的CSV及哈希，重新检查18路、行数、业务键、活动形态及分钟/日线汇总，使用原事件日志中的采集完成时间生成真实Parquet/ZSTD。任务类型明确为 BACKFILL，名单来源为 BACKFILL_SYMBOLS，不伪装成全市场日增；回填名单快照ID带独立前缀。默认日增验证器继续拒绝BACKFILL。准备重试使用稳定run_id，原CSV改动拒绝转换。

`--publish` 复用严格主机密钥 SFTP 和临时目录原子发布，必须配置独立 `QMT_BACKFILL_SFTP_REMOTE_ROOT`，不能等于日增收件根目录。凭据沿用现有环境加载方式，不写到代码或命令参数中。

新增 `linux_backfill_import_cli`：指定已冻结的日期和股票，默认只读preflight，`--execute`单次发布一批并做完整范围内读回验收，生成独立BACKFILL_VERIFIED回执。已发布但回执丢失时可重新审核生成回执。入库仍使用既有日增环境的数据库和写入锁，收件目录独立；在锁内只读检查日增队列及收件目录，未入队新文件、传输中目录也使回填等待，不改写日增队列。它是单次入口，不安装timer、不循环运行。

首批实机验收固定为600584.SH、20260904，用已有样本验证与日增重叠。Windows脚本 `deploy/historical/qmt_kline/windows/prepare_backfill_acceptance.ps1` 已预填外部Python路径和证据目录，自动找最近完成的该日单股报告，仅转换不上传。代码包需解压到独立目录；不得覆盖远程正在使用的日增代码。验收阶段允许日期为20240307至20260904并受上市日期限制；该上限仅是小批验收门禁，不代替后续完整任务范围冻结。

本地端到端用真实PyArrow文件、模拟SFTP文件操作及模拟ClickHouse验证，不能作为实库验收或真实网络吞吐证明。尚未实际上传、部署或写生产库。原日增timer与QMT保持原状。全量一次性采集循环、全空停牌日的确认状态和回执自动取回尚未接入，本阶段只验收非空的单只单日交付。

Linux单批入口（使用既有服务环境，代码从独立解压目录运行）：

```text
python -m historical.qmt_kline.importer.linux_backfill_import_cli --delivery <回填独立收件目录/批次> --target-date 20260904 --symbols 600584.SH --receipt-root <回填回执目录>
```

先只读检查；真正单批发布在同一命令追加 `--execute`。收到 WAITING_FOR_DAILY 时留待下一次执行，不密集重试。回执是回填独立格式，不能直接送进原日增ACK消费程序。

状态：本地适配与模拟验收完成，尚未接入远程生产调度；不要直接将探测 CSV 插入正式表。

`BackfillCurrentStateAdapter` 是独立、显式启用的回填适配器。日增 worker 仍使用 `CurrentStateDailyAdapter`，其整日对账默认路径不变。新适配器接收固定的 `BackfillScope(trade_date, symbols)`，一批一个日期、全六周期三复权；清单证券必须与 sealed universe 完全一致。范围不从有数据的行或导出业务键推断。

回填对账使用 `BackfillClickHouseTransport` 的有序流式精确差集，将数据库查询限制到目标日期及清单内证券。返回少一根、多一根、内容或来源签名不一致均拒绝；范围外股票不参与本批差集。仍复用原有整个日分区的候选合并、键唯一性检查、整行双向差集、落盘恢复日志、分区替换和读回核对，保留范围外数据。相同内容跳过；不同内容遵守原有采集时间水位并递增 revision，不允许旧批次覆盖新内容。

初始化必须提供实际日增 `single_writer_lock_path`、同库配置及日增队列路径，回填不能单设一把锁。写入锁内、修改 ledger 前检查日增队列；队列缺失或存在未完成/待人工复核项时抛出 `DailyWorkPending`，调用方应当记为等待而非采集失败。等待状态不占锁、不应紧密循环重试。已有本批恢复日志时先完成中断发布；不同范围/批次的恢复日志不允许覆盖。

调度接入要求：每次选择回填前刷新日增收件队列，优先处理日增；一次仅提交一个回填批次后重新判断。锁内检查能看到已经入队的日增，不能发现尚未入队或正在传输的文件。日增在回填发布开始后到达时仍需等待当前小批结束；不强制中断分区发布。原 worker 的全市场门禁没有放宽，回填需要独立入口，不能伪装成全市场批次。

后续仍需接入正式回填清单/Delivery、调度入口、停牌及全空日处理与实库小批验收。本模块不决定哪些空日可以按停牌接受，不自动删除源端本次未返回的既有行。未部署到 Linux 或 Windows，未更改运行中的日增策略、timer 或表结构。

本地验证：新增6项测试覆盖重叠跳过、单根覆盖和范围外保留、范围内额外键拒绝、固定范围不一致拒绝、日增优先/共用锁、中断后恢复、查询参数化及日增查询不加范围条件。相关原有回归76项通过、1项跳过；跳过项不算通过。无实库写入测试。
