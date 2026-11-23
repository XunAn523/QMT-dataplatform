# 交易记录部署状态（2026-09-04，更新至2026-09-05）

> **2026-09-07 最终状态：验收完成，项目收尾。** 远程 Windows 交易记录四账户全部入库并确认 ACK；K 线最终为 `DELIVERY_CONFIRMED / PASS`。用户确认今天自动成功即可收尾，保持现有自动日增运行。以[最终验收与收尾记录](../20260907_QMT远程自动日增验收与收尾.md)为当前状态依据；下文早期日期的待验收、限定 canary 和连续两日要求保留为历史，不再作为本次交付待办。

> 当前状态以文末“2026-09-05远程Windows迁移与切换”为准。此前章节保留实施过程，不再代表当前任务、版本和真实数据行数。

异常恢复、18:00补传窗口及独立检查的最新状态见：[异常恢复与独立检查](20260904_异常恢复与独立检查.md)。其中Windows任务的管理员设置更新尚待用户确认，以下早期16:05截止及通知限制以新文档为准。

库表及数据卷物理位置见：[PostgreSQL物理存储位置](20260904_PostgreSQL物理存储位置.md)。

- PostgreSQL实例：现有 `quant-postgres`；新数据库 `qmt_trade_records`。
- 当前导入登录角色：复用原有 `quant`（按用户决定）。真实配置已切换并重新取得 `LINUX_PREFLIGHT_PASS`。
- 先前创建的 `qmt_trade_records` 登录角色已撤销本项目权限并删除；同名数据库和schema仍保留。现有登录角色为 `quant`、`top_traders_app`。
- schema：`qmt_trade_records`。
- 新表：`orders`、`trades`、`import_runs`，创建后核对均为0行。
- Linux连接配置：`/data/projects/test_home/config/historical/qmt_trade_records/environment.env`，权限0600，当前复用原有quant密码，仅在Linux本机处理，不进入Git。
- 当前 `quant` 用户真实连接检查：`LINUX_PREFLIGHT_PASS`；切换时三张表仍为0行。
- Windows侧此前已取得 `WINDOWS_PREFLIGHT_PASS`。
- 未导入正式交易记录。Linux交易记录timer已enabled/active，下次2026-09-04 15:29 CST；Windows已由用户管理员终端启用为Ready，下次2026-09-04 15:30。

隔离端到端验收已通过，见下文。下一步：部署已验证的更新，核对四个QMT正式采集开关，再安装并启用交易记录专用定时任务，验收15:30真实盘后批次。当前正式导入器拒绝 `acceptance_smoke`，不能把上午测试批次改成正式批次。

## 13:36 隔离端到端验收

- 结果：`ISOLATED_E2E_PASS`。使用4个虚拟账户，其中2个各有1条委托及1条成交，另外2个为空；不是实际券商交易数据。
- 覆盖：采集格式生成、SUCCESS校验、READY入队、真实SFTP、真实PostgreSQL事务入库、ACK返回Windows、完成后不再入队。
- 重复发送及重复导入通过；测试库最终2条委托、2条成交、4条导入记录，4个账户均为ACKNOWLEDGED。
- 正式库三张表验收前后均为0行；未操作K线流程，未启用交易记录定时任务。
- 测试库：`qmt_tr_test_e2e_20260904T133628_83b07d76`（同一PostgreSQL实例、独立数据库）。
- Linux测试文件及回执根目录：`/data/projects/test_home/acceptance/historical/qmt_trade_records/e2e_20260904T133628_83b07d76`。
- 本地完整报告：`D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\evidence\isolated_e2e\e2e_20260904T133628_83b07d76\report.json`。
- 测试库和证据保留，尚未清理；后续清理必须明确指定测试库和上述测试路径，不删除共享数据卷。
- 首次尝试`e2e_20260904T133159_f48d62b7`在本地入队失败，未连接服务器；遗留STARTED报告不代表正在运行。原因是临时路径265字符超过Windows限制，同目录短名213字符写入成功。已缩短队列和回执临时文件名并补回归测试。
- 本地交易记录测试：70 passed。此验收不替代四个QMT客户端的15:30自动触发和真实字段验收。

历史一次性建库脚本：`deploy/historical/qmt_trade_records/linux/provision_database.py`（保留部署历史，曾创建现已删除的专用角色，不代表当前账号方案）。
脚本拒绝已有同名库、角色或配置，不应重复运行。异常时保留配置以便人工恢复，不自动删除数据库。

账号切换脚本：`deploy/historical/qmt_trade_records/linux/use_existing_quant_account.py`。密码仅在Linux本机处理；配置原子替换且权限0600。角色清理不使用 `DROP OWNED` 或 `CASCADE`，不删除库表。

## 正式启动准备

- Linux复查：Asia/Shanghai，现有quant连接取得LINUX_PREFLIGHT_PASS。
- `/etc/systemd/system/qmt-trade-records.service`和`qmt-trade-records.timer`已安装，均disabled；未启动导入窗口。
- Windows安装返回“拒绝访问”，需要用户在管理员PowerShell执行下列命令（先保持禁用）：

```powershell
& 'D:\projects\pro\data-platform\deploy\historical\qmt_trade_records\windows\install_task.ps1' -EnvironmentFile 'C:\Users\Administrator\AppData\Local\data-platform\historical\qmt_trade_records\environment.ps1'
```

- 四个QMT使用同一份完整正式发布脚本：`D:\projects\pro\data-platform\artifacts\historical\qmt_trade_records\release\daily_trade_records_production.py`。内容与当前源文件一致，仅`PRODUCTION_ENABLED=True`，`ACCEPTANCE_SMOKE=False`；源文件默认仍保持禁用。
- 由用户在各QMT客户端编辑器粘贴完整脚本、保存，并重启该交易记录策略；不停止“每日采集”K线策略，不操作交易下单策略。账号取自QMT注入，无需手填。
- 启动预期日志：`QMT_TRADE_RECORDS_PRODUCTION_STARTED account_id=... collection_time=15:30 retry_time=16:00`。15:30前只等待；15:30后启动会立即尝试当日采集。
- 客户端策略存储文件不是可直接编辑的明文，本次未覆盖客户端文件，未确认四个客户端当前正式运行状态。
- 四个账户启动日志和Windows安装确认后，再启用两个专用定时器。Windows任务使用Interactive登录类型，Windows必须保持登录；锁屏可以，注销不可以。
- 当前交易记录测试71 passed；未修改K线运行代码或任务。

## 14:02 启用进展（以本节为准）

- 用户提供四个客户端正式启动截图：18886101811（13:53:33）、18885365763（13:58:20）、8885753611（13:59:04）、8890018561（13:59:49）。均显示PRODUCTION_STARTED及15:30采集、16:00补试。
- 用户管理员PowerShell安装输出TASK_STATUS=CREATED_DISABLED，确认Windows任务已创建。
- Linux专用timer已启用且active，下一次2026-09-04 15:29:00 CST，未手动启动service。
- Windows启用操作仍返回“拒绝访问”。需用户在管理员PowerShell运行：

```powershell
Enable-ScheduledTask -TaskName 'QMT Trade Records Daily Pipeline'
Get-ScheduledTaskInfo -TaskName 'QMT Trade Records Daily Pipeline' | Select-Object NextRunTime
```

- 预期NextRunTime为2026-09-04 15:30；须以实际命令输出核验。当前尚不能宣称两端自动化全部启用，也尚未完成真实盘后入库验收。

## 14:05 版本核对及Windows启用确认

- 用户已返回Windows任务Ready和NextRunTime=2026/9/4 15:30:00，两端定时器现已启用。
- Linux代码核验时仍为`8f0a4acf0c9b80f8dcec5f49b677ca4ac8dd589b`，dev分支，工作区干净。
- Linux导入service为inactive/dead、MainPID=0；实际处于运行状态的是timer，尚无旧版本导入进程。service会在15:29从仓库路径启动Python。
- 本轮提交包括隔离验收工具、quant账号部署工具、物理位置记录、Windows长路径修复及QMT启动日志；Linux生产导入器、systemd模板及入口脚本未改动。
- 提交后须将Linux仓库fast-forward到同一提交，再核对HEAD、入口文件哈希、已安装unit及预检结果。无需为代码同步提前启动导入器，也不重启K线服务。

## 企微通知接入

Windows交易记录轮询已按用户要求由5秒改为60秒：每轮处理后等待60秒（接近截止时缩短等待以按时结束）。15:30启动、15:35采集检查截止标记、16:05流程截止不变，QMT及Linux频率不变。现有计划任务直接引用仓库脚本，下次运行生效，无需重新注册。

- 按用户要求复用K线机器人；仅复制DPAPI密文到交易记录独立目录，不引用K线运行模块、不修改K线配置。
- 独立凭据：`C:\Users\Administrator\AppData\Local\data-platform\historical\qmt_trade_records\qmt-wecom-webhook.dpapi`，默认由任务用户LOCALAPPDATA定位，也可通过`QMT_TRADE_RECORDS_WECOM_WEBHOOK_FILE`指定。
- Windows现有任务入口已加载通知凭据，无需重新注册任务。地址只在进程环境中短暂解密，退出清理，不进入Git或日志。
- Windows统一通知开始处理、全部ACK确认成功、处理超时或程序异常；消息前缀为“QMT交易记录”，账户仅显示尾号。Linux不重复发消息。
- 机器人发送失败只记录脱敏错误，不更改采集、入库和ACK结果；当前通知不自动重发，重复手动运行可能重复通知。
- 实际连接测试取得`QMT_TRADE_RECORDS_WECOM_SENT`，明确标注非盘后入库成功。交易记录测试79 passed。
- 范围限制：电脑关机、任务未启动、Python启动前的环境/凭据加载失败，以及进程被强制终止，不保证企微通知；本次未增加独立失联监控。

## 2026-09-05 远程Windows迁移与切换

- 2026-09-04正式批次已由原Windows完成真实闭环：尾号1811为24笔委托、39笔成交，尾号5763为10笔委托、9笔成交，尾号3611和8561均为0；合计34笔委托、48笔成交，四账户全部ACK确认。
- 远程主机`XUANLING07`使用用户`xuanling07\xuanling08`，仓库固定为`D:\projects\pro\data-platform`；交易记录独立venv、环境文件、DPAPI密文、source、queue和logs路径已经安装。
- 同一正式发布文件`artifacts\historical\qmt_trade_records\release\daily_trade_records_production.py`已加载到四个QMT；SHA-256为`5CD7D74F93410DA056E9041B51048FBFBDDFE001638AE55E10E44472AB2694E8`。四个启动日志均显示`PRODUCTION_STARTED`、15:30采集和16:00补试，账户ID自动识别正确。
- 远程禁用态E2E `e2e_20260905T102427_68b0211e`通过真实SFTP、Linux测试PostgreSQL事务、ACK生成、远程Windows下载校验和防重复入队；4个模拟账户全部`ACKNOWLEDGED`。这证明ACK能够正确返回远程Windows，但不替代首个真实交易日批次。
- 企微中文编码修复后，远程连接测试正确显示“远程Windows迁移连接测试（任务仍处于禁用状态）”。
- 原Windows交易记录任务已Disabled；远程`QMT Trade Records Daily Pipeline`已Ready，下次运行时间为2026-09-07 15:30。远程任务使用Interactive登录类型，允许断开RDP，不允许注销Windows用户。
- Linux仓库已由`5115e81` fast-forward至`5e92469`且工作区干净；`qmt-trade-records.timer`和`qmt-trade-records-watchdog.timer`均enabled/active，下次分别为2026-09-07 15:29和16:00。数据库、表、unit和依赖没有变更。
- 当前迁移部署已完成；剩余验收是2026-09-07真实盘后四账户自动采集、Windows自动发送、PostgreSQL入库、Linux ACK及远程Windows最终确认。成功后迁移可交付，日常无需人工触发；异常仍由企微告警并自动补传至18:00。
