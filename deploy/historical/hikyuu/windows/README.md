# 投研端远程 Windows：第一步环境盘点

仅在原 QMT 日增所在的远程 Windows 执行。当前本机不启动行情下载。
此步骤不连接终端、不下载行情、不上传、不写数据库、不停旧任务，也不安装新任务。

通过 Git 拉取交付提交后，在 UU 中打开远程 Windows 的 PowerShell。
先运行 `hostname`，确认这是指定远程机；准备实际的 Python、投研端根目录和
已存在的任务工作目录。不要套用之前聊天中的本机安装路径。

在仓库根目录执行（替换四个占位值）：

```powershell
powershell -NoProfile -File .\deploy\historical\hikyuu\windows\inspect_terminal.ps1 `
  -ExpectedComputerName '远程计算机名' `
  -PythonExe '远程机Python完整路径' `
  -TerminalDirectory '远程机投研端安装根目录' `
  -WorkRoot '远程机已存在的任务工作目录'
```

回传全部输出，包括状态、提交号及旧任务名称。脚本不输出终端完整配置、环境变量、
任务命令参数或凭据。`INVENTORY_READY` 只代表配置与依赖可发现，不代表终端连接、
下载、SFTP 或入库验收通过。任务列表用于定位，不能单靠名称自动关闭任务。
若任务查询权限不足，可用任务计划程序人工盘点后补充。

下一步按实际环境准备终端连接及有界样本采集入口、复用既有 SFTP 链，执行两项验收
与真实试回填，再切换日增。当前入口不包含采集或正式发布功能。

## 首个有界采集样本

已通过连接目录检查后，在 xuanling07 保持投研端登录，旧采集策略保持停止。
以下入口实际下载一只证券一天的三个周期；不上传、不入库、不清理缓存。

```powershell
Set-Location 'D:\projects\pro\data-platform'
& '.\historical\hikyuu\.venv-terminal\Scripts\python.exe' -X utf8 -m historical.hikyuu.ingest.collect_terminal_sample --expected-host xuanling07 --terminal 'D:\QMT\实盘\迅投极速交易终端睿智融科版' --code 600000.SH --day 20200708
```

输出原始 CSV 和 manifest 到独立的 `artifacts/historical/hikyuu/terminal_samples/`
批次目录，不覆盖旧批次。回传完整控制台输出。`SAMPLE_COLLECTED_NOT_ACCEPTED`
仅表示三个周期均有数据并保存；不证明覆盖完整、单位正确或完成入库/复权验收。

## 离线生成转换候选

对采集 manifest 执行 `python -m historical.hikyuu.ingest.prepare_terminal_sample --manifest <实际manifest路径>`。
该入口验证源文件哈希，核对索引/上海时间/Unix 毫秒一致性，保留零成交分钟，
生成旧 QMT 编码规则下的候选、精度损失和跨周期汇总报告。不下载、不上传、不入库。
不沿用旧迁移脚本的 2024-03-07 起点限制。量额倍率仍属待验收候选，不能直接正式发布。

## 样本 SFTP 上传

`upload_sample.ps1 -Report <候选report.json>` 从已禁用的 `QMT DAILY Pipeline`
任务读取既有环境文件，使用旧交付 Python 和严格 known_hosts/DPAPI 凭据。
用原来配置凭据的 Windows 用户执行；不启用或运行旧任务，不输出密码。
只上传哈希绑定的三个原始 CSV、三个候选 JSONL、两份报告及 bundle.json。
目录为旧 qmt_kline 收件目录的同级 `hikyuu_terminal_samples/sample_<内容哈希>`，
不投递旧入库队列；临时目录回读哈希验证后改名，重复执行校验已存在同内容目录。
上传成功不代表入库成功，不清理本地文件或终端缓存。失败的 partial 目录留存排查。

## 跨权息事件采样

在远程 Windows xuanling07 保持投研端登录，执行：

```powershell
& '.\historical\hikyuu\.venv-terminal\Scripts\python.exe' -X utf8 -m historical.hikyuu.ingest.collect_terminal_adjustment --expected-host xuanling07 --terminal 'D:\QMT\实盘\迅投极速交易终端睿智融科版'
```

固定下载 600000.SH 的 20200701—20200807 日线，保存 none/back/back_ratio，
另读取 20200720—20200731 重叠区间以检查查询边界影响，保存采集前后权息快照。
控制台只输出摘要，完整 CSV、哈希和差异写入 terminal_adjustment 独立批次目录。
成功状态仅表示证据保存完成；全历史复权基准及 Hikyuu 权息计算仍待核对。

采集完成后，同一 `upload_sample.ps1 -Report <本批manifest.json>` 入口支持上传跨事件证据。
仅打包清单绑定的六份日线、两份权息快照和 manifest，使用独立 adjustment-v1 bundle
格式及原有隔离证据收件目录；校验哈希后上传，不进入正式入库队列。

追加 `--full-history` 将 wide 区间扩至上市日 19991110，截至 20200807，
仍只下载一只股票的日线，short 区间不变。入口要求实际返回上市日锚点，
但不据此宣称交易日完整；后续服务器端仍需核对历史权息与复权基准。
生成独立 `600000_history_` 批次，可复用同一上传入口；此前只支持局部区间的
服务器诊断入口不能直接用于该历史批次。

股改专项采样使用 `--case guanggang` 或 `--case langqi`，分别固定为
600894.SH 的 20060101—20060428、000523.SZ 的 20050101—20060120 日线。
两者保存三种口径、重叠区间及前后权息快照，要求实际事件日前后均有数据。
窗口包含停牌期，不填充、不以自然日数量判断完整性。可复用上传入口；浦发专用
服务器比较器明确拒绝这两种样本，防止按错证券或事件日期计算。
