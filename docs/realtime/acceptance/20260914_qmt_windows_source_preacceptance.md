# QMT Windows source 工程预验收

日期：2026-09-14

结论：Windows CPython 3.11 的唯一真实 QMT source 入口已经实现并通过离线工程预验收；计划任务只安装为 Disabled，本次没有创建 enable marker、没有启动任务、没有导入或连接 `xtquant`。

## 已实现边界

- `realtime.runtime.windows_qmt_source` 是 Windows 真实 source 唯一入口；只负责 owner lease、真实 binding 和 raw 发布，不打开 WAL、checkpoint、拟合器或 gateway。
- source 必须由 CPython 3.11 运行，binding 必须精确为 `realtime.providers.qmt.real_binding`，并要求人工创建、内容精确匹配的 enable marker。
- 控制面 DSN 只从独立文件读取，不进入命令行或环境模板；`--check` 只校验配置，不连接 PostgreSQL、不导入 binding、不调用 SDK。
- vendor `site-packages` 不复制进项目或 venv；只在持久 owner lease 和 generation 分配成功后、真实 `connect()` 内加入模块搜索路径，然后校验已安装 release。
- SDK callback 仍只写入有界内存队列；发布线程通过 `ZmqLivePublisher.try_publish_binary(..., DONTWAIT)` 向 WSL 发布 raw fact，Windows source 不等待 WAL、拟合或消费者。
- Windows PUB 仅允许本机接口；推荐 WSL mirrored networking 使用 `127.0.0.1`。NAT 模式只能绑定专用 Windows 接口并用 Windows Firewall 限制到 WSL vEthernet，禁止公网暴露。
- WSL raw/L2/bar 角色已开放 `AF_INET/AF_INET6`，其余 checkpoint、archive 和内部派生端点仍维持 Unix IPC。
- 计划任务按交互式 QMT 宿主用户运行、隐藏窗口、自愈重启，但安装完成后强制 Disabled，且安装脚本不调用 `Start-ScheduledTask`。

## 生产启用顺序

1. 用 `bootstrap_qmt_source.ps1` 创建项目独立 CPython 3.11 venv；脚本只安装项目和控制面依赖，不复制 SDK。
2. 将 `qmt.env.example` 复制到主机受控目录，填写固定 manifest、release、vendor 路径、source bind endpoint 和凭据文件路径。
3. 执行 `run_qmt_source.ps1 -ProjectRoot ... -EnvironmentFile ... -Check`，确认配置通过。
4. 用 `install_qmt_source_task.ps1` 注册 Disabled 任务；确认 WSL consumers 已配置相同 raw TCP endpoint 且旧数据中台仍健康。
5. 只有后续跨运行域 owner guard 和蓝绿门禁通过后，才人工写入 marker 内容 `ENABLE_QMT_WINDOWS_SOURCE_V1` 并启用任务。

## 本步未授权

本记录不代表真实 SDK、真实交易时段、24 小时或五交易日验收通过，也不改变截断样本中的 `step8_eligible=false`。它只允许进入跨运行域 owner guard 开发。

## 验证记录

- Windows source 与 real binding 针对性测试：13 passed。
- `python -m pytest realtime -q`：328 passed，12 subtests passed。
- `verify_qmt_process_topology.py`：PASS。
- `verify_runtime_isolation.py`：PASS，`non_owner_qmt_imports=0`。
- 全部 Windows PowerShell 部署脚本通过 parser 语法校验。
