# Hikyuu 日增部署

Hikyuu 日增直接通过 Hikyuu 官方 TDX 采集链读取股票和指数行情，写入
`hku_data`；自动运行不读取 QMT 行情，不查询 QMT API 进程，不依赖 QMT
服务是否运行。权息和当前财务使用既有官方采集链更新。

ClickHouse 连接配置由 Hikyuu 自己持有：

- 文件：`/etc/data-platform/hikyuu/clickhouse.json`
- 内容字段：`url`、`usr`、`pwd`；只允许现有本机 ClickHouse HTTP 端点。
- 权限：root:root、0600；服务和通过 sudo 执行的手工工具使用同一配置。
- 凭据不放入命令参数、Git、日志或企微通知。

初次从旧部署迁移时，以 chenhao 的 sudo 会话执行
`initialize_hikyuu_clickhouse.py --import-existing-connection`。此命令仅在
独立配置不存在时读取一次旧服务的连接信息，先只读验证数据库，再原子创建
文件；不创建账号、不调整数据库权限，不更改或重启旧服务。再次执行只验证
已有配置，不查询旧服务。也可用 `--from-file /secure/approved.json` 从已准备
好的 root:root 0600 文件初始化；运行时不设旧服务回退路径。

初始化后，使用相同 Python 环境运行
`scripts/verify/hikyuu_daily_service_auth.py`，在独立 systemd 文件系统和凭据
命名空间内只读验证三市场水位、官方行情/权息/财务模块启动，以及持证账户
对十个周期、三市场股票和指数的客户端读取（60 个样本）。沙箱属性直接读取
候选 service，检查通过后再安装或更新部署；数据库认证通过不能代替 SDK 验收。
独立配置缺失或权限不符时，安装、激活和更新都会停止。

SDK 在导入期间固定打开各账户 `~/.hikyuu` 下的 Python 和原生日志，早于
业务日志配置。service 保持 `ProtectSystem=strict`、`ProtectHome=read-only`，
只额外允许 `/root/.hikyuu` 和 `/home/xuanling/.hikyuu` 写入及日志轮转，
不修改官方包，不迁移账户主目录或许可证。验收会检查 passwd 中的实际目录与白名单一致，
SDK 子进程日志保存在 `daily_incremental/runtime-checks`，凭据会被脱敏。

定时策略保持工作日 15:30（Asia/Shanghai）启动，等待 TDX 数据就绪；后台
补跑仍通过 `hikyuu-daily-incremental.service`，保持原有锁和企微通知。
服务启动成功不等于入库验收成功，以发布收据和最终通知为准。

股票 1/5/15/30/60 分钟数据保留已实测的 TDX 时标差异：预期 `11:30` 缺失、
实际含 `13:00`，其余预期时点必须齐全；只有一分钟线允许原有可选 `09:30`。
五个周期的形状在 SH600293 的 2026-10-19 数据中确认，分别为 240/48/16/8/4 根，
均无重复。不据此推断两个时点等价，也不将缺失时点描述为已补齐。
不移时、不补造、不聚合；原始行按原时标入库，差异明细写入 SHA256 固定
的日增计划 `equity.session_clock_variants`，发布报告和企微显示非零差异计数。
其他缺失/额外时点仍阻止发布；此规则不扩展到指数或其他周期。
行情准备失败时，运行结果保留已精确核验的基础资料写入状态；行情尚未发送。

独立配置初次沿用已有数据库账号；它与 QMT 的配置文件、进程和生命周期
独立，但不表示创建了新的数据库账号。若该账号密码之后被管理员轮换，需
同步更新这份受保护配置，并重新执行只读认证检查。
