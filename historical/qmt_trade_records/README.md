# QMT 交易记录

> 2026-09-08：原交易记录链路已验收，不等于新手续费重算已完成生产验证。手续费重算验证仍是待办，见[项目当前进度](../../docs/项目当前进度.md)。

> **2026-09-07 最终状态：验收完成，项目收尾。** 远程 Windows 交易记录四账户全部入库并确认 ACK；K 线最终为 `DELIVERY_CONFIRMED / PASS`。用户确认今天自动成功即可收尾，保持现有自动日增运行。以[最终验收与收尾记录](../../docs/historical/20260907_QMT远程自动日增验收与收尾.md)为当前状态依据；下文早期日期的待验收、限定 canary 和连续两日要求保留为历史，不再作为本次交付待办。

本模块负责 QMT 账户的历史委托与成交记录，与 `historical.qmt_kline`（K 线模块）相互独立。交易记录使用自己的采集产物、交付状态、部署任务、Python 虚拟环境、SFTP 路径、入库确认（ACK）和 PostgreSQL 入库程序。

## 当前阶段

2026-09-07，远程 Windows 生产部署及无人值守的每日采集、SFTP 传输、PostgreSQL 入库和 ACK 确认已通过验收。四个账户均已完成，现有每日自动化继续运行。

## 项目目录归属

`qmt_trade_records` 是完整的 QMT 交易记录模块；采集、传输、入库和调用接口是其下并列的业务子模块。目录按业务环节及公共支撑职责划分。

### 业务流程

数据主流程：QMT → 采集文件 → SFTP 传输 → PostgreSQL 入库 → 内网系统调用。调用接口尚待设计。

| 目录 | 职责 |
| --- | --- |
| [collection/](collection/) | 采集：在 QMT 中读取委托、成交记录，生成采集产物；包含采集探测脚本。 |
| [delivery/](delivery/) | 传输与交付协调：监测采集结果、SFTP 上传、接收入库确认（ACK），以及 Windows 侧流程调度和检查。 |
| [importer/](importer/) | 入库：Linux 侧处理收到的数据并写入 PostgreSQL；当前手续费计算逻辑也位于此处。 |
| [api/](api/) | 调用接口：供内网其他系统查询、使用交易记录；接口设计及后续实现归入此目录。 |

### 规则、数据库结构与质量保障

| 目录 | 职责 |
| --- | --- |
| [contracts/](contracts/) | 数据合同：定义数据格式、字段及校验规则，供各业务环节遵循。 |
| [migrations/](migrations/) | 数据库结构变更：保存 PostgreSQL 建表及后续结构变更 SQL，包括手续费相关变更。 |
| [validation/](validation/) | 数据验收：检查实际探测结果或每日采集产物是否符合合同要求。 |
| [tests/](tests/) | 自动化测试：验证采集、传输、入库、手续费等程序行为，防止代码修改引入回归。 |

`validation` 检查某批实际数据是否合格，`tests` 检查程序行为是否正确。

### 运维与基础文件

| 目录或文件 | 职责 |
| --- | --- |
| [operations/](operations/) | 运维：部署检查、运行巡检、异常监控、企业微信通知及隔离验收工具。 |
| `.venv-windows/` | 本机 Windows Python 虚拟环境，保存解释器及依赖包，不属于业务代码。 |
| [__init__.py](__init__.py) | Python 包标识，支持按模块导入。 |
| [README.md](README.md) | QMT 交易记录模块的说明入口。 |

## 每日采集与运行配置

`collection/daily_trade_records_collector.py` 是独立运行在 QMT 内置 Python 中的每日采集策略。

- 账户来源：从 QMT 策略交易环境接收 `account` 和 `accountType`，并与 `ACCOUNT` 对象核对。
- 运行时间：每天 15:30 执行，16:00 安排一次重试。
- 生产开关：`PRODUCTION_ENABLED` 默认关闭（`False`）。

## QMT 采集探测与验收

探测脚本用于确认 QMT 能否读取目标账户的委托与成交数据：

```text
historical/qmt_trade_records/collection/qmt_trade_detail_probe.py
```

1. 将脚本复制到一个 QMT 客户端，在策略交易界面添加策略并选择目标账户。
2. 明确将 `PROBE_ENABLED` 改为 `True`，启用探测。
3. 策略使用 QMT 注入的 `account` 和 `accountType`，源码不保存账户值；先与 `ACCOUNT.m_strAccountID` 核对，再查询 `ACCOUNT`、`ORDER` 和 `DEAL`。
4. 探测结果封存到本地 `account_id=<account>` 目录下，不发送文件、不连接 PostgreSQL，也不更改账户。

复制探测结果目录后，在 QMT 外使用后续配置的交易记录专用 Python 环境进行校验：

```powershell
python -m historical.qmt_trade_records.validation.validate_probe <probe-directory>
```

探测结果包含 QMT 对象的原始属性，属于账户私有数据，不得提交到 Git。

## 盘中验收试跑

15:30 前可临时设置以下开关，立即运行一次验收试跑（烟测），不影响生产状态：

```python
PRODUCTION_ENABLED = False
ACCEPTANCE_SMOKE = True
```

试跑在 `after_init` 中执行一次，结果只写入 `evidence/acceptance_smoke`。产物清单（manifest）永久标记为 `acceptance_smoke=true`，表示盘中快照，不能作为当日最终生产批次。

试跑结束后，必须将 `ACCEPTANCE_SMOKE` 恢复为 `False`。程序不允许同时开启生产模式和验收试跑。

## 采集产物与目录

每日成功批次按以下目录结构原子发布：

```text
runtime/source/account_id=<id>/completed/trade_date=YYYYMMDD/<run_id>/
  orders.csv
  trades.csv
  manifest.json
  manifest.sha256
  SUCCESS
```

当日没有委托或成交记录，也可以形成有效的成功批次。CSV 提供固定的查询列，并在 `raw_json` 中保留 QMT 的全部 `m_` 属性。

## 已发布批次离线校验

在 QMT 外运行以下命令，校验已发布的每日批次：

```powershell
python -m historical.qmt_trade_records.validation.validate_daily_run <run-directory>
```
