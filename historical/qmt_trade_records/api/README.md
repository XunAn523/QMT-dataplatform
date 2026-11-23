# QMT 委托与成交内网只读接口

状态：已收尾（2026-09-09，用户确认）。设计、实现、Linux部署、查询和分页验证、调用方接入及使用手册均已完成；现有服务继续运行。详见[部署验收记录](DEPLOYMENT_STATUS.md)。

本目录属于交易记录模块，与 collection、delivery、importer 同级。服务常驻 Linux，Windows 调用方经内网 HTTP 查询 PostgreSQL 数据，用途自行决定。不设登录、API Key、逐账户或逐 IP 权限；account_id 只作筛选。服务仅监听指定内网地址，公网不开放。按用户确认，服务端复用现有 quant 账号，由固定查询和 READ ONLY 事务控制只读；不改变 quant 自身权限。

- [调用方使用手册（可直接发送）](USER_GUIDE.md)
- [设计与数据口径](DESIGN.md)
- [OpenAPI 接口说明](openapi.json)（运行时也可访问 `/openapi.json`）
- [测试记录](TEST_RESULTS.md)
- [Windows 查询示例](examples/query_windows.ps1)
- [Linux 服务模板](deployment/qmt-trade-records-api.service)、[环境配置模板](deployment/example.env)

K 线接口归于 K 线模块，安排在其他股票历史数据回填之后，不在本目录实现。

## 首版用法

前缀 `/api/qmt-trade-records/v1`。以下都是 GET 请求，不携带认证头。

| 路径 | 必填条件 |
|---|---|
| `/accounts` | 无，返回有入库记录的账户，包括空批次账户 |
| `/accounts/{account_id}/orders` | date_from、date_to |
| `/accounts/{account_id}/trades` | date_from、date_to |
| `/accounts/{account_id}/coverage` | date_from、date_to |
| `/accounts/{account_id}/orders/detail` | trade_date、exchange_id、order_sys_id |
| `/accounts/{account_id}/trades/detail` | trade_date、exchange_id、trade_id |

日期格式为 YYYY-MM-DD，范围最多31个自然日。列表支持证券、市场、委托号、方向等精确条件，完整参数见 OpenAPI。默认200条，最多1000条；需要下一页时保持原条件并带上 `meta.next_cursor`，直到其为 null。不要求先调用 coverage。

金额和数量按十进制字符串返回，NULL 保留为 null。响应附带每日 coverage：IMPORTED 且行数为0表示已入库空批次；NOT_IMPORTED 表示尚无已提交批次，不能当成当天零交易。费用返回入库值，不在查询时重算。

Windows PowerShell 示例，替换内网地址和交易账户：

```powershell
./historical/qmt_trade_records/api/examples/query_windows.ps1 -BaseUrl 'http://192.168.1.10:8086' -AccountId 'demo-a' -DateFrom '2026-09-07' -DateTo '2026-09-07' -RecordType trades
```

示例默认打印一页完整 JSON；加 `-AllPages` 连续打印所有页。遇到错误时停止，由调用方决定重试。410 表示快照过期或服务重启，需要从首屏重新读取；快照默认有效30分钟，单进程缓存，只运行一个 worker。

## 安装与启动（配置后执行）

Python 3.12。以下命令从仓库根目录执行，使用本模块独立虚拟环境。主依赖版本已固定；数据库表沿用现有迁移，服务不会自动建表、改表或启动采集。

```bash
python3.12 -m venv historical/qmt_trade_records/api/.venv
historical/qmt_trade_records/api/.venv/bin/python -m pip install -r historical/qmt_trade_records/api/requirements.txt
export QMT_API_HOST=127.0.0.1
export QMT_API_PORT=8086
export QMT_API_DSN='service=qmt_trade_records_api'
historical/qmt_trade_records/api/.venv/bin/python -m historical.qmt_trade_records.api
```

DSN 使用 Linux 端 libpq service/passfile 配置；凭据不发给调用方，不提交仓库。不需要新建账号或执行授权SQL。启动器也接受现有 QMT_TRADE_RECORDS_POSTGRES_DSN，systemd模板已引用入库环境文件。`/health/ready` 检查必需列和读取权限，失败返回503且阻止业务读取；`/health/live` 仅表示进程存活。

Linux 正式配置时把 QMT_API_HOST 改成服务器实际内网 IPv4；启动器拒绝公网、通配地址和 IPv6，默认回环仅用于本机验证。主机防火墙仅放行实际内网网段访问该端口，不配置公网映射或公网代理。运行账号、仓库路径、环境文件和日志轮转需按实际服务器填写，systemd 服务已安装并验证 active、enabled，具体证据见部署验收记录。

## 本地独立数据库测试

测试直接执行现有 `20260904_trade_records.sql` 和 `20260907_fees.sql`，不复制生产交易数据。手续费迁移自带的配置种子按原脚本执行；所有委托、成交和入库批次都是虚构样本。

准备一个仅本机可达的临时 PostgreSQL 实例，端口默认55439、管理员角色默认 api_test_admin。可使用本机 PostgreSQL 的 initdb/pg_ctl，在专用空目录初始化。本次实例位于隔离工作树的 `.runtime/pgdata`，只监听127.0.0.1，测试完成后停止。

测试配置只接受端口和测试管理员名称，连接主机固定127.0.0.1。每次生成新的 `qmt_api_test_<随机串>` 数据库及只读角色，结束后删除本次创建的库与角色；测试不会接收生产 DSN，也不重用已有数据库。

```powershell
# 已准备本机独立PG实例后，从原仓库根目录运行：
py -3.12 -m venv historical/qmt_trade_records/api/.venv
./historical/qmt_trade_records/api/.venv/Scripts/python.exe -m pip install -r historical/qmt_trade_records/api/requirements-test.txt
$env:QMT_API_TEST_PORT = '55439'
$env:QMT_API_TEST_ADMIN = 'api_test_admin'
./historical/qmt_trade_records/api/.venv/Scripts/python.exe -m pytest historical/qmt_trade_records/api/tests -q
```

若从只有 api 目录的隔离工作树测试，设置 `QMT_API_TEST_SOURCE_ROOT` 为包含原迁移和来源合同的仓库根目录。Linux 可用相同测试代码，改用虚拟环境的 `bin/python`。

重新导出接口说明（不连接数据库）：

```bash
python -m historical.qmt_trade_records.api.export_contract
```

实现参考：[FastAPI lifespan](https://fastapi.tiangolo.com/advanced/events/)、[psycopg 连接池](https://www.psycopg.org/psycopg3/docs/advanced/pool.html)。
