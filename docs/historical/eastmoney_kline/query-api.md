# 历史 K 线查询 API 使用文档

## 1. 接口说明

- 方法：`GET`
- 路径：`/api/v1/historical/klines`
- 返回格式：NDJSON（`application/x-ndjson`）
- 时间范围：`start` 包含，`end` 不包含，即 `[start, end)`
- 当前数据源：仅支持 `eastmoney`
- 查询对象：ClickHouse 的 `_current` 视图，只返回每根 K 线的当前版本
- 返回行数：接口不设置总行数上限，数据按流式响应逐行返回

## 2. 启动接口

先设置 ClickHouse 连接信息。不要把真实密码写入源码或提交到 Git。

PowerShell：

```powershell
$env:DATA_PLATFORM_CLICKHOUSE_URL = "http://127.0.0.1:18123"
$env:DATA_PLATFORM_CLICKHOUSE_USER = "default"
$env:DATA_PLATFORM_CLICKHOUSE_PASSWORD = "你的密码"

python -m uvicorn historical.eastmoney_kline.api.app:app --host 0.0.0.0 --port 18090
```

Linux：

```bash
export DATA_PLATFORM_CLICKHOUSE_URL='http://127.0.0.1:8123'
export DATA_PLATFORM_CLICKHOUSE_USER='default'
export DATA_PLATFORM_CLICKHOUSE_PASSWORD='你的密码'

python3 -m uvicorn historical.eastmoney_kline.api.app:app --host 0.0.0.0 --port 18090
```

启动后可访问自动生成的接口页面：

```text
http://127.0.0.1:18090/docs
http://192.168.100.39:18090/docs
```

`0.0.0.0` 是服务监听地址，客户端访问时应使用服务器实际 IP，例如
`192.168.100.39`。跨机器访问还需放行 TCP 18090 入站端口。

## 3. 查询参数

所有参数均为必填。

| 参数 | 类型 | 可选值或格式 | 说明 |
|---|---|---|---|
| `source` | string | `eastmoney` | 数据来源 |
| `symbol` | string | 如 `688449.SH` | 六位证券代码，后缀支持 `SH`、`SZ`、`BJ` |
| `start` | datetime | ISO 8601，必须带时区 | 查询开始时间，包含该时间点 |
| `end` | datetime | ISO 8601，必须带时区 | 查询结束时间，不包含该时间点，且必须晚于 `start` |
| `period` | string | `1m`、`5m`、`15m`、`30m`、`60m`、`1d`、`1w`、`1M` | K 线周期，大小写敏感 |
| `adjustment` | string | `none`、`qfq`、`hfq` | 不复权、前复权、后复权 |

推荐使用 `+08:00` 表示上海时区。直接手写 URL 时，`+` 应编码为 `%2B`；使用
`curl.exe --get --data-urlencode`、`curl --get --data-urlencode` 或 HTTP 客户端
参数字典时会自动编码。

## 4. 调用示例

### Windows PowerShell：curl.exe

Windows 10/11 通常自带 `curl.exe`。显式写 `.exe` 可以避免 Windows PowerShell
把 `curl` 解析为 `Invoke-WebRequest` 别名。`-sS` 表示隐藏进度条，但保留错误信息。

```powershell
curl.exe -sS --get "http://192.168.100.39:18090/api/v1/historical/klines" `
  --data-urlencode "source=eastmoney" `
  --data-urlencode "symbol=688449.SH" `
  --data-urlencode "start=2026-08-21T00:00:00+08:00" `
  --data-urlencode "end=2026-08-22T00:00:00+08:00" `
  --data-urlencode "period=1m" `
  --data-urlencode "adjustment=qfq"
```

保存到文件：

```powershell
curl.exe -sS --get "http://192.168.100.39:18090/api/v1/historical/klines" `
  --data-urlencode "source=eastmoney" `
  --data-urlencode "symbol=688449.SH" `
  --data-urlencode "start=2026-08-21T00:00:00+08:00" `
  --data-urlencode "end=2026-08-22T00:00:00+08:00" `
  --data-urlencode "period=1m" `
  --data-urlencode "adjustment=qfq" `
  --output "688449.SH_2026-08-21_1m_qfq.ndjson"
```

### Linux/macOS：curl

```bash
curl -sS --get 'http://192.168.100.39:18090/api/v1/historical/klines' \
  --data-urlencode 'source=eastmoney' \
  --data-urlencode 'symbol=688449.SH' \
  --data-urlencode 'start=2026-08-21T00:00:00+08:00' \
  --data-urlencode 'end=2026-08-22T00:00:00+08:00' \
  --data-urlencode 'period=1m' \
  --data-urlencode 'adjustment=qfq'
```

保存到文件：

```bash
curl -sS --get 'http://192.168.100.39:18090/api/v1/historical/klines' \
  --data-urlencode 'source=eastmoney' \
  --data-urlencode 'symbol=688449.SH' \
  --data-urlencode 'start=2026-08-21T00:00:00+08:00' \
  --data-urlencode 'end=2026-08-22T00:00:00+08:00' \
  --data-urlencode 'period=1m' \
  --data-urlencode 'adjustment=qfq' \
  --output 688449.SH_2026-08-21_1m_qfq.ndjson
```

### Windows PowerShell：Invoke-WebRequest

`Invoke-WebRequest` 会把完整响应加载到内存，只建议用于小范围查询或调试：

```powershell
$uri = "http://192.168.100.39:18090/api/v1/historical/klines?source=eastmoney&symbol=688449.SH&start=2026-08-21T00%3A00%3A00%2B08%3A00&end=2026-08-22T00%3A00%3A00%2B08%3A00&period=1m&adjustment=qfq"
$response = Invoke-WebRequest -Uri $uri -Method Get

$response.StatusCode
$response.Content
```

大范围 NDJSON 查询或直接保存文件时，优先使用 `curl.exe`。

### Python 流式读取

```python
import json

import httpx

params = {
    "source": "eastmoney",
    "symbol": "688449.SH",
    "start": "2026-08-21T00:00:00+08:00",
    "end": "2026-08-22T00:00:00+08:00",
    "period": "1m",
    "adjustment": "qfq",
}

with httpx.stream(
    "GET",
    "http://192.168.100.39:18090/api/v1/historical/klines",
    params=params,
) as response:
    response.raise_for_status()
    for line in response.iter_lines():
        row = json.loads(line)
        print(row["symbol"], row["bar_start"], row["close"])
```

## 5. 本机现有数据验证

本机 ClickHouse 当前已导入 `688449.SH` 在 `2026-08-21` 的四份东方财富样本。
先启动 18090 端口的 API，再在另一个 PowerShell 窗口运行：

```powershell
$cases = @(
    @{ period = "1m"; adjustment = "hfq";  expected = 240 },
    @{ period = "1m"; adjustment = "none"; expected = 240 },
    @{ period = "1m"; adjustment = "qfq";  expected = 240 },
    @{ period = "5m"; adjustment = "none"; expected = 48 }
)

foreach ($case in $cases) {
    $body = curl.exe -sS --get "http://127.0.0.1:18090/api/v1/historical/klines" `
        --data-urlencode "source=eastmoney" `
        --data-urlencode "symbol=688449.SH" `
        --data-urlencode "start=2026-08-21T00:00:00+08:00" `
        --data-urlencode "end=2026-08-22T00:00:00+08:00" `
        --data-urlencode "period=$($case.period)" `
        --data-urlencode "adjustment=$($case.adjustment)"
    $rows = @($body -split "`n" | Where-Object { $_.Trim() })

    [pscustomobject]@{
        Period     = $case.period
        Adjustment = $case.adjustment
        Rows        = $rows.Count
        Expected    = $case.expected
        Passed      = ($rows.Count -eq $case.expected)
    }
}
```

预期结果：

```text
Period Adjustment Rows Expected Passed
------ ---------- ---- -------- ------
1m     hfq         240      240   True
1m     none        240      240   True
1m     qfq         240      240   True
5m     none         48       48   True
```

只查看一份数据的前两行：

```powershell
$body = curl.exe -sS --get "http://127.0.0.1:18090/api/v1/historical/klines" `
    --data-urlencode "source=eastmoney" `
    --data-urlencode "symbol=688449.SH" `
    --data-urlencode "start=2026-08-21T00:00:00+08:00" `
    --data-urlencode "end=2026-08-22T00:00:00+08:00" `
    --data-urlencode "period=1m" `
    --data-urlencode "adjustment=qfq"

$body -split "`n" | Select-Object -First 2
```

这些行数是当前本机样本的验收值；以后新增或删除数据后，应按实际数据调整预期值。

## 6. 返回格式

响应不是一个 JSON 数组，而是每行一个完整 JSON 对象。客户端可以边接收、边解析，
不需要等待全部数据加载到内存。

```ndjson
{"source":"eastmoney","symbol":"688449.SH","bar_period":"1m","adjustment":"qfq","bar_start":"2026-08-21 09:31:00.000","open":45.10000000,"high":45.20000000,"low":45.08000000,"close":45.18000000,...}
{"source":"eastmoney","symbol":"688449.SH","bar_period":"1m","adjustment":"qfq","bar_start":"2026-08-21 09:32:00.000","open":45.18000000,"high":45.25000000,"low":45.15000000,"close":45.22000000,...}
```

接口固定返回以下 34 个字段，顺序与 ClickHouse 写入合同一致。

| 字段 | ClickHouse 类型 | 含义 |
|---|---|---|
| `source` | `LowCardinality(String)` | 数据来源 |
| `source_dataset_id` | `LowCardinality(String)` | 来源数据集标识 |
| `asset_class` | `LowCardinality(String)` | 资产类别，当前为股票 |
| `exchange` | `LowCardinality(String)` | 交易所代码 |
| `symbol` | `String` | 标准证券代码 |
| `provider_security_id` | `String` | 数据商证券标识 |
| `bar_period` | `LowCardinality(String)` | K 线周期 |
| `interval_minutes` | `Nullable(UInt16)` | 分钟周期长度；日、周、月线为空 |
| `adjustment` | `LowCardinality(String)` | 复权方式 |
| `trade_date` | `Date` | 交易日 |
| `bar_start` | `DateTime64(3, 'Asia/Shanghai')` | K 线时间，上海时区 |
| `provider_bar_time` | `String` | 数据商返回的原始时间 |
| `open` | `Decimal(24, 8)` | 开盘价 |
| `high` | `Decimal(24, 8)` | 最高价 |
| `low` | `Decimal(24, 8)` | 最低价 |
| `close` | `Decimal(24, 8)` | 收盘价 |
| `volume` | `Decimal(38, 6)` | 成交量 |
| `amount` | `Decimal(38, 6)` | 成交额 |
| `amplitude_pct` | `Nullable(Decimal(20, 8))` | 振幅百分比 |
| `change_pct` | `Nullable(Decimal(20, 8))` | 涨跌幅百分比 |
| `change_amount` | `Nullable(Decimal(24, 8))` | 涨跌额 |
| `turnover_pct` | `Nullable(Decimal(20, 8))` | 换手率百分比 |
| `pre_close` | `Nullable(Decimal(24, 8))` | 前收盘价 |
| `volume_unit` | `LowCardinality(String)` | 成交量单位 |
| `amount_unit` | `LowCardinality(String)` | 成交额单位 |
| `is_final` | `UInt8` | 是否为最终完成数据，`1` 为是 |
| `quality_status` | `LowCardinality(String)` | 数据质量状态 |
| `source_endpoint` | `String` | 来源接口标识 |
| `source_fields_version` | `LowCardinality(String)` | 来源字段版本 |
| `source_row_hash` | `FixedString(64)` | 来源行 SHA-256 |
| `manifest_id` | `String` | 采集清单标识 |
| `source_fetched_at` | `DateTime64(3, 'UTC')` | 来源抓取时间 |
| `ingested_at` | `DateTime64(3, 'UTC')` | 入库时间 |
| `revision` | `UInt64` | 去重和版本选择值 |

可空字段没有值时返回 JSON `null`。没有匹配数据时，HTTP 状态仍为 `200`，响应体为空。

## 7. 状态码

| 状态码 | 含义 |
|---:|---|
| `200` | 查询成功；可能返回多行，也可能为空 |
| `422` | 参数缺失、格式错误、时间未带时区，或 `end` 不晚于 `start` |
| `502` | API 无法连接 ClickHouse，或 ClickHouse 查询失败 |

## 8. 当前边界

- 当前接口没有鉴权；部署到服务器时不应直接暴露到公网。
- 当前仅查询标准 K 线，不提供聚合、分页或字段裁剪。
- 所有调用统一使用 NDJSON，调用方不需要根据数据量切换解析方式。
- 接口代码位于 `historical/eastmoney_kline/api/app.py`，ClickHouse 读取代码位于
  `historical/eastmoney_kline/api/clickhouse_reader.py`。
