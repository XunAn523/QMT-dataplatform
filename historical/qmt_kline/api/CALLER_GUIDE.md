# QMT K线查询 API 调用手册

适用对象：需要在公司内网查询已发布QMT历史K线的开发、研究及数据使用人员。

## 1. 接入信息

- 服务地址：`http://192.168.251.1:8087`
- API前缀：`/api/qmt-kline/v1`
- 访问范围：仅内网
- 鉴权方式：无登录、无API Key
- 数据权限：能够访问该内网地址的调用方可查询全部已发布K线
- 查询性质：只读；接口不会启动采集、修改数据或生成ACK

请勿把该地址通过公网端口映射、反向代理或其他方式暴露到公网。

先检查服务是否可用：

```powershell
Invoke-RestMethod -Method Get -Uri 'http://192.168.251.1:8087/health/ready'
```

正常响应：

```json
{"status":"ok"}
```

## 2. 支持的K线

证券代码使用库内标准格式，例如：

- 上海证券：`600584.SH`
- 深圳证券：`000001.SZ`
- 北京证券：使用库内实际保存的 `.BJ` 代码

支持以下查询组合：

| 参数 | 可选值 | 含义 |
|---|---|---|
| `period` | `1m`、`5m`、`15m`、`30m`、`1h`、`1d` | K线周期 |
| `adjustment` | `none` | 不复权 |
| `adjustment` | `qfq` | 前复权 |
| `adjustment` | `hfq` | 后复权 |

查看服务当前支持的全部18种组合：

```powershell
Invoke-RestMethod -Method Get -Uri `
  'http://192.168.251.1:8087/api/qmt-kline/v1/routes'
```

## 3. 查询一页K线

接口：

```text
GET /api/qmt-kline/v1/symbols/{symbol}/bars
```

参数：

| 参数 | 必填 | 说明 |
|---|---:|---|
| `symbol` | 是 | 路径中的证券代码 |
| `period` | 是 | K线周期 |
| `adjustment` | 是 | 复权方式 |
| `date_from` | 是 | 开始日期，格式`YYYY-MM-DD`，包含当天 |
| `date_to` | 是 | 结束日期，格式`YYYY-MM-DD`，包含当天 |
| `limit` | 否 | 每页数量，默认200，范围1至1000 |
| `cursor` | 否 | 下一页游标，只使用服务返回值 |

日期闭区间最多包含366天。

PowerShell示例：

```powershell
$Base = 'http://192.168.251.1:8087'
$Uri = "$Base/api/qmt-kline/v1/symbols/600584.SH/bars?period=1m&adjustment=none&date_from=2026-09-04&date_to=2026-09-04&limit=200"
$Result = Invoke-RestMethod -Method Get -Uri $Uri

$Result.items | Format-Table bar_time,open,high,low,close,volume,amount
$Result.coverage
$Result.meta
```

curl示例：

```bash
curl --fail --silent --show-error \
  'http://192.168.251.1:8087/api/qmt-kline/v1/symbols/600584.SH/bars?period=1d&adjustment=none&date_from=2026-09-04&date_to=2026-09-04&limit=200'
```

## 4. 读取全部分页

`items`只代表当前页。只要`meta.next_cursor`不为空，就必须继续请求下一页；不要用第一页的条数推断总数。

下一页必须保持`symbol`、`period`、`adjustment`、日期范围和`limit`完全不变，只增加服务返回的`cursor`：

```powershell
$ErrorActionPreference = 'Stop'
$Base = 'http://192.168.251.1:8087'
$Query = 'period=1m&adjustment=none&date_from=2026-09-04&date_to=2026-09-04&limit=200'
$Cursor = $null
$Rows = [System.Collections.Generic.List[object]]::new()

do {
    $Uri = "$Base/api/qmt-kline/v1/symbols/600584.SH/bars?$Query"
    if ($Cursor) {
        $Uri += '&cursor=' + [uri]::EscapeDataString($Cursor)
    }

    $Page = Invoke-RestMethod -Method Get -Uri $Uri
    foreach ($Item in $Page.items) {
        $Rows.Add($Item)
    }
    $Cursor = $Page.meta.next_cursor
} while ($Cursor)

"共读取 $($Rows.Count) 根K线"
$Rows
```

游标默认有效30分钟。游标不要保存后长期复用，也不要自行解析或修改。

## 5. 查询单根K线

接口：

```text
GET /api/qmt-kline/v1/symbols/{symbol}/bars/detail
```

必填参数为`period`、`adjustment`和`bar_time`。`bar_time`必须明确携带上海时区`+08:00`，并进行URL编码。

```powershell
$Base = 'http://192.168.251.1:8087'
$BarTime = [uri]::EscapeDataString('2026-09-04T09:30:00+08:00')
$Uri = "$Base/api/qmt-kline/v1/symbols/600584.SH/bars/detail?period=1m&adjustment=none&bar_time=$BarTime"

(Invoke-RestMethod -Method Get -Uri $Uri).item | Format-List
```

不存在该根K线时返回HTTP 404及`BAR_NOT_FOUND`。

## 6. 返回字段

| 字段 | 类型 | 说明 |
|---|---|---|
| `symbol` | string | 规范证券代码 |
| `provider_symbol` | string | QMT来源证券代码 |
| `exchange` | string | 交易所 |
| `period` | string | K线周期 |
| `adjustment` | string | 复权方式 |
| `trade_date` | string | 交易日期，`YYYY-MM-DD` |
| `bar_time` | string | K线时间，固定返回上海时区`+08:00` |
| `open`、`high`、`low`、`close` | string | 开高低收，十进制字符串 |
| `pre_close` | string | 昨收，十进制字符串 |
| `volume` | integer | 成交量 |
| `amount` | string | 成交额，十进制字符串 |
| `open_interest` | integer | 持仓量或来源对应值 |
| `settlement_price` | string | 结算价，十进制字符串 |
| `suspend_flag` | integer | 来源停牌标记 |
| `is_final` | integer | 最终行标记 |
| `quality_status` | string | 数据质量状态 |

价格、昨收、结算价和成交额使用JSON字符串返回，是为了避免二进制浮点数损失精度。需要计算时请使用语言自带的Decimal类型；不要先转换为`float`或`double`。

Python示例：

```python
from decimal import Decimal

close = Decimal(item["close"])
amount = Decimal(item["amount"])
```

## 7. coverage的含义

列表响应中的`coverage`给出所查询范围内每个有数据交易日的当前行数，例如：

```json
{
  "coverage": [
    {"trade_date": "2026-09-04", "row_count": 241}
  ]
}
```

`coverage`中没有某个日期，只能说明该证券、周期和复权在该日期暂时没有已发布当前行。不能仅凭空结果判断是休市、停牌、尚未采集或采集异常。

仍在采集的证券可以正常查询，但接口不会返回采集临时文件或尚未发布的数据。待数据正式发布后，新请求会自动查到。

## 8. 分页一致性

服务为一次分页读取建立快照标识：

- `meta.snapshot_token`：本轮读取的快照标识；
- `meta.snapshot_expires_at`：快照过期时间；
- `meta.next_cursor`：下一页游标，为空表示读取完成；
- `meta.returned`：当前页返回数量。

如果分页期间对应数据被日增、回填或修复替换，接口返回HTTP 409及`SNAPSHOT_INVALIDATED`。调用方必须丢弃本轮已经累计的所有页，从不带游标的第一页重新读取，不能把新旧两轮结果拼接。

如果返回HTTP 410，说明游标或快照已过期，同样从第一页重新读取。

## 9. 错误处理

错误响应格式：

```json
{
  "error": {
    "code": "INVALID_ARGUMENT",
    "message": "Invalid date"
  },
  "request_id": "e730902d04edaeaa9396f7da"
}
```

| HTTP状态 | 常见错误码 | 调用方处理 |
|---:|---|---|
| 400 | `INVALID_ARGUMENT`、`CURSOR_MISMATCH` | 修正参数；游标不匹配时从第一页重读 |
| 404 | `BAR_NOT_FOUND`、`NOT_FOUND` | 确认证券、周期、复权和时间 |
| 409 | `SNAPSHOT_INVALIDATED`、`DATA_CONFLICT` | 丢弃本轮结果并重新查询；持续冲突时报给维护人员 |
| 410 | `CURSOR_EXPIRED`、`SNAPSHOT_EXPIRED` | 从第一页重新查询 |
| 414 | `URI_TOO_LONG` | 缩短请求地址，不拼接无关参数 |
| 429 | `RATE_LIMITED` | 按`Retry-After`等待后重试 |
| 500 | `INTERNAL_ERROR` | 记录request ID并联系维护人员 |
| 503 | `SERVICE_UNAVAILABLE` | 按`Retry-After`等待后重试；持续失败时联系维护人员 |

每个响应头都有`X-Request-ID`，响应体的`meta.request_id`或`request_id`也会返回同一追踪标识。反馈问题时请同时提供：请求时间、HTTP状态、request ID、证券代码及查询条件；不要提供或传播服务器密码。

## 10. 使用注意事项

- 不要高频轮询历史日期；已发布历史数据按实际业务需要读取即可。
- 批量读取优先使用`limit=1000`并正确分页。
- 不要并发复用同一个游标；每条分页链按顺序读取。
- 不要根据分钟K线条数自行断言完整或缺失，应结合`coverage`、交易日历和数据发布状态。
- 不要把`none`、`qfq`、`hfq`三类价格混合计算。
- 接口没有逐用户权限控制，调用方应只在受控内网系统中使用。

服务已于2026-09-11完成内网部署和真实持仓股查询验收。验收范围及已知边界见[DEPLOYMENT_STATUS.md](DEPLOYMENT_STATUS.md)。
