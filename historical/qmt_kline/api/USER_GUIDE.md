# QMT K线查询 API 使用手册与调用规则

版本日期：2026-09-11
适用对象：公司内网中的策略、研究、数据分析及其他只读调用方。

## 1. 服务信息

| 项目 | 内容 |
|---|---|
| 服务地址 | `http://192.168.251.1:8087` |
| API前缀 | `/api/qmt-kline/v1` |
| 网络范围 | 公司内网 |
| 鉴权 | 无登录、无API Key |
| 请求方式 | 只支持HTTP GET |
| 数据来源 | ClickHouse中已经正式发布的QMT当前K线 |
| 时区 | `Asia/Shanghai`，响应时间带`+08:00` |

本接口只读。请求不会启动QMT、触发采集、写入或修改ClickHouse、操作交付队列、生成ACK，也不会等待尚未完成的采集任务。

接口没有逐用户、逐证券权限控制。能够访问该内网地址的调用方可以查询全部已发布K线，因此调用方必须遵守以下边界：

- 不得将服务地址通过公网端口映射、反向代理或其他方式暴露到公网；
- 不得把该接口作为面向外部用户的公开服务；
- 不得对服务进行无上限并发、持续高频轮询或无业务目的的全量扫描；
- 不得把“能够查询”解释为对数据进行对外分发的授权。

## 2. 快速检查

进程存活检查：

```powershell
Invoke-RestMethod -Method Get -Uri 'http://192.168.251.1:8087/health/live'
```

查询就绪检查：

```powershell
Invoke-RestMethod -Method Get -Uri 'http://192.168.251.1:8087/health/ready'
```

正常响应：

```json
{"status":"ok"}
```

两者含义不同：

- `/health/live`只表示API进程仍在运行；
- `/health/ready`会检查六张K线表、表标记、公开字段及成交额精度，成功才表示当前可以查询。

健康检查用于接入验证和运行监控，不要在每次业务查询前重复调用`/health/ready`。

机器可读接口合同：

```text
http://192.168.251.1:8087/openapi.json
```

## 3. 证券、周期和复权规则

### 3.1 证券代码

路径参数`symbol`使用库内规范代码，例如：

- 上海证券：`600584.SH`
- 深圳证券：`000001.SZ`
- 北京证券：使用库内实际保存的`.BJ`代码

代码最长32个字符，仅接受英文字母、数字、点、下划线和连字符。调用方应优先使用系统返回或数据目录提供的规范代码，不要自行猜测交易所后缀。

证券代码用于筛选，不代表鉴权。代码不存在时，列表接口通常返回HTTP 200和空数组。

### 3.2 周期

`period`只支持：

| 值 | 含义 |
|---|---|
| `1m` | 1分钟 |
| `5m` | 5分钟 |
| `15m` | 15分钟 |
| `30m` | 30分钟 |
| `1h` | 1小时 |
| `1d` | 日线 |

### 3.3 复权方式

`adjustment`只支持：

| 值 | 含义 |
|---|---|
| `none` | 不复权 |
| `qfq` | 前复权 |
| `hfq` | 后复权 |

不同复权方式是不同的数据路线。调用方不得把`none`、`qfq`和`hfq`价格直接混合计算，也不得把一种复权方式缺失的数据用另一种替代。

查看服务声明的六周期×三复权共18种路线：

```powershell
$Base = 'http://192.168.251.1:8087'
Invoke-RestMethod -Method Get -Uri "$Base/api/qmt-kline/v1/routes"
```

`/routes`表示接口支持这些组合，不表示每只证券、每个交易日都已经有数据。

## 4. 查询K线列表

接口：

```text
GET /api/qmt-kline/v1/symbols/{symbol}/bars
```

### 4.1 参数

| 参数 | 位置 | 必填 | 规则 |
|---|---|---:|---|
| `symbol` | 路径 | 是 | 规范证券代码 |
| `period` | 查询参数 | 是 | 六个支持周期之一 |
| `adjustment` | 查询参数 | 是 | `none`、`qfq`或`hfq` |
| `date_from` | 查询参数 | 是 | 开始日期，`YYYY-MM-DD`，包含当天 |
| `date_to` | 查询参数 | 是 | 结束日期，`YYYY-MM-DD`，包含当天 |
| `limit` | 查询参数 | 否 | 每页数量，默认200，最小1，最大1000 |
| `cursor` | 查询参数 | 否 | 服务返回的下一页游标 |
| `snapshot_token` | 查询参数 | 否 | 服务返回的快照标识；普通调用通常不需要手工传入 |

日期范围是闭区间，必须满足`date_from <= date_to`，且最多包含366个自然日。日期必须是真实有效日期，不能携带时间。

接口严格校验参数：

- 缺少必填参数返回HTTP 400；
- 未知参数返回HTTP 400；
- 同名参数重复出现返回HTTP 400；
- 周期、复权、日期或`limit`不合法返回HTTP 400；
- 请求地址总长度超过服务限制返回HTTP 414。

### 4.2 单页查询示例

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

### 4.3 排序和唯一性

列表按`bar_time`严格升序返回。跨页继续保持同一顺序，业务键为：

```text
(symbol, period, adjustment, bar_time)
```

正常的完整分页结果不应出现重复业务键。调用方仍应以该业务键存储或去重，不要仅使用数组位置或页码作为身份。

服务不返回独立的`total_count`。如需核对所选范围的已发布总行数，可将`coverage[].row_count`求和，并与完整分页累计的`items`数量比较。

## 5. 完整分页规则

### 5.1 必须遵守的规则

第一页响应中的`meta.next_cursor`不为空时，说明仍有下一页。后续请求必须：

1. 保持`symbol`不变；
2. 保持`period`和`adjustment`不变；
3. 保持`date_from`和`date_to`不变；
4. 保持`limit`不变；
5. 原样使用服务返回的`cursor`，只做标准URL编码；
6. 按顺序逐页读取，直到`next_cursor`为`null`。

`limit`也是分页上下文的一部分。第一页使用`limit=200`，下一页改成`limit=1000`会导致游标不匹配。

游标是不透明值：不得解析、拼接、修改、跨查询复用、并发复用或长期保存。游标及快照默认有效30分钟，服务重启后原游标也可能失效。

### 5.2 PowerShell完整分页示例

```powershell
$ErrorActionPreference = 'Stop'
$Base = 'http://192.168.251.1:8087'
$Symbol = '600584.SH'
$Query = 'period=1m&adjustment=none&date_from=2026-09-04&date_to=2026-09-04&limit=200'
$Cursor = $null
$Rows = [System.Collections.Generic.List[object]]::new()
$Coverage = $null

do {
    $Uri = "$Base/api/qmt-kline/v1/symbols/$Symbol/bars?$Query"
    if ($Cursor) {
        $Uri += '&cursor=' + [uri]::EscapeDataString($Cursor)
    }

    $Page = Invoke-RestMethod -Method Get -Uri $Uri
    foreach ($Item in $Page.items) {
        $Rows.Add($Item)
    }

    $Coverage = $Page.coverage
    $Cursor = $Page.meta.next_cursor
} while ($Cursor)

$CoverageRows = ($Coverage | Measure-Object -Property row_count -Sum).Sum
[pscustomobject]@{
    ReturnedRows = $Rows.Count
    CoverageRows = $CoverageRows
}
```

批量读取建议使用`limit=1000`以减少请求次数，但调用方仍必须处理多页、409和410，不能假定一次请求一定返回全部数据。

## 6. 分页快照和数据更新

第一页会建立本轮读取快照，`meta`包含：

| 字段 | 含义 |
|---|---|
| `request_id` | 当前请求追踪标识 |
| `served_at` | 当前响应生成时间，UTC |
| `snapshot_token` | 本轮分页快照标识 |
| `snapshot_created_at` | 快照建立时间，UTC |
| `snapshot_expires_at` | 快照过期时间，UTC |
| `returned` | 当前页返回行数 |
| `next_cursor` | 下一页游标；`null`表示结束 |

快照不是数据库锁，也不会阻止日增、回填或数据修复。它用于检测分页期间所选证券、路线和日期范围的当前数据是否发生变化。

如果分页期间数据发生变化，接口返回HTTP 409及`SNAPSHOT_INVALIDATED`。调用方必须：

1. 丢弃本轮已经读取的所有页；
2. 清除旧`cursor`和`snapshot_token`；
3. 从不带游标的第一页重新查询；
4. 不得把失效前后的结果拼接。

如果返回HTTP 410及`CURSOR_EXPIRED`或`SNAPSHOT_EXPIRED`，处理方式相同：整轮从第一页重新读取。

## 7. 查询单根K线

接口：

```text
GET /api/qmt-kline/v1/symbols/{symbol}/bars/detail
```

参数：

| 参数 | 必填 | 规则 |
|---|---:|---|
| `symbol` | 是 | 路径中的规范证券代码 |
| `period` | 是 | 六个支持周期之一 |
| `adjustment` | 是 | 三种支持复权之一 |
| `bar_time` | 是 | 带`+08:00`的完整时间，并进行URL编码 |

PowerShell示例：

```powershell
$Base = 'http://192.168.251.1:8087'
$BarTime = [uri]::EscapeDataString('2026-09-04T09:30:00+08:00')
$Uri = "$Base/api/qmt-kline/v1/symbols/600584.SH/bars/detail?period=1m&adjustment=none&bar_time=$BarTime"

(Invoke-RestMethod -Method Get -Uri $Uri).item | Format-List
```

时间中的`+`必须URL编码。不要直接把未编码的`+08:00`拼入查询字符串，否则某些客户端会把`+`解释为空格。

单根K线不存在时返回HTTP 404及`BAR_NOT_FOUND`。详情接口读取请求时的最新已发布当前行，不提供历史revision查询，也不参与列表分页快照。

## 8. K线返回字段

| 字段 | JSON类型 | 规则与含义 |
|---|---|---|
| `symbol` | string | 规范证券代码 |
| `provider_symbol` | string | QMT来源证券代码 |
| `exchange` | string | 交易所标识 |
| `period` | string | K线周期 |
| `adjustment` | string | 复权方式 |
| `trade_date` | string | 交易日期，格式`YYYY-MM-DD` |
| `bar_time` | string | K线时间，ISO 8601格式并带`+08:00` |
| `open` | string | 开盘价，精确十进制字符串 |
| `high` | string | 最高价，精确十进制字符串 |
| `low` | string | 最低价，精确十进制字符串 |
| `close` | string | 收盘价，精确十进制字符串 |
| `pre_close` | string | 昨收价，精确十进制字符串 |
| `volume` | integer | 成交量 |
| `amount` | string | 成交额，精确十进制字符串 |
| `open_interest` | integer | QMT来源持仓量或对应原值 |
| `settlement_price` | string | 结算价，精确十进制字符串 |
| `suspend_flag` | integer | QMT来源停牌标记 |
| `is_final` | integer | 当前行的最终标记，按0/1整数处理 |
| `quality_status` | string | 数据质量状态 |

### 8.1 精度规则

`open`、`high`、`low`、`close`、`pre_close`、`amount`和`settlement_price`故意以JSON字符串返回，避免JSON数字被调用方解析成二进制浮点数后损失精度。

需要计算时必须直接解析为Decimal类型：

```python
from decimal import Decimal

close = Decimal(item["close"])
amount = Decimal(item["amount"])
```

禁止先转成`float`或`double`再转Decimal。展示需要舍入时，应在调用方根据业务规则产生派生展示值，不得覆盖接口返回的原始值。

### 8.2 时间规则

- `bar_time`固定返回上海时区`+08:00`；
- `served_at`、`snapshot_created_at`和`snapshot_expires_at`使用UTC并以`Z`结尾；
- 日线的`bar_time`可能表现为当天`00:00:00+08:00`；
- 分钟及小时K线时间以库内正式值为准，调用方不得自行平移时间来猜测区间起点或终点。

### 8.3 标记字段规则

- 不要把`quality_status`写死为只有`valid`一种值；新状态应按字符串原样保留；
- 不要仅根据`suspend_flag`判断整日是否停牌，应结合该日全部已发布数据和业务日历；
- 不要擅自把`open_interest`或`settlement_price`解释为股票策略必需指标；不使用时原样保存或忽略；
- 不要修改或推导接口未返回的源字段。

## 9. coverage和空结果

列表响应中的`coverage`只列出查询范围内存在已发布当前行的日期及行数：

```json
{
  "coverage": [
    {"trade_date": "2026-09-04", "row_count": 241}
  ]
}
```

以下情况都可能得到HTTP 200、`items: []`和空`coverage`：

- 证券代码不存在或该范围没有该证券；
- 日期是非交易日；
- 证券停牌且来源没有返回K线；
- 对应周期或复权路线尚未采集；
- 数据已经采集但尚未正式发布；
- 所选日期范围确实没有当前行。

因此，空数组不等于接口故障，也不能单独证明停牌、休市、漏采或数据完整。需要判断原因时，应结合交易日历、采集发布状态和数据维护记录。

不要把固定行数当作完整性规则。例如A股普通交易日的1分钟数据可能常见241行，但不同市场、交易制度、停牌、来源行为或数据状态可能不同。调用方应使用`coverage`和业务规则核验，而不是硬编码241。

部分持仓股仍在采集不影响接口运行。接口只返回已正式发布的当前行，不会暴露采集临时文件、未完成批次或队列内容；发布完成后的新请求会自然查到新数据。

## 10. 响应和缓存规则

成功响应包含业务数据和`meta`。所有响应头均包含：

- `X-Request-ID`：请求追踪标识；
- `Cache-Control: no-store`：调用方及中间代理不应缓存响应。

调用方如需本地缓存，应自行定义有效期和更新策略，并确保409/410时不会把旧分页结果继续作为完整数据使用。

服务不保证游标跨进程重启有效，不保证相同查询永久返回相同快照标识，也不承诺未公布的响应字段长期存在。调用方只应依赖本文及OpenAPI中声明的字段。

## 11. 错误处理规则

错误响应统一格式：

```json
{
  "error": {
    "code": "INVALID_ARGUMENT",
    "message": "Invalid date"
  },
  "request_id": "e730902d04edaeaa9396f7da"
}
```

| HTTP状态 | 常见错误码 | 是否可直接重试 | 调用方处理 |
|---:|---|---:|---|
| 400 | `INVALID_ARGUMENT` | 否 | 修正必填项、格式、范围或未知/重复参数 |
| 400 | `CURSOR_MISMATCH` | 否 | 丢弃游标，从第一页按固定条件重读 |
| 404 | `BAR_NOT_FOUND` | 否 | 确认证券、周期、复权和时间 |
| 404 | `NOT_FOUND` | 否 | 确认接口路径 |
| 405 | `METHOD_NOT_ALLOWED` | 否 | 改用GET |
| 409 | `SNAPSHOT_INVALIDATED` | 否 | 丢弃本轮全部分页结果，从第一页重读 |
| 409 | `DATA_CONFLICT` | 否 | 记录request ID并联系维护人员 |
| 410 | `CURSOR_EXPIRED`、`SNAPSHOT_EXPIRED` | 否 | 丢弃旧游标，从第一页重读 |
| 414 | `URI_TOO_LONG` | 否 | 缩短URL，不附加无关参数 |
| 429 | `RATE_LIMITED` | 是 | 按`Retry-After`等待后重试并降低并发 |
| 500 | `INTERNAL_ERROR` | 有限 | 短暂退避后有限重试；持续失败时联系维护人员 |
| 503 | `SERVICE_UNAVAILABLE` | 是 | 按`Retry-After`等待后重试；持续失败时联系维护人员 |

GET查询本身只读，可以安全重试，但调用方必须设置有限重试次数和退避时间，禁止无间隔无限重试。建议对429和503优先遵循响应头`Retry-After`；连接超时或500可采用短暂递增退避。

反馈问题时应提供：

- 请求发生时间；
- HTTP状态码；
- 响应中的`request_id`或响应头`X-Request-ID`；
- 证券代码、周期、复权和日期范围；
- 是否为第一页或游标分页；
- 可脱敏的错误响应。

不要通过聊天、邮件或工单传播服务器密码、数据库凭据或其他不相关敏感信息。本接口查询本身不需要这些凭据。

## 12. 调用频率和批量使用规则

- 单次范围不要超过366天；更长历史应按不重叠日期窗口拆分；
- 同一个分页链必须顺序读取，不要并发请求同一游标的多个副本；
- 批量读取优先使用`limit=1000`，减少不必要的HTTP往返；
- 多证券任务应控制并发，收到429后立即降低并发；
- 历史数据不要秒级轮询；是否需要重新读取应由业务更新频率决定；
- 不要把`/health/ready`当作每个查询的前置调用；
- 客户端必须设置连接和读取超时，不能永久等待；
- 大批量结果应流式或分批写入调用方存储，避免长期将全部历史保存在内存；
- 调用方应记录查询条件和request ID，便于问题追踪。

接口未提供跨证券批量查询。需要多个证券时，调用方应分别请求每个`symbol`，并自行控制并发和失败重试。

## 13. 调用方完整性检查建议

完成一轮分页后，建议至少检查：

1. `next_cursor`最终为`null`；
2. 累计返回行数等于`coverage[].row_count`之和；
3. `(symbol, period, adjustment, bar_time)`没有重复；
4. `bar_time`严格升序；
5. 每一行的证券、周期和复权与请求条件一致；
6. Decimal字段仍以字符串或Decimal保存；
7. 日期和时间位于所请求的业务范围内。

这些检查只能证明响应内部一致，不自动证明来源行情、交易日历或采集范围完整。需要业务级完整性结论时，仍应使用对应数据验收规则。

## 14. 已验证示例

2026-09-11生产验收使用真实持仓股`600584.SH`、交易日2026-09-04：

- `1m + none`完整分页返回241条、25页（验收时`limit=10`）；
- `coverage`合计241；
- 业务键无重复；
- 时间从`09:30:00+08:00`升序至`15:00:00+08:00`；
- 单根详情查询成功；
- 六周期×三复权18条路线均返回已发布数据。

该结果证明接口在该样本上的部署和查询效果，不应被硬编码为其他证券、日期或市场的固定行数要求。

部署验收范围和已知边界见[DEPLOYMENT_STATUS.md](DEPLOYMENT_STATUS.md)。可直接转发的快速接入版见[CALLER_GUIDE.md](CALLER_GUIDE.md)。
