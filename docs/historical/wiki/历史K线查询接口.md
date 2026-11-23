# 历史 K 线查询接口

适用对象：需要在公司内网读取已发布 QMT 历史 K 线的策略、研究和数据分析调用方。接口版本：`v1`。

## 接入信息

| 项目 | 内容 |
|---|---|
| 部署记录中的服务地址 | `http://192.168.251.1:8087` |
| 路径前缀 | `/api/qmt-kline/v1` |
| 请求与响应 | HTTP GET；JSON；只读 |
| 访问范围与鉴权 | 公司内网；无登录或 API Key；无逐用户、逐证券权限控制 |
| 数据范围 | ClickHouse 中已正式发布的 QMT 当前 K 线；不包含采集中的临时数据或历史修订版本 |
| 在线接口定义 | `http://192.168.251.1:8087/openapi.json` |

调用接口不会触发采集、回填或数据写入。可用 `GET /health/ready` 检查查询是否就绪；`GET /health/live` 只表示进程存活。该地址及权限范围限于受控内网使用。

## 查询条件

证券代码 `symbol` 放在路径中，使用库内规范代码，如 `600584.SH`、`000001.SZ`。代码最长 32 个字符，只接受英文字母、数字、点、下划线和连字符。北京证券使用库内实际保存的 `.BJ` 代码。

| 参数 | 可选值 | 含义 |
|---|---|---|
| `period` | `1m`、`5m`、`15m`、`30m`、`1h`、`1d` | 1、5、15、30 分钟，1 小时，日线 |
| `adjustment` | `none`、`qfq`、`hfq` | 不复权、前复权、后复权 |

可通过 `GET /api/qmt-kline/v1/routes` 查看服务支持的 18 种周期与复权组合。支持某组合不代表每只证券、每个日期都有已发布数据。不同复权方式的价格不要直接混合计算。

## 查询 K 线列表

```text
GET /api/qmt-kline/v1/symbols/{symbol}/bars
```

| 参数 | 位置 | 必填 | 规则 |
|---|---|---|---|
| `symbol` | 路径 | 是 | 规范证券代码 |
| `period` | 查询参数 | 是 | 上表中的一个周期 |
| `adjustment` | 查询参数 | 是 | 上表中的一种复权方式 |
| `date_from` | 查询参数 | 是 | 起始日期，`YYYY-MM-DD`，含当天 |
| `date_to` | 查询参数 | 是 | 结束日期，`YYYY-MM-DD`，含当天 |
| `limit` | 查询参数 | 否 | 每页条数，默认 200，范围 1～1000 |
| `cursor` | 查询参数 | 否 | 上一页 `meta.next_cursor` 返回的游标 |
| `snapshot_token` | 查询参数 | 否 | 已有查询的快照标识；普通翻页无需手工提供 |

日期是闭区间，`date_from` 不得晚于 `date_to`，单次最多 366 个自然日。更长的范围按不重叠的日期窗口分开查询。

```powershell
$base = 'http://192.168.251.1:8087'
$url = "$base/api/qmt-kline/v1/symbols/600584.SH/bars?period=1m&adjustment=none&date_from=2026-09-04&date_to=2026-09-04&limit=200"
$page = Invoke-RestMethod -Method Get -Uri $url -TimeoutSec 15
$page.items | Format-Table bar_time, open, high, low, close, volume, amount
$page.coverage
$page.meta.next_cursor
```

成功响应包含：

| 字段 | 含义 |
|---|---|
| `items` | 当前页 K 线数组，并非整个查询范围的全部数据 |
| `coverage` | 查询范围内有已发布数据的日期及该日行数：`trade_date`、`row_count` |
| `meta.request_id`、`meta.served_at` | 请求追踪标识、响应生成时间（UTC） |
| `meta.returned` | 当前页行数 |
| `meta.next_cursor` | 下一页游标；`null` 表示读完 |
| `meta.snapshot_token`、`meta.snapshot_created_at`、`meta.snapshot_expires_at` | 本轮分页快照及其创建、过期时间（UTC） |

列表按 `bar_time` 升序返回。业务唯一键为 `(symbol, period, adjustment, bar_time)`。接口没有独立的 `total_count`；完整翻页后，可用累计 `items` 数量与 `coverage[].row_count` 之和核对。

### 完整翻页

只要 `meta.next_cursor` 不为 `null`，就保持 `symbol`、`period`、`adjustment`、日期范围和 `limit` 不变，把游标用于下一次请求。游标需要 URL 编码，不要解析、修改或当作页码。游标与快照默认有效 30 分钟，服务重启后也可能失效。

```powershell
$base = 'http://192.168.251.1:8087'
$query = 'period=1m&adjustment=none&date_from=2026-09-04&date_to=2026-09-04&limit=200'
$cursor = $null
$rows = [System.Collections.Generic.List[object]]::new()
do {
    $url = "$base/api/qmt-kline/v1/symbols/600584.SH/bars?$query"
    if ($cursor) { $url += '&cursor=' + [uri]::EscapeDataString($cursor) }
    $page = Invoke-RestMethod -Method Get -Uri $url -TimeoutSec 15
    foreach ($item in $page.items) { $rows.Add($item) }
    $cursor = $page.meta.next_cursor
} while ($cursor)
"共读取 $($rows.Count) 根 K 线"
```

分页期间所选范围的数据发生变化时，接口返回 `409 SNAPSHOT_INVALIDATED`；游标或快照失效时返回 `410 CURSOR_EXPIRED` 或 `SNAPSHOT_EXPIRED`。这两种情况都要丢弃本轮已读页，从不带游标的第一页重新读取，不要拼接新旧两轮结果。

## 查询单根 K 线

```text
GET /api/qmt-kline/v1/symbols/{symbol}/bars/detail
```

必填查询参数为 `period`、`adjustment`、`bar_time`。`bar_time` 必须是带 `+08:00` 的完整时间，且要 URL 编码。详情响应为 `{ "item": ..., "meta": ... }`，不参与列表分页快照；不存在时返回 `404 BAR_NOT_FOUND`。

```powershell
$barTime = [uri]::EscapeDataString('2026-09-04T09:30:00+08:00')
$url = "http://192.168.251.1:8087/api/qmt-kline/v1/symbols/600584.SH/bars/detail?period=1m&adjustment=none&bar_time=$barTime"
(Invoke-RestMethod -Method Get -Uri $url -TimeoutSec 15).item | Format-List
```

时间中的 `+` 必须编码，否则某些客户端会把它解释为空格。

## K 线记录字段

| 字段 | JSON 类型 | 含义 |
|---|---|---|
| `symbol`、`provider_symbol`、`exchange` | string | 规范证券代码、QMT 来源代码、交易所标识 |
| `period`、`adjustment` | string | 周期、复权方式 |
| `trade_date` | string | 交易日期，`YYYY-MM-DD` |
| `bar_time` | string | K 线时间，ISO 8601，上海时区 `+08:00` |
| `open`、`high`、`low`、`close` | string | 开、高、低、收，十进制字符串 |
| `pre_close` | string | 昨收价，十进制字符串 |
| `volume` | integer | 成交量 |
| `amount` | string | 成交额，十进制字符串 |
| `open_interest` | integer | QMT 来源持仓量或对应原值 |
| `settlement_price` | string | 结算价，十进制字符串 |
| `suspend_flag` | integer | QMT 来源停牌标记 |
| `is_final` | integer | 当前行最终标记，按 0/1 处理 |
| `quality_status` | string | 数据质量状态，保留接口返回的原值 |

价格、昨收价、成交额及结算价以字符串返回，是为了避免浮点数损失精度。计算时直接解析为 Decimal，不要先转成 `float`。日线 `bar_time` 可能是当天 `00:00:00+08:00`；分钟和小时 K 线时间以接口返回值为准，不要自行推断或平移。

## 空结果与错误处理

`200` 且 `items=[]`、`coverage=[]` 表示该查询范围没有已发布当前行，不能单凭空结果判断休市、停牌、漏采或接口故障。`coverage` 只列出有数据的日期，也不能用固定的分钟 K 线行数判断完整性。

错误响应为 `{ "error": { "code": "...", "message": "..." }, "request_id": "..." }`。所有响应还带 `X-Request-ID` 和 `Cache-Control: no-store`。

| HTTP 状态与错误码 | 调用方处理 |
|---|---|
| `400 INVALID_ARGUMENT`、`CURSOR_MISMATCH` | 修正缺失、重复、未知或不合法参数；游标不匹配时从第一页重读 |
| `404 BAR_NOT_FOUND` | 核对证券、周期、复权及 `bar_time` |
| `409 SNAPSHOT_INVALIDATED` | 丢弃本轮所有页，从第一页重新读取 |
| `409 DATA_CONFLICT` | 记录 `request_id`，联系维护人员 |
| `410 CURSOR_EXPIRED`、`SNAPSHOT_EXPIRED` | 丢弃旧游标，从第一页重新读取 |
| `429 RATE_LIMITED`、`503 SERVICE_UNAVAILABLE` | 按 `Retry-After` 等待，有界重试并降低并发 |
| `500 INTERNAL_ERROR` | 有界重试；持续失败时附 `request_id` 反馈 |

批量查询建议使用 `limit=1000` 并控制并发；不要对历史日期持续高频轮询。反馈问题时提供请求时间、证券与查询条件、HTTP 状态和 `request_id`。
