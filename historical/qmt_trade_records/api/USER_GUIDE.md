# QMT 委托与成交接口使用手册

适用接口：v1；更新日期：2026-09-09；面向内网调用方。

## 1. 接入信息

| 项目 | 说明 |
|---|---|
| 服务地址 | `http://192.168.251.1:8086` |
| 业务路径前缀 | `/api/qmt-trade-records/v1` |
| 请求方式 | HTTP GET |
| 返回格式 | UTF-8 JSON |
| 认证 | 无需登录、密码或 API Key |
| 网络 | 在可访问该服务器的内网使用 |
| 查询数据 | 已入库的账户委托、成交及每日入库状态 |
| 数据用途 | 查询结果可用于展示、分析或保存，由调用方决定 |

调用方不需要安装 QMT、PostgreSQL 或连接数据库。接口只提供查询，不提供下单、撤单或修改数据功能；不包含资金、持仓或 K 线。

数据是盘后采集入库结果，不是实时行情或实时成交推送。当日数据未入库时不代表没有交易；以响应中的 `coverage` 为准。

## 2. 三分钟开始查询

在 Windows PowerShell 中执行以下命令。复制代码框内的命令，不要复制终端提示符或网页链接的 Markdown 标记。

**查询账户列表：**

```powershell
$base = "http://192.168.251.1:8086/api/qmt-trade-records/v1"
Invoke-RestMethod "$base/accounts" | ConvertTo-Json -Depth 12
```

账户列表从已入库批次取得；从未入库的账户不会显示。以实时返回列表为准。

**查询成交：** 以下账户及日期是已验证样例，可替换为需要查询的值。

```powershell
$base = "http://192.168.251.1:8086/api/qmt-trade-records/v1"
$accountId = "18886101811"
$url = "$base/accounts/$accountId/trades?date_from=2026-09-08&date_to=2026-09-08&limit=200"
$page = Invoke-RestMethod -Uri $url -TimeoutSec 15
$page | ConvertTo-Json -Depth 12
```

**查询委托：**

```powershell
Invoke-RestMethod "$base/accounts/$accountId/orders?date_from=2026-09-08&date_to=2026-09-08&limit=200" |
    ConvertTo-Json -Depth 12
```

**按证券筛选成交：** 查询证券代码时同时提供市场，不在代码后拼接 `.SH` 等后缀。

```powershell
Invoke-RestMethod "$base/accounts/$accountId/trades?date_from=2026-09-08&date_to=2026-09-08&exchange_id=BJ&instrument_id=920181&limit=200" |
    ConvertTo-Json -Depth 12
```

## 3. 可用接口

下表路径均接在业务路径前缀后面。`{account_id}` 替换成实际账户字符串，每次查询一个账户。

| 路径 | 用途 | 必填参数 |
|---|---|---|
| `/accounts` | 查询已入库账户列表 | 无 |
| `/accounts/{account_id}/orders` | 查询委托列表 | date_from、date_to |
| `/accounts/{account_id}/trades` | 查询成交列表 | date_from、date_to |
| `/accounts/{account_id}/coverage` | 查询每日入库状态 | date_from、date_to |
| `/accounts/{account_id}/orders/detail` | 查询单条委托 | trade_date、exchange_id、order_sys_id |
| `/accounts/{account_id}/trades/detail` | 查询单笔成交 | trade_date、exchange_id、trade_id |

单条详情示例：

```powershell
Invoke-RestMethod "$base/accounts/$accountId/orders/detail?trade_date=2026-09-08&exchange_id=BJ&order_sys_id=6000040" |
    ConvertTo-Json -Depth 12
```

查询该委托的全部分笔成交，使用成交列表并保留分页处理：

```powershell
Invoke-RestMethod "$base/accounts/$accountId/trades?date_from=2026-09-08&date_to=2026-09-08&exchange_id=BJ&order_sys_id=6000040" |
    ConvertTo-Json -Depth 12
```

成交详情示例：

```powershell
Invoke-RestMethod "$base/accounts/$accountId/trades/detail?trade_date=2026-09-08&exchange_id=BJ&trade_id=00013353" |
    ConvertTo-Json -Depth 12
```

## 4. 列表查询参数

| 参数 | 支持接口 | 规则 |
|---|---|---|
| date_from、date_to | orders、trades、coverage | 必填，格式 YYYY-MM-DD，含起止两日，每次最多31个自然日 |
| exchange_id | orders、trades | 市场精确匹配，如 SH、SZ、BJ；大小写保持来源值 |
| instrument_id | orders、trades | 证券代码字符串，必须同时提供 exchange_id；保留前导零 |
| order_sys_id | orders、trades | 委托系统号；精确定位某笔委托须同时限定同一天和市场 |
| order_ref | orders、trades | 委托引用，精确匹配，不是唯一键 |
| trade_id | trades | 成交编号字符串，精确匹配 |
| direction、offset_flag | orders、trades | 原始整数码，精确匹配 |
| order_status、order_submit_status | orders | 原始整数状态码，精确匹配 |
| limit | orders、trades | 默认200，最小1，最大1000；指每页条数 |
| cursor | orders、trades | 续页时使用上页 meta.next_cursor |
| snapshot_token | orders、trades、coverage及详情 | 可选；复用同一批次集合，普通查询不需要提供 |

多个条件同时满足才返回记录。不需要的参数直接省略，不要传空字符串、重复参数或 `null` 文本。暂不支持备注模糊搜索、数组条件、页码、offset、自定义排序或 total_count。超过31天须分段查询。

列表中整数参数不支持用空值筛选数据库 NULL。来源标识参数最多256字符。请求参数包含特殊字符时应由 HTTP 库进行 URL 编码，不要把用户输入直接拼接成 URL。

## 5. 如何理解响应

列表返回结构如下。示例仅展示外层结构，`items` 中的记录字段见第7节：

```text
items                 当前页委托或成交记录数组
coverage              日期范围内每个自然日的入库状态
meta.request_id       本次请求标识，反馈问题时提供
meta.returned         当前页记录数
meta.next_cursor      下一页游标；null表示读完
meta.snapshot_token   本次查询批次快照标识
meta.snapshot_created_at / snapshot_expires_at
                      快照创建与到期时间
meta.served_at        本次响应时间
```

账户列表返回 `{items, meta}`，不包含 coverage、分页游标或快照。coverage 接口返回 `{coverage, meta}`。详情接口返回 `{item, coverage, meta}`，使用单数 `item`，不分页。

### 入库状态

| coverage字段 | 含义 |
|---|---|
| trade_date | 对应日期 |
| state | IMPORTED、NOT_IMPORTED 或 CONFLICT |
| run_id | 已入库批次号 |
| account_type | 来源账户类型 |
| order_rows、trade_rows | 该账户当天整批委托/成交数量，未应用证券等筛选条件 |
| collected_at、imported_at | 批次采集时间、入库时间 |

- `IMPORTED`：该日已有唯一入库批次。两类数量为0也是有效批次。
- `NOT_IMPORTED`：该快照未看到入库批次，数量及批次信息为 null；不能判断是休市、尚未采集还是链路延迟。
- `CONFLICT`：同账户同日存在多个批次。coverage 可返回该状态；对应记录查询返回409，交维护方处理。

`items=[]` 只表示本次查询没有匹配记录，要结合 coverage 判断。例如按证券筛选后为空，但整日 trade_rows 仍可大于0。

列表允许范围内部分日期未入库，仍返回200及各日状态。详情查询遇到未入库日期返回409，已入库但找不到指定记录返回404。

## 6. 读取全部分页

保持账户、日期、筛选条件和 limit 不变，只追加上页的 `next_cursor`。不要把游标当作页码，也不要自行解析。返回 `null` 才表示查询结束。

下面代码可独立复制到 Windows PowerShell，默认查询全部成交；改 `$kind` 为 `orders` 查询委托。

```powershell
$ErrorActionPreference = "Stop"
$base = "http://192.168.251.1:8086/api/qmt-trade-records/v1"
$accountId = "18886101811"
$kind = "trades"
$params = [ordered]@{
    date_from = "2026-09-08"
    date_to   = "2026-09-08"
    limit     = 200
}
# 可选筛选：同时设置市场和证券代码
# $params["exchange_id"] = "BJ"
# $params["instrument_id"] = "920181"
$allRows = [System.Collections.Generic.List[object]]::new()
do {
    $query = ($params.GetEnumerator() | ForEach-Object {
        [uri]::EscapeDataString($_.Key) + "=" +
        [uri]::EscapeDataString([string]$_.Value)
    }) -join "&"
    $url = "$base/accounts/$accountId/${kind}?$query"
    $page = Invoke-RestMethod -Uri $url -TimeoutSec 15
    foreach ($row in $page.items) { $allRows.Add($row) }
    $cursor = $page.meta.next_cursor
    if ($cursor) { $params["cursor"] = $cursor }
} while ($cursor)
Write-Host "查询到 $($allRows.Count) 条记录"
ConvertTo-Json -InputObject @($allRows.ToArray()) -Depth 12
```

数据量大时可逐页处理，避免全部堆积在调用程序内存中。仓库另附可复用脚本 `examples/query_windows.ps1`，使用 `-AllPages` 自动翻页。

### 排序和快照

委托按交易日、市场、委托系统号升序；成交按交易日、市场、成交号升序。编号按字符串排序，**不是按成交时间排序**。

翻页固定首屏看到的入库批次集合，期间新入库的数据在下一次不带游标/快照的新查询中可见。快照有效期30分钟，服务重启也会使其失效。410时从首屏重新查询；自行保存数据的调用方应按复合键去重，避免重读产生重复。

如需让委托与成交查询使用同一批次集合，可将第一次列表返回的 snapshot_token 传给另一列表，账户、date_from和date_to保持一致。详情查询日期须位于快照范围内。正常翻页只传cursor即可，不必额外传snapshot_token。

当前快照基于已入库批次不可变的前提，不提供历史原地纠错的版本订阅。imported_at不是可靠的增量提交水位，本接口没有 updated_since 或变更推送。

## 7. 记录字段说明

### 通用格式

- 账户、证券代码、委托号和成交号均为字符串，保留前导零。
- 所有金额、价格、数量均为十进制字符串；数据库 NULL 返回 JSON null，空文本保持 `""`。
- 日期为 YYYY-MM-DD；业务时间为 HH:mm:ss，当前国内交易场景按北京时间理解。
- 带 `Z` 的采集、入库和响应时间是 UTC，北京时间加8小时；不要再对不带时区的 trade_time 加8小时。
- 原始枚举为整数或null，不将未知码强制映射为买卖或成功失败。

### 委托和成交公共字段

| 字段 | 含义 |
|---|---|
| account_id、account_type | 交易账户、来源账户类型，例如 CREDIT、STOCK |
| trade_date | 交易日期 |
| exchange_id、instrument_id | 市场、证券代码 |
| order_sys_id、order_ref | 委托系统号、来源委托引用 |
| direction、offset_flag、price_type | 来源方向、开平/买卖相关码、价格类型码 |
| trade_amount | 对应委托或成交的来源金额 |
| commission、stamp_tax、transfer_fee | 佣金、印花税、过户费 |
| fee_basis | 费用形态说明，见下文 |
| remark | 来源备注原文，不自动解析策略或研究员 |
| source_run_id | 来源入库批次号 |
| imported_at | 数据行入库时间 |

### 委托附加字段

| 字段 | 含义 |
|---|---|
| order_time | 来源委托时间 |
| order_status、order_submit_status | 收集时的委托状态、提交状态；不是状态变化历史 |
| limit_price、traded_price | 委托限价、来源成交均价 |
| volume_original、volume_traded、volume_remaining | 委托原始数量、已成交数量、剩余数量 |
| cancel_amount | 来源撤单金额 |
| error_id、error_message | 来源错误码和说明 |
| cancel_info | 来源撤单说明 |

### 成交附加字段

| 字段 | 含义 |
|---|---|
| trade_id | 成交编号 |
| trade_time | 来源成交时间 |
| price、volume | 成交价格、成交数量 |

原始 raw_json、费率配置和文件哈希不通过接口提供。

### 关联和去重

- 委托唯一键：`account_id + trade_date + exchange_id + order_sys_id`。
- 成交唯一键：`account_id + trade_date + exchange_id + trade_id`。
- 成交关联委托：使用 `account_id + trade_date + exchange_id + order_sys_id`，一笔委托可有多笔成交。

不要只用 order_sys_id、trade_id 或 order_ref 在全库去重。部分旧记录可能缺少关联委托，不要自行猜测关联。

### 费用与买卖方向

| fee_basis | 含义 |
|---|---|
| RECALCULATED | 三项费用均非null，符合新入库费用形态；不是券商交割确认标记 |
| LEGACY | 旧数据费用形态，历史佣金原有含义保留，税费可能为null |
| UNKNOWN | 其他费用字段组合，保留原值，不猜测 |

接口读取已落库费用，不按当前费率重算。null不代表0，无成交委托新费用可以是 `0.00`。委托费用和其成交分摊费用不要重复累加；单笔成交佣金可以低于委托最低佣金。融资利息不包含在三项费用中。

当前股票费用逻辑用 offset_flag 的48/49区分买入/卖出，不能用 direction=48推断买入，也不要将此映射推广到所有账户类型。委托金额可能与分笔成交金额之和存在来源精度差异。金额运算请使用Decimal类十进制类型，接口不会自动修正来源尾数。

## 8. Python 接入示例

只使用Python标准库，不需要安装额外客户端包。示例获取全部分页，保持金额字符串：

```python
import json
from urllib.parse import urlencode
from urllib.request import urlopen

base = "http://192.168.251.1:8086/api/qmt-trade-records/v1"
account_id = "18886101811"
params = {"date_from": "2026-09-08", "date_to": "2026-09-08", "limit": 200}

while True:
    url = f"{base}/accounts/{account_id}/trades?{urlencode(params)}"
    with urlopen(url, timeout=15) as response:
        page = json.load(response)
    for row in page["items"]:
        print(row)  # 在这里展示、计算或保存
    cursor = page["meta"]["next_cursor"]
    if cursor is None:
        break
    params["cursor"] = cursor
```

例如金额运算可使用 `Decimal(row["trade_amount"])`（从decimal导入Decimal），遇到null先处理缺失值。HTTP异常会中止示例；生产程序按下节错误码处理，不要把异常当成空结果。

## 9. 错误处理与排查

错误响应结构：

```json
{
  "error": {"code": "INVALID_ARGUMENT", "message": "limit must be 1 to 1000"},
  "request_id": "example-request-id"
}
```

| HTTP状态/错误码 | 处理方式 |
|---|---|
| 400 INVALID_ARGUMENT | 检查日期、必填参数、空值、重复参数和筛选条件 |
| 400 CURSOR_MISMATCH | 续页条件变化或游标属于另一查询；恢复原条件或重新首屏查询 |
| 404 RECORD_NOT_FOUND | 已入库日期没有这条详情记录，检查完整复合键 |
| 404 NOT_FOUND / 405 METHOD_NOT_ALLOWED | 检查路径和请求方式，业务接口只支持GET |
| 409 DATA_NOT_IMPORTED | 详情对应日期尚未入库，稍后重新查询 |
| 409 DATA_CONFLICT | 批次冲突，向维护方反馈 |
| 409 SNAPSHOT_INVALIDATED | 已选批次发生变化，重新查询；持续发生则联系维护方 |
| 410 SNAPSHOT_EXPIRED / CURSOR_EXPIRED | 快照过期、标识无效或服务重启，从首屏重读 |
| 414 URI_TOO_LONG | 请求地址过长，减少参数长度 |
| 429 RATE_LIMITED | 并发过多，按Retry-After等待重试，降低并发 |
| 503 SERVICE_UNAVAILABLE / QUERY_TIMEOUT | 按Retry-After并结合有界退避重试；持续失败则反馈 |
| 500 INTERNAL_ERROR | 记录request_id并联系维护方 |

接口初始最多8个并发数据库查询，数据库语句超时5秒，客户端建议设置15秒请求超时。不要无限并发或无限重试。

连接不上时先确认处于可访问服务器的内网，在PowerShell执行：

```powershell
Test-NetConnection 192.168.251.1 -Port 8086
Invoke-RestMethod "http://192.168.251.1:8086/health/ready"
```

健康检查正常返回 `{"status":"ok"}`。若网络使用代理，需要确保该内网地址不经过外部代理。

反馈问题时提供请求时间、端点、日期及筛选条件、HTTP状态、错误码和request_id。不需要提供数据库密码，也不必提交整批交易明细。

## 10. 接口说明文件

完整机器可读定义：[在线OpenAPI](http://192.168.251.1:8086/openapi.json)。可导入支持OpenAPI的开发工具。所有路径均以实际服务版本为准；调用程序应允许响应增加字段，不依赖JSON字段顺序。

本手册可单独发送给调用方；无需提供服务部署配置或数据库连接信息。
