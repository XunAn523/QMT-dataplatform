# QMT 委托与成交内网只读接口设计

版本：0.5；日期：2026-09-09；状态：已部署并收尾（用户确认），实际验证范围见DEPLOYMENT_STATUS.md。使用方法见README.md，验证结果见TEST_RESULTS.md。

## 已确认的首版方向

Linux 服务器上常驻内网只读 HTTP 查询服务，连接现有 PostgreSQL。Windows 调用程序按条件请求 JSON 数据，无需直连数据库或安装 QMT。数据用于展示、计算或保存，由调用方自行决定，不作为接入前置问题。

调用链：`Windows 调用程序 → Linux HTTP 服务 → PostgreSQL → JSON 响应`。服务仅在内网提供HTTP查询，不开放公网；具体内网地址和端口在部署阶段填写。内网调用不登录、不携带API Key、不按调用方或IP划分交易账户权限。

首版提供账户列表、委托查询、成交查询、单条详情和入库状态。默认每次200条、最多1000条，其余通过 next_cursor 继续读取。这些数量是初始配置建议，不是调用方用途限制。

调用方指定账户和日期即可查询，无需先调用 coverage；列表已附带入库状态。只在需要更多记录时翻页。第5节的快照用于保持翻页稳定，不要求调用方建设同步系统。

## 1. 范围和依据

向内网系统提供账户盘后委托、成交及入库状态查询。调用方通过接口读取，不持有 PostgreSQL 凭据，数据用途自行决定。

不包含下单、撤单、资金、持仓、实时推送、手续费重算、历史纠错写入、全市场统计或 K 线。K 线接口在其他股票历史数据回填之后由 K 线模块另行设计。已完成接口实现、隔离测试、Linux服务部署与实际只读查询；未执行生产数据库迁移或修改交易记录。

### 1.1 检查位置及依据

2026-09-08初次设计检查时，隔离工作树基于初始提交 `5d53c7f`，仅有根 README；实际代码从原工作目录 `D:/projects/pro/data-platform` 只读检查，其 dev HEAD 为 `3a30fe58e28cbe18cefed702c66531c56fe23a97`。检查时交易记录代码没有未提交修改，`api/README.md` 未跟踪；K 线另有未提交修改，与本设计无关。没有访问生产数据库，因此代码结构与部署结构须在实现前核实。

以下路径相对原仓库根目录；测试直接读取现有迁移与来源合同，不另写一套模拟表结构：

| 依据 | 本设计使用的事实 |
|---|---|
| `historical/qmt_trade_records/contracts/source_contract.py` | 来源合同 `qmt_trade_records_source_v1`、稳定字段、复合键、账户类型 |
| `historical/qmt_trade_records/collection/daily_trade_records_collector.py` | 盘后采集，时间格式转换前为 HHMMSS，空批次有效，原始 remark 保留 |
| `historical/qmt_trade_records/migrations/postgresql/20260904_trade_records.sql` | orders、trades、import_runs 的列、主键和索引 |
| `historical/qmt_trade_records/migrations/postgresql/20260907_fees.sql` | 费用新增列可空，历史行不重算，fee_rules 不含生效日期 |
| `historical/qmt_trade_records/importer/postgresql_importer.py` | 账户/日锁、事务提交、同 run 幂等、不同 run 同日拒绝、ACK 在提交后写入 |
| `historical/qmt_trade_records/importer/fees.py` | 成交费用分配、未知品种拒绝、原始佣金字段清理 |
| `docs/historical/qmt_trade_records/20260907_下单备注约定.md` | remark 约定不是入库准入条件 |
| `docs/historical/qmt_trade_records/20260907_手续费重算实施.md`、`docs/项目当前进度.md` | 新费用的生产新批次验证仍待完成；后续盘前核查补充优先于早期部署状态 |

### 1.2 现有数据边界

- 表均位于 `qmt_trade_records` schema。委托键是 `(account_id, trade_date, exchange_id, order_sys_id)`；成交键是 `(account_id, trade_date, exchange_id, trade_id)`。`account_type` 不在主键中；不得擅自将其作为第二个账户命名空间。
- 成交通过 `(account_id, trade_date, exchange_id, order_sys_id)` 关联委托；`order_ref` 不是关联主键。基础 DDL 没有外键，新费用计算会校验关联，但不能据此保证所有旧行都满足该条件。
- `import_runs` 只记录 `IMPORTED`，含账户、日期、run_id、manifest_sha256、行数和采集/入库时间；它没有失败原因、发送进度或 ACK 状态。
- 当前代码在一个事务内写入两类数据及 import_runs；同 run 重传不重新计算费用；同账户同日其他 run 被拒绝。DDL 本身没有账户/日期唯一约束，旧数据可能有多 run，API 必须检测冲突。
- 日采集策略计划 15:30 执行、16:00 重试；这不是接口数据必达时间。数据可能迟到或缺失，来源仅为已采集记录，不保证覆盖全部历史日期。

## 2. 协议与调用场景

采用内网 HTTP + REST 风格 GET + UTF-8 JSON，前缀 `/api/qmt-trade-records/v1`。运行独立只读服务。选择 HTTP 是为了跨语言系统接入；本期不需要消息队列或长连接。接口说明由实现导出至openapi.json，服务也提供/openapi.json。

| 场景 | 调用方式 |
|---|---|
| 账户盘后记录展示、证券维度检索 | orders / trades 列表，日期范围和精确条件 |
| 单笔委托与多笔成交核对 | 委托详情 + trades 按完整委托键筛选；不将多笔成交压成一笔 |
| 每日同步、本地对账 | 可直接查询并读取全部分页；是否保存、对账和同步由调用方自行实现 |
| 空结果或数据延迟判断 | coverage 区分已入库空批次、未入库；不从列表长度推断 |

### 2.1 端点

以下路径均相对前缀。除 `/accounts` 外，业务端点必须携带有效账户；本期每次一个账户，不支持隐式全账户查询。

| 方法与路径 | 参数及返回 |
|---|---|
| `GET /accounts` | 返回import_runs中已入库的去重账户，`items: [{account_id}]`，按account_id的C排序升序；含空批次账户，不含从未入库账户；空库返回空列表 |
| `GET /accounts/{account_id}/coverage` | 必填 date_from、date_to；可选 snapshot_token；逐自然日返回入库状态，最多31日，无分页 |
| `GET /accounts/{account_id}/orders` | 日期范围必填，其他条件见下；返回委托分页列表 |
| `GET /accounts/{account_id}/trades` | 日期范围必填，其他条件见下；返回成交分页列表 |
| `GET /accounts/{account_id}/orders/detail` | 必填 trade_date、exchange_id、order_sys_id；可选 snapshot_token；返回单条委托 |
| `GET /accounts/{account_id}/trades/detail` | 必填 trade_date、exchange_id、trade_id；可选 snapshot_token；返回单条成交 |

使用详情查询参数承载来源标识，避免来源字符串中的保留字符改变路径。所有参数由 HTTP 库编码。

### 2.2 查询条件与校验

| 参数 | 规则 |
|---|---|
| date_from、date_to | ISO 日期 YYYY-MM-DD，闭区间，from ≤ to，最多31个自然日；不提供默认日期 |
| exchange_id | 精确匹配来源大写值，区分大小写，不把未知市场转换成沪深；不硬编码仅 SH/SZ/BJ |
| instrument_id | 精确字符串，如 `000001`；传入时必须同时指定 exchange_id；不得转数值丢失前导零 |
| order_sys_id、order_ref | 两类列表均支持，精确匹配；按委托查成交时调用方必须传单日、exchange_id、order_sys_id |
| trade_id | 仅 trades 列表，精确匹配 |
| order_status、order_submit_status | 仅 orders 列表，可空数据库列的整数值精确匹配；本期不支持查询 NULL |
| direction、offset_flag | 两类列表均支持整数精确匹配；不能用 direction 推导股票买卖 |
| limit | 默认200，范围1–1000；每页上限，非总量 |
| snapshot_token | 可选，绑定同账户、同日期范围的已入库批次集合，见第5节 |
| cursor | 续页时传入；日期、筛选和limit保持不变；cursor已绑定快照，无需额外传snapshot_token，如传则必须匹配 |

所有过滤条件为 AND，不支持逗号列表、模糊 remark 搜索、任意排序、任意 SQL、offset、总页数或无界导出。未知、重复、空值参数以及端点不支持的参数返回400，避免错误条件被静默忽略。account_id 沿用来源的 `[A-Za-z0-9_-]{1,64}`；其他标识参数暂定最多256个字符，不限制为数字，实现前需检查真实历史字段长度。整数参数限制为 PostgreSQL integer 范围。请求 URL 限制16 KiB，超限返回414，客户端应使用 HTTP 库编码游标。

超过31日由调用方分段请求；多账户由调用方逐账户请求，各自独立完成。详情请求不使用 date_from/date_to。

## 3. 返回字段合同

所有声明字段固定返回；数据库 NULL 原样返回 JSON null，文本空串保留。编号、账户、证券代码都是字符串。所有 PostgreSQL numeric 均为十进制定点字符串，不用 JSON number、不转浮点、不擅自四舍五入；费用按数据库 numeric(24,2) 输出两位小数。其他金额可能保留 QMT 浮点序列化尾数，API 不修正。整数列是 JSON integer 或 null。

trade_date 为 `YYYY-MM-DD`；order_time、trade_time 为 `HH:mm:ss`，仅表示来源业务日内时间，原列没有时区。对当前国内股票场景按 Asia/Shanghai 解读，不拼接伪造 UTC 成交时间；扩展其他市场前另定时间合同。采集、入库、响应时间为带偏移的 RFC3339，统一输出 UTC `Z`。

### 3.1 两类记录公共字段

| 字段 | 类型 / 可空 | 含义 |
|---|---|---|
| account_id、account_type | string / 否 | 原账户及类型；类型保留来源值，不将 STOCK/CREDIT 合并 |
| trade_date | date string / 否 | 业务交易日 |
| exchange_id、instrument_id | string / 否 | 来源市场、证券代码，分列保留 |
| order_sys_id、order_ref | string / 否 | 委托系统号、来源引用；order_ref 可空串 |
| direction、offset_flag、price_type | integer / 是 | 原始枚举码；不输出未经核对的中文映射 |
| trade_amount | decimal string / 是 | 对应委托或成交来源金额；两类金额不能假定相等 |
| commission、stamp_tax、transfer_fee | decimal string / 是 | 已落库费用，语义见3.4 |
| fee_basis | string / 否 | API 派生值，见3.4，不是数据库新增列 |
| remark | string / 否 | 原文，不限制历史值长度、不解析或猜测策略/研究员 |
| source_run_id | string / 否 | 入库来源批次，用于追踪和同步 |
| imported_at | datetime string / 否 | 数据行的入库时间；不视为可靠的变更游标 |

### 3.2 委托附加字段

| 字段 | 类型 / 可空 | 含义 |
|---|---|---|
| order_time | time string / 否 | 来源委托时间 |
| order_status、order_submit_status | integer / 是 | 收集时的委托状态、提交状态；不是状态变更历史 |
| limit_price、traded_price | decimal string / 是 | 委托限价、来源成交均价 |
| volume_original、volume_traded、volume_remaining | decimal string / 是 | 原始量、已成交量、剩余量；按 numeric 暴露 |
| cancel_amount | decimal string / 是 | 来源撤单金额，不推导撤单数量 |
| error_id | integer / 是 | 来源错误码 |
| error_message、cancel_info | string / 否 | 来源错误说明、撤单说明，允许空串 |

### 3.3 成交附加字段

| 字段 | 类型 / 可空 | 含义 |
|---|---|---|
| trade_id | string / 否 | 成交编号，唯一性依赖完整复合键 |
| trade_time | time string / 否 | 来源成交时间 |
| price、volume | decimal string / 是 | 成交价格、数量 |

`raw_json`、manifest_sha256 和 fee_rules 不对外开放，也没有 include_raw 开关。源 CSV 保留原始证据，但新费用入库副本的 raw_json 已清理佣金相关属性，不能把它宣传为完整原始来源。API 不提供来源文件下载。

### 3.4 手续费语义

仅透传入库结果，不读当前费率重算。逐行按以下规则派生 fee_basis：

| fee_basis | 判定及解释 |
|---|---|
| `RECALCULATED` | commission、stamp_tax、transfer_fee 均非 NULL；表示符合新入库费用形态，不等于已取得券商交割确认 |
| `LEGACY` | 两项税费均为 NULL，且成交行任意 commission，或委托行 commission 也为 NULL；保留旧口径，成交 commission 可能来自 QMT |
| `UNKNOWN` | 其他组合，保留原值并记录质量告警，不补零、不猜测 |

该标识依据列形态推断，现有库没有显式 fee_version 或费率快照，无法还原历史适用费率；人工改库也会破坏推断。不能将 fee_basis 作为外部审计认证。

新逻辑在委托粒度算佣金，再按成交金额分配；印花税、过户费逐成交舍入后汇总。无成交委托的新费用是 `0.00`，区别于旧行 NULL。聚合时只选委托或成交一种粒度，避免重复计费；成交金额汇总用于费用核对，不能要求等于委托 trade_amount。融资利息不在这三个费用字段内。

股票买卖的既有费用逻辑使用 offset_flag 的48/49，不能使用股票 direction 的48判断买卖。本期保留数字原值，不向所有账户类型推广该映射。

## 4. 入库状态与空结果

coverage 返回范围内每个自然日一项，按日期升序：

| 字段 | 规则 |
|---|---|
| trade_date | 查询范围中的日期 |
| state | `IMPORTED`、`NOT_IMPORTED`、`CONFLICT` |
| run_id、account_type、collected_at、imported_at | IMPORTED 时取唯一批次记录，否则 null |
| order_rows、trade_rows | IMPORTED 时为 manifest 入库行数，包括0；否则 null |

只有一个已提交 import_runs 行为 IMPORTED；零行为 NOT_IMPORTED；同账户同日多行为 CONFLICT，不任意取最新 run。NOT_IMPORTED 只说明所用快照未看到记录，不代表失败、不代表非交易日，也不等于零交易；该库不能进一步区分未采集、在传输、入库失败和休市。

列表响应含同范围 coverage，因此 `items: []` 与 coverage 一起解释：有入库批次但过滤无匹配正常返回200；部分日期未入库也返回200并保留 NOT_IMPORTED；全范围无批次同样返回200。只要范围内存在 CONFLICT，列表/详情返回409 `DATA_CONFLICT`，coverage 仍可返回200供诊断。批次行数为整日来源数量，不是过滤后结果数或当前页长度。

详情查询：未入库日期返回409 `DATA_NOT_IMPORTED`；已入库但复合键不存在返回404 `RECORD_NOT_FOUND`。账户仅作为查询条件，不进行账户授权检查。

`collected_at` 是批次收集时间，`imported_at` 是写入时生成的时间，均非最后成交时间或数据库提交序号。API 不报告 DELIVERY_CONFIRMED；ACK 失败不影响已提交记录可查。不承诺15:30一定可查，也不提供库中不存在的失败原因。

## 5. 分页与读取一致性

### 5.1 固定批次快照

首个 coverage 或列表请求在一个短事务 `REPEATABLE READ READ ONLY` 内读取 import_runs，并固定范围内每个日期对应的 run_id 或缺失状态，然后读取数据。响应发放不透明的 `snapshot_token`，有效期30分钟，绑定账户、日期范围、批次集合和过期时间，不绑定调用方身份或IP。列表与 coverage 均可使用同一 token；详情的日期必须落在 token 范围内。

使用进程内有容量上限的快照缓存，token 为密码学随机标识；快照和游标共用单实例容量10000，满时清理过期项后拒绝新快照并返回503，不静默丢弃仍有效项。缓存只保存批次描述和过滤上下文，不保存交易明细。服务重启或缓存丢失返回410 `SNAPSHOT_EXPIRED`，调用方重启分段读取。后续多副本前需改为共享快照存储；不依赖负载均衡碰巧路由到同一进程。

后续请求只读该 token 固定的 run 集合，并同时校验 account_id、trade_date 和 source_run_id；新导入日期在旧快照中仍为 NOT_IMPORTED，新快照才能看到。只按 `imported_at <= 首屏时间` 过滤是不够的：尚未提交事务可能具有更早的 imported_at。

本方案固定的是批次集合，不持有跨请求 PostgreSQL MVCC 快照。其前提是已提交批次不可变，符合当前导入器拒绝同日换 run 的行为。每页重查批次元数据，删除、替换或多 run 冲突返回409 `SNAPSHOT_INVALIDATED`。任意原地修改行而不改变批次元数据无法检测，因此未来历史纠错必须先设计数据版本及游标失效协议；维护期间停读、清空快照后再恢复。API v1 不宣称支持在线原地纠错。

### 5.2 游标

委托固定升序 `(trade_date, exchange_id, order_sys_id)`，成交固定升序 `(trade_date, exchange_id, trade_id)`；账户已固定，排序即完整唯一键的剩余部分。文本比较统一用 PostgreSQL `COLLATE "C"`，字符串编号按字典序，不按数值大小。业务时间只作为字段，不用于排序。

首屏查询 limit+1 条；超过 limit 才发 next_cursor，否则为 null。cursor 为另一不透明随机标识，服务端上下文保存快照引用、端点、规范化过滤条件、limit 和最后返回的排序键，与快照同到期时间且受容量限制。重复使用相同 cursor 在有效期内读取相同下一页。条件不符返回400 `CURSOR_MISMATCH`；账户不符同样返回400 `CURSOR_MISMATCH`；不存在或到期返回410。不允许客户端提交可执行排序表达式。

续页通过元组严格大于上一页末键实现 keyset 查询。谓词中的文本 collation 与 ORDER BY 必须一致。不返回 total_count；一次请求的 meta.returned 为当前页条数。末页用 next_cursor=null 表示结束，包括空首屏。

### 5.3 调用方边界

调用方可使用当前页后结束，也可沿 next_cursor 读取后续页；是否保存、如何保存由调用方决定。API 不要求调用方维护同步日期清单、对账流程或本地批次状态，不实现下游同步任务。

需要跨委托和成交读取同一批次集合时，可选复用 snapshot_token；普通查询无需此操作。分页期间新提交的数据在下一次无游标的新查询中可见。

本期不提供 updated_since、CDC 或全库变更通知。imported_at 不是提交水位，不能据此承诺不漏历史补入。接口保证查询与分页合同，不承诺调用方自行开发的同步任务完整性。

## 6. 内网访问边界与错误合同

服务仅供内网调用。按用户确认，不做登录、API Key、逐调用方权限或逐账户授权，也不做逐客户端IP白名单。能访问该内网服务的调用方均可查询全部已入库交易账户。account_id只负责选择查询范围，不能解释为权限限制。

`GET /accounts`取import_runs中已入库的去重账户；语法合法但从未入库的账户可直接查询，coverage为NOT_IMPORTED、列表为空，详情返回409 DATA_NOT_IMPORTED。不维护额外的账户许可配置。

snapshot_token/cursor仅用于分页状态，不是访问凭据。它们绑定账户及查询上下文，不绑定人、程序或IP；任意内网调用方均可复用同一有效上下文。snapshot_token账户或日期范围不符返回400 INVALID_ARGUMENT；cursor端点、账户或筛选不符返回400 CURSOR_MISMATCH。不提供401/403鉴权错误。

服务内部每条SQL都显式添加请求账户条件，关联带完整账户、日期和市场键，使用参数绑定及明确列清单。按用户确认，服务连接PostgreSQL复用现有quant账号，不改变该账号权限。API仅提供固定SELECT查询，每次数据库操作开启READ ONLY事务；不因账号拥有写权限而拒绝启动。数据库凭据仅保存在Linux现有入库环境文件，接口复用连接配置，不下发给调用方。

错误体固定为 `{"error":{"code":"...","message":"..."},"request_id":"..."}`，无 SQL、堆栈、数据库凭据或记录明细。所有业务响应含 X-Request-ID，并设置 Cache-Control: no-store。

| HTTP | code | 调用方处理 |
|---|---|---|
| 400 | INVALID_ARGUMENT / CURSOR_MISMATCH | 修改参数，勿盲目重试 |
| 404 | RECORD_NOT_FOUND | 已入库范围内无该键 |
| 409 | DATA_NOT_IMPORTED / DATA_CONFLICT / SNAPSHOT_INVALIDATED | 前者后续重新查询；冲突交运维处理；快照失效重新读取 |
| 410 | SNAPSHOT_EXPIRED / CURSOR_EXPIRED | 从 coverage/首屏重启读取 |
| 414 | URI_TOO_LONG | 缩短请求 |
| 429 | RATE_LIMITED | 按 Retry-After 重试 |
| 503 | SERVICE_UNAVAILABLE / QUERY_TIMEOUT | 有界指数退避，携带 request_id 报障 |
| 500 | INTERNAL_ERROR | 记录 request_id，告警后排查 |

初始运行参数拟为实例全局最多8个数据查询，不设按调用方或IP的配额，超额返回429。数据库连接池上限8、语句超时5秒；快照缓存容量耗尽返回503及 Retry-After。均为待压测调优的配置值，不是性能承诺。业务数据不开放浏览器跨域访问。

## 7. 响应示例

以下为虚构账号和记录。示例表示通过 coverage 固定的单日批次已入库；实际 token 不可解析。

请求：`GET /api/qmt-trade-records/v1/accounts/demo-a/trades?date_from=2026-09-07&date_to=2026-09-07&limit=200`

```json
{
  "items": [
    {
      "account_id": "demo-a",
      "account_type": "STOCK",
      "trade_date": "2026-09-07",
      "exchange_id": "SZ",
      "instrument_id": "000001",
      "trade_id": "T0001",
      "order_sys_id": "O0001",
      "order_ref": "",
      "trade_time": "14:30:00",
      "direction": 48,
      "offset_flag": 48,
      "price_type": null,
      "price": "10.00",
      "volume": "100",
      "trade_amount": "1000.00",
      "commission": "5.00",
      "stamp_tax": "0.00",
      "transfer_fee": "0.00",
      "fee_basis": "RECALCULATED",
      "remark": "",
      "source_run_id": "demo-run-1",
      "imported_at": "2026-09-07T07:35:00Z"
    }
  ],
  "coverage": [
    {
      "trade_date": "2026-09-07",
      "state": "IMPORTED",
      "run_id": "demo-run-1",
      "account_type": "STOCK",
      "order_rows": 1,
      "trade_rows": 1,
      "collected_at": "2026-09-07T07:30:00Z",
      "imported_at": "2026-09-07T07:35:00Z"
    }
  ],
  "meta": {
    "request_id": "demo-request-1",
    "returned": 1,
    "snapshot_token": "opaque-snapshot",
    "snapshot_created_at": "2026-09-08T02:00:00Z",
    "snapshot_expires_at": "2026-09-08T02:30:00Z",
    "served_at": "2026-09-08T02:00:00Z",
    "next_cursor": null
  }
}
```

orders 列表使用相同外层结构，items 遵循第3节委托字段。coverage 端点返回 `{coverage, meta}`，meta 不含 returned/next_cursor；详情返回 `{item, coverage, meta}`，coverage 仅含详情日，meta 不含 returned/next_cursor；无 token 的详情创建单日快照。accounts 返回 `{items, meta: {request_id, served_at}}`。复用快照时 created_at/expires_at 不变，served_at 随响应变化。

## 8. 实现及部署方案

本目录已实现 Python HTTP 服务（FastAPI + psycopg），以单进程独立 systemd service 运行于可连接现有 PostgreSQL 的 Linux 内网主机，优先独立应用主机；具体机器由评审确认。使用独立虚拟环境、服务用户、配置与日志路径。应用显式绑定配置的Linux内网IPv4地址和端口，不绑定0.0.0.0、公网地址或IPv6通配地址；主机防火墙仅放行实际内网网段访问该端口。服务器即使有公网地址，也不开放该端口的公网入站，不配置公网反向代理或公网端口映射。这里的网段限制仅实现内外网边界，不是逐台电脑的权限白名单。与采集及导入 timer 分离，API 重启不能触发采集、执行迁移或中断导入任务。

API 从数据库当前已提交数据只读查询，不扫描 SFTP、不调用 QMT 客户端、不操作 ACK，也不定时复制数据。首期读主库；若未来接只读副本，需另定义副本延迟和快照可见性，不能直接沿用即时可见承诺。

启动检查所需列和只读权限；费用列缺失则 readiness 失败，不能把缺列伪装为历史 NULL。`/health/live` 仅供内部探针，进程存活返回200；`/health/ready` 仅供内部探针，验证连库、必需列和服务配置后返回200，否则503。探针与业务端点均仅内网可访问，响应不披露数据库详情。

当前记录request_id、路由模板、HTTP状态和耗时；未知费用形态记录不含数据明细的告警；不记录 Authorization、完整 URL/query、token、原始备注或响应明细。生产监控与日志轮转尚未配置；部署时接入请求延迟、错误率、超时、快照缓存容量和数据库连接数监控，日志初始建议保留30天。

现有主键以 account_id/trade_date 开头，可以支持基本范围检索；另有 instrument/date 和成交关联索引。本次不提供或执行新索引迁移。实现阶段在隔离数据库用真实量级脱敏样本运行 EXPLAIN ANALYZE，特别检查 COLLATE C 对排序索引使用的影响及按证券筛选。只有测得需要时才另提复合索引方案及上线步骤。

初始验收目标：约定样本规模、8个并发查询下，31日/200条常用查询 p95 ≤1秒，所有语句受5秒上限限制；样本规模尚未确认，不能据此宣称已有性能结果。长日期历史拉取通过分段和限流完成。

部署审批材料应在实现后包括依赖锁定版本、OpenAPI、隔离测试结果、复用现有连接配置的说明、服务/代理配置和回滚步骤。回滚为停止 API 或退回兼容版本并清除快照，调用方重启读取；不回滚导入器或改写历史数据。上述为原部署准备要求；实际服务部署已经完成，未新建数据库账号，复用现有quant连接。

## 9. 实现验收清单

| 验收点 | 预期结果 |
|---|---|
| 跨账户相同委托/成交编号 | 复合键查询及关联无串户；内网无凭据可查询全部已入库账户；改变游标账户返回400，不混用查询条件 |
| numeric、NULL、空串与前导零 | 大金额/高精度不损失；旧费用 NULL 不变0；000001 保持字符串 |
| 完整字段投影 | 两类记录所有文档字段一致，raw_json/费率/哈希不泄露；未知枚举码保留 |
| 空批次与未入库日 | 0/0 IMPORTED 与 NOT_IMPORTED 明确不同；过滤无结果不篡改整日行数 |
| 多 run 和不完整旧数据 | 同账户同日冲突报409；旧孤立成交保留可查，缺委托详情404，不猜关联 |
| 翻页边界 | 同日跨市场、字符串编号、limit=1/1000、末页重复读取均无重复漏行 |
| 并发提交 | 第一页后导入另一天；旧 token 不变、新 token 可见，包括早生成 imported_at 晚提交事务 |
| 批次事务 | 导入回滚时不出现半批数据；提交成功但 ACK 写失败时仍可查 |
| 快照生命周期 | 重启、过期、容量满、条件变化、跨端点游标和跨账户 token 均符合错误合同 |
| 新旧费用 | 新委托费等于分笔分配总和；LEGACY/UNKNOWN/无成交0可区分；查询不会触发重算 |
| 参数及资源上限 | 超31日、无日期、非法limit、重复参数、SQL注入输入、超时、429符合合同 |
| 普通调用 | 无需先查coverage即可取数；通过next_cursor及原查询条件翻页；用途不影响请求合同 |
| 内网边界 | Linux内网地址可访问；公网地址、IPv6及代理/端口映射均无公网入口；不要求内网逐IP授权 |
| 部署隔离 | 接口事务不能写表，固定字段投影不返回raw_json；账号本身权限保持原状；API启停不影响交易记录导入和 K 线 |

实现测试的实际覆盖范围见TEST_RESULTS.md。Linux部署和内网调用已通过用户回传结果确认；公网独立实测及真实量级性能未验证，边界见部署验收记录。

## 10. 原设计决策清单（历史，当前状态以部署记录为准）

| 决策 | 当前建议 | 实现前需补齐 |
|---|---|---|
| 使用方式（已确认） | 按条件只读取数，用途自行决定 | 不再询问页面或同步用途；日数据量供后续压测使用 |
| 访问范围（已确认） | 仅内网开放，无登录/API Key/逐账户授权；所有内网调用方可查全部交易账户 | 部署时填写实际内网地址与网段，不设逐客户端IP白名单 |
| 协议与主机（定位已确认） | Linux常驻内网HTTP服务，Windows直接调用，公网不开放 | 部署时填写内网地址、端口和内网网段，不阻塞本地实现 |
| 分页一致性 | 不可变批次集合 + 30分钟快照 | 是否接受过期重读；确认无外部原地改库流程 |
| 数据状态 | 只承诺 PG 已提交可见 | 实际数据库迁移状态、同日多 run/孤立行审计、新费用生产验证结果 |
| 性能和保留 | 限流、5秒语句上限、30天日志 | 样本规模、并发目标、运维告警归属和日志政策 |

已提供OpenAPI、首版只读实现、Windows调用示例及配置模板，并用虚构账户进行本地隔离PostgreSQL测试。Linux配置、部署及内网查询验证现已完成，用户确认收尾。后续依次推进其他股票K线回填、K线接口，本模块继续正常运行。协议的不兼容变更升级 v2；新增可选响应字段可以留在 v1，调用方应忽略未知字段；不得在 v1 静默改变费用、排序或空值语义。
