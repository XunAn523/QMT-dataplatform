# QMT DAILY Parquet Delivery v3 Contract（v2历史兼容说明保留）

## 1. 目标与版本

`qmt_daily_parquet_delivery_v3`是DAILY首次真实导入使用的自包含、版本化、可验证、可重放交付合同。v3在v2基础上增加sealed route coverage evidence；这会改变导入资格，因此不静默收紧v2。它覆盖`1m/5m/15m/30m/1h/1d × none/qfq/hfq`共18路，不含`1w/1M`。

版本必须由manifest显式声明，不允许按字段存在性猜测：

```json
{
  "schema_version": 3,
  "contract": "qmt_daily_parquet_delivery_v3",
  "delivery_schema_version": "qmt_daily_parquet_delivery_v3"
}
```

三个值任一不符即拒绝。v1/v2继续可被通用validator识别，但没有ClickHouse DAILY导入资格。

## 2. 目录结构

运行环境边界见[三套独立Python环境合同](20260831_QMT_DAILY_PYTHON_RUNTIME_BOUNDARIES.md)：QMT embedded只生成completed source artifacts；Windows外部专属venv验证这些文件并构建本Delivery v3，再由sender发布；Linux sshd/SFTP server完成接收，Linux Importer专属venv >=3.12只消费落地的sealed Delivery。QMT与外部程序通过文件合同解耦，不共享venv/进程状态；`requires-python >=3.12`约束外部项目包安装，不要求QMT内置Python升级。本节只明确部署边界，不改变下列目录、schema、hash或coverage格式。

```text
<run_id>/
├── manifest.json
├── manifest.sha256
├── universe.json
├── 1m_none_part_00001.parquet
├── ...
└── 1d_hfq_part_00001.parquet       # 合计18个route文件
```

manifest中的`universe_file`和`files[].file`均是delivery根目录下的普通相对文件名。v2首版禁止子目录、`..`、绝对Windows/Linux路径、盘符、正反斜杠和一个文件映射多个route。

## 3. manifest schema

必须字段及语义：

| 字段 | 规则 |
|---|---|
| `schema_version` | 整数`3` |
| `contract` / `delivery_schema_version` | 均为`qmt_daily_parquet_delivery_v3` |
| `run_id` | 原封口采集批次ID；同run不同manifest拒绝 |
| `task_kind` | `DAILY` |
| `target_trade_date` | `YYYYMMDD`；等价于目标`target_date` |
| `collection_completed_at` | 所有预期route采集完成并封口的UTC毫秒时间 |
| `source_manifest_sha256` | 上游sealed source manifest精确字节hash |
| `universe_file` | 固定`universe.json` |
| `universe_snapshot_id` | 第5节确定性ID |
| `universe_sha256` | 第4节canonical symbol-set hash |
| `expected_routes` | 按冻结周期和复权顺序排列的18个`period/adjustment` |
| `route_count/file_count` | 均为18 |
| `row_count/byte_count` | 18个route数据文件合计；不含manifest和universe证据文件 |
| `files` | 18个唯一route条目 |
| `coverage` | `qmt_daily_route_coverage_v1`；18个route的sealed empty/missing证据与计数 |
| `totals` | 与顶层file/row/byte合计完全一致 |
| `schema_version`之外的既有字段 | format、compression、source boundary、conversion runtime、烟测和QMT Parquet能力证据继续保留 |

每个`files[]`至少包含`period/adjustment/file/shard/bytes/sha256/row_count/schema/symbols/first_qmt_index/last_qmt_index/numeric_summary/parquet/conversion_check`。字段沿用v1命名：`sha256`就是source file SHA-256，`bytes`就是该文件byte count。v2首版固定`shard=1`，每route恰好一个文件；未来需要分片必须升级合同，不能暗含多个文件。

## 4. universe.json与universe_sha256

`universe.json`结构：

| 字段 | 规则 |
|---|---|
| `schema_version` | `1` |
| `contract` | `qmt_daily_universe_v1` |
| `universe_snapshot_id` | 第5节ID |
| `effective_date` | ISO `YYYY-MM-DD`，必须等于manifest目标日 |
| `generated_at` | 采集器生成封口股票池的UTC毫秒时间 |
| `source/sources/acceptance_smoke` | 保留上游股票池来源证据 |
| `symbol_count` | symbols实际唯一成员数 |
| `symbols` | 封口时实际使用的唯一股票代码集合；builder按ASCII升序写出 |
| `universe_sha256` | canonical symbol-set SHA-256 |

canonical算法：

1. 每个symbol必须匹配`^[0-9]{6}\.(SH|SZ|BJ)$`，空集合和重复成员拒绝；
2. 按ASCII升序排序；
3. 每个symbol后写一个LF，包括最后一个；无空格、无JSON、无BOM；
4. ASCII编码后计算SHA-256，输出64位小写hex。

因此JSON键顺序、缩进和输入symbols顺序不影响hash。固定向量：

```text
输入集合：688449.SH, 600000.SH
canonical bytes：b'600000.SH\n688449.SH\n'
universe_sha256：7dcc16f55ef8e62bb9ec3d58152166f0803d5823bc6a9804a8f77d3a37f426e5
```

## 5. universe_snapshot_id

沿用已冻结算法：

```text
qmt-universe-v1:<effective YYYYMMDD>:<universe_sha256>
```

固定向量：

```text
qmt-universe-v1:20260828:7dcc16f55ef8e62bb9ec3d58152166f0803d5823bc6a9804a8f77d3a37f426e5
```

snapshot canonical内容由effective date和canonical symbol set共同决定；不使用UUID、当前时间、机器名或路径。manifest ID、universe.json ID和重算ID必须三方相同。

## 6. collection_completed_at

权威来源是QMT sealed source manifest的`collection_completed_at`：该run全部预期采集route完成并进入源封口流程的时间。它不是source manifest写盘、Windows转换、SFTP、Linux接收或loader开始时间。

QMT采集器当前产生无offset的Windows本地ISO时间；v2边界严格按`Asia/Shanghai`解释，再转换为UTC，格式固定`YYYY-MM-DDTHH:MM:SS.sssZ`。有offset输入也统一转UTC；超过毫秒精度拒绝，不静默舍入。例：

```text
2026-08-28T16:32:12.345 Asia/Shanghai
→ 2026-08-28T08:32:12.345Z
```

`universe.generated_at`采用相同UTC毫秒规范，但语义仍是股票池生成时间。

`source="sector"`时，`sources`必须恰好包含`沪深A股/京市A股`，且count必须与symbol后缀分组一致。快照字段按冻结规则派生：`.SH/.SZ → exchange=SH/SZ, source_sector=沪深A股`；`.BJ → exchange=BJ, source_sector=京市A股`。`is_active=1`只定义“该symbol是此sealed snapshot成员”，不表示可交易、非停牌或未退市。

## 7. Route coverage sealed evidence

真实来源是QMT采集器在每个route的最终读取边界记录的`empty_symbols/missing_symbols`；Windows builder不从Parquet缺行反推分类。manifest `coverage.routes[]`每路必须包含：

```text
period, adjustment, row_count, expected_symbol_count,
nonempty_symbol_count, empty_symbol_count, missing_symbol_count,
empty_symbols, missing_symbols,
empty_symbols_sha256, missing_symbols_sha256
```

`empty`表示请求成功且QMT真实返回0行；`missing`表示成功的批量响应未包含该symbol key；`nonempty`表示成功且至少一行合法K线。empty/missing列表必须ASCII有序、唯一、互斥且为universe子集；`nonempty=universe-empty-missing`，并必须精确等于Parquet distinct symbol集合。第一版将empty/missing作为非阻塞来源证据，所有实际返回行原样交付；API调用失败、文件不完整或coverage无法闭合仍阻塞。

## 8. 18路与文件映射

`expected_routes`固定为六周期外层、三复权内层的18个`period/adjustment`。validator从`files[]`取得actual routes并要求集合完全相等、数量18、无重复、无未知route。route身份来自manifest字段，不从文件名猜测。

每个route唯一对应一个普通相对文件名；每个文件只能出现一次。validator重算文件SHA、字节数、Parquet行数/schema、symbol集合、首尾qmt_index和数值摘要，并同时核对逐route与顶层totals。

## 9. seal与原子交付

Windows builder：

```text
delivery_root/staging/<run_id>/
→ 写universe和18个route文件
→ 写完整manifest
→ 写manifest.sha256
→ 完整v2离线校验PASS
→ 同文件系统原子rename到ready/<run_id>/
```

SFTP：

```text
远端唯一<run_id>.<attempt>.partial目录
→ 每个route文件以.partial上传后原子rename
→ universe.json以.partial上传后原子rename
→ manifest.sha256
→ manifest.json最后上传
→ 整目录原子rename为<run_id>
```

Linux消费者拒绝目录名或内部文件名带`.partial`的输入。因此只能看到完整旧目录或完整新目录；manifest存在但universe/route缺失不构成sealed v2。

## 10. 验证流程和失败语义

通用入口先读取manifest的显式`contract`并分发。v2按以下顺序fail closed：

1. manifest外置SHA与精确字节一致；
2. 三个版本字段、DAILY任务、run和目标日合法；
3. collection time是canonical UTC毫秒；
4. universe存在，schema、日期、generated time、成员数、canonical hash和snapshot ID一致；
5. expected/actual route恰好18且一一对应；
6. 所有路径安全、文件清单无缺失或额外文件；
7. 每个文件SHA、bytes、rows、schema和内容摘要一致；
8. coverage恰好18路，集合/计数/digest与Parquet distinct symbol一致；
9. empty/missing集合与source manifest逐route证据一致；
10. route与顶层file/row/byte totals一致。

任一异常抛出验证错误，不返回可供loader继续的半成功对象。成功结果明确包含version、run、target、collection time、snapshot/hash、route/file/row/byte totals、manifest hash、`VALIDATION_PASS`及ClickHouse导入资格。

## 11. v1/v2兼容策略

`qmt_daily_parquet_delivery_v1` validator保留，可验证历史文件、route和manifest完整性，并返回：

```text
NOT_ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT
```

Linux `validate_received`明确拒绝v1及v2。旧sealed v2没有required coverage evidence，不得fake backfill，状态固定`NOT_ELIGIBLE_FOR_CLICKHOUSE_DAILY_IMPORT`。只有从同一sealed source batch的已hash route证据重新生成v3，才可恢复导入资格。

## 12. 实现与测试位置

- v2 builder、universe canonicalization、UTC转换和validator：`historical/qmt_kline/delivery/delivery_v2.py`
- 显式版本dispatcher及v1 validator：`windows_delivery.py`
- Linux导入资格门禁：`linux_delivery.py`
- v2 universe原子SFTP交付：`sftp_transport.py`
- 动态2-symbol × 18-route fixture及异常矩阵：`test_delivery_v2.py`

当前v3 coverage、universe派生、ledger sentinel及reconcile合同已离线实现和测试；真实ClickHouse Transport兼容性结论保持`VERIFIED`。
