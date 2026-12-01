# P4 L2 拟合归档与 ClickHouse 历史验收

日期 2026-12-01，分支 `dev`。**P4 单机开发验收 PASS，6 项必需证据齐全，零失败、零缺项。** 本轮覆盖 Windows 开发环境中的原生 L2 回放、journal、SQLite manifest、Parquet 和 ClickHouse 24.8.14.39。数据源为仓库的开发轨迹与故障用例。正式结果见 [P4.result.json](../../verification/native/reports/20261201_p4_verified/P4.result.json)。

## 数据怎么进归档

`qmt-l2-replay --fit-archive-trace` 提供独立原生回放入口。每个输入或控制步骤生成一条记录，保存原始入口事实、来源身份、接纳结果、诊断和状态摘要。无输出和重复输入也保留决策。原生拟合结果在公开投影前捕获，投影事件另保留一份并标明阶段。一个步骤含多个输出时，按输出序号保留完整顺序。

`(engine_run_id, logical_shard, record_seq)` 是逻辑身份，`output_ordinal` 标识该步骤内的输出。档案使用版本化规范 JSON 和 SHA-256。相同身份、相同内容可重试，包括使用不同分组的重试。同身份异内容触发错误或批次隔离。新引擎生命周期使用新 run ID。完整输入与控制在归档中可读，实时 Book 的恢复仍按 P2 的 live-only 规则等候新合法基线。

```mermaid
flowchart LR
    A["L2 输入或控制"] --> B["原生拟合与完整决策"]
    B --> C["内部结果及公开投影"]
    B --> D["有界 journal writer"]
    C --> D
    D --> E["同步完成后登记序列收据"]
    E --> F["Parquet 分区打包、回读及哈希"]
    F --> G["SQLite manifest 提交"]
    G --> H["ClickHouse 五表导入和逐行对账"]
    H --> I["固定 generation 及批次范围"]
    I --> J["精确分页、覆盖信息、JSONL 导出"]
    D -->|"队列溢出或尾部未知"| K["范围缺口和健康状态"]
    K --> I
```

## 存储、查询与故障边界

| 层 | 合同 |
| --- | --- |
| Journal | 组帧包含版本、长度、CRC 和记录摘要。组上限 1,024 条或 16 MiB。先同步发布文件，再提交 SQLite 收据。进程重启认领有效成品，只清理未发布的 `.partial`。已确认的中部损坏保留原文件并报错。 |
| 有界队列 | 单流异步写入端口支持条数和字节上限。满队列合并连续丢失区间，先保留顺序，随后写入 Gap。磁盘失败留下独立健康状态。未封存的流报告未知尾部。 |
| Parquet 与 manifest | 交易日、记录集合类型和 16 个逻辑分片桶组成目录。每个 Parquet 文件可包含最多 64 个 journal 组，计划输入上限 64 MiB。物理合并事务切换对象路径，保持逻辑批次和内容身份。快照存续期间保留旧文件。 |
| ClickHouse | 独立数据库包含 `fit_runs`、`fit_records`、`book_outputs`、`input_controls` 和 `archive_batches`。由 Parquet 生成写入清单，逐表比较逻辑身份、精确内容和摘要。重复物理行按整行去重，异内容留作冲突证据。独立导入锁将网络等待与 journal 收据锁分离。 |
| 分页与导出 | snapshot 固定业务 Profile、可选交易日、run、股票、数据库 generation 和验证序号。页游标使用 `(run, shard, seq, ordinal)`。每页按所服务 ClickHouse 的实际返回核验相关逻辑批次。缺行、异内容和缺文件时返回显式失败。 |
| 覆盖和水位 | 分别记录 `generated`、`local_durable`、`archived_prefix` 与 `queryable_prefix`。前缀可包含已声明的 Gap 或过期范围，`complete_queryable_prefix` 停在第一个缺口前。查询返回缺口和未知尾部，单机复制及远端水位为 N/A。 |
| 重建、清理和空间 | 从已登记的 Parquet 重建独立 generation，对账后切换。旧快照继续读取原 generation。journal 回收先复核 Parquet。TTL 使用显式交易日和创建时间，只清理已封存的 L2 历史，快照租约保护正在读取的范围。空间预算检查可用磁盘并保留默认 256 MiB。 |

Parquet 列存放完整规范载荷和可核对的索引，不把超出宽度的数字强转为浮点。回放与读取保留纳秒时间、整数、null、准确数值标签及质量原因。相关格式参见 [Apache Arrow Parquet 文档](https://arrow.apache.org/docs/19.0/python/generated/pyarrow.parquet.write_table.html)和 [ClickHouse MergeTree 文档](https://clickhouse.com/docs/reference/engines/table-engines/mergetree-family/mergetree)。

## 开发验收

| 验收项 | 场景 |
| --- | --- |
| T07 | 组提交和跨组重试、6 个进程强退点、半帧与中部 CRC 损坏、同步失败、磁盘预算不足、异步溢出 Gap、孤儿成品认领、已登记 Parquet 缺失。 |
| T20 | 真实 ClickHouse 半批与未知 ACK、物理重试、身份冲突隔离、暂停服务后恢复、ClickHouse 合并期间分页、Parquet 合并期间分页、已验证表丢失后重建、TTL 与 L1 隔离。 |
| 原生数据对账 | 由 C++ L2 生成实际输出和无输出决策，经 Parquet 与 ClickHouse 核对全部记录。 |
| 阶段防回归 | 原生 CTest、P2 完整固定差分、P3 L1 差分及 SQLite 恢复、AddressSanitizer 原生合同与 L2 档案往返。 |

P4 共 20 个用例通过，零失败、零跳过。P2 差分 209 场景、7,572 步，P3 差分 40 场景、3,659 步和 SQLite 恢复 25 项均通过。AddressSanitizer 构建通过 3 组原生合同与 1 项 L2 档案往返。命令行另完成 12 条原生回放记录从捕获到分页及 JSONL 导出的对账。

T07 同步失败由故障点注入，满盘行为用超过可用空间的保留量触发。T20 未知 ACK 在真实 INSERT 生效后制造异常，服务不可用通过暂停独立容器验证。掉电、实际 200 TB 存储、跨机副本滞后、Ceph 与目标 9995WX 上 5,500+ 股票压力需后续验收。P5 负责将归档端口接到真实 SDK/网关和对外查询。当前 ClickHouse 查询为了逐批校验会读取相关 Parquet，P6 需要实测该开销以及组大小、同步频率和归档配额。

## 复现与使用

在仓库根目录准备 P1/P3 构建依赖、项目开发虚拟环境及 Docker Linux 容器。验收器使用本地缓存的 `clickhouse/clickhouse-server:24.8` 镜像，启动回环地址上的隔离实例。输出目录必须为空。

```powershell
.\.venv\Scripts\python.exe verification/native/tools/bootstrap.py
.\.venv\Scripts\python.exe verification/native/p3/dependencies.py --download
docker pull clickhouse/clickhouse-server:24.8
.\.venv\Scripts\python.exe verification/native/p4/accept.py --output verification/native/reports/my_p4_run
```

用已有原生回放 JSONL 捕获一个新 run，再使用连接到测试实例的环境变量 `QMT_FIT_CH_HOST`、`QMT_FIT_CH_PORT`、`QMT_FIT_CH_USER` 和 `QMT_FIT_CH_PASSWORD` 导入。TLS 使用 `QMT_FIT_CH_SECURE=1`。

```powershell
$python = '.\.venv\Scripts\python.exe'
$archive = 'build/p4-demo-archive'
$capture = & $python -m realtime.fit_archive.cli --root $archive capture --exe build/native-windows-release/Release/qmt-l2-replay.exe --input build/l2-trace.jsonl --run demo --shard 0 | ConvertFrom-Json
& $python -m realtime.fit_archive.cli --root $archive recover
& $python -m realtime.fit_archive.cli --root $archive archive
& $python -m realtime.fit_archive.cli --root $archive import
$snapshot = & $python -m realtime.fit_archive.cli --root $archive snapshot --profile $capture.stream.profile --run demo | ConvertFrom-Json
& $python -m realtime.fit_archive.cli --root $archive page $snapshot.snapshot --table fit_records --limit 100
& $python -m realtime.fit_archive.cli --root $archive export $snapshot.snapshot --table book_outputs
& $python -m realtime.fit_archive.cli --root $archive release $snapshot.snapshot
```

继续翻页时将上一页返回的 `after` JSON 数组传入 `--after`。常用维护命令为 `usage`、`compact`、`collect-retired`、`rebuild`、`prune-journal --before <Unix秒>` 和 `expire --trading-day-before <日期> --created-before <Unix秒>`。重建保留旧数据库，回收旧 generation 需要在快照退出后由运维执行。验收镜像、构建哈希及测试证据由 [报告目录](../../verification/native/reports/20261201_p4_verified) 固定。
