# AS0 合同冻结与本机基线验收

日期：2026-12-03。阶段结论：**AS0 PASS**，仅表示前置合同、迁移清单和旧实现基线完成；不表示新异步存储已经实现。

代码基线 `97b2997f0744f01745df5bc1f43a5eb07bfd7f3d`。正式封存结果见 [AS0.result.json](../../verification/native/reports/20261203_as0/AS0.result.json)，原始执行结果及失败证据策略保持独立。

## 冻结结果

26 个 SQLite 直接引用文件映射到 9 个明确迁移组，包含 L1 状态/原始事实、原生回放、L2 归档、发布门禁、审计、IPC、维护及构建/集群入口。另记录 94 个包含文件/数据库调用候选的实时模块，AS5 必须逐项证明其仅在存储线程或 source_ready 前的管理阶段执行。该候选扫描包含字符串 replace 等保守匹配，不等同于 94 个已证实阻塞缺陷。

已冻结请求身份、完成身份、unknown 核对规则、单 L1 全局前缀、L2 live-only 恢复、发布键及最多五键批次、精确版本 outbox ACK、Journal 字节布局、双槽 checkpoint 和 PostgreSQL 表约束。详见 [contract.json](../../verification/native/async_storage/contract.json)、[迁移映射](../../verification/native/async_storage/migration_map.json)、[PG schema](../../verification/native/async_storage/metadata_v1.sql)。PG schema 在本阶段冻结，真实数据库执行及故障验收属于 AS2。

原方案 16 MiB 段小于允许最大载荷加记录头尾，修正为 32 MiB。请求仍上限 16 MiB，队列总载荷 32 MiB、缓冲池 64 MiB，完成/控制额度保留。合批窗口候选 500/1000/2000 微秒，默认开发起点 1000 微秒；它不是刷盘完成时限。

## 已执行验证

| 项目 | 结果 |
| --- | --- |
| 合同与错误配置反例 | 10 项通过，包括遗漏迁移、非法段尺寸、提前 durable、错误重发策略等 |
| L2 严格差分 | 209 例、7,572 步通过 |
| L1 严格差分 | 40 例、3,659 步通过 |
| 当前电脑 Mock | 100 只股票，一个消费者，350 条/秒，预热 3 秒、正式 10 秒 |
| 延时基线 | 进程内/SHM 各 3 轮，共 21,000 条正式交付样本 |
| 持久内容核对 | 每轮 Journal、Parquet、ClickHouse 各 4,552 条，未报告归档丢失 |

三轮 Book ready 到消费者可用的 P99：进程内 12.9、12.9、16.2 微秒；SHM 24.4、28.7、22.3 微秒。两后端 P99 中位数为 12.9、24.4 微秒。AS6 拟定回归比例上限为同期旧基线的 1.20 倍，并须报告全部轮次和极端尾部；本次数值只作为冻结参考，不免除 AS6 同期对照。

本机输入 Mock 4,550 条的平均编码大小约 2,668 字节、最大 4,422 字节。合法载荷上限仍依据协议的 16 MiB 限制，不能按 Mock 均值缩小后声称覆盖全部输入。六轮本地留存测试数据约 239.7 MiB。Docker 的峰值增长没有在此旧基线独立采样，AS6 必须补齐完整数据预算监测。

## 命令与证据关系

```powershell
.venv/Scripts/python.exe verification/native/async_storage/as0.py --output verification/native/reports/<fresh-AS0-directory>
.venv/Scripts/python.exe -m pytest -q -o addopts= verification/native/async_storage/test_contract.py --junitxml=verification/native/reports/<fresh-AS0-directory>/contracts-final.xml
.venv/Scripts/python.exe verification/native/async_storage/seal_as0.py --output verification/native/reports/<fresh-AS0-directory>
```

首次基线运行时清单注释与 PG schema 仍在收敛，未改运行代码或二进制。最终独立封存检查其仍与基线一致，同时保留原 `result.json`、原合同快照和新增 final 文件，不用新文件冒充旧运行时已经执行的检查。新增合同/清单 10 项测试在最终内容上执行。

AS1—AS7 尚未验收。真实 SDK、完整全市场、Linux I/O、独立多机故障域和断电恢复仍为 UNVERIFIED。
