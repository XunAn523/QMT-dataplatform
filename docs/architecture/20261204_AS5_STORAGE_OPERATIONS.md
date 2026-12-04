# AS5 存储迁移、回收与恢复操作手册

日期：2026-12-04。验收状态见 [AS5 正式报告](20261204_AS5_ACCEPTANCE.md)。
对应当前 Windows、Mock 开发交付；真实 SDK、真实旧生产库和独立多机资格未验证。
工具不自动启动旧角色或旧项目容器。密钥通过进程环境或现有受控凭据文件提供，不提交仓库。

## 1. L1、审计与配额迁移

源码工具 `verification/native/async_storage/migrate_legacy.py` 不进入生产 wheel。
支持会话、分钟事实 WAL、loss spool、审计/审阅/交付任务及持久日配额。

先停止旧 lane 及其所有子写者。工具全程持有原 `ProcessOwner` 锁；SQLite 仅用 `mode=ro` 查询事务读取，
保留 WAL 可见性，不使用可能遗漏 WAL 的 immutable 选项。
核对原表/列清单、完整性、内容摘要、事实来源和两分钟窗口，读取前后检查原库及 sidecar 摘要。
不改写或清理原库。
切换使用独立的新 `qmt-standalone` 运行根，迁移目标分别放入其 `l1-store`、`audit-store`、`l2-archive` 等对应目录。
旧根只读保留。启动检测到旧会话/manifest 时拒绝运行，不能只开启异步开关后忽略旧发布键。

输入清单使用 `qmt.legacy-l1-input.v1`：

```json
{
  "schema": "qmt.legacy-l1-input.v1",
  "source_root": "D:/example/realtime-split",
  "lane": "l1",
  "day": "2026-12-03",
  "inputs": [
    ["session", "D:/example/realtime-split/2026-12-03/l1.sqlite3"],
    ["loss", "D:/example/realtime-split/l1-exception-spool-example/l1-exceptions.sqlite3"],
    ["wal", "D:/example/realtime-split/2026-12-03/l1-minute-wal-example/l1-minute.sqlite3"]
  ],
  "target": {
    "root": "D:/example/native/qmt-standalone/l1-store",
    "dll": "D:/example/qmt-storage.dll",
    "deployment": "example-l1",
    "profile": "填写经核对的64位小写十六进制摘要"
  }
}
```

环境提供 `QMT_STORAGE_DSN`。路径及 profile 必须替换为本次冻结的真实配置。

```powershell
.venv/Scripts/python.exe -m verification.native.async_storage.migrate_legacy `
  --manifest D:/example/migration.json --writers-stopped
```

迁移先安装 `.qmt-migration-incomplete` 门禁，再持久化新载荷、提交 PG 引用并核对。
业务进程看到门禁即拒绝启动；同一输入可以恢复中断，输入摘要改变则拒绝继续。
保留业务 revision、Decimal 字符串、pending、已占用发布键、事实/提交/auction 水位及 loss 状态；迁移过程不发送业务消息。
完成凭据先写入 PG 再解除门禁，重复执行不会重新导入切换后已经 ACK 的旧任务。

审计迁移可在 `inputs` 中列出多个 `audit` 文件及 `budget` 日配额文件，合并到同一审计命名空间。
保留原始版本、审阅记录、CLEAR 标记、待交付版本、原交付时间和计费身份。
任务按原时间、键、摘要恢复顺序；新配置容量不足则拒绝恢复。
L2 审计使用 `lane=l2` 和其独立审计部署。不要把业务 store 与独立审计 store 任意合并。

## 2. L2 历史迁移

工具 `verification/native/async_storage/migrate_archive.py` 同样不进入生产包。
清单 schema 为 `qmt.legacy-l2-input.v1`，字段为：

- `source_root`：旧归档根；`owner_root`：原 `realtime-split` 所有权目录。
- `target`：`root`、`dll`、`deployment`、`profile_sha256`。
- `clickhouse`：无凭据的 `host`、`port`、`secure`、`timeout` 参数。

环境提供 `QMT_STORAGE_DSN`、`QMT_MIGRATION_CH_USER`、`QMT_MIGRATION_CH_PASSWORD`。

```powershell
.venv/Scripts/python.exe -m verification.native.async_storage.migrate_archive `
  --manifest D:/example/archive-migration.json --writers-stopped
```

工具取得原 L1/L2 owner 锁，对原目录做有界校验及私有副本，旧库恢复仅发生在副本中。
目标归档整根写锁排除运行中原生写者，原目录前后摘要必须一致。
保留流身份、durable prefix、封口、batch ID/摘要、generation、publication、导入状态和查询快照切面。
QUERYABLE 范围经过 CH 精确 readback；旧快照保留原 generation/publication/租期，不扩大查询范围。
已过期范围转换成显式过期目录及持久 tombstone，不伪造已经不存在的行情行。
中断保留门禁；成功凭据使重复转换不覆盖后续进度。输入、所有权或内容不一致时停止。

## 3. 冷备、恢复与单写者授权

生产管理入口为 `python -m realtime.async_storage`，支持 `backup`、`restore`、`verify-backup`、`resume-source`、`repair-history`。
备份/恢复清单使用 `qmt.async-storage.admin.v1`：

```json
{
  "schema": "qmt.async-storage.admin.v1",
  "deployments": ["example-l1"],
  "roots": {"l1": "D:/example/native/qmt-standalone/l1-store"}
}
```

每部署对应一个完整存储根。单部署可以用示例标签；多部署通过 `deployment_roots` 显式指定 deployment→标签的一一映射。
例如 `"deployment_roots":{"example:l1":"l1","example:audit-l1":"audit","example":"l2"}`，
`roots` 分别提供 `l1`、`audit`、`l2` 的路径。部署身份中的冒号不会成为 Windows 目录名。
备份逐件核对活跃 receipt、Parquet 与对应根，漏报根或内容损坏时拒绝完成。

```powershell
.venv/Scripts/python.exe -m realtime.async_storage backup `
  --config D:/example/backup-source.json --path D:/example/backup-001 --writers-stopped
.venv/Scripts/python.exe -m realtime.async_storage verify-backup --path D:/example/backup-001
.venv/Scripts/python.exe -m realtime.async_storage restore `
  --config D:/example/restore-target.json --path D:/example/backup-001
```

备份须停写并取得目录/进程锁。PG 维护隔离等待已有事务结束，然后固定元数据切面。
输出含原生日志、checkpoint、Parquet、PG 二进制 COPY、模式版本、文件大小与摘要。
默认预算 512 MiB；测试使用更小配额。超额失败，不截断或只复制部分表。

恢复要求空数据库、全新且互不包含的根、匹配的 PG 主版本及 schema 摘要。
逐件校验备份后安装恢复中门禁；文件、表和恢复引用全部对账后才解除门禁。
默认仍保持 PG 维护隔离，不自动获得发送权限。

激活需 `--activate`，环境另提供独立原库 `QMT_SOURCE_STORAGE_DSN`。
原库必须可达、处于维护隔离，且全部表与备份精确一致。原库产生新状态后拒绝激活旧快照。
激活先在原库持久登记唯一目标授权，再允许目标解除隔离；同一来源不能激活第二个目标。
委派后目标提交结果未知时保持隔离并核对该目标，不改换目标绕过授权。

正常冷备后，尚未委派恢复目标且原文件/表完全未变时，可以恢复原库：

```powershell
.venv/Scripts/python.exe -m realtime.async_storage resume-source `
  --config D:/example/backup-source.json --path D:/example/backup-001 --writers-stopped
```

有恢复委派、内容改变或根清单不一致时，拒绝解除隔离。
接收恢复凭据与向外委派记录分开，接收者后续仍能按相同规则备份交接。
新系统产生决策后，不允许恢复旧 SQLite 快照继续发布；不能转换并对账新增状态时只允许停服回退。

CH 投影修复使用 `repair-history --config`。清单 schema 为 `qmt.archive-repair.v1`，包含
`storage`（root/dll/deployment/profile_sha256）及无凭据的 `clickhouse` 参数；环境提供 `QMT_STORAGE_DSN`、`QMT_CH_USER`、`QMT_CH_PASSWORD`。
工具取得归档写锁，从 Parquet 精确补齐原 QUERYABLE 范围，冲突则拒绝，保留原 generation/publication/旧快照。

上述范围为 `qmt_storage` 停服恢复。真实灾难、PG HA、Kafka/etcd/Ceph、`qmt_cluster` 外部控制面的备份恢复归 AS7。

## 4. 审阅与清除

入口 `python -m realtime.split_runtime.exception_admin`，清单 schema 为 `qmt.async-audit-admin.v1`：
`owner_root`、`storage`（root/dll/deployment/profile）、`clickhouse_config`、`database`；必要时增加 `loss_storage`。
工具取得 L1/L2 owner 锁后才打开存储，旧 split 配置不能用于该入口。

```powershell
.venv/Scripts/python.exe -m realtime.split_runtime.exception_admin `
  --config D:/example/audit-admin.json --lane l1 --incident-id <完整ID> --reviewer <审阅人>
```

`--clear-reviewed` 先持久审阅并精确确认 CH，再核对删除与本地 CLEAR 标记。
L1 loss 还要求 `loss_storage` 指向原生 L1 store，保留完整审阅凭据的 tombstone；
迟到 APPLIED/同步确认、WAL 重建或同身份重试不能使已清除事件复活。
缺少原生 loss store 对账资料时支持审阅，清除明确拒绝。

## 5. 生命周期和部署边界

Journal 按代际封口，登记 PLANNED 后异步精确删除，再确认 COLLECTED。
回收核对原生记录数、已登记 receipt、快照全部分片、outbox、发布键、IPC 及归档引用。
未知原生记录、未释放载荷或外来文件均保留。删除失败保留 PLANNED 任务，按同身份重试。
GC 分页推进，前部受保护的代际不会饿死后续任务。Parquet 接管后，旧读者可重新核对目录读取归档。

快照最多 128 MiB、256 片，单片受 max_payload 限制。先核算代际容量再写入，不允许部分快照冒充成功。
Native 默认每代 256 MiB/65536 记录、最多 8 个未回收代际；有界额度满载明确背压。
L1 会话、WAL、loss 和审计另有逻辑预算。不能把有限配置解释为无限连续运行或全市场容量保证。

业务线程通过异步端口提交；文件、刷盘、PG 等待在存储事件循环/worker，归档和离线管理允许在专属 I/O worker 内执行同步文件 API。
本轮 Python I/O 审计不替代内核 ETW、真实 SDK 或目标 SSD 资格。
通用持久 IPC 使用 Journal+PG 游标；即时 Book 通道继续使用原 inproc/SHM SPSC，消费者不等待持久 IPC 的 PG ACK。

运行入口统一到新 standalone/cluster 配置。旧 split/role/archive/file-reset/Linux daily-recycle CLI 已明确退役，
替代关系见 `verification/native/async_storage/as5_entrypoints.json`。默认没有 SQLite fallback 或环境开关。
Linux 后端、旧 Linux 运维脚本的替代部署与真实 SDK 接入继续归 AS7。
