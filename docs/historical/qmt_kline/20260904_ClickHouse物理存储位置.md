# K线ClickHouse物理存储位置

首次核对日期：2026-09-04；最近更新：2026-09-05。通过服务器实际Docker挂载与ClickHouse系统表只读查询取得；不是配置模板推测。本文件仅记录现状，不授权迁移。

> 2026-09-05完成唯一当前值迁移，六张K线生产表UUID已变化；下表已更新为迁移后的当前路径。迁移前原表曾以交换后的备份表名保留，后经用户明确授权删除。

## 实例与库

- Linux服务器：`60.190.249.91`
- Docker容器：`quant-clickhouse`
- 数据库：`qmt_history_dev`
- 当前K线导入用户：`default`
- 运行代码：`/data/projects/test_home/data-platform/historical/qmt_kline`

## 容器与宿主机映射

| 用途 | 容器内路径 | Linux宿主机路径 | 类型 |
|---|---|---|---|
| ClickHouse主目录（包含本库元数据） | `/var/lib/clickhouse` | `/data/containers/docker/volumes/quant-platform_clickhouse_data/_data` | Docker卷 `quant-platform_clickhouse_data` |
| 本库表数据所在存储目录 | `/cold/clickhouse/store` | `/cold/clickhouse/store` | bind mount |
| 服务配置 | `/etc/clickhouse-server/config.d` | `/opt/quant-platform/clickhouse/config.d` | 只读bind mount |
| 用户配置 | `/etc/clickhouse-server/users.d` | `/opt/quant-platform/clickhouse/users.d` | bind mount |

注意：`system.databases.data_path` 返回 `/var/lib/clickhouse/store/`，但本库8张正式表的 `system.tables.data_paths` 实际指向下面的冷存储目录。不能只备份或迁移主Docker卷就认定表数据已经包含在内。

## 表数据实际路径

以下路径在容器内与Linux宿主机上相同。路径中的两层 `store/store` 为实际查询结果，不是笔误。

| 表（库均为qmt_history_dev） | 实际数据目录 |
|---|---|
| `qmt_kline_1m_raw` | `/cold/clickhouse/store/store/9d1/9d1e61a5-479c-4d09-99c2-dbdbe0e2dc9d/` |
| `qmt_kline_5m_raw` | `/cold/clickhouse/store/store/7b8/7b8d0674-a9d6-4aa8-b0b5-151050a23cee/` |
| `qmt_kline_15m_raw` | `/cold/clickhouse/store/store/d0b/d0bfe43d-5e1e-42e0-bac6-184fd0b03804/` |
| `qmt_kline_30m_raw` | `/cold/clickhouse/store/store/fc3/fc34ae73-13f9-4602-80e3-fe9087eca872/` |
| `qmt_kline_1h_raw` | `/cold/clickhouse/store/store/635/6351cad6-9ccf-4c92-b7be-1d77584cd1c7/` |
| `qmt_kline_1d_raw` | `/cold/clickhouse/store/store/5d9/5d91009d-806f-4359-acbb-1d0209fcf60c/` |
| `qmt_ingest_runs` | `/cold/clickhouse/store/store/8c4/8c4588a4-158e-4a00-8d9e-0cf446b6373b/` |
| `qmt_universe_snapshot` | `/cold/clickhouse/store/store/728/72883f86-c47d-4b5f-b238-e4287f6edf4f/` |

上述8张正式表当前引擎均为 `MergeTree`。

## 迁移前原表（已删除的历史记录）

迁移前六张原表曾交换到以下表名，UUID及物理目录保持迁移前值；它们已于2026-09-05通过受保护清理入口删除，下表仅用于审计追溯，不代表当前存在：

| 回滚保留表（库均为qmt_history_dev） | 实际数据目录 |
|---|---|
| `qmt_kline_1m_raw_unique_51e06ef0826647c1b2dbdc7d5e723e09` | `/cold/clickhouse/store/store/f4c/f4c60b74-cf36-4905-8bb9-d325a3774e7d/` |
| `qmt_kline_5m_raw_unique_51e06ef0826647c1b2dbdc7d5e723e09` | `/cold/clickhouse/store/store/090/09074072-90b3-43f7-b5b0-a3b9726d56e2/` |
| `qmt_kline_15m_raw_unique_51e06ef0826647c1b2dbdc7d5e723e09` | `/cold/clickhouse/store/store/620/620790c5-b57e-4359-b489-8104751dafd5/` |
| `qmt_kline_30m_raw_unique_51e06ef0826647c1b2dbdc7d5e723e09` | `/cold/clickhouse/store/store/526/526816e1-14d4-4468-bd09-30913fcb8443/` |
| `qmt_kline_1h_raw_unique_51e06ef0826647c1b2dbdc7d5e723e09` | `/cold/clickhouse/store/store/44f/44fa344c-86c2-477c-b81b-afe4febcb9d8/` |
| `qmt_kline_1d_raw_unique_51e06ef0826647c1b2dbdc7d5e723e09` | `/cold/clickhouse/store/store/cf6/cf6f2fd3-8332-4dae-b253-fe50edac0bb7/` |

清理状态文件记录`phase = CLEANED`和六个精确表名。删除后正式表再次通过逐表唯一性、未发布行、内容冲突及磁盘空间检查；快速表交换回滚已不可用。

## 元数据位置

系统表返回本库元数据相对路径：

`store/a6e/a6ee3c37-77ad-4ef8-82d2-6b5b20108728/`

对应宿主机目录：

`/data/containers/docker/volumes/quant-platform_clickhouse_data/_data/store/a6e/a6ee3c37-77ad-4ef8-82d2-6b5b20108728/`

各表元数据文件为该目录下的 `<表名>.sql`。

## 将来迁移前重新核对

只读核查来源：Docker `inspect quant-clickhouse` 的 `Mounts`，以及以下SQL（使用已授权认证方式，不在命令行写密码）：

```sql
SELECT name, data_path, metadata_path
FROM system.databases WHERE name = 'qmt_history_dev';
SELECT name, engine, data_paths, metadata_path
FROM system.tables WHERE database = 'qmt_history_dev' ORDER BY name;
```

- 上述UUID路径是当前快照，重建、恢复或修改存储策略后可能变化，不作为应用配置常量。
- 迁移方案需同时涵盖表数据、元数据、存储配置、权限及一致性备份，并明确停写、验证、回滚步骤；不要直接移动运行中数据库文件。
- 这些挂载属于共享ClickHouse实例，修改挂载前应盘点其他数据库，不能把整个卷视为K线独占。
- SFTP文件中转目录 `/data/projects/test_home/deliveries/historical/qmt_kline` 不是数据库物理存储。

交易记录PG位置另见：[PostgreSQL物理存储位置](../qmt_trade_records/20260904_PostgreSQL物理存储位置.md)。
