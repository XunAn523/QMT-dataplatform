# 交易记录PostgreSQL物理存储位置

核对日期：2026-09-04。来源为服务器实际Docker挂载、`SHOW data_directory`、`pg_database` 与 `pg_relation_filepath` 只读查询。本文件仅记录现状，不授权迁移。

## 实例与库表

- Linux服务器：`60.190.249.91`
- Docker容器：`quant-postgres`
- 数据库：`qmt_trade_records`
- schema：`qmt_trade_records`
- 数据表：`orders`、`trades`、`import_runs`
- 当前连接账号：已切换为原有管理员 `quant`，真实预检通过。先前新建的专用登录角色已删除；此次账号调整不改变库表物理位置。

## 数据卷映射

| 项目 | 实际值 |
|---|---|
| Docker数据卷 | `quant-platform_postgres_data` |
| 容器内data_directory及挂载目标 | `/var/lib/postgresql/data` |
| 宿主机数据卷目录 | `/data/containers/docker/volumes/quant-platform_postgres_data/_data` |
| 数据库OID | `66862` |
| 容器内数据库目录 | `/var/lib/postgresql/data/base/66862/` |
| 宿主机数据库目录 | `/data/containers/docker/volumes/quant-platform_postgres_data/_data/base/66862/` |

本次是独立数据库，但没有新建PostgreSQL容器或独立Docker卷；实例数据卷与其他数据库共用。

## 表主数据文件（当前快照）

| 表 | pg_relation_filepath（相对data_directory） | 宿主机主文件 |
|---|---|---|
| `qmt_trade_records.orders` | `base/66862/66864` | `/data/containers/docker/volumes/quant-platform_postgres_data/_data/base/66862/66864` |
| `qmt_trade_records.trades` | `base/66862/66871` | `/data/containers/docker/volumes/quant-platform_postgres_data/_data/base/66862/66871` |
| `qmt_trade_records.import_runs` | `base/66862/66881` | `/data/containers/docker/volumes/quant-platform_postgres_data/_data/base/66862/66881` |

这些只是三张表的主文件路径，不是完整备份清单；索引、TOAST、附属文件、WAL与实例级元数据等还需由PostgreSQL备份/恢复流程处理。不要单独复制此数据库目录作为可恢复备份。

## 配置与中转路径（非数据库数据文件）

- Linux连接配置：`/data/projects/test_home/config/historical/qmt_trade_records/environment.env`，创建权限0600，不记录密码内容。
- SFTP接收目录：`/data/projects/test_home/deliveries/historical/qmt_trade_records`
- ACK目录：`/data/projects/test_home/acks/historical/qmt_trade_records`
- 代码目录：`/data/projects/test_home/data-platform/historical/qmt_trade_records`

## 将来迁移前重新核对

先核对Docker `inspect quant-postgres` 的 `Mounts`，连接 `qmt_trade_records` 数据库执行以下只读SQL：

```sql
SHOW data_directory;
SELECT oid, datname FROM pg_database WHERE datname = 'qmt_trade_records';
SELECT n.nspname, c.relname, pg_relation_filepath(c.oid)
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'qmt_trade_records' AND c.relkind = 'r'
ORDER BY c.relname;
```

- OID和表文件编号不是永久标识，重建、恢复及部分表重写操作后可能改变。不得硬编码成应用存储配置。
- 若仅迁移交易记录库，应制定该库的备份恢复方案；若迁移实例数据卷，影响范围包括其他数据库，需另行确认。
- 迁移前明确停写、一致性备份、权限、连接配置更新、验收与回滚；不要手动移动运行中的数据库文件。

K线ClickHouse位置另见：[ClickHouse物理存储位置](../qmt_kline/20260904_ClickHouse物理存储位置.md)。
