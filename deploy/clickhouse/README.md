# ClickHouse 集群历史投影

实验配置用两个 `ReplicatedMergeTree` 服务和独立单成员 Keeper。生产部署三成员 Keeper，和业务 etcd 分开。为每个查询端点配置不同 `replica` 宏。在本阶段，同一逻辑 ClickHouse 分片内有两个或更多副本。L1 已有单机 ClickHouse 路径沿用 P5；这里的副本写入覆盖 P4 的五张 L2 历史表。

导入以 PostgreSQL 已提交 manifest 为授权范围，从固定 RGW 版本读取 Parquet，按既有序列投影。写入配置 quorum，随后逐表逐副本核对完整内容，最后同步提交 queryable 回执。网络错误或复制落后使受影响批次继续等待。读取只选择能证明指定批次的副本。对同一范围的异内容中止导入，保留源与失败诊断。

重建时部署另一个数据库 generation，读取权威 manifest 并重复校验至相同摘要。服务入口应在核对指定查询范围后整体切换。原 generation 保留至回滚窗口结束。生产须核验实际分页 SLA、Keeper 丢失与多副本负载；本机脚本验证的是副本丢失、查询切换与从 Parquet 重建。[ClickHouse 表复制](https://clickhouse.com/docs/engines/table-engines/mergetree-family/replication)
