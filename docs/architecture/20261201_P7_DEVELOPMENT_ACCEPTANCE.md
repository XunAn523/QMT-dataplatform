# P7 集群基础设施开发与验收

P7 在集群接入与外部效果之间引入 Kafka、etcd、PostgreSQL、Ceph RGW 和 ClickHouse 端口。C++ L1/L2 领域引擎与单机服务沿用 P6 的入口。P8 负责把这些端口接入多节点计算与公开服务，P9 负责在独立故障域执行生产部署、恢复和容量验收。

7 组开发验收全部 **PASS**。验收包含真实 Kafka 与 etcd 多成员、PostgreSQL 同步主备、Ceph RGW/BlueStore 及 ClickHouse 双副本。生产状态为 **UNVERIFIED**。[机器可读结果](../../verification/native/reports/20261201_p7_development/P7.result.json)

## 数据链路

1. 接入端为原始回调生成稳定 `origin_id`，由来源、会话、供应商代际、交易日、lane、原序号与记录索引决定。Kafka 值还携带源任期、路由版本、逻辑序号和原样载荷。基于固定逻辑分区数按股票路由。同股票的快照、委托、成交和符号级控制进入同一分区。跨分区控制由接入方给每个目标分区写入有序记录。L1 单活动进度路径使用一个专用分区。
2. Kafka 接入使用 librdkafka 幂等生产者和 `acks=all`。读取方显式提交业务处理后的检查点，关闭消费组自动提交。处理后应保存物理下一 offset、业务前缀和 lane 位置。ACK 未知后停止提交新事实，只允许原身份与原字节重试；过期 offset、乱序、冲突或未冻结的源任期中止重放。
3. 由 etcd 条件事务颁发 **PREPARING → FENCED → ACTIVE**。可信网关和写入端读取实时授权，并与 PostgreSQL fence 使用同一行锁。进入新任期前，共享屏障等待旧效果退出。租约过期与控制多数派丢失均禁止继续发布。旧进程可以保留本机状态，外部效果需要重新取得有效资格。
4. PostgreSQL 写入在事务内核验任期，采用配置指定的同步备库策略和 `remote_apply`。L1 先记录确认的 WAL 前缀回执，随后原子预留原业务键，跨任期或重试时保留已用键。同步确认超时按未知处置。L1 接管与恢复实际 WAL 到引擎由 P8 完成。
5. 归档将连续的 L2 范围写为 P4 兼容 Parquet，使用内容寻址路径上传 RGW。带明确 `VersionId` 的 GET 验证文件大小和 SHA-256，确认后才在 PG 登记范围。ClickHouse 从 manifest 重建五表投影。达到写入 quorum 且所有配置副本逐表读回一致后，PG 才登记 queryable。读取逐个验证副本实际结果，遇不可用或内容有异可切换至完整副本。

[故障域图](diagrams/20261130/09_p7_failure_domains.mmd) · [部署及恢复](../../deploy/cluster/README.md)

## 验收矩阵

| 验收项 | 本机开发证据 |
| --- | --- |
| Wire | 原始身份稳定、二进制损坏与错分区拒绝、旧 lane 位置和业务前缀校验 |
| T12 Kafka | 三个真实 KRaft broker，测试两实例 ACK 未知的重复输入、乱序、检查点续读、日志过期和 ISR 不足 |
| T13 owner | 三个真实 etcd 成员，测试延迟的旧授权、租约过期、旧效果排空、数据库旧任期拒绝与少数派停写 |
| T16 决策与切换 | PostgreSQL 主从物理流复制，验证 WAL 前置、原决策键跨任期保留、同步备暂停、先停旧主再提升备库 |
| T16/T21 RGW | 真实 Ceph 蓝存储与 RGW，测试固定对象版本、SHA-256、冲突、未提交对象与 RGW/OSD/MON 故障 |
| T20 ClickHouse | 独立 Keeper、两个真实副本，检查合并前逻辑幂等、故障读切换、落后批次拒绝和同源重建 |
| 单机回归 | 18 项 P4 单机归档回归通过，核对 P6 基线；另 2 项已由 P6 验收的用例本轮未选中 |

## 复现

在仓库虚拟环境中安装 P7 可选依赖后，可在 Docker 主机运行独立 Compose 实验。报告保留服务版本、源文件摘要与每组验收结果。

```powershell
.\.venv\Scripts\python.exe -m pip install -e ".[realtime-cluster,test]"
docker pull apache/kafka:3.8.0
docker pull quay.io/coreos/etcd:v3.5.21
docker pull postgres:16-alpine
docker pull clickhouse/clickhouse-server:24.8
docker pull quay.io/ceph/ceph:v19.2.3
.\.venv\Scripts\python.exe verification/native/p7/accept.py --output build/p7-local-check
```

实际验收范围为一台 Docker 主机上的进程故障。机器级网络隔离、独立 Ceph 故障域与容量、三成员 Keeper 和生产 HA 仍需现场验证。保留期须覆盖实际恢复窗口，SDK 进程接入和分布式 L1/L2 逐步等价属于 P8。
