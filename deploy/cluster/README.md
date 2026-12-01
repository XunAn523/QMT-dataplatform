# P7 集群基础设施

用 `verification/native/p7/accept.py` 启动隔离实验拓扑。该入口生成独立 Compose 项目及临时凭据，把访问端口绑定到回环，并在完成后移除该项目。镜像须预先缓存。拓扑为三个 Kafka KRaft 节点、三个 etcd 成员、PostgreSQL 主库和一个同步备库、独立 Keeper 与两个 ClickHouse 副本、一个真实 Ceph MON/MGR/OSD/RGW。所有容器共享一个 Docker 主机。

| 服务 | 目标拓扑与运行合同 |
| --- | --- |
| Kafka | 3 个独立故障域，3 副本，`min.insync.replicas=2`，禁用 unclean election，delete 保留策略。禁止自动建 topic 和运行时改分区数。验证 `retention.ms`、磁盘容量及复制速率覆盖最长重放窗口。L1 一条全局有序分区，L2 固定多分区。只有接入服务 principal 有 topic 写权限，计算服务仅能读批准的 topic。运行时需要核验 topic 的分区、副本和保留参数。[librdkafka 配置](https://docs.confluent.io/platform/current/clients/librdkafka/html/md_CONFIGURATION.html) |
| etcd | 3 个独立故障域，客户端和 peer 分别启用 TLS。仅协调服务可修改 `/qmt/<deployment>/`。读服务凭据只有该前缀的读权限。将 compaction、快照和证书轮替纳入维护窗口。失多数派时停止新发布和新任期。[etcd 一致性保证](https://etcd.io/docs/v3.5/learning/api_guarantees/) |
| PostgreSQL | 决策、发布屏障和 manifest 共用一个受保护的主库端点。服务初始化显式配置 `synchronous_standby_names`，运行期 `remote_apply`。迁移角色创建 schema，运行角色具备表级 DML 和 fence 行加锁权限。worker 不持数据库写凭据。接管前物理或网络隔离旧主，验证已确认 WAL 前缀覆盖。[PostgreSQL 同步复制](https://www.postgresql.org/docs/16/warm-standby.html) |
| RGW | 独立 Ceph 存储故障域。使用 S3 TLS、存储策略绑定和开启 versioning 的专用 bucket。凭据、池与故障流程见 [Ceph RGW](../ceph/README.md)。 |
| ClickHouse | 两个以上独立查询副本，独立 Keeper 多数派。导入角色与查询角色隔离，副本身份证明必须与配置对应。故障操作见 [ClickHouse](../clickhouse/README.md)。 |

## 密钥注入与启动

生产由部署系统把 Kafka SASL、TLS 私钥、PostgreSQL DSN、etcd 客户端证书、S3 credentials 和 ClickHouse 账号注入其服务容器。使用服务器 CA 校验。不得将开发 Compose 中的明文协议、单宿主机共享卷或临时超级用户权限用于生产。Kafka 跨机使用 `SASL_SSL` 和批准的 CA，PostgreSQL 使用 `sslmode=verify-full`，etcd 由配置好的 `httpx.Client` 提供 CA 和客户端证书。S3 适配器可使用运行身份或注入的 AWS credential profile。

启动顺序是核验基础设施 → 创建固定 topic 和迁移 PG schema → 声明固定 route/Profile → 创建/验证对象 bucket 与副本 → PREPARING → 安装并验证共享 fence → ACTIVE。网关缓存、WebSocket 排队发送和写库必须经过服务端效果端口，worker 只能把效果请求交到可信服务。回调必须限时，执行并交付结束后释放行锁；只有真正送出的字节不受后续任期撤回。切换时撤销旧连接的读取资格，等待旧写入排空后激活。PG、Kafka 或 RGW 返回未知时保留原身份并停止推进相应前缀。

## 数据迁移与备份恢复

1. 暂停来源或记录可验证切点。冻结旧日志偏移、源前缀、SQLite 已用 L1 业务键、Parquet manifest 与逐条摘要。备份前先验证 ClickHouse 查询能与权威 Parquet 对账。
2. 分别备份 etcd 快照、PG base backup 和归档 WAL、RGW 对象与明确的版本/摘要清单、Kafka 保留窗口和重放断点。ClickHouse 是可重建投影，另外备份 schema、Keeper 元数据和查询配置。
3. 恢复时先隔离旧服务。恢复 PG 已确认前缀，交叉核对 etcd 当前任期与数据库 fence。etcd 快照落后时停止，运营人员先证明旧主已隔离，再将协调状态恢复到 PG 已知任期之后。禁止清空 fence 表或复用旧任期。恢复对象时核验每个固定版本或按审批流程重建等价版本目录。
4. 从冻结 offset 与同一个逻辑前缀重放，核对原始身份、已使用发布键、manifest 的行数与哈希，重建并核对两套 ClickHouse 副本。出现缺口时停止推进。现有文档提供计划和验收步骤，P8/P9 完成自动业务切点和生产级迁移演练。

生产开机前将所有实例绑定到经批准的独立故障域。三节点部署每次只演练一个故障域，记录 Kafka ISR、etcd 多数派、PG 确认 LSN、Ceph PG/池状态及 ClickHouse queryable 覆盖。目标故障注入与回退窗口需由现场运行手册指定。
