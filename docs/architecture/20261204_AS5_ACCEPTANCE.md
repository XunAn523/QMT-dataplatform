# AS5 全入口迁移、生命周期与 SQLite 退出验收

日期：2026-12-04。**AS5 Windows Mock 开发范围正式验收通过，可以进入 AS6。**
基线：AS4 已推送提交 `0580611011f2ff1d4d0ba7593de123324eff925a`。
范围：当前 Windows 电脑、Mock、有界短用例，Book 并发场景为 100 只股票、一个消费者。
不包含真实 SDK、全市场、9995WX、长稳、物理断电或独立多机资格。

## 1. 交付内容

| 迁移组 | 结果与边界 |
| --- | --- |
| L1_STATE | 会话/revision、发布键、精确版本 outbox 使用 Native Journal + PG；保留原有持久屏障 |
| L1_FACTS | 事实、两分钟窗口、auction、loss 与恢复切面使用新端口；审阅清除保留 tombstone，迟到确认不复活 |
| NATIVE_L1 | 生产原生目标不链接 SQLite；集群派生回放改为由确认 WAL 重建的有界 RAM 视图 |
| L2_ARCHIVE | Native durable → PG 目录 → Parquet → CH 精确 readback；恢复原查询切面与目录身份 |
| PUBLICATION_GATE | PG 业务键唯一占位，已用键不重授；持久配额、重启及重复请求有反例 |
| AUDIT | 持久原始事件、审阅/CLEAR、交付任务/顺序、精确 ACK、日配额；专属 I/O 线程门面 |
| IPC | 通用持久 IPC 使用 Journal+PG 游标，支持容量、角色锁、精确/多消费者 ACK；即时 Book 保持既有 SPSC 通道 |
| MAINTENANCE | 新冷备/恢复/原库恢复/CH 修复/审阅入口；旧文件 reset、旧 Linux recycle 等入口明确退役 |
| BUILD_CLUSTER | 生产 wheel 排除 tests/verification/oracle，保留 schema；旧 SQLite 派生 cache 不再用于集群 L1 |

入口策略：[as5_entrypoints.json](../../verification/native/async_storage/as5_entrypoints.json)。
操作手册：[迁移、回收与恢复](20261204_AS5_STORAGE_OPERATIONS.md)。
源码可以彻底重写的授权用于存储实现与旧入口替换，L2 拟合和 L1 业务规则仍由严格差分保护。

```mermaid
flowchart LR
    K[L2 C++ 拟合] --> B[Book ready]
    B --> C[inproc / SHM 消费者]
    K --> Q[有界存储入口]
    Q --> J[C++ 异步 Journal]
    J --> P[PG receipt / manifest]
    P --> A[不可变 Parquet]
    A --> H[CH 精确 readback]
    H --> R[历史可查询]
    L[L1 单一计算 owner] --> W[持久前置条件处暂停]
    W --> J
    P --> D[业务键决策 / 精确 outbox]
    D --> S[L1 继续与发送尝试]
```

Book 可用、存储接纳、Native durable、PG 提交与历史可查询是分别确认的阶段。
不能把通用持久 IPC 的 PG ACK 当成即时 Book 延时，也不能把本机 durable 当成跨机接管证明。

## 2. 生命周期和恢复

Journal 单写者集合锁、代际轮换、封口记录数与 PG 已登记 receipt 数交叉核对。
回收检查恢复根、快照全部分片、发布键/outbox、IPC、归档接管，未知记录与外来文件保持保留。
按 PLANNED → 精确物理删除 → COLLECTED 确认；失败可重试。
GC 使用有界分页游标，受保护的早期代际不饿死后续任务。

RAM 增量视图可压缩为最多 128 MiB/256 片的快照，单片不突破原生 max_payload。
写前检查可用代际，整体摘要及每片摘要/顺序均参与恢复。Parquet 接管后的旧读者重新核对目录读取。
空流也可以封口与回收。配额耗尽明确背压，不宣称无限保留或无限连续运行。

离线工具只读旧 SQLite，归档恢复发生在私有副本。转换保留源身份、水位、revision、发布键、pending、
loss 状态、审阅版本、交付原时间、generation/publication 与原快照切面；重复执行不覆盖切换后的进度。
过期范围使用显式过期 tombstone，不伪造旧行情载荷。

冷备涵盖对应根中的 Native/Parquet 及 `qmt_storage` 表、格式与摘要。
活跃引用必须可在对应部署根核对。恢复到空库/新根，对账后才能申请解除隔离。
原库先持久委派唯一目标，防止同一备份同时激活两个目标；原库不可达或内容改变时不自动激活。
未发生委派且完整未变的原库可以显式 resume-source。CH 缺失投影可按原切面从 Parquet 修复。

## 3. 一致性与 I/O

L1 集群回放的 `store_append` 私有确认改为 `accepted_prefix`，明确它是可重建 RAM 接纳，
持久权威仍来自确认 WAL。恢复只兼容该私有字段的已知旧格式，业务结果、clock/auction/Bar 等其余字段精确比较。

SQL 租期的总时限保留。根据真实 COMMIT 开始边界区分已知回滚的 Unavailable 与必须按原身份核对的 CommitUnknown，
不把尚未 COMMIT 的行锁等待误报成已经可能提交。

AS0 的 94 个 I/O 候选逐项记录所有权/可达性；它们不是 94 个已证实的缺陷。
实际 Mock 的 L1 RUNNING 与 L2 计算 owner 记录 Python 文件审计事件及直接 CH 调用，检查无对应违规。
两处延迟导入移至启动期，诊断栈帧读取不再通过 linecache 打开源文件。
该证据不等同于完整内核 ETW，也不覆盖真实 SDK、Linux 或全部外部服务故障。

生产源码及实际 wheel 均检查 SQLite 导入；新解释器在仓库外加载实际安装目录并阻断 SQLite/verification。
原生生产目标检查实际 MSVC 链接依赖。验证 oracle 和一次性迁移工具保留在源码 verification 中，不进入生产包。
旧目录中仍有会话/manifest SQLite 文件时，开启异步开关也不能忽略旧状态启动；切换必须使用迁移后的新运行根。

## 4. 最终门禁与证据

最终候选目录：[20261204_as5_delivery](../../verification/native/reports/20261204_as5_delivery)。
正式入口：`verification/native/async_storage/as5.py`。

| 门禁 | 固定规模 |
| --- | --- |
| 原生/PG/CH、L1 合同、崩溃、生命周期、审计、IPC、迁移、备份及入口/I/O | 210 项，无跳过、缺例或失败 |
| 诊断与唤醒 | 4 项 |
| Native Storage ASAN | 7 项 |
| L1 严格规则差分 | 40 场景 / 3659 步，零差异 |
| L2 严格规则差分 | 209 场景 / 7572 步，零差异 |
| 原生 CTest | 5 项 |
| 真实生产 wheel / 原生链接 / 新解释器导入 | 必须 PASS |
| 9 组入口关闭、SQLite 导入、94 个原始 I/O 候选与新增 worker | 必须 PASS |

分别记录各门禁，不把重叠的原生用例或规则场景简单相加。
`sources.json` 冻结 818 个源码及 oracle 文件，`binaries.json` 冻结 23 个二进制；结束再次核对，变更即失败。
最终结果：[AS5.result.json](../../verification/native/reports/20261204_as5_delivery/AS5.result.json)。
完整原始 XML、轨迹、输入摘要、轮次和包内清单位于同目录，`artifacts.json` 保护字节摘要。

## 5. 历史失败保留

所有 `20261204_as5_*` 首次失败与修复复验分别保留，没有覆盖为 PASS。
主要反例包括 Windows 长路径回收、PG/宿主时钟差、多片快照整体摘要、备份列名校验、
维护行锁升级、计算线程延迟导入/linecache 文件读取、wheel 混入嵌套 tests、冻结参考脚本的模块缓存、
COMMIT 前后租期超时分类。最终只采用冻结候选的统一门禁，不把早期局部结果拼成最终通过。

## 6. 交付资格

本阶段完成条件为 Windows Mock 开发范围。迁移为合成旧库验证；真实旧生产库切换仍需独立核对。
性能及新旧成对 P99 是 AS6，Linux 后端、真实 SDK、Kafka/etcd/Ceph/PG HA 与多机故障域是 AS7。
本次不运行全市场或两小时/72 小时长稳，也不声称 9995WX、物理断电和真实 SDK 已验收。
独立测试引擎已停止，测试容器为零，专用端口已关闭；原 Docker Desktop、Ubuntu 原 Docker/socket/containerd 保持关闭，未恢复旧项目容器。
证据：[环境退出记录](../../verification/native/reports/20261204_as5_delivery_environment_exit/result.json)。
