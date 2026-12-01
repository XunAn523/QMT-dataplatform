# P5 单机应用与消费者兼容验收

日期 2026-12-01，分支 `dev`。**P5 单机开发验收 PASS，7 项必需证据齐全，零失败、零缺项。** P5 把 QMT 原始事实、C++ L2 拟合、C++ L1 分钟与聚合、ClickHouse 历史接到同一套单机入口。[P5.result.json](../../verification/native/reports/20261201_p5_accepted/P5.result.json)

## 功能与数据链路

```mermaid
flowchart LR
    Source["现有 QMT SDK owner 或固定回放"] --> Gate["校验订阅、日历、源代际"]
    Gate --> Raw["原始行情最新值"]
    Gate --> Q1["有界 L1 队列"]
    Gate --> Q2["有界 L2 队列"]
    Q1 --> L1["L1 WAL 与源时间控制"]
    L1 --> Kernel["C++ Decimal、竞价结果、分钟与聚合"]
    Kernel --> Ledger["本地发布键、Bar 发送尝试与 outbox"]
    Ledger --> CH1["ClickHouse L1 回读确认"]
    Q2 --> L2["C++ L2 拟合与原始决策"]
    L2 --> J["全部输出及无输出决策进入归档队列"]
    J --> P["Journal、Parquet 与 ClickHouse L2 历史"]
    J --> Book["公开 Book 最新值"]
    Book --> App["HTTP/WS 协议处理"]
    Raw --> App
    Ledger --> App
    CH1 --> App
    P --> App
    App --> Edge["Asio/Beast 回环网关"]
    Edge --> Client["消费者"]
```

- Asio/Beast 负责网络连接上限、固定双向缓冲和写入时限。单机应用复用原 HTTP/WS 协议处理器和鉴权。实时工作线程只向有界网关状态交付结果，网络连接不直接访问领域状态。
- Raw、Book、Bar 各保留自己的字段和发布规则。Book 先交归档队列，再做最新值合并。队列过载时保留明确的 Gap 或失败状态。Bar 保留有序发送尝试，订阅方落后于有限缓冲时收到错误并断开，可用历史接口恢复。
- L1 复用已有生产口径的原始 WAL、源时间、两分钟窗口、午休控制、一次性决策、outbox 与 ClickHouse 写入确认。C++ 计算核负责分钟、空分钟证明检查、carry-forward、竞价结果和高周期数值，保留 Decimal 表示。P5 回放发现相邻分钟队列积压时旧事实可能先被 WAL 淘汰，现先结算普通到期分钟。11:30 和 15:00 仍由原有排空控制裁定。
- L2 原生 Lane 执行源时间、接纳和 Book 规则。每步保存原事实/控制、原生输出和公开输出。在线证据的状态摘要使用 `lane_progress.v1`，包含源进度与 Book 计数。P2 离线逐事件差分继续使用完整状态。
- 双输入模式共用同一业务通道。回放校验源文件哈希并固定交易日和操作时间。owner 模式连接独立运行的 SDK 进程，通过本机二进制原始事实和控制通道核验活动身份，失去已验证源时撤下缓存并报告失败。SDK 所有权和原有来源启停仍由现有 owner 管理。

## 消费者接口

| 功能 | 可用入口及条件 |
| --- | --- |
| Raw | `/ws/quote`、`/ws/poller/l1/quote`、`/ws/poller/l2/{quote,order,transaction}` |
| Book 与 Bar | `/ws/l2-book`、`/ws/l2/book`、`/ws/bars`。支持 URL 或首次订阅握手，同连接可在固定 SDK 范围内增订和退订。 |
| L1 HTTP | 现有批量/单只行情、当前交易日 Bar 恢复与分页、订阅范围。 |
| L2 历史 | `POST /api/v1/realtime/l2/history/snapshots` 固定快照。对同路径加 `/{token}` 执行 GET 分页或 JSONL 导出，DELETE 释放租约。GET 接受 `table=book_outputs|fit_records|input_controls`、`limit`、`after` 和 `export`。 |
| 运维 | `GET /health` 提供网关就绪状态。带 Bearer 的 `GET /api/v1/realtime/status` 提供来源、队列、L1、归档与错误状态。 |
| 兼容与研究 | 挂载现有 Data、Quote、Factor、Signal、AI 和 `/lab`，保留 `/ws/dashboard`、`/ws/intraday`、`/ws/factor`。这些路由继续依赖现有数据与鉴权服务。原先独立的历史服务及离线工具仍使用原入口和部署。 |

WebSocket 订阅和 L2 历史查询使用显式配置的 Bearer。当前单机入口绑定回环地址，SDK 模式也只连接本机端口。历史读取最多两个并发任务，单页最多 500 行，响应超过 4 MiB 时要求缩小页尺寸。WebSocket 控制消息限制 8 KiB，慢读连接不会占用无限内存。

## 可复现启动

准备仓库虚拟环境、P1/P3 依赖和 Windows Release 构建。本地 ClickHouse 需要提供单机测试数据库的创建、写入和读取权限。集群组件不在单机启动依赖内。

```powershell
.\.venv\Scripts\python.exe verification/native/p5/make_demo.py --output build/p5-demo --clickhouse-port 8123
.\.venv\Scripts\python.exe -m realtime.standalone check --config build/p5-demo/standalone.json
$env:QMT_STANDALONE_CH_USER = 'your-local-user'
$env:QMT_STANDALONE_CH_PASSWORD = 'your-local-password'
$env:QMT_STANDALONE_BEARER = 'your-standalone-test-token'
.\.venv\Scripts\python.exe -m realtime.standalone serve --config build/p5-demo/standalone.json
```

启动输出包含本地地址，`port=0` 时由系统分配。回放演示目录应为空，避免重复使用同一会话和一次性决策 ledger。实际 SDK 接入时，改用 `source.kind=owner`，填写现有 owner 的 `raw`、`control`、`manifest`、`manifest_sha256`（文件摘要）、`calendar`、`calendar_sha256`（日历内部自校验摘要）和 `market_key`。配置中的每类股票范围必须与已批准清单一致。

回退时停止新进程并继续使用原服务入口。P5 使用独立的 `qmt-standalone` 根目录和 L2 历史 schema。测试回放只允许 `data_platform_realtime_it_*` 的 L1 测试库。本轮以新会话启动验证新路径，实际生产库迁移与部署切换需要另行验收。

## 验收证据

```powershell
docker pull clickhouse/clickhouse-server:24.8
.\.venv\Scripts\python.exe verification/native/p5/accept.py --output verification/native/reports/my_p5_run
```

| 检查 | 实际覆盖 |
| --- | --- |
| T06 集成 | 真实 HTTP/WS 连接与拒绝、订阅变更、重连、空数据、慢读配额；并发 L1 WAL/历史写入、L2 拟合、归档和 HTTP 查询。连续两分钟同时保留精确成交量与 Bar 顺序。 |
| SDK owner 边界 | 真实 ZeroMQ 二进制传输，已验证 manifest 与未验证输入的分流，以及 owner 断开后撤下订阅就绪状态。来源是仓库测试对端。 |
| 功能清单 | 逐条分类 P0 固定 inventory，区分单机挂载、兼容挂载、保留的独立入口和测试。独立入口的证据为工作区文件核查，运行依赖和部署由各原服务维护。 |
| 防回归 | 原有消费者合同测试、P2/P3 精确差分、P4 真服务存储测试、原生 CTest 和 AddressSanitizer 运行单机链路。 |

Windows x64 与隔离 ClickHouse 24.8.14.39 上，4 项 P5 用例、98 项消费者回归、20 项 P4 存储回归和 3 组 CTest 均通过，零跳过。P2 精确差分覆盖 209 场景、7,572 步，P3 精确差分覆盖 40 场景、3,659 步。4 项 P5 用例在 AddressSanitizer 构建上复跑通过。静态 inventory 分类覆盖 879 条记录。[验收证据目录](../../verification/native/reports/20261201_p5_accepted)

本轮签收范围是仓库单机开发环境。真实 SDK 凭据与账号、全市场实时输入、生产消费者影子部署、9995WX 容量和长稳，以及集群副本故障由后续阶段补充。开发入口的 Python 编排和有界原生进程管道仍需 P6 实测吞吐。
