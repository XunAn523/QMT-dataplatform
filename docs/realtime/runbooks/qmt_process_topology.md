# QMT 实时进程部署与恢复手册

本手册适用于 QMT 隔离进程数据面。EMT 不在本次部署范围内。第 8 步之前不创建
`/etc/data-platform/realtime/qmt-production-enabled`，因而 source owner 不会启动真实 SDK。

## 安装前检查

L2/bar 热状态上限通过 `DATA_PLATFORM_REALTIME_L2_MAX_SYMBOLS`、
`DATA_PLATFORM_REALTIME_L2_MAX_GENERATIONS_PER_SYMBOL`、
`DATA_PLATFORM_REALTIME_L2_MAX_BOOK_LEVELS_PER_SIDE`、
`DATA_PLATFORM_REALTIME_BAR_MAX_ACTIVE_BARS`、`DATA_PLATFORM_REALTIME_BAR_MAX_SYMBOLS` 和
`DATA_PLATFORM_REALTIME_BAR_MAX_GENERATIONS_PER_SYMBOL` 固定。这些值必须按分片后的批准证券数和
最大 rollup/lateness 窗口预算，超限时当前 worker fail-closed，不允许运行时自动扩容。

1. 在 core venv 执行 `python scripts/verify/verify_qmt_process_topology.py`。
2. 安装 `deployment/tmpfiles.d/data-platform-realtime.conf`，运行 `systemd-tmpfiles --create`。
3. 将 `deploy/realtime/env/core.env.example` 复制为只读 `core.env`，核对日历 SHA-256。
4. core venv 不安装任何行情 SDK；QMT venv 只安装批准版本，不被下游 unit 引用。
5. 创建 `dp-realtime-checkpoint` 系统账户并确保它属于 `dp-realtime` 组；升级已有部署时把
   `/var/lib/data-platform/realtime/l2` 与 `bars` 的 owner 迁移给该账户。L2/bar 账户只有组读取权限。

## 启停顺序

target 启动 gateway、L2/bar、checkpoint、raw/archive，最后才允许 qmt-source。停机时先停 source，
待 `source-facts` 排空后依次停 raw、L2/bar/checkpoint、gateway/archive。禁止为“无缝”恢复启动第二
QMT owner；进程锁会拒绝同角色双实例。

## 故障恢复

- topic 满/数据库忙：生产者立即失败，systemd 重启；不等待 SDK callback，不删除未确认数据。
- worker 崩溃：重启后从持久 consumer offset 的下一序号恢复；幂等 key 防止 fan-out 重复。
- IPC checksum/序号损坏：禁止自动跳过，保留 sqlite/WAL 副本并进入人工恢复。
- raw WAL 失败：不向 derive/public topic 发布；修复存储后重启 raw worker。
- checkpoint 磁盘失败：只重启 checkpoint worker；source、L2/bar 和 gateway 不得被停止。恢复后
  从独立 raw/derive consumer 继续追赶。热拟合进程不得临时接管 checkpoint 写入。
- gateway 故障：public topic 持续有界留存；超出容量时只停止对应上游发布并告警，
  不向 source 建立任何反向控制边。

### checkpoint + WAL tail 恢复

L2/bar worker 启动时先用只读 checkpoint 恢复 bounded state，再读取 checkpoint worker 的
`DATA_PLATFORM_REALTIME_CHECKPOINT_OFFSET_ROOT`，校验该 journal watermark 与 WAL 证据一致，并连续回放 watermark 之后的全部 checksum 已验证 WAL 记录；完成后才发送 systemd READY。固定 `DATA_PLATFORM_REALTIME_RECOVERY_TAIL_RECORDS` 仅保留给旧 sqlite 兼容路径，不再作为 live 连续恢复边界。

live 模式下 raw-worker 只在 WAL append+fsync 成功后，通过 `DATA_PLATFORM_REALTIME_LIVE_CHECKPOINT_ENDPOINT` 非阻塞通知 checkpoint-worker。通知丢失不会丢 checkpoint：checkpoint-worker 以独立持久化 watermark 检测序号缺口并从只读 WAL 补齐，且每秒主动对账一次。L2/bar checkpoint 和 watermark 都属于冷路径，不会反向阻塞 QMT 原始 WS、拟合或消费者热路径。

### 独立 Prometheus 遥测

`data-platform-realtime-metrics-worker.service` 在 `DATA_PLATFORM_REALTIME_LIVE_METRICS_ENDPOINT` 绑定独立 SUB，其他角色每秒从专用遥测线程做一次有界、非阻塞 PUB。指标采集的 `/proc` 读取、JSON 编码和 HTTP 均不在 QMT callback、拟合或消费者分发线程中。Prometheus 抓取 `127.0.0.1:9108/metrics`，参考 `deployment/prometheus/data-platform-realtime-scrape.yml`；告警规则见 `deployment/prometheus/data-platform-realtime.rules.yml`。

必须为该 unit 创建无登录用户 `dp-realtime-metrics`，并使其加入 `dp-realtime` 组。低基数标签只允许 `role` 和 `replica`；禁止添加 symbol、账户或订阅 ID。关键指标包括每角色心跳、进程 RSS/CPU/FD/thread、输入 GAP/duplicate、输出 HWM drop、checkpoint journal watermark/失败、gateway 活跃连接/resync，以及 L2 内部 decode/normalize/fit/publish/total 的有界直方图 P99 上界。
checkpoint 或 WAL 校验失败时进程 fail-closed；禁止删除损坏文件后空状态启动。

gateway 在监听端口前恢复 L2/bar checkpoint 到有界 latest cache。恢复到 GAP/WARMING 的证券只能返回
明确状态或 resync，不能返回旧盘口冒充 READY。

## 滚动维护

1. 确认 source lease/fencing token、两个拟合副本、两个 gateway 和 checkpoint lag 均健康。
2. 逐个重启备用 L2/bar worker；等待其完成 checkpoint + WAL tail 恢复和 READY，再切换下一实例。
3. 逐个重启 gateway；用新连接验证启动 snapshot 后再从 nginx upstream 移除旧实例。
4. checkpoint 与 raw/archive 逐个维护。它们失败不得触发 source 或热 worker 重启。
5. source owner 切换必须等待旧 lease 失效/释放，由新 owner 取得不同 fencing token并分配更大的
   generation 后才允许创建 SDK session。禁止同时启动两个真实 SDK 会话进行“影子”验证。

单元间只有 `Wants=` 弱依赖；不能临时改回 `Requires=`。旧副本必须先 drain 消费者连接，再停止进程。

## 第 8 步门禁

只有在容量/故障报告、安全审计和回退单全部批准后，才可安装
`realtime.providers.qmt.*` 下的 binding，配置 `DATA_PLATFORM_QMT_BINDING_MODULE`、systemd credential
和 enable marker。正式接入仍必须单独受控发布。

生产启用时，`qmt-source` 还必须通过 systemd credential 读取 `control-plane-dsn`，并配置批准的 profile、SDK release、field revision 与 subscription manifest SHA-256。进程先取得 PostgreSQL owner lease、分配持久 generation 并启动续租，之后才导入 `DATA_PLATFORM_QMT_BINDING_MODULE`。binding factory 的固定调用合同是 `create_binding(output, activation=..., publication_gate=...)`；它必须把 gate 传给 `QmtCallbackAdapter`，并只通过 `QmtSdkOwner` 调用真实 SDK 的 connect/subscribe/unsubscribe/close。续租失败会清除 session、使 adapter 发布 fail-closed，并设置 stop event 关闭 SDK。不得提供 dry-run binding 或绕过 lease 的第二入口。
