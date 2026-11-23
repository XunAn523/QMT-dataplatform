# QMT live 独立指标面预验收

**结论：PASS（代码与开发机预验收）**

## 实现结果

- 新增独立 `metrics-worker` 进程；聚合 ZMQ 遥测并只在本机 `127.0.0.1:9108` 提供 Prometheus HTTP。
- qmt-source、raw、L2、bar、checkpoint 与双 gateway 每秒由专用线程做一次非阻塞遥测；遥测不可用时数据面 fail-open，systemd/node exporter 检测进程与心跳缺失。
- 遥测线程采集当前 RSS、CPU、FD 与 thread；数据线程只维护有界整数计数和 L2 固定桶延时计数，不读磁盘、不发 HTTP、不等待消费者。
- 指标覆盖 live GAP/duplicate/HWM drop、WAL 持久量、checkpoint watermark/失败、gateway 连接/resync/retention，以及 raw decode、normalize、fit、output publish、内部拟合总延时 P99 上界。
- registry 最多保留配置数量的 `(role, replica)`，每角色最多 64 个固定名称数值，拒绝动态高基数标签。
- 新增 telemetry stale、live gap、live publish drop 与 checkpoint lag 告警规则和 Prometheus scrape 示例。

## 开发机证据

- `realtime/tests/runtime/test_live_metrics.py`：速率限制、低基数渲染、stale down、series 上限和非法名称 fail-closed。
- `realtime/tests/runtime/test_zmq_live_bus.py`：验证单个 SUB bind 接收多个连接型 publisher 的拓扑能力。
- `scripts/verify/verify_qmt_process_topology.py`：验证 metrics unit、网络权限和环境项。

## 边界

告警阈值仍需在目标 Linux 服务器 24 小时 WS 容量运行中校准；本预验收不构成阶段七墙钟通过，也没有调用真实 QMT SDK。
