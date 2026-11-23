# QMT checkpoint journal watermark 连续恢复预验收

**结论：PASS（代码与开发机预验收）**

## 已完成

- raw-worker 只在 `JsonlRawWal.append()` 完成 append、flush 与 fsync 后，向独立 checkpoint live endpoint 做一次非阻塞通知；通知失败不反压原始 WS、拟合或消费者热路径。
- checkpoint-worker 不再直接消费未经 WAL 确认的 raw source。它持久化 checksum 保护的 `journal_sequence + event_id` watermark；只有 L2 与 bar checkpoint 写入均成功后才连续推进。
- checkpoint-worker 启动时在 systemd READY 前校验 watermark 对应 WAL 证据并补齐其后的全部记录；运行中发现通知序号缺口立即补齐，并每秒主动对账，覆盖末尾通知丢失。
- live L2/bar worker 恢复不再依赖固定 4096 条 tail 覆盖假设，而是从已验证 checkpoint watermark 后连续重放全部活动 WAL。
- checkpoint offset 目录由 checkpoint 专用用户持有；热 worker 以只读方式加载，不能创建或推进 offset。

## 证据

- `realtime/tests/runtime/test_live_stages.py`：验证 WAL 成功后通知、通知丢失后的连续补齐和 watermark 推进。
- `realtime/tests/runtime/test_recovery.py`：验证恢复范围超过 WAL 内存 tail 容量仍完整重放。
- `realtime/tests/runtime/test_derived_offset.py`：验证只读 offset 不创建目录且不能推进。
- `scripts/verify/verify_qmt_process_topology.py`：验证 checkpoint endpoint、offset 路径和 systemd 写权限。
- 定向测试：28 passed。
- realtime 全量回归：276 passed，12 subtests passed。

## 边界

本预验收不替代目标 Linux 服务器上的跨进程故障、24 小时墙钟与 5 个真实交易日证据，也未调用 QMT SDK。真实 SDK 仍由第八阶段门禁禁用。
