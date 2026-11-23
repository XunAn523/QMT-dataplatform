# QMT WAL 有界分段预验收

**结论：PASS（分段与硬上限；不包含冷归档和段删除）**

## 已验证范围

- WAL 按 source/session/generation/feed 独立分区和轮转。
- 单段记录数、每分区最大段数与 WAL version 固定写入 `wal-config.json`。
- 段号必须从 1 连续；非最后段必须恰好封满。
- 配置变化、配置缺失、段号缺口、未封口中间段和错误分区 fail-closed。
- 触达最大段数后拒绝新 append，已有记录、segment 和 derived offset 均不被覆盖或删除。
- production/replay runtime 都可在构造时固定相同分段参数。
- 本步骤未导入、实例化或调用供应商 SDK。

## 验收结果

```text
WAL/offset/runtime targeted tests: 21 passed
realtime tests: 180 passed, 12 subtests passed
runtime isolation: PASS
benchmark samples / accepted / snapshots / sequence errors: 200 / 200 / 200 / 0
source accept P50/P95/P99/max: 0.130/0.179/0.226/0.394 ms
WS end-to-end P50/P95/P99/max: 6.175/7.486/8.289/8.463 ms
sdk_invoked: false
```

本步骤不执行 WAL 删除。production 前仍需 Parquet/manifest 冷归档、归档水位、冷盘校验、磁盘余量告警，
以及只有在 offset 与归档水位均覆盖整段后才能执行的安全回收。
