# QMT raw 追加 WAL 预验收

**结论：PASS（持久写入边界与重启 raw retention 恢复）**

## 已验证范围

- WAL 按 `source/session/generation/feed` 分区，只追加 JSONL 记录。
- 每条记录含原始 payload SHA-256、完整 record SHA-256、全局连续 journal sequence 和稳定 event cursor。
- append 完成 flush/fsync 后才允许 raw/L2/bar 发布。
- 注入 WAL 写失败时，公共 raw 与派生链路均无消息。
- 重启扫描验证记录并以原 cursor 恢复有界 raw retention。
- 记录损坏、序号异常或非空且无安全 marker 的目录 fail-closed，不覆盖已有文件。

## 验收结果

```text
realtime tests: 135 passed, 12 subtests passed
runtime isolation: PASS
git diff --check: PASS
```

本预验收不包含 SDK callback 线程磁盘写入（明确禁止）、四 lane 到 WAL 的生产 runner、segment rotation、
磁盘配额、跨进程锁、Parquet/manifest 冷盘归档或全市场容量测试；步骤 D 尚未整体完成。
