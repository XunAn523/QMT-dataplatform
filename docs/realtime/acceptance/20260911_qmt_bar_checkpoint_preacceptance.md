# QMT bar checkpoint 预验收

**结论：PASS（原子持久状态与 revision 恢复）**

## 已验证范围

- checkpoint 按 source/symbol/generation/period/bar_start 隔离。
- FORMING、FINAL、REVISED、GAP、OHLCVA、event-time 顺序、revision 与 lineage 完整保存。
- 同目录临时写入、flush/fsync、原子替换和整文件 SHA-256。
- 重启后新订阅直接获得当前 bar；FINAL 后晚到输入从持久 revision 继续递增。
- GAP 重启后保留原因与范围，不继续累计不可信成交。
- checksum、路径/key、calendar、algorithm、lateness 不兼容 fail-closed。

## 验收结果

```text
realtime tests: 152 passed, 12 subtests passed
runtime isolation: PASS
git diff --check: PASS
```

本预验收不包含 1m 到高周期的独立派生 worker、官方完整日历发布、跨进程 writer 锁或全市场恢复性能；
步骤 F 尚未达到生产退出条件。
