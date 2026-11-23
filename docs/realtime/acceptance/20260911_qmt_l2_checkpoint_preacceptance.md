# QMT L2 checkpoint 预验收

**结论：PASS（原子持久状态与重启恢复）**

## 已验证范围

- checkpoint 按 source/symbol/generation 隔离并包含完整 book、序号、session、revision 和质量状态。
- 同目录临时写入、flush/fsync、原子替换以及整文件 SHA-256 校验。
- 重启后 READY book 可直接作为新订阅的首个完整 snapshot。
- 重启前 GAP 只恢复明确 `l2.state`，不恢复被清除的旧盘口。
- checksum 损坏、路径/key 不一致、revision/depth 不兼容与无 marker 目录 fail-closed。

## 验收结果

```text
realtime tests: 143 passed, 12 subtests passed
runtime isolation: PASS
git diff --check: PASS
```

本预验收不包含独立 fit worker、raw WAL 自动追赶、并发 writer 锁、checkpoint 性能基准或全市场恢复
演练；步骤 E 尚未达到生产退出条件。
