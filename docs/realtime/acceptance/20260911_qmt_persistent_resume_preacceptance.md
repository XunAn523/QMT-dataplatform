# QMT 三条公共 WS 持久 resume 预验收

**结论：PASS（热 WAL、派生 checkpoint 与有界 retention；不允许消费者冷盘扫描）**

## 已验证范围

- raw cursor 使用稳定 raw event id，进程重启后从 checksum 验证的热 WAL tail 恢复同来源 retention，
  只重放 cursor 之后且符合 symbol/feed 的事件。
- raw cursor 已淘汰、跨来源/session/generation、进入已归档回收冷区或不属于当前订阅范围时，返回
  `control.resync_required`；不会扫描 Parquet，也不会向 source owner 或 SDK 发请求。
- L2 与 bar 发布使用基于状态身份的稳定 event id，不依赖进程内自增序号。
- L2/bar 在当前进程 retention 内找到 cursor 时只重放 cursor 之后的匹配事件，不重复发送 current。
- 重启后派生历史 cursor 不在内存时，先发送 `control.resync_required`，再从 checksum checkpoint 发送
  完整当前 L2 snapshot/state 或 bar state；连接随后继续接收实时更新，不会永久停留在 resync 状态。
- 恢复到 retention 的 checkpoint 事件只用于后续 resume，不会广播给其他已连接消费者。
- 所有 cursor 查询先按 source、stream、symbol、feed/period 过滤，再检查 lineage，避免跨订阅范围定位。
- 本步骤所有输入均来自内存 fixture 或内部 WS 替代源；未导入、实例化或调用真实 SDK，EMT 保持禁用。

## 验收结果

```text
realtime tests: 192 passed, 12 subtests passed
runtime isolation: PASS
non-owner QMT imports: 0
owner guard control actions: 0
sdk_invoked: false
```

## 下一退出条件

下一步完成 QMT bar 的生产时间推进：发布受批准的完整交易日历 manifest，实现不依赖新成交到达的
watermark scheduler，并验证午休、收盘、休市、日历换版、迟到输入与进程恢复。
