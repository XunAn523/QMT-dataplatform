# QMT raw WS retention/resume 预验收

**结论：PASS（仅进程内有界 retention 子步骤）**

## 已验证范围

- retention 以 `(source_id, stream)` 隔离并有固定容量。
- raw `resume_from` 只接受同一来源留存区内可定位的 event id。
- 只补发游标之后、符合当前 symbol/feed 过滤条件的事件。
- 游标淘汰或未知时返回 `resume_cursor_unavailable` resync。
- session/generation 边界变化时返回 `source_boundary_changed` resync。
- 消息投递按订阅复制，不修改共享 retention envelope。

## 验收结果

```text
realtime tests: 130 passed, 12 subtests passed
runtime isolation: PASS
git diff --check: PASS
```

本预验收不包含进程重启恢复、生产 WAL、冷盘验证、L2/bar resume、消费者身份鉴权或字节速率限制；
步骤 D 仍未达到生产退出条件。
