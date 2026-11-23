# QMT WAL 稳定幂等重送预验收

**结论：PASS（重送幂等与派生补齐；未包含自动 WAL offset replay）**

## 已验证范围

- WAL v2 event id 与 journal sequence、本地接收时间解耦。
- 同一来源事实跨重启重送返回原 receipt，只保留一条 WAL 记录。
- 相同 source/session/generation/feed/sequence/symbol 携带不同 raw payload 时 fail-closed。
- 已持久的 raw 与 L2/bar 阶段在重送时不重复发布或重复累计。
- 第一次在 L2 后或 bar 前失败时，重启后的 WS 重送可补齐缺失派生阶段。
- 故障与重送测试均使用内部 source WS，没有导入、实例化或调用供应商 SDK。

## 验收结果

```text
idempotency targeted tests: 26 passed
realtime tests: 173 passed, 12 subtests passed
runtime isolation: PASS
benchmark samples / accepted / snapshots / sequence errors: 200 / 200 / 200 / 0
source accept P50/P95/P99/max: 0.127/0.152/0.174/0.305 ms
WS end-to-end P50/P95/P99/max: 3.793/4.822/5.828/9.573 ms
sdk_invoked: false
```

当前不主动扫描 WAL 中未完成的派生 offset；进程恢复仍要求来源重送或受控 replay 重新投递稳定事实。
WAL segment rotation、磁盘上限、跨进程索引/锁和全市场故障容量验收仍未完成。
