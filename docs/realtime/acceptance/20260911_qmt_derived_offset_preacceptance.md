# QMT 持久派生 offset 预验收

**结论：PASS（连续原子 offset；完整 WAL 校验仍未分段）**

## 已验证范围

- offset 只在 raw、L2、bar 全部成功后推进。
- offset 固定 journal sequence 和 stable event id，逐条连续推进。
- checkpoint 成功而 offset 未推进时，重启通过幂等 replay 补齐后再推进。
- offset 超前、跳号、event id 不匹配、checksum 损坏、安全 marker 缺失和临时文件残留均 fail-closed。
- 恢复完成后第二次重启的 `wal_replay_fact_total` 为 0。
- 正常/故障输入继续使用内部 source WS，未导入、实例化或调用供应商 SDK。

## 验收结果

```text
offset/runtime targeted tests: 28 passed
realtime tests: 178 passed, 12 subtests passed
runtime isolation: PASS
benchmark samples / accepted / snapshots / sequence errors: 200 / 200 / 200 / 0
source accept P50/P95/P99/max: 0.140/0.190/0.221/0.261 ms
WS end-to-end P50/P95/P99/max: 5.723/6.907/7.689/10.770 ms
sdk_invoked: false
```

端到端基准包含 raw WAL、L2 checkpoint 和 derived offset 的逐条 fsync。本步骤尚未实现 WAL segment、
归档 manifest、磁盘容量上限、已冷存 segment 淘汰或跨进程锁。
