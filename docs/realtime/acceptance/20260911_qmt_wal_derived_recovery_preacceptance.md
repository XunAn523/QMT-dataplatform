# QMT 启动时 WAL 派生恢复预验收

**结论：PASS（自动补齐派生；完整 WAL 扫描仍需限界）**

## 已验证范围

- runtime 启动时按 journal sequence 读取校验后的 WAL，不等待来源重送。
- raw frame 从原始 Base64 bytes 和来源身份重建，并重新运行同一 QMT normalizer。
- raw GAP 保留 source/session/generation/feed/symbol、双序号范围、原因和检测时间。
- WAL v2、L2 checkpoint 与 1m/high-period bar checkpoint 共同跳过已完成阶段。
- 初次 WS 注入后在 L2 前失败，重启可自动恢复 L2 snapshot。
- 初次 WS 注入后在 bar 前失败，重启可自动恢复 1m/5m bar。
- 恢复后再次精确重送不会增加 WAL 行或重复 raw/L2/bar。
- 全部故障输入由内部 source WS 注入；未导入、实例化或调用供应商 SDK。

## 验收结果

```text
recovery targeted tests: 27 passed
realtime tests: 174 passed, 12 subtests passed
runtime isolation: PASS
benchmark samples / accepted / snapshots / sequence errors: 200 / 200 / 200 / 0
source accept P50/P95/P99/max: 0.138/0.173/0.329/0.374 ms
WS end-to-end P50/P95/P99/max: 4.203/4.808/5.395/5.994 ms
sdk_invoked: false
```

当前恢复会扫描并在内存索引完整 WAL。production 前仍需 segment rotation、磁盘容量上限、持久 derived
offset、归档水位、跨进程锁以及崩溃时的原子 offset 推进测试。
