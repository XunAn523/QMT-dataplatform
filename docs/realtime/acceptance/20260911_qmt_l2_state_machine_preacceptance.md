# QMT L2 连续性状态机预验收

**结论：PASS（内存状态机与重连当前快照）**

## 已验证范围

- book 按 source/symbol/generation 隔离，session 与字段 revision 冲突 fail-closed。
- quote/order 各自维护 feed sequence，可在同一 book 中按 source 顺序组合。
- feed 跳号或 RawGap 清空不可证明盘口并进入 GAP。
- GAP 后增量不修改 book；新完整 snapshot 才能恢复 READY。
- lineage 从最近基准 snapshot 的 source sequence 延伸到最新接受输入。
- 新 L2 订阅先得到最新 generation 的当前完整 snapshot 或明确非 READY 状态。

## 验收结果

```text
realtime tests: 139 passed, 12 subtests passed
runtime isolation: PASS
git diff --check: PASS
```

本预验收不包含持久 checkpoint、worker 重启恢复、跨进程 topic、真实 QMT 样本逐档核对或全市场压力；
步骤 E 尚未达到生产退出条件。
