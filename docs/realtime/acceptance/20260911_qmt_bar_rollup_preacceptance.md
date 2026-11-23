# QMT 1m 向高周期可恢复派生预验收

**结论：PASS（算法与持久恢复；不包含生产日历和跨进程 worker）**

## 已验证范围

- 每笔批准成交先更新事件时间 1m，5m/15m/30m/60m 只从匹配的 1m 状态重算。
- 高周期严格匹配 source、session、generation、input feed、calendar revision 与交易 session bucket。
- 跨分钟 OHLCVA 和 source sequence 血缘可由组成 1m 状态复算。
- 进程重建后从 1m checkpoint 继续派生，不重复累计已有分钟。
- final 后的晚到成交同时产生 1m 与受影响高周期的递增 revision。
- 仅请求高周期时仍持久化内部 1m，但不返回内部 1m update/final。
- 算法修订固定为 `session-1m-rollup-v3`；旧算法 checkpoint 不会被静默混用。

## 验收结果

```text
bar targeted tests: 22 passed
realtime tests: 163 passed, 12 subtests passed
runtime isolation: PASS
git diff --check: PASS
```

未完成项为批准的完整生产交易日历发布、watermark scheduler、独立跨进程 bar worker、容量测试与故障演练。
