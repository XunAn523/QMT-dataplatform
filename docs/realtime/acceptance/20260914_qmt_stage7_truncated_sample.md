# QMT 第七阶段截断样本验收记录

结论：**当前 WS 替代源样本按用户明确调整后的口径通过工程判断，可继续第八阶段受控生产准备；它不等于完成原 24 小时与五交易日门禁。**

正式任务以冻结提交 `8414e07a95ea84cc0b1ec22d3c8c436f08adf7d0` 从 2026-09-13 22:43:11 CST 连续运行至 2026-09-14 10:35:24 CST。用户于 2026-09-14 明确要求终止任务并以当前样本判定。任务和灰度 timer 已禁用，所有角色干净退出；真实 QMT source 从未启动，production marker 从未创建。

## 样本结果

- 连续时长 42,733 秒，即 11.8702777778 小时；
- 100 个并发消费者、5 pairs/s 稳态 WS 替代源负载；
- raw journal 从 1,670,291 推进到 2,518,283，增量 847,992；最终 checkpoint 同为 2,518,283；
- 项目内部拟合 P99 为 500,000 ns；
- 自动重启、failure、transport gap、reconciliation deferred 与热路径 would-block 均为 0；
- 唯一 resync 是预期的慢消费者隔离注入；
- 每个角色最终 `Result=success`、`ExecMainStatus=0`，单角色内存峰值不超过 502,882,304 bytes。

结构化原始判定固化在 `deploy/realtime/acceptance/qmt-stage7-truncated-sample.json`，相邻 SHA-256 sidecar 防止静默替换。执行：

```text
python scripts/verify/verify_qmt_truncated_acceptance.py
```

## 边界

本记录如实保留 `step8_eligible=false`，不声称跑满 24 小时、不声称完成五个交易日、不声称调用或验证真实 QMT SDK，也不声称已有生产流量。它只替代“是否继续工程准备”的判断，不允许后续代码把实测时长改写为 24 小时。
