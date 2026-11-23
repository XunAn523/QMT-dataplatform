# QMT bar 输入策略与交易时段预验收

**结论：PASS（策略门禁与版本化 session 模板）**

## 已验证范围

- 控制面 bar policy 显式映射为唯一批准 input feed。
- 非批准 feed 的 trade 进入 quarantine，不改变 OHLC。
- bar 以 Asia/Shanghai 上午/下午连续竞价 session 对齐，不按自然 UTC 整点。
- 午休、周末与显式 closed date 不产生 bar。
- watermark 使用固定 lateness；每次晚到成交产生更高 revision。
- 乱序到达按 event time 决定 open/close，source sequence 防止重复累计。
- GAP 按 source/session/generation/input feed 隔离。

## 验收结果

```text
realtime tests: 147 passed, 12 subtests passed
runtime isolation: PASS
git diff --check: PASS
```

当前日历仅为版本化交易时段模板；未加载官方完整节假日、临时停市或特殊交易日。bar checkpoint、
1m 派生高周期与全市场容量测试仍未完成，步骤 F 尚未达到生产退出条件。
