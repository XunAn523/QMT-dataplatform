# QMT 持久运行组合与 WS 拟合延时预验收

**结论：PASS（开发回放组合；不包含真实 SDK 与生产部署）**

## 已验证范围

- 内部 QMT source WebSocket 只注入路由字段和 Base64 原始 bytes，并复用 QMT callback adapter。
- 原始 frame/GAP 经四条有界 lane 和共享顺序队列进入进程内 worker。
- worker 在确认 lane head 前完成 raw WAL flush/fsync、raw 发布、L2 拟合和 checkpoint。
- feed 序号断裂产生的 GAP 严格先于后续 mutation 生效，L2 退出 `READY` 并清除旧 book。
- production 构造器要求 enabled QMT、owner guard、安全策略与持久路径，构造期间不调用 SDK。
- `QmtSdkOwner` 仅保留真实 `connect/subscribe/unsubscribe/close` 调用面，并校验 SDK release 和字段修订。
- 自动化和基准未导入、未实例化、未调用供应商 SDK；EMT 未进入 runtime 或基准。

## 验收结果

```text
targeted tests: 32 passed
realtime tests: 160 passed, 12 subtests passed
runtime isolation: PASS
benchmark samples: 200
accepted callbacks: 200
L2 snapshots: 200
sequence errors: 0
server processing P50/P95/P99/max: 2.805/3.485/4.047/5.710 ms
WS end-to-end P50/P95/P99/max: 3.552/4.306/4.727/6.606 ms
sdk_invoked: false
```

基准由开发机进程内 FastAPI TestClient 执行，包含 QMT normalizer、四 lane、raw WAL `fsync`、L2
checkpoint 和公共 WS。它不包含真实 SDK、生产网络、跨进程 transport 或生产负载，不能作为生产性能承诺。

## 未完成项

- production worker runner、systemd/supervisor 和跨进程 transport；
- WAL segment rotation、容量上限、offset/checkpoint 协调与部分派生失败后的幂等重放；
- Parquet/manifest 冷盘归档和完整恢复演练；
- 供应商 QMT binding、凭据、真实行情连接和交易时段验证；
- 正式 JWT/mTLS、持久审计、全市场容量与故障矩阵。
