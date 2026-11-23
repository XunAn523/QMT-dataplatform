# QMT 后台 worker 生命周期预验收

**结论：PASS（进程内后台 runner；不包含 SDK 与跨进程部署）**

## 已验证范围

- runner 等待四 lane/GAP 共享顺序入口，不在 callback 内执行 WAL 或派生 I/O。
- worker 成功完成 raw WAL、拟合/checkpoint 后才确认队首。
- WAL 失败使 runner 进入 `FAILED`，保留未确认队首并记录低基数错误类型。
- runner 正常停止可排空 SDK 停止前已接受的 callback。
- production 生命周期代码固定先 worker 后 SDK、停止时先 SDK 后 worker。
- 正常和失败自动化均由内部 source WS 替代 SDK；未导入、实例化或调用供应商 SDK。

## 验收结果

```text
runtime targeted tests: 5 passed
realtime tests: 169 passed, 12 subtests passed
runtime isolation: PASS
git diff --check: PASS
benchmark samples: 200
accepted callbacks / L2 snapshots / sequence errors: 200 / 200 / 0
source accept P50/P95/P99/max: 0.122/0.151/0.191/0.238 ms
WS end-to-end P50/P95/P99/max: 3.620/4.522/8.043/10.415 ms
sdk_invoked: false
```

source accept 仅包含 callback 冻结和有界 lane 入队；端到端包含后台 worker、QMT normalizer、raw WAL
`fsync`、L2 checkpoint 与公共 WS。本机 TestClient 数字不代表真实 SDK、生产网络或生产负载。

未完成项为跨进程 transport、systemd runner/进程 watchdog、WAL offset 与派生 checkpoint 的幂等恢复，
以及真实 QMT binding 的受控生产接入。
