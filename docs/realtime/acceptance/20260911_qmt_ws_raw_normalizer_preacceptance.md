# QMT WS 原始字段归一化预验收

**结论：历史 PASS（已由 2026-09-12 callback 原始优先实现替代）**

> 本文保留 2026-09-11 的历史证据。当前实现已把 normalizer 从
> `QmtCallbackAdapter` 移至 replay/live 派生 worker，当前指标以
> `20260912_qmt_internal_live_fit_latency.md` 为准。

## 已验证范围

- WS 测试替代源只接收冻结的 QMT 原始 payload，`l2_update`/`trade` 客户端字段被拒绝。
- QMT WS 与未来真实 SDK binding 共用 `QmtCallbackAdapter.emit_source_callback` 归一化入口。
- L1 tick、L2 quote、L2 order、L2 transaction 的已声明语义从原始 JSON bytes 产生。
- 未知字段保留在 raw；字段缺失、路由冲突、未知操作、NaN 等输入不猜测语义。
- 归一化失败先保留 raw，再产生 `callback_decode_failure` GAP，且响应不回显 payload。
- 真实 `SourceSdkClient` 调用面保留；测试未导入、实例化或调用供应商 SDK。

## 自动化结果

```text
realtime tests: 128 passed, 12 subtests passed
benchmark samples: 200
accepted callbacks: 200
L2 snapshots: 200
sequence errors: 0
server processing ns P50/P95/P99/max: 55200/70500/164200/199400
WS end-to-end ns P50/P95/P99/max: 573700/798400/969900/1144400
```

## 验收命令

```powershell
.\.venv-realtime-dev\Scripts\python.exe -m pytest realtime -q
.\.venv-realtime-dev\Scripts\python.exe scripts\verify\benchmark_realtime_ws_fit.py --source-id qmt --samples 200
.\.venv-realtime-dev\Scripts\python.exe scripts\verify\verify_runtime_isolation.py
git diff --check
```

本报告测量的是开发机 `source WS → QMT normalizer → 内存 raw/fitter → L2 WS`。它不包含真实 QMT
SDK、生产网络、WAL/冷盘、跨进程 worker 或全市场负载，不能视为 SDK 或生产延迟报告。
