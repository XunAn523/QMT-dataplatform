# WS source 替代与 L2 拟合延迟预验收报告

**结论：PASS（仅 SDK-free 开发环境预验收）**

## 1. 验收范围

- 不导入、不连接、不登录 QMT 真实 SDK；`sdk_invoked=false`。EMT 已延期，不在当前基准范围。
- 真实 SDK 的 owner 调用面仅以 `SourceSdkClient.connect/subscribe/unsubscribe/close` 协议保留。
- 测试 app 仅在 `RuntimeMode.REPLAY` 下显式注册 `/internal/test/ws-source/{source_id}`，以独立 token
  鉴权；disabled/production mode 拒绝注册，默认 app 不包含该路由。
- 测试 callback 经过 QMT `ProviderCallbackAdapter`、无损 raw 发布、现有 `L2Fitter`，并从公共
  `/ws/l2-fit` 消费全量 snapshot；没有直接调用 fitter 或绕过 raw-first 路径。
- 该内部路由不是公共数据流，禁止注册到生产 app。

## 2. 可复现命令

```powershell
.\.venv-realtime-dev\Scripts\python.exe scripts\verify\benchmark_realtime_ws_fit.py --source-id qmt --samples 200
.\.venv-realtime-dev\Scripts\python.exe -m pytest realtime -q
```

## 3. 本次开发机结果

环境为 Windows、本进程 FastAPI TestClient、Python 3.12；数值只用于验证测试链路和回归比较，
不代表 Linux、真实网络、真实 SDK、全市场负载或生产 SLA。

| source | 样本 | 完整 snapshot | sequence error | server P50/P95/P99/max | source WS→L2 WS P50/P95/P99/max |
|---|---:|---:|---:|---|---|
| qmt | 200 | 200 | 0 | 0.0313 / 0.0468 / 0.0619 / 0.0952 ms | 0.5718 / 0.7777 / 1.0280 / 1.1821 ms |

## 4. 安全与边界结论

- 默认 `create_app(service)` 不注册测试 source 路由；只有测试显式传入 `WsTestSourceRegistry` 才存在。
- source path、registry key、adapter identity、active session 和 generation 必须一致；旧 session callback 被拒绝。
- 原始 payload 使用严格 Base64 解码和固定字节上限；错误响应不回显 payload 或 token。
- 当前 benchmark 只注册 QMT adapter；传入 EMT 会在构建基准前被明确拒绝。
- 本 PASS 替代原计划中的 SDK dry-run，只证明 WS source 替代、raw/L2 契约和开发环境延迟采样；
  不证明真实 SDK 可连接，也不授权任何来源自动进入生产 `enabled`。
