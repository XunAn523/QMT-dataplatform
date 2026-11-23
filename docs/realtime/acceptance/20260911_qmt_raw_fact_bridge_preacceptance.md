# QMT canonical Raw 到四 lane 原始事实桥接预验收

**结论：PASS（仅合同与内存入口桥接）**

## 已验证范围

- 公共 `RawGap` 同时携带 source session、source sequence 范围和 feed sequence 范围。
- `QmtRawFactBridge` 只接受 `source_id=qmt`，并要求 callback port 使用 preserve-input sequence 模式。
- canonical Raw payload 不重新编码；SHA-256 与既有 RawFrame.v1 BLAKE3 同时可复算。
- source、session、SDK release、字段 revision 和原接收时刻保存在旧 RawFrame 的 source metadata 中。
- adapter 生成的 feed GAP 可进入既有 GAP sink，并使四 lane 端口接受 GAP 后的下一序号。
- 一批事件在发生字段转换错误时不会发布前半批；下游抛错时 adapter 不提前推进本地 sequence。

## 验收命令

```powershell
.\.venv-realtime-dev\Scripts\python.exe -m pytest realtime -q
.\.venv-realtime-dev\Scripts\python.exe scripts\verify\verify_runtime_isolation.py
git diff --check
```

本次预验收不包含真实 QMT SDK、Rust Python binding、生产 WAL/冷盘、跨进程 worker 或持久 resume。
