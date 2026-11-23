# QMT-only 实施范围门禁预验收

**结论：PASS（仅实施范围与接口失败语义）**

## 范围

- 当前实时 owner、服务 bootstrap 和 WS 拟合基准只允许 `source_id=qmt`。
- EMT 定义可在控制面以非 `enabled` 状态保留，用于冻结身份和兼容性；不能创建 owner 或进入数据面。
- 在 source-bound retention 尚未实现前，任何携带 `resume_from` 的公共 WS 订阅均明确拒绝。
- 自动化测试不导入、不实例化、不连接真实 QMT SDK。

## 验收命令

```powershell
.\.venv-realtime-dev\Scripts\python.exe -m pytest realtime -q
.\.venv-realtime-dev\Scripts\python.exe scripts\verify\verify_runtime_isolation.py
git diff --check
```

## 通过条件

- QMT bootstrap、owner 和 WS benchmark 保持可用。
- `enabled` EMT bootstrap、EMT owner 和 EMT benchmark 均 fail-closed。
- paused EMT 可留在不可变 catalog snapshot，但不能对消费者或 owner 可用。
- `resume_from` 不再被接受后静默丢弃。

本报告不证明 QMT 原始字段 normalizer、生产 SDK binding、WAL/冷盘生产串联、持久 resume、生产认证或
全市场性能已经完成。
