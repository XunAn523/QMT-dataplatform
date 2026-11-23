# QMT WS 替代源容量与故障验收

验收日期：2026-09-11  
结果：**PASS，允许进入第 8 步“QMT 一证券受控生产接入”准备**  
基线 commit：`d93bd38abd23751e71412df4b5fcf6233417b19c`  
JSON 证据 SHA-256：`a92da3004a7952a381a478fc0b3e90555740fbd5c0a080fc67b8a5e80de00e4d`

## 固定门禁

- profile：`qmt-controlled-production-entry-v1`
- 范围：QMT、1 只证券、L2 quote + transaction、raw/L2/bar 三条公共 WS
- 计划峰值：20 callback/s；要求 1.5 倍余量，即至少 30 callback/s
- raw/L2/bar 的 P99 均不高于 100 ms
- 丢失、重复、乱序与 sequence error 均必须为 0
- 全部故障场景必须 PASS，且 SDK 模块加载/调用数必须为 0

## 实测结果

400 个 callback 完整接收，生成 400 raw frame、200 L2 snapshot、200 bar update、
400 derived offset、400 条归档记录和 1 条 bar final；sequence error 为 0。吞吐为 **52.257 callback/s**。

| 链路 | P50 | P95 | P99 | max |
|---|---:|---:|---:|---:|
| source WS → raw WS | 18.512 ms | 20.163 ms | 22.100 ms | 26.779 ms |
| source WS → L2 snapshot WS | 18.910 ms | 20.738 ms | 24.651 ms | 27.118 ms |
| source WS → bar update WS | 18.773 ms | 20.141 ms | 21.602 ms | 26.067 ms |
| watermark → bar final WS | 5.683 ms | 5.683 ms | 5.683 ms | 5.683 ms |

资源证据：20 个逻辑 CPU，CPU/墙钟比 0.778，Python traced peak 6,342,646 bytes，IPC 数据库
4,746,912 bytes，归档与安全回收耗时 2.349 s。

故障矩阵全部通过：feed GAP 显式化、L2 worker 重启恢复、gateway 重启恢复、慢消费者隔离、
IPC 容量触顶 fail-closed、WAL 容量触顶 fail-closed、WAL 写失败无丢失恢复、L2/bar 双完成前
禁止回收。每项的实测耗时保存在 JSON 证据中。

## 复现

```powershell
.\.venv-realtime-dev\Scripts\python.exe scripts\verify\benchmark_qmt_ws_capacity_fault.py `
  --source-id qmt --pairs 200 `
  --output docs\realtime\acceptance\20260911_qmt_ws_capacity_fault_acceptance.json
.\.venv-realtime-dev\Scripts\python.exe scripts\verify\verify_qmt_step8_entry.py
```

本验收仅使用内部认证 source WebSocket 替代 SDK transport，没有导入、实例化或调用供应商
SDK。它是开发机上的第 8 步入口证据，不是生产网络或更大证券池的性能承诺。任何扩容都要
用对应批准证券池和新峰值重跑本门禁。
