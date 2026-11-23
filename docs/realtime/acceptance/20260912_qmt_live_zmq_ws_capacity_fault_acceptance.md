# QMT live ZMQ + WS 容量与故障预验收

**结论：PASS（开发机、SDK-free、非生产网络）**

本报告的公共 WS 延时只用于验证容量与故障隔离，不作为项目内部拟合延时指标。内部拟合性能以
`20260912_qmt_internal_live_fit_latency.md` 为准。

本次使用内部认证 WS 替代 QMT SDK callback，数据随后实际经过 ZMQ live raw fan-out、两个独立 L2
worker、独立 bar worker、带 2 ms/条人为延迟的持久化 worker、gateway 和公共 WS。未导入、连接或调用
QMT SDK；结果不能替代第 8 步真实 SDK、批准证券池、生产硬件与生产网络验收。

## 结果

| 项目 | 结果 |
| --- | ---: |
| 输入 | 200 组；400 callback |
| 完整性 | raw 400 / L2 200 / bar 200；worker error 0 |
| raw + L2 公共路径 P50/P95/P99/max | 16.595 / 31.497 / 32.267 / 32.734 ms |
| bar 公共路径 P50/P95/P99/max | 16.557 / 31.328 / 31.980 / 32.448 ms |
| 门槛 | 两条路径 P99 均不高于 100 ms |

## 故障与隔离

- 中途停止一个 L2 active replica 后，另一个副本继续完整交付，source 不重启且没有新增会话。
- 持久化分支固定增加 2 ms/条延迟；公共 raw/L2/bar 仍完整交付，证明该冷分支未反压 live fan-out。
- 不读取的独立 raw 订阅达到固定 mailbox 上限后只标记自身 resync；其他公共连接完整交付。
- live 发送使用单次 `DONTWAIT`；过载拒绝不终止 source/L2/bar worker。

机器可读结果见 `20260912_qmt_live_zmq_ws_capacity_fault_acceptance.json`。全量自动化结果为
244 passed、12 subtests passed。
