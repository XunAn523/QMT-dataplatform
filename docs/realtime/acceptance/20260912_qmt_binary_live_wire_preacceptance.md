# QMT raw binary live wire 预验收

**结论：PASS（开发环境、SDK-free、in-process ZMQ）**

## 实现范围

- QMT raw live wire 改为四个 multipart frame：`topic | sequence | binary fact header | raw payload bytes`。
- binary fact header 使用 `RTF2` 固定版本和有界字段编码，不包含 JSON、Base64 或派生 L2/trade 对象。
- metadata 使用有界类型编码，仅允许 `null/string/int64/finite-float/bool`。
- raw payload 独立传送并以 SHA-256 校验；截断、篡改、未知 feed/type 和尾随字节 fail-closed。
- raw GAP 使用同一 binary header、空 payload frame。
- 公共 raw WebSocket 仍只在 gateway 边界生成 Base64，外部合同不变。
- L2/bar 公共 envelope 继续使用有界 JSON wire，不在本阶段改变消费者合同。

## 有界性

- publisher/subscriber 的 JSON frame、binary header 和 binary payload 都有显式字节上限；
- 默认 binary header 上限 64 KiB，binary payload 上限 1 MiB；
- 超限在发送前或接收解码前拒绝，不进入 worker 状态；
- ZMQ HWM 和一次 `DONTWAIT` 发送语义保持不变。

## 自动化结果

```text
realtime tests: 257 passed, 12 subtests passed
binary wire targeted tests: 20 passed
QMT process topology: PASS
runtime isolation: PASS
```

## 内部拟合回归

样本 2,000 条，预热 100 条：

| 链路 | P50 | P95 | P99 | max |
| --- | ---: | ---: | ---: | ---: |
| 纯 `L2Fitter.apply` | 10.3 μs | 15.8 μs | 44.3 μs | 191.1 μs |
| callback raw binary ZMQ → worker 归一化/拟合 → L2 ZMQ | 228.8 μs | 337.2 μs | 386.5 μs | 514.0 μs |

输出 2,000/2,000，sequence error 0，worker error 0，P99 低于 10 ms 门槛。

## live WS 容量与故障回归

使用 200 组 L2/trade、共 400 callback：

- raw 400/400、L2 200/200、bar 200/200；
- raw + L2 公共路径 P99 2.072 ms；
- bar 公共路径 P99 1.847 ms；
- 一个 L2 副本停止、持久化每条延迟 2 ms、慢消费者溢出隔离均通过；
- worker error 0，整体 PASS。

## 边界

本次证明项目代码已移除 live raw 总线的 JSON/Base64 往返，并保持当前开发机延时、完整性和故障隔离。
它不替代 Linux 独立进程、完整证券池、24 小时长稳、计划峰值 2 倍或真实 QMT SDK 生产测量。
