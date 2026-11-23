# QMT 项目内部 live 拟合延时预验收

**结论：PASS（核心拟合口径，不含公共 WS）**

本报告只衡量项目内部拟合链路。公共 WebSocket 序列化、网络发送、消费者调度和消费者读取均不进入
样本。输入使用批准的 WS 替代源契约构造，未导入或调用 QMT SDK。

## 延时口径与结果

| 链路 | P50 | P95 | P99 | max |
| --- | ---: | ---: | ---: | ---: |
| 纯 `L2Fitter.apply` | 10.3 us | 15.8 us | 44.3 us | 191.1 us |
| callback raw binary ZMQ → L2 worker 归一化/拟合 → L2 ZMQ 输出 | 228.8 us | 337.2 us | 386.5 us | 514.0 us |

样本为 2,000 条，另有 100 条预热；输出 2,000/2,000，sequence error 0，worker error 0。内部完整
拟合链路的本机预验收门槛为 P99 不高于 10 ms，本次为 0.387 ms。

## 本次优化

QMT source callback 不再解析 JSON 或构造 L2/trade 派生对象，只冻结并发布 raw 事实。L2/bar live
worker 在各自进程中按所需 feed 延后归一化；归一化失败生成派生 GAP，不撤回已经发布的 raw。
raw live wire 进一步改为固定二进制头和原始 payload 独立 frame，不再执行内部 JSON/Base64 往返。
live worker 继续使用 ZMQ event-driven bounded poll。磁盘 writer、审计和慢消费者仍位于独立分支，
不参与上述计时。

## 边界

本次使用开发机 in-process ZMQ socket 和真实项目 codec/normalizer/fitter 实现。它能证明算法和当前
live stage 组合的代码延时，但不能代替 Linux 独立进程、真实 IPC 调度、完整证券池、CPU 亲和性和真实
QMT SDK callback 的生产测量。第 8 步必须按相同时间点重新采集生产 P50/P95/P99/max。
