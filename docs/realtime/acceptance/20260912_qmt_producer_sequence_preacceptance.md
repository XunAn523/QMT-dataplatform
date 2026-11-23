# QMT live 生产副本序列一致性预验收

**结论：PASS（开发环境、SDK-free、WS 替代源）**

## 实现范围

- live wire 升级到 `realtime_live_wire.v3`，第二个 multipart frame 使用 `RTW3` 头，封装 sequence、`producer_replica_id` 和 `producer_boot_epoch` UUID。
- QMT source、L2 shard/replica 和 bar shard/replica 都使用稳定部署身份；boot epoch 每次创建 publisher 时生成。
- subscriber 按 `(topic, replica, boot)` 保留高水位，只在同一生产者启动代际内判断重复或 GAP。
- 传输缺口携带 topic/replica/boot/sequence 证据，L2/bar 质量状态可直接定位丢失域。
- L2/bar 公共 envelope 仍按业务内容生成确定性 event id，不把传输副本身份纳入业务去重键。

## 有界性

- subscriber 生产者高水位表默认最多 4,096 项，按插入顺序淘汰。
- gateway 确定性 event id 去重结构最多 65,536 项。
- replica ID 最长 64 个 ASCII 字符，boot epoch 必须是 UUID，非法头 fail-closed。

## 自动化与故障用例

```text
producer/worker targeted tests: 18 passed
realtime tests: 260 passed, 12 subtests passed
QMT process topology: PASS
runtime isolation: PASS
```

定向用例覆盖：两个 active publisher 交错的同号 sequence、同 producer/boot 内重复、
同 replica 重启后新 boot 从 sequence 1 重新开始、生产者状态容量淘汰、跨副本的确定性
业务 event id 去重，以及 GAP 质量状态的 producer/boot/topic 定位。

## 项目内部拟合回归

2,000 条样本，另有 100 条预热：

| 链路 | P50 | P95 | P99 | max |
| --- | ---: | ---: | ---: | ---: |
| 纯 `L2Fitter.apply` | 10.3 μs | 11.9 μs | 19.6 μs | 101.1 μs |
| callback raw ZMQ → worker 归一化/拟合 → L2 ZMQ | 283.0 μs | 386.2 μs | 491.7 μs | 730.5 μs |

输出 2,000/2,000，sequence error 0，worker error 0，P99 低于 10 ms 门槛。该口径不包含公共 WS、消费者、磁盘或供应商 SDK。

## WS 替代源容量/故障回归

- 输入 200 组、400 callback，raw/L2/bar 为 400/200/200，worker error 0；
- raw+L2 公共路径 P99 2.330 ms，bar 公共路径 P99 2.059 ms；
- 一个 L2 副本中止、持久化分支每条延迟 2 ms、慢消费者隔离均通过。

## 边界与下一步

本次证明副本重启与并行发布不会因传输序列域混用而长期拒绝合法消息。它不代替 Linux 独立进程、24 小时长稳、完整证券池或真实 QMT SDK 验收。下一步进入阶段四：L2/bar 状态有界与常数时间索引。
