# L2-01 延迟基线封存与预验收记录

- 步骤编号：L2-01
- 执行日期：2026-10-19
- 执行时区：Asia/Shanghai
- 输入代码 SHA：`153edf9b385500c617514c81431d33f5bb155c87`
- 生产操作：只读核对，无部署、重启或配置修改
- 结果：PASS

## 1. 完成内容

已封存双副本 callback→fitted、worker processing、raw queue wait、进程代际和调度参数。结构化原件为 `20261019_g00_l2_01_latency_baseline.json`，其上游正式监控最新行 SHA256 为：

```text
86e17ab3210c2b8d039d6dc9a82f254ba31d9b1782428f23ddf51d11f9d7a6bc
```

## 2. 基线结论

| 指标 | 主副本 | 副副本 | 结论 |
| --- | ---: | ---: | --- |
| 五分钟新样本 | 25,399 | 25,399 | 样本充分 |
| callback→fitted 超过 1 ms | 16,033 | 15,612 | FAIL |
| callback→fitted 超过 2 ms | 5,899 | 5,795 | FAIL 证据保留 |
| worker processing P99 | 500,000 ns | 500,000 ns | PASS |
| raw queue wait lifetime P99 上界 | >50,000,000 ns | >50,000,000 ns | 主要延迟区段 |
| timestamp missing | 0 | 0 | PASS |
| queue overflow / resync 增量 | 0 / 0 | 0 / 0 | 当前窗口 CLEAR |

两副本分别固定在 CPU 94 和 95，均使用 `SCHED_RR`、优先级 10，NRestarts 为 0。因此“未设置实时调度”已被排除，后续不得重复以增加调度优先级冒充根因修复。

## 3. 当前根因边界

现有证据确认端到端延迟主要消耗在 callback 时间戳到 L2 worker 开始解码之间，而不是 worker 内部拟合。尚不能区分以下因素的占比：

1. source 冻结和逐帧发布；
2. ZMQ 到达与进程唤醒；
3. 单 shard 串行处理市场突发。

因此本步骤只签收“基线已固定、瓶颈区段已确定”，不签收最终根因或性能修复。

## 4. 保护检查

- 未修改或重启 source、datacenter、raw writer、原始八网关及四路 WS；
- 未修改订阅、传输参数、高水位或 worker batch；
- 未读取或输出密码、token；
- 未运行生产压测或回放。

## 5. 下一步

进入 L2-02：审查 callback、source publish、worker dequeue、fit 和 publish 的时钟来源与测量边界，明确已有 `received_at_mono_ns` 是否准确表达合同起点。
