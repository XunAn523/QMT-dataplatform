# L2-02 时间戳与测量边界审查记录

- 步骤编号：L2-02
- 执行日期：2026-10-19
- 执行时区：Asia/Shanghai
- 输入代码 SHA：`8a33c96feb5f01a7c217a46d3b4586fe832dff37`
- 生产操作：只读时钟信息核对，无部署、重启或配置修改
- 结果：PASS

## 1. 时钟链路

| 阶段 | 代码位置 | 时钟或字段 | 审查结论 |
| --- | --- | --- | --- |
| SDK callback 入口 | `realtime/providers/qmt/real_binding.py` | `time.monotonic_ns()`、`time.time_ns()` | 单个 callback 入口同时取得单调时间与 UTC 时间 |
| source 内部队列 | `XtQuantMarketDataClient._callback_for_targets` | `_FrozenVendorEvent.received_at_mono_ns` | 原值随事件入有界队列，不重新计时 |
| source publish loop | `XtQuantMarketDataClient._publish_loop` | `time.monotonic_ns() - received_at_mono_ns` | 已计算 lifetime maximum，但未导出分布 |
| raw fact metadata | `ProviderCallback.metadata` | `received_at_mono_ns` | 原始整数纳秒值传入 adapter 和 raw fact |
| L2 worker 开始解码 | `L2LiveWorker.pump` | `perf_counter_ns()` | 验证 timestamp 为正整数且不晚于 worker 当前时间 |
| L2 worker 完成发布 | `L2LiveWorker.pump` | `perf_counter_ns()` | 合同值为 `publish_finished - received_at_mono_ns` |
| UTC 发布时间 | `fact.received_at_utc_ns` | wall-clock 纳秒 | 只用于事件发布时间，不参与延迟差分 |

## 2. 生产运行时时钟证据

在生产主机使用当前 core venv 只读执行 `time.get_clock_info`，结果如下：

```json
{
  "monotonic": {
    "adjustable": false,
    "implementation": "clock_gettime(CLOCK_MONOTONIC)",
    "monotonic": true,
    "resolution": 1e-09
  },
  "perf_counter": {
    "adjustable": false,
    "implementation": "clock_gettime(CLOCK_MONOTONIC)",
    "monotonic": true,
    "resolution": 1e-09
  }
}
```

生产上的 `time.monotonic_ns()` 与 `perf_counter_ns()` 均由同一个 `CLOCK_MONOTONIC` 提供，跨 source/L2 worker 进程可比较；时钟不可调整，分辨率为 1 ns。现有 callback→fitted 失败不是 UTC/本地时区或两个不同 Linux 时钟相减造成的假失败。

## 3. 单位和边界

1. 全链路单调时间字段均为 Python `int` 纳秒，不经过浮点转换。
2. `bool` 被显式排除，负值、0 和未来时间戳不会进入延迟样本。
3. 精确阈值计数使用 `value_ns > 1_000_000`，因此 1,000,000 ns 本身不算超限。
4. 缺失或非法 callback timestamp 增加 `timestamp_missing_total`，不会被记作 0 延迟通过。
5. 正式监控只比较同 host boot ID、同 PID、同启动时间、同 NRestarts 代际的计数差分。

## 4. 发现的可观测性缺口

当前 `raw_queue_wait` 实际表示从 SDK callback 入口到 L2 worker 开始解码的全部前置时间，包含：

```text
source callback 有界队列等待
  + source payload 规范化/adapter 处理
  + source ZMQ 发布
  + 传输与 L2 worker 唤醒
```

因此该名称不能单独证明 ZMQ 队列是根因。现有 source 只导出 `callback_max_queue_delay_ns`，没有每阶段分布，不能区分 source 队列、source 准备和 transport/wakeup 的占比。

## 5. 审查结论

| 项目 | 结果 |
| --- | --- |
| 单调时钟同源 | PASS |
| 纳秒单位一致 | PASS |
| UTC 未参与延迟相减 | PASS |
| 无效 timestamp fail-closed | PASS |
| 1000µs 边界语义 | PASS |
| 当前阶段可定位能力 | 不足，进入 L2-03/L2-04 补测试及分阶段指标 |

本步骤确认现有 callback→fitted 合同测量有效，不允许通过改名、改起点或放宽阈值消除失败。下一步先补失败测试，再增加下列固定低基数阶段：

- callback→source dequeue；
- source dequeue→publish start；
- publish start→L2 worker decode start；
- worker decode、normalize、fit、output publish。

新增时间戳只进入 raw fact metadata 和内部监控，不修改对外四路 WS 消息合同。

## 6. 保护检查

- 未修改或重启 source、datacenter、raw writer、原始八网关及四路 WS；
- 未输出凭据或环境文件内容；
- 未改变阈值、订阅、传输参数或进程调度；
- 未运行生产压测、回放或故障注入。
