# L2-04 QMT source 分阶段延迟指标合同

版本：1.0

日期：2026-10-19

时区：Asia/Shanghai

## 1. 适用范围

本合同只增加 QMT source 进程内、固定基数、固定内存的累计遥测。它不向 `ProviderCallback.metadata`、RawInput、四路原始 WS、派生 WS、HTTP、Redis、Parquet 或 checkpoint 增加字段，不改变订阅、消息格式、payload、传输参数或恢复语义。

指标默认启用；构造 `XtQuantMarketDataClient` 时可以用 `stage_latency_metrics_enabled=False` 关闭。关闭时数据发布路径仍执行，所有新增累计值保持 0。

## 2. 时间点与区间

所有时间点均由同一进程的 `time.monotonic_ns()` 取得，单位为整数纳秒，不跨 UTC/单调时钟相减。

| 阶段 | 起点 | 终点 | 样本口径 |
| --- | --- | --- | --- |
| `callback_enqueue` | SDK callback 入口 | vendor record 冻结完成、即将进入有界队列 | 仅成功进入队列的 record |
| `queue_wait` | record 即将进入有界队列 | publisher 线程从队列取出 record | 仅实际出队的 record |
| `source_prepare` | publisher 线程出队 | 规范化 source payload 已生成、即将调用 adapter | 仅完成 payload 准备的 record |

原有 `callback_max_queue_delay_ns` 保留，其口径仍为 callback 入口到 publisher 出队；本次不改变旧指标语义。

worker 内已有 `raw_queue_wait`、`raw_decode`、`normalize`、`fit`、`output_publish` 和 `internal_fit_total` 指标继续使用。source 本地三个阶段和 worker 既有指标联合分析，用于定位 source 侧等待、跨进程剩余等待及 worker/publish 阶段；本合同不伪造逐事件跨进程精确拆分。

## 3. 指标集合

每个阶段固定输出以下五个字段，合计 15 个无动态标签字段：

```text
<stage>_latency_samples_total
<stage>_latency_over_500us_total
<stage>_latency_over_1ms_total
<stage>_latency_over_2ms_total
<stage>_latency_max_ns
```

阈值采用严格大于：

- `500,000 ns` 不计入 `over_500us_total`；
- `1,000,000 ns` 不计入 `over_1ms_total`；
- `2,000,000 ns` 不计入 `over_2ms_total`。

未知阶段名和负持续时间直接拒绝，不动态创建 symbol、feed、session、错误文本或其他高基数指标。

## 4. 差分和代际规则

1. `samples_total` 和各阈值计数是进程生命周期累计值；`max_ns` 是进程生命周期最大值。
2. 只允许在相同 host boot、PID、启动时间和 NRestarts 代际内做窗口差分。
3. 新样本不足、计数下降、代际变化或指标缺失均为 UNVERIFIED，不能沿用上一窗口 PASS。
4. 本指标仅用于阶段诊断；G00 callback→fitted 正式合同仍以双副本、每窗至少 100 个新样本和 `over_1ms_delta / samples_delta <= 1%` 为准。

## 5. 兼容和保护要求

- 新时间戳 `enqueued_at_mono_ns` 只存在于 source 进程内部 `_FrozenVendorEvent`，不进入 adapter metadata 或任何 wire payload。
- 禁用指标时仍发布同一业务回调，新增字段全为 0。
- 不增加线程、连接、SDK、队列或持久化文件。
- 不调整队列容量、高水位、重连、限流、调度、CPU 亲和性或消息合同。
- source、datacenter、raw/WAL writer、原始八网关和四路原始 WS 生产组件均不在本步骤部署范围内。

## 6. 本地预验收标准

| 项目 | 必需结果 |
| --- | --- |
| 精确阈值 | 999,999 / 1,000,000 / 1,000,001 ns 边界断言全部通过 |
| 固定基数 | 只允许三个固定阶段和 15 个固定字段 |
| 非法输入 | 未知阶段、负持续时间拒绝 |
| 消息兼容 | adapter metadata 不含新增诊断字段 |
| 禁用兼容 | 业务回调仍发布，新增计数全部为 0 |
| QMT 回归 | provider、模拟 SDK、完整模拟链全部通过 |
| 运行时回归 | live stages、role service 和现有延迟合同全部通过 |
| 静态检查 | `compileall` 与 `git diff --check` 通过 |

本地通过不等于生产或实盘通过。生产发布需要另行批准，且 QMT source 属于保护组件，本步骤候选默认不允许部署到该组件。
