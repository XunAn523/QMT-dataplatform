# QMT L2/bar 状态有界与索引预验收

**结论：PASS（开发环境、SDK-free、加速回放）**

## 热状态边界

- L2：默认最多 100,000 个 source/symbol，每 symbol 两个 generation，每侧 4,096 个价格层。
- bar：默认最多 500,000 个 active state、100,000 个 source/symbol，每 symbol 两个 generation。
- bar 超过 lateness + 最大 rollup 窗口后只保留每 source/symbol/period 一份重连快照。
- 所有容量都可通过部署环境显式调小，超限抛出合同错误，不静默增长或淘汰当前 generation。

## 索引与恢复

- L2 GAP 按 source/generation 取得影响集，指定 symbol 时直接定位单键；重连快照按 source/symbol 直接取最新 generation。
- bar source sequence 按 source/session/symbol/generation/feed 直接读取；rollup 只聚合对应高周期桶内的 minute key。
- watermark 按 source 的 deadline 最小堆只处理本次到期状态；GAP 按 source/generation/symbol 取得当前影响集。
- checkpoint 记录每个 key 的提交与确认版本。FINAL/REVISED/GAP 只在最新版本确认后从热表淘汰，历史 checkpoint 随恢复窗口删除。

## 24 交易小时加速回放

| 项目 | 结果 |
| --- | ---: |
| 交易日 | 6 |
| 1m 输入 | 1,440 |
| 请求周期 | 1m/5m/15m/30m/60m |
| 回放后 active bar | 0 |
| 回放后 rollup bucket | 0 |
| 保留最新快照 | 5 |

L2 另外注入同一 symbol 的 10 个 generation，回放后热状态 2、淘汰 8，持久 checkpoint 文件 2。bar 跨两个交易日的持久 checkpoint 收敛为每 series 1 份。

## 回归结果

```text
bounded-state/checkpoint targeted tests: 24 passed
realtime tests: 266 passed, 12 subtests passed
QMT process topology: PASS
runtime isolation: PASS
```

项目内部拟合 2,000 条（预热 100 条）的 P50/P95/P99/max 为
283.0/355.7/441.4/593.8 μs，输出 2,000/2,000、sequence error 0、worker error 0。

WS 替代源 400 callback 回归中 raw/L2/bar 为 400/200/200，raw+L2 与 bar 公共路径 P99
为 2.271/2.004 ms，一个 L2 副本中止、2 ms/条慢持久化和慢消费者隔离仍通过。

## 边界与下一步

本次 24 交易小时为加速回放，不是 Linux 服务器 24 小时墙钟长稳；没有调用真实 QMT SDK。阶段五将把 checkpoint 文档构造、key 合并和物理写入全部移到独立冷进程。
