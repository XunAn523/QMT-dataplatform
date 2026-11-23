# QMT 全市场可行性原型结论

## 正式状态

截至 2026-08-29，正式状态统一为：

```text
GO_DAILY       = NOT_RUN
GO_WEEKLY      = NOT_RUN
GO_MONTHLY     = NOT_RUN
OVERALL_STATUS = NOT_RUN
```

实施准入按范围独立：

```text
DAILY_IMPLEMENTATION_GATE   = GO_DAILY == GO
WEEKLY_IMPLEMENTATION_GATE  = GO_WEEKLY == GO
MONTHLY_IMPLEMENTATION_GATE = GO_MONTHLY == GO
FULL_24_ROUTE_GATE          = GO_DAILY == GO && GO_WEEKLY == GO && GO_MONTHLY == GO
```

`OVERALL_STATUS`继续表示完整24路状态。周/月`NOT_RUN`不阻塞DAILY；但DAILY先GO只能实施每日18路，不能宣称完整24路GO。

## 历史辅助性能证据

2026-08-28 的 `scale_full_20260828` 保留为历史辅助性能证据，不删除、不改写：

- 实测范围：仅 QMT“沪深A股”5216只，未包含京市339只；
- 实测路线：旧合同24路，不是当前每日18路；
- 目标交易日：2026-08-28；
- 批大小：10；
- 三基础周期下载：621.314秒；
- 24路读取：80.875秒；
- CSV写入与SHA-256合并计时：112.755秒；
- wall time：1005.917秒，约16分45.9秒；
- CSV写出字节：602,763,625；
- 物理CSV：12,528个；
- `summary.status=completed_with_anomalies`；
- `anomaly_count=168`。

这组数据说明该主机和QMT具有较强的性能可行性信号，但不能代替真实5555只每日18路测试，不能线性推断京市339只，也不能写成`GO_DAILY`。“性能证据较好”不等于任务整体GO。

该历史运行可以作为本次DAILY跳过10–1000只中间性能升载的依据，因为环境仍是同一Windows服务器、国金大QMT、网络和磁盘，新DAILY为18路，新增京市约6.5%，并固定沿用`READ_BATCH_SIZE=10`。它只改变测试路径，不改变GO证据标准。

更换服务器、QMT/券商接口行为、网络、磁盘或数据目录，显著修改批大小、读取范围、并发、序列化格式或物理封装，历史证据无法确认，或1只冒烟暴露新异常时，豁免失效并重新评估逐级测试。

## 现有全市场清单证据

`universe_only_20260828` 取得：

- 沪深A股：5216只；
- 京市A股：339只；
- 合并去重：5555只；
- SHA-256：`fe992c75110fcc17f6afdf2c8c26ce73637af4044b97692d7733378c4c98d974`。

该运行路线数为0、CSV数为0，只证明清单生成成功，不证明下载、读取、序列化性能或数据质量。

## 已知数据异常

旧全量日线及以下路线中有8只证券为空：

```text
000635.SZ
000711.SZ
002274.SZ
002586.SZ
301688.SZ
301689.SZ
301697.SZ
301699.SZ
```

仓库当前没有它们在目标日的上市、退市、停牌或数据权限证据。在逐只完成状态分类前，它们属于`UNKNOWN_EMPTY`，不得计为成功。

旧周线路线中绝大多数证券返回`19700101`且OHLC/volume全0的占位行；旧月线路线读取的是当时未结束的2026年8月，不能作为完整月实测。这些旧结果均不能产生`GO_WEEKLY`或`GO_MONTHLY`。

## 当前代码能力与证据限制

- 当前已有DAILY、WEEKLY、MONTHLY三份独立自包含探针，但尚无这些版本的QMT真实运行产物；
- 新代码具备拆分`serialize_seconds/hash_seconds`、当前/峰值工作集、句柄、磁盘及逐attempt重试证据，只有离线测试证明，不能倒填为旧产物字段；
- 现有运行没有独立`manifest.json`；`summary.json`是运行记录；
- 新验证器可以持久化`validation.json`，但现有历史运行仍没有该文件；
- `PROTOTYPE_COMPLETE`只表示探针控制流结束，不表示`VALIDATION_PASS`，也不表示GO；
- 正式生产设计中的`SUCCESS`与原型完成标志不是同一个状态。

完整差异见[基线差异清单](../../../../docs/historical/qmt_kline/20260829_QMT分频可行性基线差异清单.md)，正式判定合同见[可行性判定方案](../../../../docs/historical/qmt_kline/20260828_QMT全市场24路K线采集可行性判定方案.md)。

## 下一门禁

三份可丢弃探针、验证器和README已经具备离线执行条件。下一运行门禁是DAILY 1只QMT功能冒烟；通过后冻结5555只清单和全部`PENDING_APPROVAL_BEFORE_FULL_RUN`停止阈值，再直接执行5555只每日18路测试。完成离线验证和无数据证券证据分类前，四个正式状态保持`NOT_RUN`。

WEEKLY、MONTHLY优先级低于DAILY，它们的`NOT_RUN`不阻塞每日18路正式实施；对应数据链路可在以后使用已经结束的历史完整周/月测试，真实周五/月末自动调度另行验收。
