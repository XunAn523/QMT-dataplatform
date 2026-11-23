# 采集时间分类与 L2 Book PARTIAL 口径及验收记录

日期：2026-11-19，Asia/Shanghai。

> 后续口径更新：同日用户明确改为只验收 Book 生成与延迟，独立市场证明不作为本轮条件。最新定义及候选实现见[《L2Book生成验收口径与当前生产生成逻辑》](20261119_L2Book生成验收口径与当前生产生成逻辑.md)。本文件以下保留26ce9725时点的原判定和证据，不覆盖历史记录。

本次完成两项工作：修复本地验收时间分类；定义并实现离线 Book 质量原因分层。原始四路、生产 L2 拟合算法、数量倍率、policy、网关消息及部署版本均保持。本次没有把证据不足的 Book 改成 COMPLETE，也没有解锁 G00/G01。

## 1 当前生产事实与结论

生产 L2 owner、26022 均为 `82ff88208e2f7b240db3ba927350101be9b833b6`。当前15只 L2 的实际 policy 摘要：

| 字段 | 实际值 | 含义 |
| --- | --- | --- |
| schema | l2-book-policy.v2 | 采用已批准的数量归一化工作合同 |
| evidence_origin | USER_APPROVED_INFERENCE | 用户批准的推断；不冒充供应商独立证据 |
| quantity_units | quote=LOT_100_SHARES；order/transaction=SHARE | 原始接口原值保持 |
| quantity_scales | quote=100；order=1；transaction=1 | 派生 Book 为 SHARE |
| normalized_units_compatible | true | 已允许上述归一化 |
| verified_price_grids | 0 | 当前没有批准并绑定证据的报价网格 |
| snapshot_verified | false | quote 包含哪些逐笔事件尚无覆盖证明 |
| snapshot_profile | event-time-quote-priority/v1 | 比较只用 L2 源时间，等时 quote 优先、不重复加减 |
| increment_symbols | 0 | 15只均未放开逐笔增量运算 |
| policy 规范化 SHA256 | 27aa2c1cf00c9ece3f03e8591691ed1ea208528697aef78c1cefb9b40dc50d35 | 当前生产绑定的工作合同 |

`SafeL2Fitter._snapshot()` 每次都会合入 policy 的未验证原因；只要原因非空，公开 `quality` 就是 PARTIAL。因此100% PARTIAL并不等于100%消息发生算法异常。

但它也不等于当前三路逐笔拟合已经正确：`can_increment(symbol)=false` 时，quote 可以校准盘口，之后 order/transaction 仍触发一次输出，但不会凭未经证实的合同对盘口数量做增减。此时 Book 状态时间保持最后实际校准的 quote 时间，不能用较新的触发事件时间冒充盘口状态时间。

## 2 时间分类修复

原代码将所有“不能证明属于今天”的业务帧统称 `historical_business`。这把 `source_time_ns=null`、错误类型和未来日期也混进了历史统计。

新的时间分类 `source-state-time.v2`：

| 分类 | 判定 | 是否计入当日有效覆盖 |
| --- | --- | --- |
| business | 时间字段是可表示的正整数纳秒，日期为验收日，且不早于本窗口起点 | 是；仅表示时间归属，数值和质量另验 |
| prior_window_business | 同日，但早于本窗口起点 | 否 |
| historical_business | 有效时间明确属于验收日之前的日期 | 否 |
| future_business | 有效时间属于验收日之后的日期 | 否 |
| time_unverified_business | 状态时间缺失或为 null | 否；保留真实业务原件 |
| invalid_time_business | 0、负数、bool、字符串、浮点或不可表示的整数时间 | 否；不归为历史 |

Book 按 `payload.source_time_ns` 分类，Bar 按 `bar_label_ns` 分类。不能用 `trigger_source_time_ns`、客户端接收时钟或服务器时钟替代缺失的状态时间。日期判断使用整数秒，避免午夜前最后1ns经浮点舍入变成次日。

实际复核 `capture-0004.jsonl.gz`：

- Book 共122,690条，其中121,413条有当日状态时间；1,277条归为 `time_unverified_business`。
- 这些1,277条不再计为历史，也不补算为当日有效状态覆盖。抽查原件在09:30:01，触发时间为09:30，但 Book 状态时间为 null，并明确携带 `BOOK_SOURCE_TIME_UNVERIFIED` 等原因。
- 该分片 Book 的真实历史分类计数为0。不能仅根据旧 `status.json` 的1,277条 historical 断言平台推送了上一日 Book。

## 3 对消费者的 PARTIAL 定义

`quality=PARTIAL` 表示：这份消息未满足完整 Book 的声明条件，存在至少一项未证实合同、初态/恢复/时间/覆盖限制，或已观测到的状态、数值、引用关系问题。

PARTIAL 可能有可用十档，也可能尚未获得首个有效 quote、只有空档位。应同时读取 `quality_reasons`、盘口数组、状态时间和真实 SDK 接收时间；不能仅凭消息到达、`book_sequence`递增或较新的触发时间认定盘口已更新。

`quality=COMPLETE` 是平台的质量声明：当前原因集合为空。它不单独证明独立市场正确性、严格每条延迟、全天覆盖或 G00/G01 已通过。这些仍是分别验收的项目。

原始 `quality`、`quality_reasons`、单位及时间字段不改名、不改值。以下细类只出现在离线验收报告，并未增加 WS 字段：

| 离线分类 | 定义 | 验收解释 |
| --- | --- | --- |
| CONTRACT_LIMITED | 仅含已知的合同/证据限制 | 不据此认定算法故障；也不能签三路增量正确性通过 |
| OBSERVED_LIMITATIONS | 含已知的观测限制，不含合同限制 | 按具体原因定位，不猜根因 |
| MIXED_LIMITATIONS | 合同限制与观测限制同时存在 | 两部分都保留，不能让常驻合同标记掩盖新问题 |
| UNCLASSIFIED_LIMITATIONS | 至少一个原因未被识别 | 明确待分类，不默认为正常 |
| DECLARED_COMPLETE | 原消息 COMPLETE 且原因列表为空 | 仅记录声明，独立市场正确性仍为 UNVERIFIED |
| INVALID_QUALITY_CONTRACT | PARTIAL 无原因、COMPLETE 带原因、字段类型/范围错误等 | 质量合同错误，不能签通过 |

分类器只解释质量原因，不承担盘口数值、源时间有效性、覆盖或延迟的全部校验。所有离线报告均保留 `market_acceptance=UNVERIFIED`、`g00_unlocked=false`。

## 4 当前 PARTIAL 的具体原因

| 原因 | 当前含义 | 下一步与消除条件 |
| --- | --- | --- |
| PRICE_GRID_UNVERIFIED | 15只尚无批准的价格网格；保留供应商价格，不猜 tick | 补齐各标的报价网格及来源证据，覆盖边界/浮点归一化 Mock 后再绑定 policy |
| UNIT_INFERENCE_NOT_INDEPENDENTLY_VERIFIED | 盘口手、逐笔股、Book 统一股已获用户批准，但属于推断 | 保留当前100/1/1倍率；有独立证据后单独更新证据来源，不因通过数值 Mock 自动提升 |
| snapshot_cut_unproven | quote 对逐笔事件的覆盖切面未证实 | 绝对源时间和等时 quote 优先规则继续执行；需要切面/覆盖证明，不能仅凭时间相同认定已包含 |
| increment_contract_unverified | 增量运算的必要合同没有全部满足 | 当前不能签“每条逐笔都正确更新 Book”通过；补齐网格、语义、单位和切面条件后分步启用 |
| snapshot_boundary_ambiguous | 实际遇到等时边界，纳入关系仍不明确 | 按 quote 优先避免重复加减；证据不足继续 PARTIAL，不改用服务器接收顺序 |
| unpriced_market_order | 状态携带“零价委托未获可执行价格语义”的观测标记 | 结合原始订单类型及可关联引用定位；不把零价当普通限价，也不直接认定为网络故障或供应商错误 |
| BOOK_SOURCE_TIME_UNVERIFIED / BOOK_RECEIPT_TIME_UNVERIFIED / book_state_time_unverified | 尚无可证明的 Book 状态时间或接收时间 | 保留 null；等待有效 quote 校准后再报告实际时间；触发时间不能代填 |

输入缺口、重连、数值下溢、数量错误、未知引用及恢复冲突等不属于“仅合同不足”。这些原因进入观测/未知类别，不能通过删除 reason 或统一改成 COMPLETE 消除。

## 5 85,754条分片的实际拆分

复核范围固定为原 `capture-0005.jsonl.gz`，接收区间09:34:31.791858–09:39:31.783363。原压缩文件 SHA256：`4e3c40f5ff11c3a60b89e306dc39a2c49632f7fa8ec45cd551eaefc054e8fd4b`。

| 项目 | 条数 | 说明 |
| --- | ---: | --- |
| Book 总消息 | 85,754 | 15只；均保持 PARTIAL |
| CONTRACT_LIMITED | 81,493 | 仅带前述4项合同常驻原因 |
| MIXED_LIMITATIONS | 4,261 | 除合同原因外，还带观测原因 |
| 携带 unpriced_market_order | 4,250 | 原因携带次数，不是独立零价事件计数 |
| 携带 snapshot_boundary_ambiguous | 11 | 原因携带次数，不是独立异常次数 |
| 未识别原因／原因计数溢出 | 0／0 | 没有静默吞掉原因 |
| 时间分类失败／帧合同解析失败 | 0／0 | 本分片 Book 都有当日状态时间 |

这4,261条在本分片中两类观测没有重叠，合计恰为4,261。一般情况下原因可同时出现，不能机械相加。状态原因还可能沿用到下一次 quote 校准，同一事件可影响多条输出；这里统计的是携带标记的消息数。

每个封口文件与每帧应用原件均核对 SHA256；按原 run/profile 绑定复核，无生产连接、回放或数据注入。初次报告为本地 `repo/artifacts/l2-quality-classification-20261119/shard-0004.review.json` 和 `shard-0005.review.json`；增加元数据类型校验后的最终复核另存为 `shard-0004.final-review.json` 和 `shard-0005.final-review.json`，旧报告保持。

## 6 实现、Mock 与逐步验收

| 步骤 | 修改 | 先失败的证据 | 最终结果 |
| --- | --- | --- | --- |
| 1 | monitor_split_trading_day.category 分离未知、无效、历史、未来及窗口外时间 | time-red.log：12 failed、3 passed，包含本次 null Book 最小复现 | time-green.log：68 passed、2 subtests passed；提交12aab91a2e15306135d65ee0e1a6c12510719e20，已push dev |
| 2 | book_reference.assess_book_quality 离线分层；不接入生产拟合/发送热路径 | quality-red.log：19 failed，缺少质量解释功能 | quality-green.log：138 passed、2 subtests passed |
| 3 | review_split_capture_shard 单封口复核器，复用新时间分类和质量解释 | Mock覆盖原件/帧hash篡改、混run/profile、未封口、压缩展开预算、输出覆盖和非对象元数据 | regression-final.log：222 passed、2 subtests passed；含数量、切面、安全拟合和零价回归 |
| 4 | 原件离线复核 | 保留旧采集版本及全部原件 | 分片4、5 hash通过；1,277条重分为时间未知；85,754条按上述口径分层 |

首次扩大回归的 `regression.log` 因一个测试文件路径不存在而未执行；该日志保留。改用仓库实际存在的相关测试后，`regression-r2.log` 220项通过；再增加2项非对象元数据拒绝用例，最终 `regression-final.log` 222项通过。没有把未执行记为通过。

复核工具只接受 manifest 已封口的一片：压缩最多64MiB、展开最多512MiB、最多200,000行、单帧最多2MiB。超限即拒绝，不改全会话预算，不扫描全日。输出须为采集原件目录之外的新文件，不覆盖原件或旧报告。

示例（在包含本次修复的干净 Git 副本运行，用操作 Python）：

```powershell
& 'D:/xuanling/总项目/data-platform/.venv-realtime-dev/Scripts/python.exe' `
  -m scripts.verify.review_split_capture_shard `
  --capture-root 'C:/Users/94915/Documents/ChatGPT/data_platform/repo/artifacts/acceptance-20261119-day-r1' `
  --profile 'C:/Users/94915/Documents/ChatGPT/data_platform/repo/artifacts/acceptance-20261119-control-r1/profile.json' `
  --shard 5 --output '<采集原件目录之外的新报告路径>'
```

## 7 正在运行的采集及发布边界

今日 r1 使用隔离副本 `verification/long-acceptance-20261116-7c21a23`，固定 collector commit 为 `efae4530ea7bd693f0ad1be059c3c37e264ba13e`，实际 PID71372。该目录名含旧日期，但实际代码基线、profile 和 run 均已在 started.json 固定为本次会话。

本次没有修改该运行副本、profile、status、manifest 或分片，也未为修正报表中断行情接收。运行中的旧 status 仍可能沿用 `historical_business` 计数；本次及后续对封口分片的解释应使用新复核器，保留旧值以便追溯。下次启动新采集会话应固定包含本次修复的 collector commit。

本次两类改动都是验收工具/离线解释能力，无需重启生产 L2、四个出口或原始八网关。生产 Book 仍按原合同保留 PARTIAL；严格延迟和三路增量数值正确性继续单独验收。
