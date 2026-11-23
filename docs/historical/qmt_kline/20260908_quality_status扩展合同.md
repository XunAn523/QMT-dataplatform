# quality_status源数据差异扩展

> 2026-09-08已实机验收：17项DISCREPANCY_VERIFIED。新状态已用于这17项入库，源差异仍保留。

本补充由用户批准，限定17项已复采确认的持仓历史数据，补充20260831冻结合同中quality_status规则。数据库类型仍为LowCardinality(String)，无需DDL。

| 状态 | 规则 |
|---|---|
| valid | 默认来源suspendFlag=0；不代表已证明跨周期一致 |
| suspended | 默认来源suspendFlag非0 |
| source_cross_period_mismatch | 专用BACKFILL入口校验绑定证据后赋值；源数据跨周期成交量/成交额不一致，经批准原值入库 |

第三种状态是股票日期层面的标记，覆盖关联批次18路K线，不能解释为每根K线错误。源suspend_flag保留；本次入口遇到非0停牌标志拒绝覆盖。每日增量入口不接受第三种状态的自动推断。

证据字段：quality_status、date、symbol、manifest_sha256、original_report_sha256、repeat_report_sha256、changed_routes、admission_reason、comparisons。comparisons包含15路分钟周期相对日线的开高低收、成交量、成交额差额。manifest哈希和股票日期必须与当前交付匹配，股票日期必须在此次17项白名单内；changed_routes必须为空；价格差异须在1e-6内，且至少一路有成交量差异。

quality_status参与已有内容哈希，新状态必须在版本决策和预期签名生成前赋值并重新计算source_row_hash。现有valid/suspended的源哈希不变。不得先入库valid再脱离发布协议UPDATE标记。

批次证据写入qmt_ingest_runs.validation_details.current_state_reconciliation.source_quality_review。完整性对账仍按全部原字段执行，不以新状态豁免字段精度、键唯一、范围或落库读回检查。原始数值不修改、不舍入。
