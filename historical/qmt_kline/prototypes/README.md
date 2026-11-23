# QMT prototypes

本目录只保存仍具有复现或后续验证价值的可丢弃脚本，不放正式生产采集器。

```text
prototypes/
├── feasibility/   # DAILY/WEEKLY/MONTHLY可行性探针、validator、合同测试和证据说明
└── diagnostics/   # 已完成的QMT handle增长专项诊断及其离线测试
```

## 当前用途

- `feasibility/`中的DAILY探针用于复现已经支持`GO_DAILY=GO`的接口和证据合同；正式日增量代码位于`../collection/daily_incremental_collector.py`。
- `feasibility/`中的WEEKLY、MONTHLY探针仍是后续各自全市场可行性验证入口，不能删除或替换为DAILY结果。
- `diagnostics/`已经结束主动诊断，不应再次用于正式全市场测试；保留它们是为了追溯`process_handle_policy=OBSERVE_ONLY`的来源。

所有QMT探针仍是独立、自包含、可直接粘贴的脚本。目录调整没有引入共享运行模块，也没有改变采集参数。

运行全部离线测试：

```powershell
python -m pytest -q historical/qmt_kline/prototypes
```
