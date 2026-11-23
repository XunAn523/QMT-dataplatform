# Handle diagnostics archive

这里保存两次已经完成的QMT `get_market_data_ex` handle增长诊断及其FakeContext测试：

- `PROTOTYPE_diagnose_qmt_handle_growth.py`：比较重复同一批证券与不断切换新证券；
- `PROTOTYPE_diagnose_qmt_handle_growth_routes.py`：固定证券、依次切换DAILY 18路。

这些脚本不下载历史数据、不生成正式route CSV，也不修改正式DAILY/WEEKLY/MONTHLY配置。它们目前仅用于证据追溯；除非handle行为或QMT版本发生变化，不再运行专项诊断。
