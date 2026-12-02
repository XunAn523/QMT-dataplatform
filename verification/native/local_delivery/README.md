# 本机 Book 交付验证

[代码方案](../../../docs/architecture/20261202_L2_BOOK_LOCAL_DELIVERY_OPTIMIZATION_PLAN.md) · [验收方案](../../../docs/architecture/20261202_L2_BOOK_LOCAL_DELIVERY_ACCEPTANCE_PLAN.md) · [阶段记录](../../../docs/architecture/20261202_LD_DEVELOPMENT_ACCEPTANCE.md)。

`contract.json` 固定二进制布局，`reference.py` 是独立 Python 编码参考。`targets.json` 采用用户修订后的百量本机 Mock 范围，原全市场与两小时长稳后置。

从仓库根目录执行，输出目录每轮新建：

```powershell
.\.venv\Scripts\python.exe verification/native/local_delivery/accept.py --stage LD0 --output build/local-delivery-ld0-RUN_ID
```

完整通过须同时满足必选例、实际执行数、输入/候选/目标身份和证据摘要；空报告和缺样本不算通过。后续实现会增加 LD1—LD5 入口，未出现于 `--help` 的选项不能当成可执行功能。
