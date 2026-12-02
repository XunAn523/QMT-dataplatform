# 本机 Book 交付验证

[代码方案](../../../docs/architecture/20261202_L2_BOOK_LOCAL_DELIVERY_OPTIMIZATION_PLAN.md) · [验收方案](../../../docs/architecture/20261202_L2_BOOK_LOCAL_DELIVERY_ACCEPTANCE_PLAN.md) · [阶段记录](../../../docs/architecture/20261202_LD_DEVELOPMENT_ACCEPTANCE.md)。

`contract.json` 固定二进制布局，`reference.py` 是独立 Python 编码参考。`targets.json` 采用用户修订后的百量本机 Mock 范围，原全市场与两小时长稳后置。

从仓库根目录执行，输出目录每轮新建：

```powershell
.\.venv\Scripts\python.exe verification/native/local_delivery/accept.py --stage LD0 --output build/local-delivery-ld0-RUN_ID
```

完整通过须同时满足必选例、实际执行数、输入/候选/目标身份和证据摘要；空报告和缺样本不算通过。入口支持 LD0—LD5，每阶段输出必须使用新目录。

LD4 使用实际原生入口，两后端、两策略、100/350 条每秒总输入、每档三轮，共 24 轮，每轮预热 3 秒并测量 30 秒。范围是 100 股票和一个业务消费者，每轮同时核对 Journal、Parquet、ClickHouse。LD5 重新验证关闭、回退、L1/L2 差分和此前证据，对最终候选另外采集四轮短样本。功能 PASS 与微秒级尾延时目标分别报告。

```powershell
.\.venv\Scripts\python.exe verification/native/local_delivery/accept.py --stage LD4 --output build/local-delivery-ld4-RUN_ID
.\.venv\Scripts\python.exe verification/native/local_delivery/accept.py --stage LD5 --output build/local-delivery-ld5-RUN_ID
```

配置、直接 C++ 读取、持久化边界和回退步骤见 [运行说明](../../../docs/architecture/20261202_L2_BOOK_LOCAL_DELIVERY_RUNBOOK.md)。真实 SDK、全市场、目标机、Linux 和长稳未由本轮百量 Mock 验收覆盖。
