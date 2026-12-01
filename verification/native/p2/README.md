# P2 复现与验收边界

在仓库根目录、Python 3.12 和 Windows x64/MSVC 环境执行：

```powershell
$env:PYTHONUTF8='1'
$env:PYTHONHASHSEED='0'
.\.venv\Scripts\python.exe verification/native/p2/accept.py --output verification/native/reports/my_p2_run
```

输出目录必须为空。先按 P0/P1 流程准备依赖和固定参考树；P2 检查器会逐文件核对参考 Git blob，拒绝用当前 Python 实现替代 oracle。`accept.py` 构建 Release 和 ASan，执行冻结 L1/L2 回归、原生手算金样与 5,501 股状态隔离、适配器和差分工具反例、13,509 个数值样本、逐事件差分及四种性能负载。ASan 是本轮必选项，不提供静默跳过选项。

只重跑差分、数值或性能时可分别使用 `check.py --output build/p2_diff --seeds 16 --steps 400`、`numeric.py --output build/p2_numeric.json`、`benchmark.py --output build/p2_perf`；这些单项结果不能代替完整阶段报告。

`case_plan.json` 在执行测试前冻结所有输入摘要、规则映射、容量和 Profile。`build_identity.json` 绑定构建身份、二进制和验证源码，结束时再次核对；P1 的证据聚合器校验每份报告和附件。`P2.result.json` 是开发范围结果；`summary.json` 将实际 SDK、全市场、目标机和生产签收状态分开保留。

每一步比较完整领域状态、public Book、异常/拒绝、admission、输出列表和诊断原因；无输出也必须一致。状态包含订单引用、全部价位、前像、原事件、序号、逻辑字节数、历史下界、应用/触发时间和公开序号底线。浮点逐位比较、整数保留类型，原因集合固定排序。实现内部的可重建索引、价格缓存、物理分配和运维计数器不作为业务状态，但语义 incident 的原因、股票和处理时间会比较。旧 incident 的完整遥测结构及网关协议在 P5 验收。

每个已声明的七种 Profile 都执行覆盖 L2-01—13 的共享边界场景；另有 16 条固定种子历史。失败输出 `.repro.json`，保留首个差异的整个因果前缀。通过场景保留可重放压缩输入与双方完整状态轨迹摘要，不只保存最终十档。

性能对照使用相同预解码事实、相同 apply＋snapshot 边界，比较完整最终状态后才报告耗时。排除双方的 JSON、进程启动、原始字段规范化和最终状态序列化，也不包含队列、SDK、归档、数据库与网络。每负载交错顺序运行三次取中位数；没有将微基准转换成全市场 SLA。5,501 股 Profile 明确为合成容量扩展，原审批加载器的 100 股限制留在 P5 集成清单。
