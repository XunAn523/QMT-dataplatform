# QMT 冷路径 checkpoint 进程预验收

**结论：PASS（阶段五代码与开发机验收）**

本次没有导入或调用真实 QMT SDK。输入来自 WS 替代源与固定 raw 事实；公共 WS 传输延时不作为核心拟合延时结论。

L2/bar 主副本和热副本现在只以只读方式加载 checkpoint，并在构造 fitter/builder 时禁用全部 checkpoint 写操作。独立 checkpoint worker 从自己的 raw fan-out 分支使用相同版本的归一化、L2 拟合和 bar 构建逻辑重建状态，独占 L2/bar checkpoint 目录写权限。checkpoint 的 `fsync`、原子替换、失败和重启因此不会阻塞 source callback、L2 输出或 bar 输出进程。

验收结果：

- 全量 `realtime` 测试：269 passed、12 subtests passed；
- 静态进程拓扑检查：PASS；runtime SDK 隔离检查：PASS；
- 定向测试覆盖热进程禁止 save/confirm/delete、只读 store 不创建目录、独立 live checkpoint 写入和 snapshot 计数；
- 2,000 条 WS 替代源兼容回归：callback 接收 P99 0.134 ms，完整开发组合 P99 7.952 ms，无 sequence error；
- checkpoint live snapshot 提供 consumed、projected、failure、transport gap；durable IPC snapshot 提供 queue depth/capacity、failure。

边界：这是开发机代码预验收，不替代阶段七在目标 Linux 硬件上的磁盘故障注入和长期追赶证据。
