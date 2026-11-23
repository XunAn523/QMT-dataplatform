# QMT 可执行故障矩阵与资源平台预验收

**结论：PASS（代码与开发机加速预验收）**

## 已完成

- 第七阶段 runner 不再把单元测试名称或文字说明当作故障证据；每次运行真实执行 checkpoint I/O 失败隔离、gateway checkpoint 重建、ZMQ 序号缺口、owner lease 丢失、慢消费者、冷盘延迟、L2 副本停止与滚动存活。
- 每项故障返回 `passed`、注入方式和观测结果；任一失败会使 `code_acceptance_passed=false`。
- 资源由 before/after 改为每 60 秒连续采样当前 RSS、FD、线程、GC tracked object 与 CPU；报告最多保留 2048 点。
- plateau 至少需要 12 点和一小时墙钟，并在后半窗口分别判定 RSS、FD、线程和 GC 增长；plateau 不通过时，即使达到 24 小时与五个灰度日期也不能进入第八阶段。

## 证据边界

开发机加速运行可以证明故障代码确实执行和报告门禁有效，不能替代 Linux 独立进程故障、24 小时墙钟或五个真实交易日。SDK 未安装、未导入、未调用。
