# QMT 第七阶段 WS 替代源加速预验收

**结论：代码与 2×容量加速预验收 PASS；阶段七墙钟门禁 PENDING；不得进入阶段八。**

本次只使用内部 WS 替代源，没有导入或调用 QMT SDK。核心延时口径不含公共 WebSocket、消费者、磁盘和供应商网络。

## 结果

- 四类 feed：`l1_tick`、`l2_quote`、`l2_order`、`l2_transaction`；
- 2×计划峰值：400 pairs、1,600 callbacks；raw 1,600、L2 800、bar 400，worker error 0；
- snapshot/delta、原子 batch、乱序/GAP：自动化用例 PASS；
- 内部 `callback -> binary raw ZMQ -> normalize -> fit -> L2 ZMQ receive` P99：0.488 ms；
- worker 内部 total P99：0.284 ms，其中 fit P99 0.057 ms；
- 公共容量路径 P99：L2 2.868 ms，bar 2.864 ms（仅作容量完整性辅助，不是核心拟合指标）；
- 单 L2 副本退出、2 ms 冷持久化延迟、慢消费者隔离：PASS；checkpoint 写失败、gateway 重启快照、transport GAP、owner lease loss 和滚动恢复由对应自动化测试覆盖。

机器环境为 Windows 11 / CPython 3.12.8 / pyzmq 27.2.0。Windows 无 `/proc`，本报告的 RSS/FD 为 unavailable；目标 Linux 24 小时验收必须采集这些指标。

## 未完成门禁

加速报告明确记录 `step8_eligible=false`，因为 measured continuous hours=0、validated gray trading dates=0。短时倍速只能验证代码、容量和故障逻辑，不能证明内存/FD/线程/队列的 24 小时平台，也不能代替 5 个真实交易日灰度。

仓库内 `qmt-step8-entry.json` 已升级为 fail-closed 的 `long_run_pending`；`verify_qmt_step8_entry.py` 当前应拒绝通过。只有最终报告 `step8_eligible=true`、SHA-256 固化且 manifest 状态经审核改为 `stage7_wall_clock_passed` 后才会放行。

最终执行方法见 `docs/realtime/runbooks/qmt_stage7_long_run.md`。
