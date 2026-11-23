# QMT 恢复、高可用与滚动维护预验收

**结论：PASS（阶段六代码与开发机验收）**

本验收不导入、不连接真实 QMT SDK。租约和 generation 使用控制面合同测试；数据恢复使用 WS/raw fixture、真实 WAL/checkpoint 实现。

已验证 checkpoint + bounded WAL tail 能幂等恢复最新 L2 状态，恢复 reader 不创建或修改任何持久化文件。gateway 在对外监听前加载 checkpoint，并用有界 latest cache 为重启后的新订阅立即提供最新派生 snapshot。损坏 checkpoint/WAL 继续 fail-closed。

QMT active/standby 使用唯一 owner lease；`lease_id` 是 fencing token，session ledger 在每次合法接管时分配更大的 generation，旧租约失效后 callback publication gate 立即拒绝继续发布。部署的 realtime 单元之间没有 `Requires=` 硬依赖，因此 worker、gateway、checkpoint 或 archive 单实例退出不会把 source owner 一并停止。

结果：专项恢复/租约/进程测试 27 passed；全量回归 272 passed、12 subtests passed；拓扑与运行时 SDK 隔离均 PASS。滚动顺序和 fail-closed 恢复动作已写入运维手册。
