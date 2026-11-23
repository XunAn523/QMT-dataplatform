# QMT 真实 binding owner lease 门禁预验收

**结论：PASS（控制面代码预验收；真实 SDK 仍未启用）**

## 实现结果

- qmt-source 通过 systemd credential 读取 PostgreSQL control-plane DSN；QMT token 与 DSN 均不进入普通环境变量。
- 先校验 binding 包路径、profile、批准 SDK release、field revision 与 subscription manifest SHA-256；再取得 source owner lease并由数据库分配单调 generation。
- 只有 lease 与 session ledger 均成功后才启动续租线程，随后才导入真实 binding 模块和调用 factory，因此 standby 不会提前创建 SDK 会话。
- factory 必须接收 `activation` 与 `publication_gate`。adapter 每批 callback 检查 session/generation 与 lease；续租失败会结束 ledger session、撤销发布许可并设置 binding stop event。
- 正常或异常退出都会停止续租、结束尚存 session 并释放 lease。systemd source unit 已加入独立 `control-plane-dsn` credential。
- 项目没有增加 SDK dry-run、模拟 SDK 或第二条 SDK 入口；真实 binding 仍只允许 `QmtSdkOwner` 的 connect/subscribe/unsubscribe/close 合同。

## 开发机证据

- lease 不可用时，测试证明 binding module loader 完全不会被调用。
- lease 成功时，测试证明数据库 generation 对应 activation 和 publication gate 被强制传给 factory。
- lease 续租失败时，测试证明 stop event 被触发。
- control-plane、callback gate 和 binding 门禁定向回归通过；`scripts/verify/verify_qmt_process_topology.py` 通过。

## 边界

这些测试是控制面门禁测试，不是 SDK dry-run。数据容量、延时与故障验收仍使用项目内 WS 替代源；在阶段七目标服务器墙钟与交易日证据通过前不创建 production enable marker，也不安装或调用真实 QMT SDK。
