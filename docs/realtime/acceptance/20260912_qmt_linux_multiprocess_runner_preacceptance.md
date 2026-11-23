# QMT Linux 多进程 WS 替代源 runner 预验收

**结论：PASS（工程实现与静态/开发机校验；目标 Linux 24 小时仍待执行）**

## 已实现

- 独立 `ws_test_source_service` 只在 replay/验收环境接收内部 WS callback，直接发布生产相同的 binary raw ZMQ；发现任何 QMT binding 配置立即拒绝启动。
- WS test source systemd unit 与真实 qmt-source `Conflicts=`，且 production enable marker 存在时不能启动；它不属于生产 target，使用 core venv，不安装 SDK。
- Linux runner 驱动实际 systemd 多进程，覆盖四 feed、双拟合/双 bar/双 gateway、checkpoint、raw、metrics、100 个并发消费者和慢消费者隔离。
- 当次运行实际 stop L2 主副本、停止并在流量期间重启 checkpoint、停止 gateway 主副本并切到副本；结束前等待 checkpoint watermark 追平 WAL，读取内部拟合 P99、resync、连续资源与 systemd 状态。
- 24 小时报表原子写入并生成 SHA-256 sidecar。最终 Step 8 gate 校验 sidecar、Linux 平台、同一 Git commit、24 小时、资源 plateau、五个不同交易日和 `sdk_invoked=false`。

## 尚不可伪造的外部证据

当前 Windows 开发机不能执行 systemd 多进程 runner，因此没有声称 24 小时或五交易日通过。工程入口已经完成；必须按 runbook 在目标 Linux 服务器真实等待后才能把阶段七改为完成。
