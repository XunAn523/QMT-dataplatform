# QMT 第七阶段目标服务器长稳验收手册

> 历史说明：本文件保留第七阶段 WS 替代长稳验收方法，但其中的大 QMT Windows/WSL 部署假设已经废止。当前 Ubuntu 独立 L2 接口的生产部署只执行 `linux_l2_production.md`；不得安装 WSL keeper 或 Windows source。

本手册只使用 WS 替代源，不安装、不导入、不调用真实 QMT SDK。EMT 不在范围内。

正式大 QMT 源进程的解释器基线为 CPython 3.11，与已安装 `xtquant` 的 `cp311` 扩展一致。第七阶段不导入该扩展；第八阶段也只能从 QMT 现有 `site-packages` 加载，不得复制或覆盖厂商 SDK。

## 冻结项

执行前记录服务器型号/CPU/内存、OS/kernel、Python 与依赖 lock hash、当前 commit、core.env hash、日历 hash、证券池/数据集 hash、计划峰值和 2×倍数。期间任一项变化都必须重启 24 小时计时。

## 五个交易日灰度证据

每天生成一个独立 JSON 文件放入只读证据目录，至少包含：

```json
{
  "source_id": "qmt",
  "transport": "ws-replacement",
  "sdk_invoked": false,
  "trading_date": "YYYY-MM-DD",
  "commit": "完整或至少 7 位 commit SHA",
  "evidence_sha256": "当天原始证据包的 64 位 SHA-256",
  "passed": true
}
```

`trading_date` 必须不同，且关联当天 raw/L2/bar 完整性、GAP/resync、资源、告警和故障演练原始文件。只复制模板、虚构日期或手工填入小时数不算证据。

## Linux 多进程 24 小时执行

在新的 Linux 数据面上先以 root 执行幂等安装。安装器按 commit 创建冻结 release/独立 venv，不删除已有状态、不修改无关服务、不创建生产 marker，并对被替换的同名 unit 先备份：

```text
bash deploy/realtime/linux/install_stage7.sh /path/to/data-platform /path/to/supplier-approved-python
```

先把 `deployment/systemd/data-platform-realtime-ws-test-source.service.example` 安装为去掉 `.example` 的 unit，创建 `dp-realtime-test` 无登录用户并加入 `dp-realtime` 组，写入至少 32 字符的 `ws-test-source-token` credential。确认生产 enable marker 不存在、真实 qmt-source 已停止。安装器同时安装失败关闭的常驻编排单元；验收锁保证 24 小时与交易日任务不会重叠；runner、Python 和 commit 都从冻结 release 解析，不依赖之后可能变化的工作区 HEAD。

当前生产服务器是原生 Ubuntu；Windows/WSL keeper 不属于本次拓扑，也不得作为长稳验收前置项。

启动 24 小时验收并查看状态：

```text
systemctl start data-platform-realtime-stage7-24h.service
systemctl status data-platform-realtime-stage7-24h.service
journalctl -u data-platform-realtime-stage7-24h.service -f
```

runner 通过真实本机 WS 连接驱动独立 systemd raw、双 L2、双 bar、checkpoint、双 gateway 和 metrics 进程；运行中停止 L2 主副本、停止并延迟重启 checkpoint、停止 gateway 主副本，并保持 100 个并发拟合消费者和一个慢消费者。慢消费者由仅在 replay + loopback 下生效、上限 1 秒的连接延迟钩子确定性制造；生产模式和远程客户端无法启用该钩子。首轮 400 组以不节流容量突发执行，其中仅前 256 个 callback 带 64 KiB 压力填充；之后按 `--steady-pairs-per-second` 做有限速长稳负载，避免验收程序本身无限灌盘。验收同时要求本次 raw WAL 水位增量和持久化计数均不少于已接受 callback，checkpoint 必须追平 raw WAL 绝对水位。它使用 `monotonic()` 实际计时，不接受 `observed-hours` 参数。资源每 60 秒从独立 Prometheus 指标面采样，报告与 `.sha256` sidecar 原子落盘。进程中断或 `passed=false` 必须从零重新计时。

checkpoint 的正常长运行合同是：raw worker 持久化进程在 fsync 成功后发布通知，并每秒重发最新已持久游标；checkpoint 收到连续通知时不扫盘，仅当游标跳号时打开只读 WAL 补偿。并发 append 期间只读视图可以暂时停在最大连续前缀，但 checkpoint 不得跨过缺口；下一次心跳必须重试。`reconciliation_deferred_total` 持续增长或 checkpoint lag 不收敛都是验收失败。故意慢消费者的验收客户端禁用自身 ping 超时，服务端 `control.heartbeat` 和订阅生命周期仍照常验收。

24 小时 PASS 后启用交易日 timer。它只在周一至周五上海时区 09:20 启动，并用批准日历跳过休市日；每次运行 5.75 小时，覆盖完整 09:30–15:00，自动生成不可覆盖的 runner/gray 双层 SHA-256 证据：

```text
systemctl enable --now data-platform-realtime-stage7-gray.timer
systemctl list-timers data-platform-realtime-stage7-gray.timer
```

第五个有效交易日结束后，gray launcher 自动运行老实时接口兼容性、容量、故障与延迟终检，生成 `step8_eligible=true` 的 final report 和 evidence manifest，但绝不创建生产 marker、启动 QMT source 或调用 SDK。

五个真实交易日证据齐备后，再运行最终封门校验；本次只做短加速代码回归，24 小时证据来自上一步多进程报告：

```text
python scripts/verify/benchmark_qmt_long_run.py --planned-peak-pairs 200 --capacity-multiplier 2 --latency-samples 2000 --soak-hours 0 --linux-multiprocess-evidence /var/lib/data-platform/realtime/acceptance/qmt-stage7-linux-24h.json --gray-evidence-dir /var/lib/data-platform/realtime/acceptance/gray --require-step8-ready --output /var/lib/data-platform/realtime/acceptance/qmt-stage7-final.json
```

最后生成不可静默替换的清单和 sidecar；只有此命令成功后才可以提交第八阶段受控发布审批：

```text
python scripts/verify/seal_qmt_stage7_evidence.py --linux-report /var/lib/data-platform/realtime/acceptance/qmt-stage7-linux-24h.json --final-report /var/lib/data-platform/realtime/acceptance/qmt-stage7-final.json --gray-evidence-dir /var/lib/data-platform/realtime/acceptance/gray --output /var/lib/data-platform/realtime/acceptance/qmt-stage7-evidence-manifest.json
```

最终报告还要附带 systemd restart/watchdog、RSS、FD、线程、队列、checkpoint/WAL lag、L2/bar state、event-loop lag 和磁盘水位的时序文件。所有未解释缺口、资源持续上升、P99 超过 10 ms、任一热路径被磁盘阻塞都判失败。
