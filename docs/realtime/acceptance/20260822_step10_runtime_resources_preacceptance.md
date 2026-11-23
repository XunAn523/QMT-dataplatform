# Step 10 运行时健康、资源与 systemd 模板预验收报告

**结论：PASS（仅 Step 10 离线预验收）**

| 项目 | 记录 |
|---|---|
| 实现提交 | `68a56af89041dbf4fee143040c85cd5820448d4b`（健康、资源、模板与 runbook）；`2931826e809752209918afbc28998372d392748b`（纯告警评估） |
| 执行人 | Codex |
| 验收起止 | 2026-08-22 13:33:17 至 13:33:23（Asia/Shanghai，UTC+08:00） |
| 模式 | `disabled` / `replay` 离线验证；未安装、reload、enable、start、stop 或 restart 任一 systemd unit |
| 显式输入 | Step 5–9 的 owner/registry/raw-cold 不可变 snapshot、受控资源环境样例与五个 systemd 模板；无 QMT、生产 unit 或生产状态输入 |
| 运行时环境 hash | `realtime-runtime.env.example` SHA-256：`BD6ACF344B88235A23340DA3EB55552467D53B82AA69CB8FF0745745FD023AC3` |
| 核心源 hash | health：`B750DDBC6237F224085E54BB4E428EBB2C3034A12A3F44B68FF514F3D8DE378A`；budget：`AE19B3489938805A983C3F8FC5A2658AC43D3BFA353C4E1AE0ECBBC225453FF7`；alerts：`06F32F1391A64FCC3F190361DEC5298D00B88F3D51A388E41DB9421561DBB028`；status：`8CD1B6B5856661995261EB45CF1BD03D39C16284E8D94948A9573CACA02077E8` |
| 测试 / 静态扫描 hash | health test：`906194CABF5867B3099DA6E1D501BF9F407EC30538E6B0229A1888B8568836DA`；Step 10 verifier：`D92CD3C9FF5712C7FC6D3FAAAC33CC6123B95E7D1CD5E92A37066269D899C2E2` |
| QMT / 网络 / 生产服务 | 未加载、未连接、未探测；无 listener、无生产目录访问、无 systemd 管理调用 |
| 批准人 | 待用户批准 |

## 本步交付

- `RuntimeBudget` 仅解析显式的启动期硬限制：Poller / 辅助服务的 CPU、内存、Tasks、FD、I/O 预算，以及诊断 session、outbound 与 status metric sample 上限；缺失、非整数、越界或自动扩张输入均立即拒绝。
- `collect_realtime_health` 只消费 owner、registry、raw-cold 和 durable-cold 的不可变 snapshot，输出 owner/registry/cold 就绪状态、四 lane freshness、低基数指标和独立的 `raw_cold_ready`。它不持有任何 SDK、fd、任务、payload 或控制句柄。
- `MetricSample` 限定指标标签为 `lane`、`generation`、`service`、`state`；拒绝 symbol、用户、payload、路径、错误全文等高基数或敏感标签。
- `RuntimeAlertPolicy` / `evaluate_runtime_alerts` 只根据健康快照产生 `warning` / `critical` 报告，涵盖 Poller 未就绪、raw-realtime 未就绪、诊断服务不可用、raw-cold 未就绪、lane stale 与 raw-cold 未解释 GAP；无自动恢复、重启或控制操作。
- `status.py` 是确定性的只读状态渲染边界，只输出 PID、有限状态、generation、ready、四 lane freshness 和 Prometheus 形式指标；不输出原始 payload、凭证、symbol、用户或冷盘绝对路径。
- 提供 Poller、registry、raw-cold、target 与 slice 五个未安装的 systemd 模板，以及运行手册。各服务均有 CPU / memory / task / FD / I/O 与 sandbox 指令；target 只使用单向 `Wants`。
- `verify_step10_runtime_resources.py` 审计五个模板、14 个环境值和五个 Python 源；拒绝 `Requires`、`Requisite`、`BindsTo`、`PartOf`、`OnFailure`、stop 指令、QMT/network/thread/process import 与 owner/process 控制 token。

## 故障注入与结果

| 情形 | 结果 |
|---|---|
| 停止诊断 worker（内存模型） | 健康状态仅将 `diagnostic_service_available=false`；owner PID、状态、generation 与订阅账本完全不变 |
| raw-cold writer 失败（内存模型） | 仅 `raw_cold_ready=false` 并产生 `raw_cold_unready` alert；owner 仍为 `STREAMING`，没有控制调用 |
| status metric 上限设为 513 | 启动期资源解析拒绝，禁止无界状态输出 |
| metric 使用 `symbol` 标签或超长 label value | `MetricValidationError` 拒绝；不产生高基数指标 |
| 模板依赖图 | 五个模板静态检查通过，未出现 `Requires/Requisite/BindsTo/PartOf/OnFailure/ExecStop`；auxiliary service 不具备反向停止 Poller 的边 |
| 健康正常 / auxiliary 故障 | 正常快照无 alert；诊断与 cold 故障只出现对应的两条告警，未触发 Poller 告警或状态变化 |

## 环境、资源边界与关键指标

- 环境：Windows 11 Pro 64-bit（10.0.26200），Intel Core Ultra 7 265K（20 cores / 20 logical processors），可见内存 32,874,116 KiB；Python 3.11.0，PyArrow 19.0.1，Cargo 1.97.1，Git 2.53.0.windows.2。
- 模板预算：Poller 为 CPU 200%、MemoryMax 2G、TasksMax 256、LimitNOFILE 4096、IOWeight 200；registry/raw-cold 各为 CPU 50%、MemoryMax 1G、TasksMax 128、LimitNOFILE 1024、IOWeight 50；共同 slice 为 CPU 300%、MemoryMax 3G、TasksMax 384、IOWeight 100。模板仅供后续受控部署审查，不代表已应用主机限制。
- 关键指标：`poller_owner_ready`、`poller_state`、`poller_mainpid`、`poller_unexpected_restart_total`、`qmt_session_generation`、`raw_realtime_ready`、`raw_lane_freshness_seconds{lane}`、`raw_callback_total`、`raw_frame_total`、`raw_gap_total{service}`、`raw_cold_ready`、`raw_cold_handoff_depth{lane}`、`raw_cold_wal_lag_seconds`、`raw_cold_unexplained_gap_total`、`raw_cold_verified_file_total`。
- 所有 callback / cold / registry 的既有容量事件仍走各自的精确 GAP、受控拒绝或 readiness 降级路径；Step 10 只观察和报告，绝不通过提高限额、重启服务或修改 owner 来掩盖资源事件。

## 验收命令与结果

```text
python realtime/tests/contract/test_runtime_health.py             # 3 passed
python realtime/tests/contract/test_step10_runtime_resources.py   # 1 passed
python scripts/verify/verify_step10_runtime_resources.py          # PASS, checked_python_sources=5 unit_templates=5
# 22 个 realtime/tests/contract/test_*.py 模块全部通过
python scripts/verify/verify_raw_contract.py                      # PASS
python scripts/verify/verify_step01_qmt_free.py                   # PASS
python scripts/verify/verify_step02_qmt_free.py                   # PASS
python scripts/verify/verify_runtime_isolation.py                 # PASS
python scripts/verify/verify_step05_qmt_free.py                   # PASS
python scripts/verify/verify_step06_callback_boundary.py          # PASS
python scripts/verify/verify_step07_registry_isolation.py         # PASS
python scripts/verify/verify_step08_raw_cold_isolation.py         # PASS
python scripts/verify/verify_raw_cold_recovery.py                 # PASS
python scripts/verify/verify_step10_runtime_resources.py          # PASS
cd realtime/fast_ingress/native
cargo fmt --check                                                 # exit 0
cargo clippy --all-targets -- -D warnings                         # exit 0
cargo test --locked                                               # 5 passed, 0 failed
git diff --check                                                  # exit 0
```

所有命令退出码均为 0。验收未向 systemd、QMT、网络、旧 Poller、生产诊断网关或生产冷盘发出任何调用；systemd 资产只是静态模板，状态与告警都是内存中不可变 snapshot 的纯函数。

## 通过范围与后续边界

本 PASS 只证明 Step 10 的离线健康、资源、静态 unit 依赖图、纯只读状态/告警和运行手册。它不安装或启用 unit，不申请生产 cgroup/资源配额，不接入 Prometheus/Alertmanager，不开放诊断 listener，也不授权 production/QMT。下一步为 Step 11：端到端离线回放、故障矩阵、性能报告与 24 小时 soak；在该步完成前，模板不得作为生产切入操作单。
