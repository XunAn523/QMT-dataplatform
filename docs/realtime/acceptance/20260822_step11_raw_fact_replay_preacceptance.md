# Step 11 端到端离线原始事实回放与虚拟 soak 预验收报告

**结论：PASS（仅 Step 11 离线预验收）**

| 项目 | 记录 |
|---|---|
| 执行者 | Codex |
| 实现提交 | `a60db0a59d4b82b6ab10080806b7a70ccd839628` |
| 验收时间 | 2026-08-22 13:32:00 至 13:53:23（Asia/Shanghai，UTC+08:00） |
| 模式 | `replay`；所有物理 WAL/Parquet 输出位于 `TemporaryDirectory` 创建的临时目录 |
| 输入 | 明确 manifest 所列四个 sealed JSONL、subscription parity manifest；未修改输入文件 |
| sealed 输入 SHA-256 | `l1tick=237F477C39B4F693B1137330F07B1D75EE556E33C61337F458E21634E6C0FF0C`；`l2quote=2D9456D6868E29A399158B25ECB553BD86C1333D3511235FCAA729FC67D29945`；`l2order=2A9937830963194A9FFF14B8CE6BCC4364F2E10692AA3373C64F2A8E1BE83243`；`l2transaction=A422AB8017B6EA7D9C1F316CF625FA5E1DB0FDE916EC76A0B773AEBD02E56E12` |
| QMT / 网络 / 生产服务 | 未加载、未连接、未探测；无 listener、无生产目录读写、无 systemd 控制调用 |
| 批准人 | 待用户批准 |

## 本步交付

- `scripts/replay/replay_raw_facts.py` 组装 sealed adapter、`OwnerLifecycle`、`FrozenRawCallbackPort`、四 lane registry、cold handoff 与 replay-only durable cold store。它使用已记录的 callback t0 和虚拟节奏，不 sleep，不创建 QMT 会话。
- 支持 `as-recorded`、`burst`、`peak`：fixture 的虚拟累计延迟分别为 900 ns、0 ns、600 ns（`peak_interval_ns=250`）。正常三种 lane 回放均为 4 callback batch、5 RawFrame、0 GAP、5 verified cold part。
- `verify_raw_fact_reference` 比对 sealed payload、BLAKE3、generation/callback/lane/record evidence、batch 边界和 callback t0；`verify_lane_ordering` 检查每 generation callback 与每 lane sequence，且只接受明确的 GAP；`verify_nonblocking_callback` 检查 one-shot 结果与精确 overflow GAP。
- 故障矩阵覆盖：停止诊断服务不影响 owner 或 callback 推进；强制 `l2quote` primary 满载时产生两个 `ingress_full` GAP（lane sequence 1、2），没有重试或未报告 GAP，cold side仍持久化全部 5 个 frame。
- `soak_raw_facts.py` 执行 6 轮、每轮 4 小时的虚拟时间 replay/recovery loop，累计 24 小时等价时间；诊断停止状态交替注入。每轮 owner PID 固定为 61001、状态为 `STREAMING`，ring 不超过固定容量，WAL pending 为 0、recovery issue 为 0。

## 验收命令与结果

```text
python -m pytest realtime/tests -q                              # 72 passed
python scripts/verify/verify_raw_contract.py                    # PASS
python scripts/verify/verify_step01_qmt_free.py                 # PASS
python scripts/verify/verify_step02_qmt_free.py                 # PASS
python scripts/verify/verify_runtime_isolation.py               # PASS
python scripts/verify/verify_step05_qmt_free.py                 # PASS
python scripts/verify/verify_step06_callback_boundary.py        # PASS
python scripts/verify/verify_step07_registry_isolation.py       # PASS
python scripts/verify/verify_step08_raw_cold_isolation.py       # PASS
python scripts/verify/verify_raw_cold_recovery.py               # PASS
python scripts/verify/verify_step10_runtime_resources.py        # PASS
python scripts/verify/verify_step11_offline_replay.py           # PASS, checked_python_sources=5
cd realtime/fast_ingress/native
cargo fmt --check                                                # exit 0
cargo clippy --all-targets -- -D warnings                        # exit 0
cargo test --locked                                              # 5 passed, 0 failed
git diff --check                                                 # exit 0
```

所有命令退出码均为 0。

## 边界与后续受控验收

本报告的 24 小时为虚拟时间预验收：它证明离线链路、故障循环、固定 ring/WAL 容量与 owner 生命周期能够重复推进，而不占用 24 小时墙钟。它不宣称已完成主机级 24 小时观测；实际 `MainPID`、fd、thread、RSS、task、WAL segment 与重连次数的预算，仍须在用户批准的受控 runtime 环境中，以已部署的 Step 10 资源模板和只读监控完成，且不得接入 QMT 或生产数据作为本步测试输入。
