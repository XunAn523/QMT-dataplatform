# Step 8 raw-cold 异步 handoff 预验收报告

**结论：PASS（仅 Step 8 离线预验收）**

| 项目 | 记录 |
|---|---|
| 实现提交 | `42277c314dc06222ccb96cb125ef277a15a09d63` |
| 执行人 | Codex |
| 验收起止 | 2026-08-22 11:34:41 至 11:34:46（Asia/Shanghai，UTC+08:00） |
| 模式 | `disabled` / `replay` 离线验证；未进入 `production` |
| 显式输入 | 合同有效的合成 `RawFrame.v1` / `RawGap.v1`、Step 5–7 owner/registry 组合模拟；无外部 replay manifest 或生产数据输入 |
| 容量配置 hash | `raw-cold.env.example` SHA-256：`F95B6B7A6F2102A610A97FE79E48426E37A05DC1D8FE2B9B837FF67B626B381B` |
| 测试源 hash | `test_raw_cold_handoff.py` SHA-256：`CF668999DF7C17EE0F979898E003A3444A66550640BBD3C9AF20AB129EB33AEA`；隔离检查 SHA-256：`6B1C1875AE0C3B0355BCBBFF6AA65A9377081950A49FFF4F670C386BA6973932` |
| QMT / 网络 / 生产服务 | 未加载、未连接、未探测；无 listener、无生产目录访问、无 systemd 控制 |
| 批准人 | 待用户批准 |

## 本步交付

- `RawColdHandoff` 为四 lane 独立、固定容量的 descriptor 队列；callback 仅做一次 `try_publish`，满载立即返回 `FULL`，无等待、重试、I/O 或 worker 调度。
- `RawColdFanout` 对 raw-realtime 主入口和 raw-cold handoff 均执行一次尝试；任一分支拒绝不会短路另一个分支，也没有跨 lane fallback。
- `BoundedRelayWal` 提供严格容量、segment 编号、FIFO acknowledgement 与 checkpoint 语义；`RawColdPipeline` 在 callback 外运行 receiver/WAL/writer pump，并给出 queue depth、WAL lag、失败计数与 `raw_cold_ready` 快照。
- 写入端停止或失败不会改变 callback、owner 或 registry；只会保留 recoverable WAL 积压并单独报告 writer 状态与 lag。
- WAL unavailable、read-only、permission denied 或容量耗尽时，receiver 消耗 descriptor 后生成一条范围精确的 `RawGap.v1`（`reason=wal_unavailable`、`detection_location=raw_cold`）。GAP sink 满载会显式增加 `unreported_gap_total` 并使 readiness 降级，绝不静默成功。
- 提供启动期固定容量环境样例和 `verify_step08_raw_cold_isolation.py`；后者拒绝 raw-cold 中的 QMT、网络、文件系统、线程/进程控制、等待及 callback 侧副作用 API。

## 故障注入与结果

| 情形 | 结果 |
|---|---|
| writer 停止 | receiver 仍把 frame 写入可恢复 WAL；writer pump 返回 0，WAL lag 增长；owner/callback 不受影响 |
| WAL `UNAVAILABLE` | receiver 为受影响的单个 lane/callback 区间发布精确 `wal_unavailable` GAP，`raw_cold_ready=false` |
| WAL `READ_ONLY` | 与不可用相同的精确 GAP 和降级；Step 5 owner 保持 `STREAMING`，registry 仍收到 frame 与 GAP |
| WAL `PERMISSION_DENIED` | 目录权限错误的离线故障模型产生精确 GAP；不尝试真实目录或磁盘操作 |
| WAL 固定容量耗尽 | append 失败被计数并生成 GAP；若 GAP sink 也满，`unreported_gap_total=1`，ready 明确为 false |
| handoff 满载 | callback 立即收到 `FULL`；冻结入口发布该 lane 的精确 `ingress_full` GAP，无 inline retry |
| 主 registry 发布拒绝 | cold handoff 仍完成一次独立尝试；主分支的 `FULL` 原样返回给上游，不会饿死 cold 分支 |

## 环境、资源边界与关键状态

- 环境：Windows 11 Pro 64-bit（10.0.26200），Intel Core Ultra 7 265K（20 cores / 20 logical processors），可见内存 32,874,116 KiB；Python 3.11.0，Cargo 1.97.1，Git 2.53.0.windows.2。
- callback 工作预算：每 frame 为主入口与 cold 队列各一次非阻塞尝试；不创建线程、fd、网络连接或文件操作。`RawColdPipeline` 没有自有 worker，receiver/writer 的工作量由调用者的正数 `max_descriptors` / `max_records` 显式限额。
- 内存预算：四 lane handoff 均由启动期容量限制；样例为每 lane 4096。relay-WAL 样例为每 segment 8192 records、最多 32 segments。队列、WAL 和 checkpoint 均不允许运行时扩容。
- fd / 线程预算：本步离线语义实现为 0 个自有 fd、0 个自有线程；没有磁盘 WAL 文件或目录句柄。`raw_cold_ready` 只在 handoff 已清空、WAL 可写、没有 handoff 拒绝/receiver 错误/未上报 GAP 时为 true；WAL lag 由最老未 checkpoint record 的 mono 时间计算。

## 验收命令与结果

```text
python realtime/tests/contract/test_raw_cold_handoff.py          # 8 passed
python realtime/tests/contract/test_step08_raw_cold_isolation.py # 1 passed
python scripts/verify/verify_step08_raw_cold_isolation.py        # PASS, checked_python_sources=1
# 18 个 realtime/tests/contract/test_*.py 模块全部通过
python scripts/verify/verify_raw_contract.py                     # PASS
python scripts/verify/verify_step01_qmt_free.py                  # PASS
python scripts/verify/verify_step02_qmt_free.py                  # PASS
python scripts/verify/verify_runtime_isolation.py                # PASS
python scripts/verify/verify_step05_qmt_free.py                  # PASS
python scripts/verify/verify_step06_callback_boundary.py         # PASS
python scripts/verify/verify_step07_registry_isolation.py        # PASS
python scripts/verify/verify_step08_raw_cold_isolation.py        # PASS
cd realtime/fast_ingress/native
cargo fmt --check                                                # exit 0
cargo clippy --all-targets -- -D warnings                        # exit 0
cargo test --locked                                              # 5 passed, 0 failed
git diff --check                                                 # exit 0
```

所有命令退出码均为 0。测试只使用内存中的合成合同记录和离线故障注入；没有启动 QMT、网络 listener、真实 systemd unit、旧 Poller，亦没有写入或扫描生产冷盘。

## 通过范围与后续边界

本 PASS 仅证明 Step 8 的 callback 隔离、有界 handoff、receiver、可恢复 relay-WAL 语义、checkpoint、writer 隔离、状态/lag 与精确 GAP 行为。这里的 relay-WAL 是用于离线验证的内存有界模型，并非物理磁盘 WAL；真实 WAL 文件、目录权限操作、Parquet 原子写入、SHA-256 manifest、verified catalog、quarantine 以及从物理 checkpoint + WAL 的幂等恢复，均明确留给 Step 9，且在完成离线验收前不得接入生产目录或 QMT。
