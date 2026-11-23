# Step 9 raw-cold 文件、核验与恢复预验收报告

**结论：PASS（仅 Step 9 离线预验收）**

| 项目 | 记录 |
|---|---|
| 实现提交 | `8f0b03141f67707461aeedf8b884c968ed506a68` |
| 执行人 | Codex |
| 验收起止 | 2026-08-22 13:15:34 至 13:15:40（Asia/Shanghai，UTC+08:00） |
| 模式 | 仅 `replay`；physical store 明确拒绝 `production` |
| 显式输入 | 合同有效的合成 `RawFrame.v1`，经 `ColdDescriptor` 写入临时 replay 根目录；无外部 replay manifest、无生产数据输入 |
| 容量配置 hash | `raw-cold.env.example` SHA-256：`F95B6B7A6F2102A610A97FE79E48426E37A05DC1D8FE2B9B837FF67B626B381B` |
| 核心源 hash | `durable_store.py` SHA-256：`2D290AA3174139BB5E942D7E8980A65FF3C0F3D4615354F054E1F1D3C66E3495` |
| 测试 / 静态扫描 hash | recovery test：`BE9209B2C7A437991586FFF9315D85D34477666B78F1F04B3A662892DF60B227`；verifier：`2473D0CCA0987810F1461AF76E7217ACAD0100F841FC7F7149F8C28A72CC951C` |
| QMT / 网络 / 生产服务 | 未加载、未连接、未探测；无 listener、无生产目录访问、无 systemd 控制 |
| 批准人 | 待用户批准 |

## 本步交付

- `FileRelayWal` 以 append-only JSONL segment 物理写入 receiver 接收的 immutable raw frame，记录 WAL sequence、segment、identity 与 raw-frame SHA-256；每次追加均 flush + fsync，checkpoint 以临时文件 + fsync + 原子发布记录 FIFO acknowledgement。
- `AtomicParquetWriter` 按 logical `trade_date/lane/symbol/generation` 路由，生成不可覆盖的一记录 Parquet part；Parquet 同时保留完整 canonical RawFrame JSON 和可核验的路由/序列/hash 列。
- 每个 part 生成 SHA-256 manifest，包含 schema 版本、WAL 位置、generation、callback/lane/record 区间、record count、mono/UTC 范围、payload-hash 摘要、文件 SHA-256、写入状态与前序 lane sequence 连续性证据。
- `VerifiedCatalog` 仅在 part 和 manifest 成功验证后 append logical entry；绝不依靠文件名时间或扫描 data 根目录发现文件。
- restart 从显式 checkpoint 与 WAL segment 恢复。已写 part、未 checkpoint 的 window 会验证同一 immutable part 并只补 checkpoint，不覆盖 Parquet、manifest 或 catalog。
- WAL、checkpoint、Parquet、manifest 与 catalog 任一校验冲突会保留 WAL/目录证据、进入 quarantine 或形成 `recovery_conflict` 状态，并使 `raw_cold_ready=false`。物理 storage API 只接受 `replay`，且运行时不与 callback/owner 耦合。

## 故障注入与结果

| 情形 | 结果 |
|---|---|
| writer 在已写 part、未 checkpoint 处中断 | 重启后由原 WAL record 验证已有 immutable part；只补 checkpoint，catalog 保持 1 条，不重复写或覆盖 |
| writer 在第一条 checkpoint 后中断 | 重启只加载 checkpoint 后的 pending WAL；恢复第二条后 checkpoint 达到 2，catalog 共 2 条 |
| 手工放入非 Parquet part | writer 验证失败，将 part 移入 quarantine，保持 WAL pending；catalog 不创建，ready=false |
| 已验证 manifest 的 record count 被篡改 | catalog SHA/manifest 验证失败；part 与 manifest 均 quarantine，ready=false |
| lane sequence 从 1 跳至 3 | 第一条正常封口；第三条保留在 WAL，不生成未证实 part，记录 `recovery_conflict` 且 ready=false |
| WAL segment 被破坏 | restart 将 segment 移入 quarantine，记录 `wal_corrupt`，ready=false；后续 receiver 被拒绝，避免在破损证据上继续追加 |
| `production` mode | 构造 physical store 立即拒绝；没有任何文件写入 |

## 环境、资源边界与关键状态

- 环境：Windows 11 Pro 64-bit（10.0.26200），Intel Core Ultra 7 265K（20 cores / 20 logical processors），可见内存 32,874,116 KiB；Python 3.11.0，PyArrow 19.0.1，Cargo 1.97.1，Git 2.53.0.windows.2。
- callback 预算：durable store 不被 Step 8 handoff/callback import；所有文件、Parquet、hash、fsync、catalog 和 recovery 调用均在 callback 返回后的 receiver/writer/recovery 侧执行。
- 内存 / 磁盘边界：WAL 的 records-per-segment 与 max-segments 都必须为正固定值；pending capacity 为二者乘积，超过上限立即受控拒绝。测试使用 1–3 segment 小容量实例；无运行时自动扩容。
- fd / 线程预算：模块不创建网络连接、线程、进程或 listener；文件句柄采用作用域关闭。物理写入仅位于测试创建的临时 replay 根目录，绝不记录或暴露根目录绝对路径。
- 关键状态：`raw_cold_ready`、pending WAL 数、verified file 数、recovery issue 数、quarantine 数与 latest checkpoint；pending WAL 本身仍是可恢复证据，未解释冲突或未验证文件会使 ready=false。

## 验收命令与结果

```text
python realtime/tests/contract/test_raw_cold_recovery.py          # 7 passed
python realtime/tests/contract/test_step09_raw_cold_recovery_isolation.py # 1 passed
python scripts/verify/verify_raw_cold_recovery.py                 # PASS, checked_python_sources=1
# 20 个 realtime/tests/contract/test_*.py 模块全部通过
python scripts/verify/verify_raw_contract.py                      # PASS
python scripts/verify/verify_step01_qmt_free.py                   # PASS
python scripts/verify/verify_step02_qmt_free.py                   # PASS
python scripts/verify/verify_runtime_isolation.py                 # PASS
python scripts/verify/verify_step05_qmt_free.py                   # PASS
python scripts/verify/verify_step06_callback_boundary.py          # PASS
python scripts/verify/verify_step07_registry_isolation.py         # PASS
python scripts/verify/verify_step08_raw_cold_isolation.py         # PASS
python scripts/verify/verify_raw_cold_recovery.py                 # PASS
cd realtime/fast_ingress/native
cargo fmt --check                                                 # exit 0
cargo clippy --all-targets -- -D warnings                         # exit 0
cargo test --locked                                               # 5 passed, 0 failed
git diff --check                                                  # exit 0
```

所有命令退出码均为 0。测试的物理 WAL、Parquet、manifest、catalog、checkpoint 和 quarantine 都只写入 `TemporaryDirectory` 创建的 replay 临时根；没有启动 QMT、网络 listener、旧 Poller、真实 systemd unit，也没有扫描、读取或写入生产冷盘。

## 通过范围与后续边界

本 PASS 只证明 Step 9 的离线物理冷盘语义：受控 replay 根中的 WAL、原子 Parquet、manifest、verified catalog、quarantine 及 checkpoint+WAL 幂等恢复。它不授权 production cold root、QMT、生产监听、systemd 常驻资源配置、告警或 24 小时 soak。下一步为 Step 10 的 health、资源预算和 systemd 常驻配置；这些能力仍不得反向停止、重启、等待或判死 Poller。
