# Step 7 原始 Registry 与受控诊断预验收报告

**结论：PASS（仅 Step 7 离线预验收）**

| 项目 | 值 |
|---|---|
| 实现提交 | `a196fd0347dd284e73816a08e1e5fdc6cbf8fa62` |
| 执行人 | Codex |
| 验收起止 | 2026-08-22 10:28:32 至 10:28:36（Asia/Shanghai，UTC+08:00） |
| 模式 | `disabled` / `replay` 离线验证；未进入 `production` |
| 显式输入 | 合同有效的有限 raw frame/gap 测试记录，以及 Step 5–6 owner/callback 组合模拟 |
| QMT / 网络 / 生产服务 | 未加载、未连接、未探测；无 listener、无 systemd 控制、无生产冷盘访问 |

## 本步交付

- `RawRealtimeRegistry` 提供四个独立、固定容量的 retention ring。frame/gap 只写入自身 lane；满 history 时仅逐出该 lane 最早保留项，绝不向 callback 返回 `FULL` 或等待诊断消费者。
- 每个授权诊断会话都有独立的四 lane cursor、有限 outbound queue、最大会话数和显式关闭；会话不共享队列或可变全局 cursor。
- 诊断输出仅含不可变 `RawFrame`、`RawGap`、generation 状态、heartbeat 以及无 payload 的 `DiagnosticResync` 控制消息。
- retention overrun 和慢会话均产生明确的 `DiagnosticResync`。它是该诊断连接的交付边界证据，不伪造为源端 `RawGap`；连接恢复后从最新 retention cursor 继续。
- 使用显式内部 principal allowlist；无授权、错误协议或无效边界仅关闭该 session。
- 诊断 worker 可用状态与 ingress 完全分离：停用诊断泵时 retention 仍接受 callback frame，owner 状态和 generation 不变。
- `verify_step07_registry_isolation.py` 静态审计拒绝 QMT、网络、文件系统、线程/异步、进程/服务控制和订阅控制 API。

## 故障注入与结果

| 情形 | 结果 |
|---|---|
| 单 lane history 满载 | L1 逐出最早一项并记录 `evicted_total=1`；quote lane 的保留历史不受影响 |
| 两个诊断连接 | earliest 与 latest cursor 各自推进，互不读取或阻塞对方队列 |
| 慢连接 outbound 满载 | 快连接完整读取 3 条 frame；慢连接得到 `session_slow` resync，registry ingress 计数持续推进 |
| retention overrun | 会话收到 `retention_overrun` resync；原始 `RawGap` 仍以 `DiagnosticGap` 原样输出 |
| 无授权 / 错误协议 | 拒绝无授权连接；无效请求仅断开目标会话，另一会话继续读取新 frame |
| 诊断停服 | owner 仍为 `STREAMING`、generation 不变，callback 继续把 frame 写入 registry；诊断泵只返回 0 |
| generation/heartbeat | 诊断会话可读取只读代次状态与 heartbeat，未获得任何 Poller 控制能力 |

## 验收命令与结果

```text
python realtime/tests/contract/test_raw_realtime_registry.py   # 7 passed
python realtime/tests/contract/test_step07_registry_isolation.py # 1 passed
python scripts/verify/verify_step07_registry_isolation.py      # PASS，1 个生产源码

# 16 个 realtime/tests/contract/test_*.py 模块全部通过
python scripts/verify/verify_raw_contract.py                   # PASS
python scripts/verify/verify_step01_qmt_free.py                # PASS
python scripts/verify/verify_step02_qmt_free.py                # PASS
python scripts/verify/verify_runtime_isolation.py              # PASS
python scripts/verify/verify_step05_qmt_free.py                # PASS
python scripts/verify/verify_step06_callback_boundary.py       # PASS

cd realtime/fast_ingress/native
cargo fmt --check                                              # exit 0
cargo clippy --all-targets -- -D warnings                      # exit 0
cargo test --locked                                            # 5 passed, 0 failed
git diff --check                                               # exit 0
```

所有测试均为内存中的离线验证。没有启动 QMT、网络 listener、磁盘写入、systemd 单元、旧 Poller 或生产诊断网关；registry 也没有 owner、订阅、重启、停止或回压接口。

## 通过范围与后续边界

本 PASS 仅允许开始 Step 8：raw-cold 异步 handoff、固定容量队列、WAL receiver 与 `raw_cold_ready`/lag 指标。它不代表实际网络诊断网关、对外数据 API、冷盘、WAL、Parquet、QMT adapter 或生产 systemd 已经完成，且这些能力仍不得接入。
