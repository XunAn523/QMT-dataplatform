# Step 5 Owner 生命周期预验收报告

**结论：PASS（仅 Step 5 离线预验收）**

| 项目 | 值 |
|---|---|
| 实现提交 | `a8386bc7890688b31ba68621c103233eb5e46d39` |
| 执行人 | Codex |
| 验收起止 | 2026-08-22 09:58:07 至 09:58:10（Asia/Shanghai，UTC+08:00） |
| 模式 | `disabled` / `replay` 离线验证；未进入 `production` |
| 显式输入 | Step 2 封口四 lane fixture、parity manifest 与临时 replay manifest |
| QMT / 网络 / 生产服务 | 未加载、未连接、未探测；无 listener、无 systemd 控制、无生产冷盘访问 |

## 本步交付

- `OwnerLifecycle` 的完整内存状态机：`STARTING`、`WAITING_OWNER`、`QMT_CONNECTING`、`SUBSCRIBING`、`STREAMING`、`DEGRADED`、`BLOCKED_SINGLETON_CONFLICT`、`STOPPING`。
- 仅当前 generation 可拥有的四 lane 订阅账本；故障时先清空旧账本和 active generation，再创建递增 generation，旧 generation 事件被拒绝。
- 配置化的有限重试次数、指数退避上限和随机抖动；状态机只产出单个 mono deadline，由外层 `advance` 驱动，绝不在 owner 内 sleep、起任务或执行 I/O。
- replay 只允许在四路订阅均为 `ACTIVE` 且 generation 相同的 `STREAMING` 状态通过既有 `RawCallbackPort` 交付。
- transport-free `SdNotifyPort`：只格式化/记录 `STATUS`、`READY=1`、`WATCHDOG=1`。真实 systemd socket transport 和 unit 配置仍留在后续运维步骤。
- `verify_step05_qmt_free.py` 静态门禁，禁止 lifecycle 与通知边界导入 QMT、网络、异步/线程、子进程或调用连接、监听、sleep、任务创建等动作。

## 故障注入与结果

| 情形 | 结果 |
|---|---|
| owner guard 冲突 | 进入 `BLOCKED_SINGLETON_CONFLICT`；`main_pid=4242` 不变，无 active generation 或订阅残留 |
| 订阅失败 | 清空部分订阅账本，进入 `DEGRADED`；到期后仅创建递增 generation，旧 generation 回调被拒绝 |
| 单 lane 断流 | 整个 generation 重建，四条订阅重新成为 `ACTIVE` 后才恢复 `STREAMING` |
| 连接连续失败 | 重试次数达到上限后保持 `DEGRADED`，不调度新重试且绝不进入 `STOPPING` |
| 回放与通知 | 封口输入按 `10,20,30,40` callback 顺序交付；仅首次 ready 通知，degraded 时 watchdog 继续存活 |

## 验收命令与结果

```text
python realtime/tests/contract/test_owner_lifecycle.py  # 7 passed
python realtime/tests/contract/test_step05_qmt_free.py # 1 passed
python scripts/verify/verify_step05_qmt_free.py        # PASS，2 个生产源码

# 12 个 realtime/tests/contract/test_*.py 模块全部通过
python scripts/verify/verify_raw_contract.py           # PASS
python scripts/verify/verify_step01_qmt_free.py        # PASS
python scripts/verify/verify_step02_qmt_free.py        # PASS
python scripts/verify/verify_runtime_isolation.py      # PASS

cd realtime/fast_ingress/native
cargo fmt --check                                      # exit 0
cargo clippy --all-targets -- -D warnings              # exit 0
cargo test --locked                                    # 5 passed, 0 failed
git diff --check                                       # exit 0
```

验收未启动真实 QMT、未创建 SDK session、socket、线程、异步任务或磁盘写入。Step 5 的状态机不持有 fd/task 对象；静态门禁和 generation/账本测试共同证明，故障恢复不会残留旧 generation 的订阅或改动 owner 的 `MainPID`。

## 通过范围与后续边界

本 PASS 仅允许进入 Step 6：在相同 `RawCallbackPort` 的最早边界完成 callback 冻结、序号分配、无损 payload/hash 与四 lane 非阻塞发布。不得因此接入真实 QMT、生产 systemd unit、正式诊断入口、冷盘或任何派生消费者。
