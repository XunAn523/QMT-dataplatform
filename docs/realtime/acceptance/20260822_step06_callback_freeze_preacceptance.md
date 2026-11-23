# Step 6 Callback 冻结与四 lane 分发预验收报告

**结论：PASS（仅 Step 6 离线预验收）**

| 项目 | 值 |
|---|---|
| 实现提交 | `d20a62dd049ace6aba3f5bcdca86ceb1df19b028` |
| 执行人 | Codex |
| 验收起止 | 2026-08-22 10:16:39 至 10:16:43（Asia/Shanghai，UTC+08:00） |
| 模式 | `disabled` / `replay` 离线验证；未进入 `production` |
| 显式输入 | Step 2 封口四 lane fixture、parity manifest 与临时 replay manifest |
| QMT / 网络 / 生产服务 | 未加载、未连接、未探测；无 listener、无 systemd 控制、无生产冷盘访问 |

## 本步交付

- `FrozenRawCallbackPort` 成为 `RawCallbackPort` 的实现：每个 batch 在单次时间捕获后冻结，强制最大 record 数和 payload 字节上限。
- 每条记录都校验 contract 版本、lane、generation、callback/record 批次证据、交易日、订阅 hash、base64 payload 与 BLAKE3；不合法 batch 在任何发布前被拒绝。
- 默认 owner 序号分配在 generation 内生成递增 `callback_seq` 与每 lane 连续 `lane_seq`；来自封口回放的原始序号被保存为 `source_metadata.recorded_*` 证据。`replay_recorded` 模式可严格重现已封口的历史序号。
- `FourLaneIngress` 仅把 frame 投递至自身 lane，并对每条 frame 执行一次 `try_publish`；没有跨 lane 回退、等待、重试或消费者 ACK。
- ingress 满载时生成精确的 `RawGap.v1(reason=ingress_full)`。若受控 gap sink 同样满载，结果中显式记录 `unreported_gap_count`，不做回调内重试或静默漏记。
- 新增静态门禁 `verify_step06_callback_boundary.py`，拒绝 QMT、网络、磁盘、线程/异步、锁等待、sleep、重试、同步日志与 JSON 编码等回调边界 API。

## 故障注入与结果

| 情形 | 结果 |
|---|---|
| 封口回放四 lane | 5 条 frame 逐条发布；payload 字节、BLAKE3、callback batch、record index、lane FIFO 与 generation 证据均可复核 |
| owner 分配序号 | generation 7 的四个 callback 分别分配为 `1..4`；各 lane 从 `1` 连续计数 |
| 历史回放兼容 | `replay_recorded` 模式保留 fixture 的 callback `10,20,30,40` 与原 lane 序号 |
| quote lane 满载 | 两条 quote 仅各尝试一次，生成两条精确 `RawGap`；L1、order、transaction 后续仍正常推进 |
| gap sink 满载 | 仅尝试一次并增加 `unreported_gap_count`；不在 callback 内重试或等待 |
| hash、lane 或订阅路由证据不一致 | 整个 batch 在发布前拒绝，所有 lane 与 gap sink 均保持零写入 |
| generation 切换 | 新 generation 的 callback/lane 序号重新从 `1` 开始，不继承旧 generation 序列 |

## 验收命令与结果

```text
python realtime/tests/contract/test_callback_freezer.py       # 7 passed
python realtime/tests/contract/test_step06_callback_boundary.py # 1 passed
python scripts/verify/verify_step06_callback_boundary.py      # PASS，1 个生产源码

# 14 个 realtime/tests/contract/test_*.py 模块全部通过
python scripts/verify/verify_raw_contract.py                  # PASS
python scripts/verify/verify_step01_qmt_free.py               # PASS
python scripts/verify/verify_step02_qmt_free.py               # PASS
python scripts/verify/verify_runtime_isolation.py             # PASS
python scripts/verify/verify_step05_qmt_free.py               # PASS

cd realtime/fast_ingress/native
cargo fmt --check                                             # exit 0
cargo clippy --all-targets -- -D warnings                     # exit 0
cargo test --locked                                           # 5 passed, 0 failed
git diff --check                                              # exit 0
```

测试全程没有启动真实 QMT、SDK session、网络 listener、生产 systemd、磁盘写入或生产冷盘访问。callback 生产源码只依赖已绑定的时间端口、有限 batch/payload 预算和非阻塞 ingress/gap 端口。

## 通过范围与后续边界

本 PASS 仅允许开始 Step 7：原始 retention ring 与受控诊断协议。它不代表 Python 已绑定生产 Rust ring、诊断服务、冷盘旁路、QMT adapter、生产 systemd unit 或生产切入已经完成；这些仍不得接入。
