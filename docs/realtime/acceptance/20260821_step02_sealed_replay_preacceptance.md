# Step 2 封口原始事实回放预验收报告

**结论：PASS（仅 Step 2 离线回放预验收）**

| 项目 | 值 |
|---|---|
| 实现提交 | `aab9750c4c997723556144ac8bb275c8acfd09c5` |
| 执行人 | Codex |
| 验收起止 | 2026-08-21 16:57:15 至 16:57:16（Asia/Shanghai，UTC+08:00） |
| 运行模式 | `replay`；离线 fixture；无常驻服务 |
| Python / 依赖 | Python 3.11.0；jsonschema 4.26.0；blake3 1.0.8 |
| QMT / 网络 / 生产服务 | 未启动、未连接、未探测；无 listener、无 systemd 控制、无生产冷盘访问 |

## 1. 本步交付与合同兼容性

本步新增以下离线能力：

- `SubscriptionParityManifest.v1`：冻结经审批的账户引用、交易日历版本和四条订阅的市场、标的、period、选项；不含凭证或完整原始 payload。
- `RawReplayManifest.v2`：记录四个显式封口输入的 SHA-256、行数、交易日、generation、callback/lane 序号范围，并绑定 parity manifest 文件 SHA-256 与 `subscription_config_hash`。
- `ReplayCallbackAdapter`：只按 manifest 中的四个相对路径读取 JSONL，不扫描输入根目录；校验文件哈希、订阅范围、交易日、generation、callback batch 证据后，重建 `InboundCallbackBatch`。
- 回放节奏计划：`as-recorded`、`burst`、`peak`。adapter 只将 batch 交给调用方，不 sleep、不联网、不调用 QMT，也不承担未来 `RawCallbackPort` 的冻结/发布职责。

`RawReplayManifest.v1` 已在 Step 1 定档，不能追加必填字段。为避免破坏既有合同，本步没有修改 v1，而是新增强制 parity 绑定的 `RawReplayManifest.v2`；Step 2 adapter 明确拒绝 v1 输入。该兼容性规则已经写入实时开发标准和合同 README。

## 2. 显式验收输入

所有输入均是仓库内、显式列出的封口 fixture。没有 glob、递归扫描或生产冷盘目录访问。

| 逻辑输入 | 相对位置 | SHA-256 |
|---|---|---|
| Subscription parity | `realtime/tests/fixtures/replay/sealed/subscription_parity_manifest.json` | `ca44f960f753df63e2732f0751fab07a45f83f2b00f64b5d081b3e58a8852553` |
| L1 tick | `realtime/tests/fixtures/replay/sealed/l1tick.jsonl` | `237f477c39b4f693b1137330f07b1d75ee556e33c61337f458e21634e6c0ff0c` |
| L2 quote | `realtime/tests/fixtures/replay/sealed/l2quote.jsonl` | `2d9456d6868e29a399158b25ecb553bd86c1333d3511235fcaa729fc67d29945` |
| L2 order | `realtime/tests/fixtures/replay/sealed/l2order.jsonl` | `2a9937830963194a9fff14b8ce6bcc4364f2e10692aa3373c64f2a8e1be83243` |
| L2 transaction | `realtime/tests/fixtures/replay/sealed/l2transaction.jsonl` | `a422ab8017b6ea7d9c1f316cf625fa5e1db0fde916ec76a0b773aebd02e56e12` |

构建结果为一个独立临时目录中的不可覆盖 manifest；测试在构建与回放前后重新计算四个 lane 输入的 SHA-256，结果完全相同。

## 3. 执行命令与结果

```text
python scripts/verify/verify_raw_contract.py
RAW_CONTRACT_PRECHECK=PASS
valid_fixtures=3 invalid_fixtures=4

python scripts/verify/verify_step01_qmt_free.py
STEP01_QMT_FREE_PRECHECK=PASS
checked_python_sources=4

python scripts/verify/verify_step02_qmt_free.py
STEP02_QMT_FREE_PRECHECK=PASS
checked_python_sources=7

python realtime/tests/contract/test_raw_contract.py
Ran 3 tests — OK

python realtime/tests/contract/test_step01_qmt_free.py
Ran 1 test — OK

python realtime/tests/contract/test_subscription_parity_manifest.py
Ran 3 tests — OK

python realtime/tests/contract/test_replay_callback_adapter.py
Ran 5 tests — OK

python realtime/tests/contract/test_step02_qmt_free.py
Ran 1 test — OK

git diff --check
PASS

rg -n -i '\\x6d\\x31' .
OBSOLETE_MARKER_SCAN=PASS
```

所有命令退出码为 0。Step 2 QMT-free 门禁通过 AST 检查 7 个新增/本步可执行 Python 源文件，拒绝 QMT SDK、网络客户端、进程控制、根目录扫描、sleep 和普通写盘；唯一允许的写操作是 manifest builder 对调用方显式指定的、输入根目录之外的输出路径使用 exclusive-create (`x`)。

## 4. 验收判定

| 验收项 | 结果 | 证据 |
|---|---|---|
| 四 lane 的显式封口输入可生成 v2 immutable manifest | PASS | builder 生成 4 个 input；二次创建同一输出路径被拒绝 |
| parity 配置与回放事实不可脱钩 | PASS | 检查 manifest 文件 SHA-256、canonical `subscription_config_hash`、lane subscription id、symbol、exchange 与 trade date |
| callback/record 证据可无损重建 | PASS | 重建 4 个 batch、5 条记录；quote batch 的 `record_index` 为 `(0, 1)`，顺序为 callback `10,20,30,40` |
| 三种回放节奏语义明确 | PASS | 自动测试验证 as-recorded、burst、peak 的 delay 计划和 callback 顺序 |
| 缺失或异常输入立即失败 | PASS | 覆盖缺 lane、`..` 路径越界、源文件 SHA-256 不符、parity SHA-256 不符、交易日不符与不完整 callback 证据 |
| 输入只读且无 QMT 依赖 | PASS | 输入前后 SHA-256 相同；Step 2 静态门禁通过；无网络/进程/生产服务动作 |
| 已定档 v1 不被静默改变 | PASS | v1 保持原 schema；adapter 拒绝 v1，只接受 v2 |

本步没有产生实际 `RawGap.v1`：封口 fixture 的 callback 证据完整。异常注入均被拒绝于 adapter 建立前或 batch 重建时，未出现静默丢帧。

## 5. 资源与隔离结论

这是短生命周期的离线验证，不启动常驻进程，因此 CPU、RSS、FD、线程、ring 深度、WAL 与重连预算均为“不适用”，不能以本报告替代后续长稳或性能验收。测试仅创建临时 manifest，并由测试框架清理；封口输入目录没有写权限需求，builder 也主动拒绝将输出放入输入根目录。

## 6. 通过范围与下一步边界

本 PASS 仅授权进入 Step 3：模式开关、owner guard 和 `RawCallbackPort` 边界的离线开发。它不代表以下能力已完成或已经批准：

- 真实 QMT adapter、订阅、连接、重连或生产所有权切入；
- Poller 唯一 owner / generation 状态机 / systemd 常驻；
- callback 冻结、native ring、四 lane 实时发布或原始诊断；
- WAL、Parquet、冷盘恢复、拟合、分钟 K、消费者 API、Redis 或历史模块；
- 性能压测、24 小时 soak 或生产环境验收。

后续任何步骤仍只能使用显式封口输入和 `ReplayCallbackAdapter`，不得启动第二个 Poller、连接旧 raw WS、扫描生产冷盘或影响现有生产链路。
