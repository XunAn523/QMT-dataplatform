# Step 1 实时原始事实合同预验收报告

**结论：PASS（仅 Step 1 合同预验收）**

**验收日期：2026-08-21**

**实现提交：**

- `e924c37c11a453e3ce91fc6bac965dca445d5560` — 初始合同、fixture、验证器与单元测试。
- `0411132837bf2b130f6929747d20b79b418ffe19` — 验证器加入 Draft 2020-12 schema 自检。

## 1. 验收范围

本报告仅覆盖实时原始事实链路开发标准第 9.2 节的步骤 1：

1. `RawFrame.v1`、`RawGap.v1`、`RawReplayManifest.v1` 的结构和语义合同；
2. BLAKE3 payload hash、SHA-256 文件 hash 格式、base64 payload、lane、generation、序号范围和 replay 相对路径规则；
3. 有效与无效 golden fixture；
4. 本地合同验证脚本和单元测试。

本次没有启动 QMT、QMT Poller、网络监听、systemd unit 或冷盘写入；没有访问生产数据、历史模块或现有运行链路。

## 2. 交付物

| 类型 | 位置 |
|---|---|
| 版本化 Schema | `contracts/realtime/raw_frame.v1.schema.json`、`raw_gap.v1.schema.json`、`raw_replay_manifest.v1.schema.json` |
| 兼容规则 | `contracts/realtime/README.md` |
| 合同验证器 | `scripts/verify/verify_raw_contract.py` |
| 有效 fixture | `realtime/tests/fixtures/raw_contract/valid/` |
| 反例 fixture | `realtime/tests/fixtures/raw_contract/invalid/` |
| 单元测试 | `realtime/tests/contract/test_raw_contract.py` |
| 可复现依赖 | `requirements-dev.txt` |

## 3. 环境与命令

```text
Python: 3.11.0
jsonschema: 4.26.0
blake3: 1.0.8
模式: 本地 fixture；不加载 QMT SDK
```

执行命令：

```powershell
python scripts/verify/verify_raw_contract.py
python realtime/tests/contract/test_raw_contract.py
git diff --check
rg -n -i '\x6d\x31' .
```

结果：

```text
RAW_CONTRACT_PRECHECK=PASS
valid_fixtures=3 invalid_fixtures=4

Ran 3 tests
OK

git diff --check: PASS
obsolete-marker scan: PASS (no matches)
```

## 4. 验收判定

| 检查项 | 结果 | 证据 |
|---|---|---|
| 三份 schema 可由 Draft 2020-12 自检并加载 | PASS | 验证器在每次 fixture 验证前调用 `Draft202012Validator.check_schema`。 |
| 有效 raw frame 的 base64 payload 与 BLAKE3 摘要一致 | PASS | `raw_frame.json` 通过；`raw_frame_bad_hash.json` 被拒绝。 |
| 未知 lane 不能进入合同 | PASS | `raw_frame_unknown_lane.json` 被 schema 拒绝。 |
| GAP 不能拥有倒置的 callback/lane 序列区间 | PASS | `raw_gap_bad_range.json` 被语义校验拒绝。 |
| replay manifest 必须恰好覆盖四条 lane | PASS | 重复 quote、缺失 order 的反例被 schema/语义校验拒绝。 |
| 输出不含旧项目标记 | PASS | 仓库文本扫描无匹配。 |
| 不改变现有运行链路 | PASS | 本次仅新增新仓库合同、fixture 与本地校验代码。 |

## 5. 结论与下一步

步骤 1 的结构性和语义性合同预验收通过，可以进入步骤 2：显式输入文件 manifest builder/validator、订阅一致性清单与仅使用冷盘事实的 `ReplayCallbackAdapter`。后续代码验收不得使用真实 QMT。

本结论不覆盖 QMT callback、owner lock、native ring、四 lane 实时 FIFO、原始诊断、WAL/Parquet、冷盘恢复、性能、长稳或生产割接。这些内容仍必须分别完成后续步骤的独立验收，且不得以本报告代替。

## 6. QMT-free 标准复验（2026-08-21）

**复验提交：** `dfeba26f4dd1986ff4caa9a6f528968b0e715f34`

根据无 QMT 验收标准，新增 `scripts/verify/verify_step01_qmt_free.py` 及其单元测试。该门禁以 AST 审计步骤 1 的四个可执行 Python 文件，拒绝：

- QMT/xtquant/xtdata 导入；
- 网络或 WebSocket 客户端导入；
- `systemctl`、subprocess、shell 控制和 socket 操作；
- 文件写入、删除或未显式只读模式的 `open`。

复验命令与结果：

```text
python scripts/verify/verify_raw_contract.py
RAW_CONTRACT_PRECHECK=PASS
valid_fixtures=3 invalid_fixtures=4

python scripts/verify/verify_step01_qmt_free.py
STEP01_QMT_FREE_PRECHECK=PASS
checked_python_sources=4

python realtime/tests/contract/test_raw_contract.py
Ran 3 tests — OK

python realtime/tests/contract/test_step01_qmt_free.py
Ran 1 test — OK
```

因此，步骤 1 已按新标准重新验收：它只读取仓库内 fixture，不会加载或使用服务器上的 QMT Poller，也不存在网络监听、生产冷盘写入或 Poller 控制动作。真实原始冷盘的 manifest/replay 验收属于步骤 2；本步骤不伪称已完成该范围。

## 7. 当前版本复验记录（2026-08-21）

**复验结论：PASS，第一版本满足步骤 1 的全部验收标准。**

本次复验在本仓库当前 `dev` 工作树执行；执行前工作树无未提交修改。复验严格使用仓库内的 schema、fixture 和 Python 测试代码，不启动、不连接、不探测 QMT 或 QMT Poller，也不读取/写入任何生产冷盘文件。

```text
python scripts/verify/verify_raw_contract.py
RAW_CONTRACT_PRECHECK=PASS
valid_fixtures=3 invalid_fixtures=4

python scripts/verify/verify_step01_qmt_free.py
STEP01_QMT_FREE_PRECHECK=PASS
checked_python_sources=4

python realtime/tests/contract/test_raw_contract.py
Ran 3 tests — OK

python realtime/tests/contract/test_step01_qmt_free.py
Ran 1 test — OK

git diff --check
PASS

rg -n -i '\\x6d\\x31' .
OBSOLETE_MARKER_SCAN=PASS
```

| 验收项 | 结果 | 本次证据 |
|---|---|---|
| 三份版本化原始事实契约可加载并执行语义校验 | PASS | `RAW_CONTRACT_PRECHECK=PASS`，有效 fixture 3 个、反例 fixture 4 个均按预期处理 |
| Step 1 不使用 QMT 或网络/进程/写盘副作用 | PASS | `verify_step01_qmt_free.py` 对 4 个可执行 Step 1 Python 源文件 AST 审计通过 |
| 契约验证器的行为可由自动测试复现 | PASS | 原始契约测试 3 项、QMT-free 门禁测试 1 项，全部通过 |
| 仓库内容符合新平台命名约束 | PASS | 旧标记扫描无匹配，`git diff --check` 通过 |

该 PASS 仅授权进入步骤 2 的离线回放输入、订阅一致性清单与 `ReplayCallbackAdapter` 开发；不代表 QMT callback、唯一 owner、native ingress、实时分发、冷盘写入/恢复、拟合、分钟 K、长稳运行或生产切换已经验收。
