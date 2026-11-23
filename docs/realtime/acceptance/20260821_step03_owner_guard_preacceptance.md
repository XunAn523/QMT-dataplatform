# Step 3 运行模式、Owner Guard 与回调端口预验收报告

**结论：PASS（仅 Step 3 离线预验收）**

| 项目 | 值 |
|---|---|
| 实现提交 | `3709bdcd8de271e3a4cfc207a8f28d7c32610ce7`、`0b3f3047aae31dd7f9b1fbc6ea34ed36fd030309` |
| 执行人 | Codex |
| 验收起止 | 2026-08-21 18:41:58 至 18:42:00（Asia/Shanghai，UTC+08:00） |
| 模式 | `disabled` / `replay` 单元验证；未进入 `production` |
| 输入 | 仓库内 Step 2 封口四 lane fixture 与 parity manifest；仅临时 manifest 输出 |
| QMT / 网络 / 生产服务 | 未加载、未连接、未探测；无 listener、无 systemd 控制、无生产冷盘访问 |

## 1. 本步交付

- 仅允许 `disabled`、`replay`、`production` 三种显式模式；缺省配置为 `disabled`。
- `disabled` 与 `replay` 在启动前拒绝 QMT SDK、正式 listener 和生产冷盘写入请求。
- `production` 在任何能力启用前必须获得通过的 owner guard；本步未实现也未调用 QMT adapter。
- `OwnerObservation` / `evaluate_owner_guard` 只消费只读观测事实：owner lock、子进程、SDK fd、旧服务 cgroup 和账户引用冲突。
- `LocalReadOnlyPlatform` / `observe_owner` 已实现：仅检查经批准的 owner lock 路径、旧 cgroup、该 cgroup 的 `cgroup.procs` 与显式候选 PID 的 `comm`、`cmdline`、fd link；禁止全机进程扫描，禁止写文件、发信号、控制服务或操作订阅。
- 任一冲突返回 `BLOCKED_SINGLETON_CONFLICT`、`start_permitted=false` 和机器可读 finding；`process_should_exit=false`，不以退出掩盖冲突。
- `RawCallbackPort` 成为 replay 与未来生产 adapter 的唯一公共入口；当前 replay 已经通过它向测试端口注入完整 `InboundCallbackBatch`。

## 2. 隔离与失败注入

自动测试覆盖以下情形：

| 情形 | 结果 |
|---|---|
| 缺失或非法运行模式 | 缺失时安全降级为 `disabled`；非法值拒绝 |
| `disabled` / `replay` 请求 SDK、listener、生产冷盘写入 | 启动前拒绝 |
| `production` 未通过 guard | 启动前拒绝 |
| owner lock、子进程、SDK fd、旧 cgroup、账户引用任一冲突 | 进入 `BLOCKED_SINGLETON_CONFLICT`，但不请求进程退出 |
| 只读 owner 观察器 | fake `/proc` / cgroup 证据证明仅审计指定候选 PID 与已知 cgroup，正确识别 lock、QMT child、SDK fd 与账户引用 |
| 通过 Step 2 回放输入注入端口 | 保留 callback `10,20,30,40` 和每批记录数量 `1,2,1,1` |
| 非 owner 导入 QMT SDK、guard 出现控制动作 | 静态隔离审计拒绝 |

`owner_guard.py` 是纯决定函数：不调用进程控制、服务控制、订阅或网络接口。运行时隔离检查确认非 owner 目录 QMT SDK import 数为 0，guard 控制动作数为 0。

## 3. 执行命令与结果

```text
python scripts/verify/verify_raw_contract.py
RAW_CONTRACT_PRECHECK=PASS

python scripts/verify/verify_step01_qmt_free.py
STEP01_QMT_FREE_PRECHECK=PASS

python scripts/verify/verify_step02_qmt_free.py
STEP02_QMT_FREE_PRECHECK=PASS

python scripts/verify/verify_runtime_isolation.py
RUNTIME_ISOLATION_PRECHECK=PASS
non_owner_qmt_imports=0
owner_guard_control_actions=0

10 个 `realtime/tests/contract/` 测试模块
Ran 23 tests — OK

python scripts/verify/stress_owner_guard.py --iterations 1000000
OWNER_GUARD_STRESS=PASS
iterations=1000000
blocked_total=500000
elapsed_ms=605.194

git diff --check
PASS

rg -n -i '\\x6d\\x31' .
OBSOLETE_MARKER_SCAN=PASS
```

所有命令退出码为 0。离线测试没有常驻 owner、网络 socket、生产目录、QMT SDK 或进程控制权限；CPU、RSS、FD、线程、ring 深度、WAL 和重连预算在本步不适用，不能以此代替后续性能或长稳验收。

### 3.1 再次复验（2026-08-21）

复验起止时间为 18:58:52 至 18:58:55（Asia/Shanghai，UTC+08:00）。在补齐只读平台观察器后，重新执行上述完整回归与百万次压力循环，全部退出码为 0。压力循环交替执行 50 万次无冲突决定和 50 万次 `owner_lock_present` 冲突决定：所有正常决定均为 `READY`，所有冲突决定均为 `BLOCKED_SINGLETON_CONFLICT`，`process_should_exit` 始终为 `false`；本次耗时 605.194 ms。

## 4. 通过范围与后续边界

本 PASS 只允许开始 Step 4 的 native ingress 基础设施开发。它不代表 QMT adapter、订阅账本、generation 生命周期、完整 native ingress、冷盘、诊断、拟合、分钟 K、实时 API、性能压测或生产切入已经完成。

Step 4 及后续所有验收继续只使用 `ReplayCallbackAdapter` 和显式封口数据。旧生产 Poller 保持唯一 QMT owner，直到 Step 1–11 全部完成并经批准的受控切入窗口到来。
