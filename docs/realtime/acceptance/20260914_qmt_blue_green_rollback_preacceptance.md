# QMT 拟合热路径蓝绿回滚工程预验收

日期：2026-09-14

结论：拟合到消费者的 side-by-side green 运行单元、候选门禁、Nginx 原子切换和显式 state 回滚已实现并通过离线工程验证。本次没有安装主机文件、没有 reload Nginx/systemd、没有启动 green、没有创建生产 approval marker，也没有调用 SDK。

## 已实现

- green 独立运行双 L2、双 bar、双 gateway，使用不可变 green venv、独立派生 IPC 和 `8775/8776`；共享单一 raw source、raw WAL、checkpoint 与 metrics。
- blue `8765/8766` 和 green `8775/8776` upstream 均只指向 loopback。公共 `/ws/raw`、`/ws/l2-fit`、`/ws/bars` 和 TLS/mTLS/JWT 边界不变。
- gateway `/healthz` 只增加固定 `deployment_color/release_commit/replica` 身份；候选 commit/color 或双副本不一致即拒绝切换。
- L2/bar/gateway telemetry replica 加 color 前缀，候选门禁可证明 P99 样本来自 green 拟合进程，而不是仍在运行的 blue。
- 安装器只准备 inactive green，检测到 green 已 active 时拒绝覆盖；不启动候选、不停止旧服务。Nginx 初次改为 include 时 active 默认仍为 blue。
- 切换要求精确 commit/color approval、Stage 7 截断证据 SHA、只读 owner probe、全部 unit/telemetry、真实内部拟合 P99 `0 < p99 <= 10 ms` 和健康身份同时通过。
- active upstream 通过同目录临时 symlink 加 `mv -T` 原子替换。`nginx -t` 或 reload 失败会恢复 previous；成功 state 可由独立 rollback 脚本精确恢复。
- 切换和回滚均无 `systemctl stop`，不删除或覆盖任何行情数据、WAL、checkpoint、audit 或旧服务状态。

## 验证

- blue/green 合同、gateway health、颜色 telemetry、Windows source 边界专项：41 passed。
- `python -m pytest realtime -q`：343 passed，12 subtests passed。
- 三个新 Linux 脚本经 `bash -n` 校验通过；WSL 仅输出已知 localhost 代理/NAT 警告，退出码为 0，该警告不属于脚本语法或数据链路错误。
- `verify_qmt_process_topology.py` 已覆盖 blue/green snippets、六个 hardened green units、原子切换、回滚存在性及“不得停止旧服务”。

## 尚未声称

这是工程预验收，不是生产切换证据。截断样本仍为 11.87 小时、`step8_eligible=false`；生产启用必须由明确 operator approval 承担该例外，并在真实 QMT owner 已 active、green 已用真实 raw 预热后执行候选探针。本记录不声称 24 小时、五交易日或真实 SDK 连接通过。
