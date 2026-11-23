# QMT 实时链路蓝绿发布与回滚

## 边界

蓝绿单元覆盖从共享 raw source 输入开始的双 L2、双 bar 和双 gateway，即“拟合到消费者”的完整热路径。单一 Windows QMT SDK owner、raw WAL、checkpoint、archive、metrics 及既有数据中台服务不复制、不重启、不切换；这样既避免双 owner/双 WAL，又让候选拟合代码可在零流量状态持续预热。

blue 使用 L2/bar 原端点及 gateway `8765/8766`；green 使用独立 L2/bar Unix IPC 端点及 gateway `8775/8776`。Nginx 只原子切换 `active.conf` symlink。reload 不终止已有 WebSocket：旧连接继续由原色服务处理，新连接进入新色，旧服务必须保留到观察窗结束。

## 准备 green（不切流）

1. 确认 `dev` 的工作区 clean，记录完整 40 位 commit；确认当前 `active.conf` 指向 blue。
2. 执行 `install_blue_green_gateway.sh <repo> <commit>`。它安装不可变 release 和 green venv、六个 green units、两个 upstream snippet 与切换/回滚脚本；若 Nginx 校验失败会恢复旧配置。安装不会启动 green，不会停止旧服务。
3. 从 `candidate.green.example.json` 生成主机本地 manifest，替换完整 commit 和固定 Windows owner ID，不改变三个公共 WS 路径、P99 上限或受控路径。
4. 先启动两个 green gateway，确认 ready 后再启动双 green L2/bar。顺序保证 SUB 先建立，避免 PUB slow-joiner 丢首帧。禁止重启 Windows source、raw/checkpoint 或 blue。
5. 等待真实 raw 流量使 green 拟合 P99 产生非零样本；确认 green 六个 units、共享 raw/checkpoint、owner lease 均健康。

## 切换

人工创建 `/etc/data-platform/realtime/qmt-blue-green-approved`，内容必须精确为：

```text
APPROVE_QMT_BLUE_GREEN_V1 <full-commit> green
```

然后执行：

```text
/usr/local/libexec/data-platform-realtime-switch <candidate-manifest> <full-commit> <control-plane-dsn-file> <source-profile-ref>
```

脚本按顺序验证：截断 Stage 7 证据及 SHA（仍明确 `step8_eligible=false`）、候选 manifest、两 gateway 的 commit/color/replica、全部 systemd units、所有指定 telemetry、真实内部拟合 P99 不超过 10 ms、当前唯一 owner/session。全部通过后才写 prepared state、原子替换 symlink、执行 `nginx -t` 和 reload。任一步失败不切流；Nginx 校验或 reload 失败自动恢复 previous symlink。

保存输出的 `ROLLBACK_STATE`。删除 approval 文件不会回滚，但可防止误重复切换。

## 一键回滚

发现候选错误时执行：

```text
/usr/local/libexec/data-platform-realtime-rollback <ROLLBACK_STATE>
```

回滚要求 state 仍为 active，且当前 symlink 仍指向该 candidate；不满足时拒绝模糊回滚。成功后恢复 previous snippet、校验并 reload Nginx。回滚脚本不停止 green 或 blue、不删除 WAL/checkpoint/audit，也不操作 SDK owner。旧连接自然排空后，才可另行停止已经不承载流量的候选色。

## STOP 条件

- owner ID/session/generation 不匹配；
- 任一候选或共享关键 unit 非 active，telemetry stale；
- green 内部拟合 P99 无真实样本或超过 10 ms；
- health commit/color 不一致，公共路径变化；
- Nginx 配置、reload 或原子状态记录失败；
- 当前 active symlink 与操作 state 不一致。

上述条件只允许保持/恢复原色，不允许通过停旧服务、删除状态、跳过 owner guard 或调用 SDK dry-run继续。
