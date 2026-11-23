# 2026-10-26 archive worker OOM 修复与部署验收记录

## 1. 结论

`data-platform-realtime-archive-worker.service` 的自主重启已定位为 cgroup OOM，
并已使用完整提交 `9fb67b480e6f253e083f27fad75f9f13d0c46fb6` 单组件部署。
本次没有重启或修改 QMT source、datacenter、raw writer 和四路原始 WS 的八个网关。

## 2. 原始故障证据

- 旧 release：`9dfeaa0d91ececb6fb00a0c343e8a805d09c9fe6`。
- unit 上限：`MemoryMax=6G`，`Restart=on-failure`。
- 08:50–09:19 多次记录 `status=9/KILL` 和 `Failed with result 'oom-kill'`。
- 旧进程约每五分钟达到 6 GiB 后被 OOM killer 终止。
- 当日 09:03–09:15 验收快照中，archive worker PID `1472290 -> 1550655`，
  `NRestarts 707 -> 709`，从而触发 `resident_generation_changed` 门禁。
- 后续检查时累计 `NRestarts=780`，说明故障持续存在而不是单次波动。

## 3. 根因

生产回收账本 `/var/lib/data-platform/realtime/raw-wal/reclaimed-segments.json`
约 100 MiB，包含 1022 个压缩段、34,507,337 个压缩 journal sequence，
以及 8 个精确段、319,350 条精确记录。

旧实现启动时把所有压缩序号依次展开为 Python `list`，再复制为 `set` 和
`tuple`。Python 整数及多个全量容器使峰值内存超过 6 GiB。systemd 随后按
`on-failure` 自动拉起，形成约五分钟一次的 OOM 重启循环。

## 4. 代码修复

提交：`fcc5a1466cf23f347e44b8dce9c44753a5e57501`

- 压缩序号改为逐段流式解码。
- 使用稀疏分块 bitmap 保留精确 membership、升序遍历和区间查询语义。
- 不再创建全量 Python `list/set/tuple` 副本。
- 账本总校验、段内计数、序号哈希、重复序号、精确/压缩重叠检查继续保留；
  未放宽失败关闭规则，也未提高 6 GiB 内存门限。

部署绑定提交：

- `55e94c8d4f45999e0505bde05e8b6ad62b246db5`：archive hotfix 明确绑定候选
  `PYTHONPATH`。
- `9fb67b480e6f253e083f27fad75f9f13d0c46fb6`：通过 `ExecStart=/usr/bin/env`
  覆盖 `core.env` 中的旧 release 标记，确保运行进程登记完整候选 SHA。

## 5. 本地回归

| 范围 | 结果 |
|---|---:|
| archive/reclamation 针对性测试 | 19 passed |
| raw journal、role service、release roll-forward | 75 passed |
| 全部 streaming 测试 | 213 passed |
| 最终部署脚本测试 | 6 passed |

## 6. 生产账本只读预验收

候选在独立不可变目录运行只读初始化，不写 archive、不删除 WAL：

- 输入：生产 100 MiB 回收账本、3.8 GiB WAL。
- 校验压缩序号：34,507,337 条。
- 初始化耗时：16.645 秒。
- bitmap：4,325,376 字节。
- 进程峰值 RSS：505,528 KiB（约 494 MiB）。
- journal high：36,970,470。
- 结果：通过。

## 7. 单组件部署及观察

- 最终 release：`/opt/data-platform/releases/9fb67b480e6f253e083f27fad75f9f13d0c46fb6`。
- 只切换：`data-platform-realtime-archive-worker.service`。
- 最终 PID：`1043489`。
- 观察：360 秒，`NRestarts=0`。
- `MemoryCurrent=1,375,805,440` 字节。
- `MemoryPeak=1,668,792,320` 字节。
- `MemoryMax=6,442,450,944` 字节。
- 新代际 `memory.events`：`oom=0`、`oom_kill=0`。
- 26001 稳定连接数：`9 -> 9`。
- source PID 未变化。
- 自动启动设置未变化。

服务器证据目录：

`/var/lib/data-platform/realtime/deployment/archive-memory-fix-20261026-1646`

## 8. 四路原始 WS 保护后验

部署前后以下 11 个受保护组件的 `MainPID`、
`ExecMainStartTimestampMonotonic`、`NRestarts`、`ActiveState` diff 为空：

- 四路原始 WS 的八个网关；
- `data-platform-realtime-qmt-source.service`；
- `data-platform-realtime-qmt-datacenter.service`；
- `data-platform-realtime-raw-worker.service`。

HTTP `http://127.0.0.1:26001/health` 后验为：`ready=true`、
`process_ready=true`、`data_ready=true`、`realtime_ready=true`、`status=ok`。

首次误用不存在的 `/healthz` 得到 404；按部署合同改用 `/health` 后通过，
该 404 不属于服务故障。

## 9. 尚未覆盖

本次是在收盘后进行的冷路径单组件修复，证明了 OOM 根因消除和原始链路
隔离，但不替代下一交易日的市场窗口验收。正式监控中的历史重启计数应保留，
不能通过重置计数宣称历史故障消失。
