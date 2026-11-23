# QMT 跨运行域 owner guard 工程预验收

日期：2026-09-14

结论：Windows 真实 source 与保留的 WSL source 入口现在共享同一 PostgreSQL `(source_id=qmt, source_profile_ref)` 原子 owner lease、持久 generation 和 publication gate；控制面异常、lease 被替换、catalog 暂停或本地续租期限到期均 fail closed。本次未启动任何 source 或 SDK。

## 本步强化

- PostgreSQL 继续以 server `clock_timestamp()` 原子获取和续租 lease，只有当前 `lease_id + owner_instance_id + catalog_revision` 能续租、创建 session 或释放。
- controller 新增独立 monotonic publication deadline。deadline 从每次数据库请求开始计时，因此慢查询只会缩短本地可发布时间，Windows 墙钟回拨或偏移不能延长陈旧 owner 的发布权。
- callback publication gate 同时校验 lease、本地 monotonic deadline、`source_session_id` 和持久 `source_generation`；旧 generation 不能在新 owner 接管后继续进入 raw 线。
- 续租线程现在捕获数据库断连和任意控制面异常，立即设置 source stop event；binding 退订并关闭 SDK 后，source 以失败状态退出，让任务调度器自愈。异常不再只终止后台线程而遗留 SDK 会话。
- 新增只读 `verify_qmt_owner_guard.py`。探针在 PostgreSQL `READ ONLY` 事务中读取 catalog、有效 lease、剩余时间和 active generation，不获取或释放 lease，不触碰 SDK。
- Windows 默认 owner identity 为 `windows:<pid>`；WSL 使用宿主名和 PID。identity 不决定互斥域，双方使用相同 profile 和控制面表，因此无法同时成为 active owner。

## 部署门禁用法

启动任何 source 前验证互斥域为空：

```text
python scripts/verify/verify_qmt_owner_guard.py --dsn-file <absolute-file> --source-profile-ref <profile> --expect-free
```

Windows task 获得 lease 并建立 session 后，以配置中的固定 `DATA_PLATFORM_QMT_OWNER_INSTANCE_ID` 验证唯一 owner：

```text
python scripts/verify/verify_qmt_owner_guard.py --dsn-file <absolute-file> --source-profile-ref <profile> --expect-owner <owner-id>
```

两个检查都只读取控制面。若 catalog 非 enabled、profile 不存在、lease/session 不一致或 owner 不匹配，退出码为 1。

## 验证记录

- owner、只读 probe、续租故障和 callback gate 专项：35 passed。
- `python -m pytest realtime -q`：333 passed，12 subtests passed。
- `verify_qmt_process_topology.py` 与 `verify_runtime_isolation.py`：PASS。
- 覆盖 lease 冲突、catalog revision fencing、过期接管、旧 generation、单调时钟 deadline、数据库异常 fail-closed 及 SQL 只读约束。
- 未执行 SDK dry-run、未导入或连接 `xtquant`。

本步只允许进入蓝绿发布与回滚工程；不改变截断验收的 `step8_eligible=false`。
