# Linux 旧数据中台与 QMT SDK 只读现场清单

日期：2026-09-14。检查身份：目标机现有 `xuanling` 用户。检查只读取文件元数据、Git 状态、
systemd 属性、`/proc` 中非敏感运行参数和 Unix listener；没有输出配置内容、token、密码、账户、
DSN 或认证参数，没有启动、停止或修改服务器进程。

## 旧 release 与配置

- 生效目录：`/opt/projects/quant/releases/ce3be8d`，目录 inode `5636725`，owner `xuanling`，mode `0755`。
- `RELEASE_COMMIT` 标记为 `ce3be8d`；Git HEAD 为
  `c1aee20de14b0277f1467c453df31638599657d1`，分支 `codex/qmt-per-symbol-quote-recovery`。
- 该 release 不是干净工作树：存在 9 个已修改文件和 `.venv`、`RELEASE_COMMIT`、备份脚本及新增测试等
  untracked 项。不得清理、reset 或以本地源码覆盖；旧平台 guard 必须保存并比较现场原状。
- 配置 `/opt/quant-platform/config/quant_platform_dev.yaml` 的 SHA-256 为
  `ada2498d5df8a42727e528b4fd3a5f2a3f78c75196a8452e03999768e042b6db`，inode `3945081`，
  owner `root:root`，mode `0644`。本次只解析键名和允许的路径字段，没有记录配置值或凭据。

## 旧实时进程和 socket

| unit | MainPID | 状态 | restart | 工作目录 |
|---|---:|---|---:|---|
| `quant-qmt-poller.service` | 3769179 | active/running, enabled | 0 | `/opt/projects/quant/releases/ce3be8d` |
| `quant-qmt-poller-tmux.service` | 3777725 | active/running, enabled | 0 | `/opt/projects/quant/releases/ce3be8d` |
| `m1-l2-fitted.service` | 3402527 | active/running, enabled | 0 | `/opt/projects/quant/m1-l2-fitted-8b9612d` |
| `quant-qmt-cold-archive.service` | 3401516 | active/running, disabled | 0 | `/opt/projects/quant/releases/ce3be8d` |

`/run/m1-l2-fitted` 是 mode `0750` 的运行目录，不是 socket。实际 listener 为
`/run/m1-l2-fitted/m1-l2-fitted-ws.sock`，inode `4899996`、owner `xuanling:xuanling`、mode `0666`，
由 PID 3402527 监听。生产 guard 已据此修正为同时保护目录和真实 socket。

## 目录式 QMT SDK

- vendor root：`/opt/projects/quant/dev/infrastructure/qmt_sdk`，owner `xuanling:xuanling`、mode `0775`；
  在其父 Git 工作树中为 untracked 目录，不能用父仓库 commit 证明 SDK 身份。
- 运行解释器：CPython 3.12；SOABI `cpython-312-x86_64-linux-gnu`。运行进程实际加载同 ABI 的
  `datacenter` 与 `xtpythonclient` native module。
- `xtquant` 没有 `.dist-info`，`importlib.metadata.version("xtquant")` 返回 `PackageNotFoundError`；
  模块内 `__version__` 为 `xtquant`。因此 SDK 标签与精确二进制身份必须分开校验。
- ABI 对应 client runtime 指纹为
  `ae512e09d785e060c412cc414e0c66e13b094a95450e1c4afe10811c7af39531`；现场计算约 0.23 秒，
  未导入或连接 SDK。生产批准必须在变更窗口重新计算。
- 旧 poller 源码固定 SDK 初始化 host/port 为 `127.0.0.1:58609`；`xtdatacenter` 提供独立行情服务
  listener，`xtdata.connect(ip, port)` 是客户端入口。新项目只允许连接既有 listener，禁止启动或停止
  第二个 datacenter，并继续以供应商多 client 书面许可作为生产硬门禁。

## 结论

本次找到了此前无法从本地新仓库确认的真实 release、配置哈希、socket、PID、SDK 路径、ABI 和
host/port。现场同时暴露两项必须修复的部署差异：旧 socket 路径类型曾写错；目录式 SDK 没有 package
metadata。前者已经通过真实 socket guard 修正，后者由 SDK-free 运行文件指纹和目录包版本回退解决。
上述 PID、inode、配置哈希和 SDK 指纹都是时点事实，正式部署前必须重新采集并由 baseline/审批文件锁定。
