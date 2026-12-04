# AS4：L1 异步存储与恢复正式验收

日期：2026-12-04。结论：**AS4 开发范围 PASS，可以进入 AS5。**

本报告依据[剩余工作方案](20261204_AS4_TO_AS7_COMPLETION_ROADMAP.md)完成候选整理及 AS4 收尾。
基线提交为 AS3 `d21309a6a77a4fc3bbce07f52452e718f153f986`。
正式结果：[AS4.result.json](../../verification/native/reports/20261204_as4_final/AS4.result.json)。

## 代码结果

L1 保持单一计算 owner 和原行情时钟，在明确的异步存储端口暂停与继续。
原始事实、竞价检查点、异常状态增量进入 C++ Journal，收到真实持久化确认后，
才由 PostgreSQL 登记引用及恢复前缀。状态与 outbox 按原边界原子提交，
已占用发布键在重启后不再获得发送资格，旧版本 ACK 不得删除新任务。

standalone 启用 `async_storage.enabled` 时装配新的 `AsyncL1BarWorker`，
启动恢复完成后才进入就绪；输入到达主动唤醒 owner，保留原 tick 与屏障期限。
盘前重置、盘后清理和异常恢复使用新端口。原生生产 `qmt-l1-replay` 不再链接 SQLite；
原 SQLite 协议仅供显式开启的独立 oracle 目标使用。

同时保留原生关闭取消时的资源所有权，修复父进程丢弃子存储异常根因的问题，
加入有界、脱敏、立即落盘的失败诊断。新增依赖锁定 `greenlet==3.5.6`。

## 候选与隔离环境

- [提交范围清单](../../verification/native/reports/20261204_as4_preflight/candidate-files.json)列明 41 个源码/验收文件，
  排除 Windows 修复、旧阶段文档和其他未提交内容；本阶段文档与报告另行加入。
- 原生 Release 和存储 Release / ASAN 均重新执行构建，日志保存在
  [环境与构建证据目录](../../verification/native/reports/20261204_as4_preflight)。
- 最终验收冻结 758 个源码文件和 23 个二进制摘要，开始与结束一致；
  最后独立核对正式产物清单中的 289 个文件，全部匹配。
- Ubuntu 中使用独立 `qmt-as4-docker-20261204` 临时服务，数据目录
  `/var/lib/qmt-as4-20261204/data`，专用 bridge 与 loopback API `127.0.0.1:25475`。
  此地址仅用于本机隔离测试，测试完成后关闭。
- 测试仅创建自己拥有的 `qmt-as3-*` PG 与 `qmt-p4-*` CH 容器。
  Docker Desktop 和 Ubuntu 原来的 Docker/socket/containerd 均保持停止，原有 32 个容器未恢复。
- 数据库镜像摘要及实际版本保存在正式报告的各组服务 JSON；PG 使用真实 fsync，
  未以假 ACK 或内存数据库代替实库验收。

## 本次最终候选实际执行

| 检查 | 结果 | 证据 |
| --- | --- | --- |
| 11 个基础组件＋4 个真实崩溃边界＋3 个生命周期用例 | 18 项 PASS，约 8.34 秒 | `remaining/tests.xml` |
| L1 原端口与异步端口逐字段对照 | 79 项 PASS，约 96.42 秒 | `contracts/tests.xml` |
| 原生/PG/Parquet/CH/standalone 与两个受控故障实验 | 46 项 PASS，约 46.27 秒 | `integration/tests.xml` |
| 失败诊断与输入唤醒 | 4 项 PASS | `diagnostics_and_wakeup.xml` |
| 原生 C ABI 地址检查 | ASAN 7 项 PASS；普通构建 7 项包含在上述 46 项中 | `native_asan.xml` |
| CTest | 5 组 PASS | `ctest.xml` |
| L1 严格差分 | 40 场景、3659 步 PASS | `l1/differential.json` |
| L2 严格差分 | 209 场景、7572 步 PASS | `l2/differential.json` |
| 原生生产目标 SQLite 排除 | 链接/项目引用与旧协议拒绝检查 PASS | `sqlite-exclusion.json` |

表内路径相对于[正式报告目录](../../verification/native/reports/20261204_as4_final)。
以上存在覆盖重叠，不相加声称独立功能总数。全部 9 个必需检查组通过，没有跳过项。
79 项与 46 项在当前最终候选重新执行，不依赖历史报告替代最终验收。

4 个崩溃用例真实终止子进程，覆盖 PG 提交前/后及发送前/后；重启后核对已持久源状态，
只有占位未提交时允许首次发送，已占位时不再授予发送资格。
3 个生命周期用例覆盖盘前重启和次日重置、清理中断、盘后清理及异常证据恢复。
严格差分仍要求精确相等，未放宽 Decimal、交易时段或 L2 规则边界。

## 重复执行

入口：`verification/native/async_storage/as4.py`。
先准备仅属于本项目的 PG/CH Docker 测试实例与镜像，确认旧服务保持停止，
再用设置了 `DOCKER_HOST` 的环境、全新报告目录运行：

```powershell
$env:DOCKER_HOST = 'tcp://127.0.0.1:25475'
$env:PYTHONUTF8 = '1'
.venv/Scripts/python.exe verification/native/async_storage/as4.py `
  --output verification/native/reports/<fresh-AS4-attempt>
```

本次入口在隐藏窗口中执行。独立测试服务现已停止，上述命令需要先恢复该测试环境；
不要为复验启动旧项目的容器组合。源码、二进制变化、缺例、重复例、跳过或失败均阻止 PASS。
每次使用独立报告目录并保留失败证据，测试临时目录由 pytest 管理，不作为长期证据目录。

## 环境退出与范围限制

全部测试容器已退出；独立 Docker 服务及 bridge 已停止/移除。
[退出证据](../../verification/native/reports/20261204_as4_preflight/runtime-stopped.json)
确认无 dockerd/containerd 残留，原 Docker 服务仍为 inactive。
隔离测试镜像缓存保留在独立数据目录，不删除任何用户镜像或业务数据。

本阶段是 Windows 计算代码、Mock 事实与真实本机数据库/文件的开发验收。
它未完成全项目 SQLite 退出、长期日志轮换回收、最终百股性能或 Linux/独立多机资格。
这些分别属于 AS5、AS6、AS7；真实 SDK、9995WX 全市场、断电和长稳仍为 UNVERIFIED。

历史失败与证据缺口保留在[失败分析](20261203_AS4_FAILURE_ANALYSIS.md)。
本次整阶段复验通过，不等于已还原历史单次失败的底层诱因。

下一步进入 AS5：全入口存储迁移、Journal 轮换与安全回收、合成旧库迁移/恢复对账、
生产 SQLite 依赖退出以及运行期 I/O 审计。本次未开始 AS5 开发。
