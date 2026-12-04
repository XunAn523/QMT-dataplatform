# AS5 开发状态

日期：2026-12-04。**AS5 Windows Mock 开发范围正式验收通过，可以进入 AS6。**
基线为 AS4 已推送提交 `0580611011f2ff1d4d0ba7593de123324eff925a`。

本阶段完成九组入口迁移/明确退役、Journal 轮换与安全回收、多片快照、审计与持久 IPC、
合成旧库迁移、冷备/恢复及单目标授权、CH 投影修复、生产 SQLite 退出和实际 I/O/发行包审计。
旧数据必须迁移到新运行根，不能仅开启异步开关忽略旧发布状态。

最终统一门禁为 210 项、诊断 4 项、Native Storage ASAN 7 项、CTest 5 项；
L1 40 场景/3659 步、L2 209 场景/7572 步严格差分均零差异。
冻结 818 个源码/oracle 文件及 23 个二进制；生产 wheel、新解释器导入、9 组入口及 I/O 清单门禁通过。
不把重叠用例简单相加。早期失败与复验均保留，最终结论不引用修改前局部 PASS 代替当前候选。

- [正式验收报告](20261204_AS5_ACCEPTANCE.md)
- [操作手册](20261204_AS5_STORAGE_OPERATIONS.md)
- [最终机器结果](../../verification/native/reports/20261204_as5_delivery/AS5.result.json)
- [环境退出记录](../../verification/native/reports/20261204_as5_delivery_environment_exit/result.json)

本机独立测试引擎已停止，容器为零、专用端口关闭；原 Docker Desktop、Ubuntu 原服务与旧项目容器保持关闭。

AS6 新旧成对延时验收尚未执行。真实旧生产库切换、真实 SDK、Linux 后端、多机故障域、9995WX/全市场、
物理断电与长稳保持未验证或 AS7 待办。本阶段通过不等于这些资格已经通过。
