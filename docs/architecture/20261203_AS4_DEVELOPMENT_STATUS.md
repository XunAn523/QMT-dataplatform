# AS4 开发状态与待完成验收

2026-12-04 更新：**AS4 开发范围已完整验收通过，可以进入 AS5。**
剩余 18 项、79 项对照、46 项集成、诊断/唤醒、ASAN、CTest、L1/L2 严格差分和原生 SQLite 排除均在最终候选通过。
详见 [AS4 正式验收](20261204_AS4_ACCEPTANCE.md)与[最终结果](../../verification/native/reports/20261204_as4_final/AS4.result.json)。
以下内容保留 2026-12-03 的历史开发状态和当时的待办，不代表最新未完成清单。

日期：2026-12-03。**状态：开发中，AS4 未完成整体验收，尚未提交或 push。**

后续排查更新：Docker 已恢复；79 个 L1 端口对照、46 项集成与受控故障验证均已通过。发现并修复父进程丢弃子异常根因的问题，验证了排空失败到流尾错误的传播链。旧失败底层诱因仍有证据缺口，详情见 [失败原因排查](20261203_AS4_FAILURE_ANALYSIS.md)。下文失败记录保留发生时状态，不能视为上述复验仍未执行。

执行依据：[分阶段实施与验收](20261203_ASYNC_STORAGE_IMPLEMENTATION_AND_ACCEPTANCE.md)。AS0—AS3 已分别验收并推送 dev；最近一个已推送阶段是 AS3，提交 `d21309a6a77a4fc3bbce07f52452e718f153f986`。本文不改变“阶段通过后才 push”的门禁。

## 已实现的候选代码

- `realtime/async_storage/continuation.py`：保留 L1 单 owner、原领域函数与业务时钟，用同线程 greenlet 在明确的异步存储端口暂停和继续；不把完成时间当作行情时间。
- `events.py`、`delta.py`：事实和异常状态增量写入原生 Journal，原生 durable ACK 后才在 PostgreSQL 发布恢复引用；恢复逐页核对身份、顺序和内容摘要。
- `session.py`、`l1_catalog.py`：RAM 状态视图、状态/outbox 原子提交、精确版本确认、持久发布占位。占位成功或结果未知后，不通过重启重新获得发送资格。
- `wal.py`、`loss.py`：两分钟事实窗口、竞价检查点、丢失证据与恢复端口。既有拟合、Decimal、午间与收盘业务函数继续复用。
- `l1_worker.py`：在 `async_storage.enabled` 下接入新端口；FIFO 有新输入时唤醒异步 owner，保留原 tick 超时，不再用固定 sleep 等待每次输入。盘前及盘后清理通过新存储端口执行。
- 原生 `qmt-l1-replay` 默认只链接领域计算与 mpdecimal。旧 SQLite 辅助协议仅由显式启用的 `QMT_BUILD_SQLITE_ORACLE` 独立目标提供。Python 全入口移除与发行隔离仍属于 AS5，不能据此宣称整个项目已退出 SQLite。
- 修复原生关闭过程中多次取消的清理边界：等待原生 I/O 和轮询任务全部退出后，仍必须释放 handle；新增普通构建和 ASAN 用例。

新依赖固定为 `greenlet==3.5.6`。其用途是显式、同线程栈切换，参考 [greenlet 官方说明](https://greenlet.readthedocs.io/en/latest/greenlet.html) 与 [线程限制](https://greenlet.readthedocs.io/en/latest/python_threads.html)；它不负责文件持久化，也不替换 asyncpg 或原生 I/O。

## 已得到的验收证据

离线子集报告：[result.json](../../verification/native/reports/20261203_as4_offline_subset/result.json)。报告标记 `AS4_offline_subset=PASS`、`as4_acceptance=PENDING`，两者不能混用。

| 检查 | 结果 | 范围 |
| --- | --- | --- |
| Release 原生构建 | PASS | 默认生产 L1 目标不链接 SQLite；旧 `store_open` 协议被拒绝 |
| CTest | PASS，5 组 | L1/L2 领域、运行时、Book 交付与发布合同 |
| L1 严格差分 | PASS，40 场景、3,659 步 | 冻结组件与状态转换参考，逐字段相等 |
| L2 严格差分 | PASS，209 场景、7,572 步 | 冻结拟合规则参考，逐字段相等 |
| 原生 Python 接口 | PASS，Release 7 项、ASAN 7 项 | 持久读写、容量、身份、取消及关闭 |
| 异步输入唤醒 | PASS，2 项 | 跨线程到达、到达/等待竞争、关闭唤醒；不是延时基准 |

此前的 [AS4 组件报告](../../verification/native/reports/20261203_as4_components_initial/result.json) 为 11 项通过，但它早于后续候选修改，不能替代最终重跑。

## 此前失败与剩余未执行项

1. L1 新旧端口 79 场景对照曾运行至约第 55 项后触及测试进程 420 秒总时限，期间留下一个失败项。原始记录保存在 `20261203_as4_contracts_retry`；未取得完整失败栈，不能把它归因于机器负载后忽略。测试总时限已单独调整为 1,200 秒，运行时 12 秒排空合同未放宽。
2. standalone 回归曾出现 `L1_PERSISTENCE_PENDING` 导致 12 秒排空失败，也有一次 L2 归档支路错误。已经增加不含凭据、SQL 参数和原始行情的调用位置诊断；根因仍需复现确认。清理过程的后续报错不能覆盖首次失败证据。
3. 已补充 4 个真实子进程突然退出边界，以及 3 个盘前重启/清理恢复用例；尚未执行，不能记为通过。
4. Windows 一度返回 WinError 1455（内存提交不足）。内存恢复后 Docker 引擎未运行，隔离 PostgreSQL/ClickHouse 验收无法启动。对应启动失败记录保留在 `20261203_as4_epoch_case` 和 `20261203_as4_epoch_case_retry`。

## 恢复验收顺序

需要可运行的 Docker 引擎及足够内存；测试只创建自己的 `qmt-as3-*` PostgreSQL 和 `qmt-p4-*` ClickHouse 容器，不操作其他项目数据库。先运行单一失败场景及运行排空定位，再进行完整矩阵，避免重复启动无意义的完整验收。

1. 按执行顺序定位的场景及全部 79 个 L1 端口对照已完成复验。原失败栈缺失，原单次失败原因仍未确定。
2. 仍需运行 4 个进程崩溃边界、3 个生命周期用例，以及修改后的 11 个基础组件用例，保留失败及最终候选的独立目录。
3. 真实 PostgreSQL、ClickHouse、Journal、Parquet、standalone 和受控故障的 46 项复验已通过；后续候选变更须按影响范围重验。
4. 补全覆盖差异，冻结最终源码、二进制、环境及报告摘要，生成 AS4 正式验收报告。
5. 仅在 AS4 门禁通过后提交并 push dev，再进入 AS5。AS5 全入口迁移、AS6 百只股票最终样本、AS7 本机可执行资格检查尚未开始。

当前仍不执行用户已拒绝的全市场、大容量或长稳验收；真实 SDK、独立多机、9995WX、硬断电和长稳资格继续单列为 UNVERIFIED。
